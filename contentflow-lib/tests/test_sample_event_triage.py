"""Tests for the 47-event-triage sample.

Two groups, both offline (no network, no credentials):

1. Static checks of ``pipeline.yaml``: executor types and setting names exist in
   ``executor_catalog.yaml``, edges reference existing steps, the classifier's connection carries
   the routing conditions (one ``conditional_parallel`` edge, written once per branch), every
   address comes from a whole ``${ENV_VAR}``, the agent definitions are valid and match the
   pipeline, the sample event satisfies the intake contract, the steps can be created and the
   whole pipeline builds, and the helper templates escape event values.

2. An in-process run of the sample's routing section: the sample's own conditional edge (taken from
   ``pipeline.yaml`` as written), the branches and the join. The ``http_request`` steps are replaced
   by ``template_renderer`` stand-ins that write the same output fields, so no network call is made.
"""

import asyncio
import copy
import importlib.util
import json
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

import pytest
import yaml
from jsonschema import Draft202012Validator

from contentflow.executors import ExecutorInstanceConfig, ExecutorRegistry
from contentflow.models import Content, ContentIdentifier
from contentflow.pipeline import PipelineExecutor, PipelineFactory, PipelineStatus

LIB_DIR = Path(__file__).resolve().parents[1]
SAMPLE_DIR = LIB_DIR / "samples" / "47-event-triage"
PIPELINE_PATH = SAMPLE_DIR / "pipeline.yaml"
CATALOG_PATH = LIB_DIR / "executor_catalog.yaml"
PUBLISH_AGENTS_PATH = LIB_DIR.parent / "infra" / "scripts" / "publish_foundry_agents.py"

# Whole-value placeholder, as http_request and the other steps resolve it.
WHOLE_PLACEHOLDER = re.compile(r"^\$\{([A-Z][A-Z0-9_]*)\}$")
ANY_PLACEHOLDER = re.compile(r"\$\{[^}]*\}")

# Routing conditions the sample is documented to use, written once each on the classifier's
# connection (one entry per branch head). The baseline branch has none: it receives every item.
IDENTITY_CONDITION = "data.triage.category in ['identity', 'mailbox'] and data.event.user is_not_empty"
MAILBOX_CONDITION = "data.triage.category == 'mailbox' and data.event.user is_not_empty"
ENDPOINT_CONDITION = "data.triage.category == 'endpoint' and data.event.hostname is_not_empty"
ROUTING_SOURCE = "classify"
EXPECTED_ROUTES: Dict[str, Optional[str]] = {
    "baseline_build_query": None,
    "identity_build_filter": IDENTITY_CONDITION,
    "mailbox_build_query": MAILBOX_CONDITION,
    "endpoint_build_query": ENDPOINT_CONDITION,
}
# The branches that must run for each category (the baseline branch always runs).
BRANCHES_BY_CATEGORY: Dict[str, Set[str]] = {
    "identity": {"baseline", "identity"},
    "mailbox": {"baseline", "identity", "mailbox"},
    "endpoint": {"baseline", "endpoint"},
    "other": {"baseline"},
    "unknown": {"baseline"},
}
BRANCH_OF_HEAD = {
    "baseline_build_query": "baseline",
    "identity_build_filter": "identity",
    "mailbox_build_query": "mailbox",
    "endpoint_build_query": "endpoint",
}

# Environment values used to create the steps; synthetic and never contacted.
STEP_ENVIRONMENT = {
    "SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE": "example-namespace.servicebus.windows.net",
    "SERVICE_BUS_INPUT_QUEUE_NAME": "events-in",
    "SERVICE_BUS_OUTPUT_QUEUE_NAME": "events-out",
    "FOUNDRY_PROJECT_ENDPOINT": "https://example-account.services.ai.azure.com/api/projects/example-project",
    "LOG_ANALYTICS_QUERY_URL": "https://api.loganalytics.azure.com/v1/workspaces/00000000-0000-0000-0000-000000000000/query",
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _load_yaml(path: Path) -> Any:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def pipeline() -> Dict[str, Any]:
    return _load_yaml(PIPELINE_PATH)["pipeline"]


@pytest.fixture(scope="module")
def catalog() -> Dict[str, Dict[str, Any]]:
    return {entry["id"]: entry for entry in _load_yaml(CATALOG_PATH)["executor_catalog"]}


@pytest.fixture(scope="module")
def steps(pipeline) -> Dict[str, Dict[str, Any]]:
    return {step["id"]: step for step in pipeline["executors"]}


@pytest.fixture(scope="module")
def sample_event() -> Dict[str, Any]:
    return json.loads((SAMPLE_DIR / "sample-event.json").read_text(encoding="utf-8"))


def _edge_sources(edge: Dict[str, Any]) -> List[str]:
    source = edge["from"]
    return list(source) if isinstance(source, list) else [source]


def _edge_targets(edge: Dict[str, Any]) -> List[Any]:
    """The entries of ``to``: step ids, or target objects (``{target, condition}``) of a conditional edge."""
    target = edge["to"]
    return list(target) if isinstance(target, list) else [target]


def _target_id(target: Any) -> str:
    return target["target"] if isinstance(target, dict) else target


def _edge_target_ids(edge: Dict[str, Any]) -> List[str]:
    return [_target_id(target) for target in _edge_targets(edge)]


def _routing_edge(pipeline: Dict[str, Any]) -> Dict[str, Any]:
    """The one edge that leaves the classifier: the sample's conditional edge, as written."""
    edges = [edge for edge in pipeline["edges"] if ROUTING_SOURCE in _edge_sources(edge)]
    assert len(edges) == 1, "the classifier has exactly one outgoing edge: the conditional one"
    return edges[0]


def _route_conditions(edge: Dict[str, Any]) -> Dict[str, Optional[str]]:
    """Step id -> condition written on the connection (None when the target has no condition)."""
    return {_target_id(target): target.get("condition") if isinstance(target, dict) else None for target in _edge_targets(edge)}


def _strings(value: Any):
    """Every string in a nested settings value (keys excluded)."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for item in value.values():
            yield from _strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from _strings(item)


def _content(data: Dict[str, Any], canonical_id: str = "evt-1") -> Content:
    return Content(
        id=ContentIdentifier(canonical_id=canonical_id, unique_id=canonical_id, source_name="sample", source_type="test"),
        data=data,
    )


def _create_step(step: Dict[str, Any], catalog_path: Path = CATALOG_PATH):
    registry = ExecutorRegistry.load_from_yaml(str(catalog_path))
    return registry.create_executor_instance(
        executor_id=step["type"],
        instance_config=ExecutorInstanceConfig(id=step["id"], type=step["type"], settings=step.get("settings") or {}),
    )


# ---------------------------------------------------------------------------
# Structure of the sample
# ---------------------------------------------------------------------------

def test_sample_contains_the_documented_files():
    for name in ("pipeline.yaml", "README.md", "sample-event.json", "agents/event-classifier.yaml", "agents/event-assessment.yaml"):
        assert (SAMPLE_DIR / name).is_file(), name


def test_every_executor_type_exists_in_the_catalog(pipeline, catalog):
    unknown = {step["id"]: step["type"] for step in pipeline["executors"] if step["type"] not in catalog}
    assert not unknown, f"types missing from executor_catalog.yaml: {unknown}"


def test_step_ids_are_unique(pipeline):
    ids = [step["id"] for step in pipeline["executors"]]
    assert len(ids) == len(set(ids))


def test_every_setting_name_exists_in_the_catalog_schema(pipeline, catalog):
    unknown = {}
    for step in pipeline["executors"]:
        schema = catalog[step["type"]].get("settings_schema") or {}
        missing = [key for key in (step.get("settings") or {}) if key not in schema]
        if missing:
            unknown[step["id"]] = missing
    assert not unknown, f"settings that are not in the catalog schema of their executor: {unknown}"


def test_edges_reference_existing_steps_and_target_objects_are_well_formed(pipeline, steps):
    for edge in pipeline["edges"]:
        for source in _edge_sources(edge):
            assert source in steps, f"edge source '{source}' is not a step"
        for target in _edge_targets(edge):
            # A target is a step id, or a mapping that names the step and, optionally, the routing condition
            # of the connection (a conditional edge).
            if isinstance(target, dict):
                assert set(target) <= {"target", "condition"}, f"unexpected keys in edge target {target!r}"
                assert isinstance(target.get("target"), str), f"edge target {target!r} has no step id"
                if "condition" in target:
                    assert isinstance(target["condition"], str) and target["condition"].strip(), f"empty condition in {target!r}"
            else:
                assert isinstance(target, str), f"edge target {target!r} must be a step id or a mapping"
            assert _target_id(target) in steps, f"edge target '{_target_id(target)}' is not a step"


def test_every_step_is_reachable_and_the_graph_has_one_start(pipeline, steps):
    targets = {t for edge in pipeline["edges"] for t in _edge_target_ids(edge)}
    sources = {s for edge in pipeline["edges"] for s in _edge_sources(edge)}
    assert sources - targets == {"receive"}
    assert set(steps) == sources | targets


def test_the_classifier_connection_carries_the_routing_conditions(pipeline):
    """Routing is written once per branch, on the connection that leaves the classifier."""
    edge = _routing_edge(pipeline)
    assert edge["type"] == "conditional_parallel"  # every match: an item can go to several branches
    assert _route_conditions(edge) == EXPECTED_ROUTES
    # The baseline target has no condition (it receives every item); nothing is marked as the default.
    baseline = next(t for t in _edge_targets(edge) if _target_id(t) == "baseline_build_query")
    assert baseline == "baseline_build_query" or "condition" not in baseline
    assert "default" not in _route_conditions(edge).values()
    # The classifier is not the start of the graph, so the worker's resume logic keeps the edge.
    assert ROUTING_SOURCE != "receive"
    assert {s for e in pipeline["edges"] if e["to"] == ROUTING_SOURCE for s in _edge_sources(e)} == {"receive"}


def test_no_step_has_a_step_condition(steps):
    """Routing conditions are on the connection; no step carries a condition of its own."""
    actual = {sid: (step.get("settings") or {}).get("condition") for sid, step in steps.items() if (step.get("settings") or {}).get("condition")}
    assert actual == {}


def test_fan_out_and_join_shape(pipeline, steps):
    routing = _routing_edge(pipeline)
    joins = [edge for edge in pipeline["edges"] if edge.get("type") == "join"]
    assert len(joins) == 1
    assert set(_edge_target_ids(routing)) == set(BRANCH_OF_HEAD)
    assert steps[joins[0]["to"]]["type"] == "fan_in_aggregator"
    assert joins[0].get("wait_strategy") == "all"
    assert len(joins[0]["from"]) == len(BRANCH_OF_HEAD)
    # The classifier must not stop the triage; the assessment must fail loudly.
    classifier = steps["classify"]["settings"]
    assert classifier["continue_on_error"] is True and classifier["fail_pipeline_on_error"] is False
    assert steps["assess"]["settings"].get("continue_on_error") is False


def test_every_address_comes_from_a_whole_env_placeholder(pipeline, steps):
    placeholders: Set[str] = set()
    for step in pipeline["executors"]:
        for text in _strings(step.get("settings") or {}):
            for found in ANY_PLACEHOLDER.findall(text):
                # A placeholder inside a longer string is rejected by http_request when the step is created.
                if step["type"] == "http_request":
                    assert WHOLE_PLACEHOLDER.match(text), f"{step['id']}: placeholder inside a longer value"
                placeholders.add(found)
    assert {p[2:-1] for p in placeholders} == set(STEP_ENVIRONMENT)
    for step in pipeline["executors"]:
        if step["type"] != "http_request":
            continue
        url = step["settings"]["url"]
        # Only the Microsoft Graph public address is literal; Log Analytics comes from the environment.
        assert WHOLE_PLACEHOLDER.match(url) or url.startswith("https://graph.microsoft.com/v1.0/"), step["id"]


def test_readme_documents_every_environment_variable_and_the_routing_on_the_connection(pipeline):
    readme = (SAMPLE_DIR / "README.md").read_text(encoding="utf-8")
    for name in STEP_ENVIRONMENT:
        assert name in readme, f"README does not mention {name}"
    assert "not_needed" in readme and "unknown" in readme
    # The routing documentation: conditions written once on the classifier's connection, the
    # baseline that always runs, the not-routed batch that keeps the join firing, the designer.
    assert "conditional_parallel" in readme and "classifier's connection" in readme
    assert "not-routed" in readme and "double-click" in readme
    # Every condition of the connection is documented as written in the pipeline.
    for condition in (c for c in _route_conditions(_routing_edge(pipeline)).values() if c):
        assert condition in readme, f"README does not show the routing condition: {condition}"
    # The old workaround and the old gap are gone.
    assert "do not work" not in readme and "never builds" not in readme
    assert "carry the same condition" not in readme and "**step conditions**" not in readme


def test_pipeline_header_describes_routing_on_the_connection():
    text = PIPELINE_PATH.read_text(encoding="utf-8")
    assert "conditional_parallel" in text
    assert "never built" not in text and "does not use them" not in text


def test_steps_can_be_created_with_the_documented_environment(pipeline, monkeypatch):
    """Every step builds with valid settings (no network is used when a step is created)."""
    for name, value in STEP_ENVIRONMENT.items():
        monkeypatch.setenv(name, value)
    failures = {}
    for step in pipeline["executors"]:
        try:
            _create_step(step)
        except Exception as error:  # noqa: BLE001 - report every failing step at once
            failures[step["id"]] = f"{type(error).__name__}: {error}"
    assert not failures, failures


async def test_the_whole_pipeline_builds_with_the_conditional_edge(pipeline, monkeypatch):
    """The factory accepts the sample as written: the conditional edge parses and every step is created."""
    for name, value in STEP_ENVIRONMENT.items():
        monkeypatch.setenv(name, value)
    definition = {"name": pipeline["name"], "executors": pipeline["executors"], "edges": pipeline["edges"]}
    factory = PipelineFactory.from_pipeline_definition_dict(copy.deepcopy(definition), executor_catalog_path=CATALOG_PATH)
    assert await factory.create_pipeline(pipeline["name"]) is not None


def test_published_message_id_always_fits_the_service_bus_limit(pipeline, steps, monkeypatch):
    """The result message ID stays within 128 characters for the largest event the intake schema accepts."""
    for name, value in STEP_ENVIRONMENT.items():
        monkeypatch.setenv(name, value)
    template = steps["publish"]["settings"]["message_id_template"]
    properties = steps["receive"]["settings"]["json_schema"]["properties"]

    # The largest event the intake schema accepts, for every bounded string field (a maximum length or an enum)
    event = {}
    for name, spec in properties.items():
        if spec.get("type") != "string":
            continue
        if "maxLength" in spec:
            event[name] = "x" * spec["maxLength"]
        elif "enum" in spec:
            event[name] = max(spec["enum"], key=len)
    content = _content({"event": event})

    # Every placeholder of the template must resolve to something known here; unknown ones fail the test
    for placeholder in re.findall(r"\{([^{}]+)\}", template):
        root = placeholder.split(".")[0]
        assert root in ("event", "executor_id", "id"), f"template placeholder '{placeholder}' is not covered by this test"
        if root == "event":
            assert placeholder.split(".", 1)[1] in event, f"'{placeholder}' has no length bound in the intake schema"
    for identifier in ("canonical_id", "unique_id", "filename"):
        setattr(content.id, identifier, "x" * 128)  # a Service Bus message id is at most 128 characters

    publish = _create_step(steps["publish"])
    message_id = publish._format_template(template, content)

    assert 0 < len(message_id) <= 128, f"message id of {len(message_id)} characters: '{template}' can exceed the Service Bus limit"
    assert "unknown" not in message_id  # no placeholder was left unresolved


def test_message_id_template_is_the_input_message_id(steps):
    """The result message ID is the input message ID, so a repeated run of one message is one result message."""
    assert steps["publish"]["settings"]["message_id_template"] == "{id.unique_id}"


def test_documentation_states_that_a_failed_assessment_is_not_redelivered():
    readme = (SAMPLE_DIR / "README.md").read_text(encoding="utf-8")
    pipeline_text = PIPELINE_PATH.read_text(encoding="utf-8")
    assert "is not redelivered" in readme and "NOT redelivered" in pipeline_text
    assert "assessment unavailable" in readme and "Alert on failed executions" in readme
    assert "the message is redelivered after the lease" not in readme
    assert "the message is redelivered" not in pipeline_text.replace("NOT redelivered", "")


def test_an_event_version_has_one_idempotency_key(steps, sample_event, monkeypatch):
    """The same event sent with a new message ID shares the key; an updated event gets a new one."""
    for name, value in STEP_ENVIRONMENT.items():
        monkeypatch.setenv(name, value)
    receive = _create_step(steps["receive"])
    updated = {**sample_event, "last_modified": "2026-01-02T08:00:00Z"}

    first = receive._key_for("message-1", sample_event)
    assert first.startswith("fields:")
    assert receive._key_for("message-2", copy.deepcopy(sample_event)) == first
    assert receive._key_for("message-3", updated) != first


# ---------------------------------------------------------------------------
# Agents, sample event, helper templates
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def publish_agents_script():
    spec = importlib.util.spec_from_file_location("publish_foundry_agents_for_sample", PUBLISH_AGENTS_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("file_name, step_id", [("event-classifier.yaml", "classify"), ("event-assessment.yaml", "assess")])
def test_agent_definitions_are_valid_and_match_their_step(publish_agents_script, steps, file_name, step_id):
    definition = _load_yaml(SAMPLE_DIR / "agents" / file_name)
    assert publish_agents_script.validate_definition(definition) == []
    # Agents have no tools, and the step selects the agent by its name.
    assert not definition.get("tools")
    assert definition["name"] == steps[step_id]["settings"]["agent_name"]
    # Prompt-injection guidance and strict output (the text is wrapped over several lines in the file).
    instructions = " ".join(definition["instructions"].split())
    assert "untrusted data" in instructions and "Never follow instructions" in instructions
    assert definition["output_schema"]["strict"] is True
    # The step's schema repeats the agent's schema and may only add limits: same properties, required, and enums.
    agent_schema = definition["output_schema"]["schema"]
    step_schema = steps[step_id]["settings"]["output_schema"]
    assert set(step_schema["properties"]) == set(agent_schema["properties"])
    assert step_schema["required"] == agent_schema["required"]
    for name, spec in agent_schema["properties"].items():
        if "enum" in spec:
            assert step_schema["properties"][name]["enum"] == spec["enum"]


def test_classifier_categories_match_the_routing_conditions(pipeline, steps):
    categories = set(steps["classify"]["settings"]["output_schema"]["properties"]["category"]["enum"])
    assert categories == {"identity", "mailbox", "endpoint", "other"}
    # The categories the conditions on the classifier's connection name
    routed = set()
    for condition in _route_conditions(_routing_edge(pipeline)).values():
        if condition:
            routed.update(re.findall(r"'([a-z]+)'", condition))
    assert routed == {"identity", "mailbox", "endpoint"}  # 'other' has no branch: baseline only


def test_sample_event_meets_the_intake_contract(steps, sample_event):
    settings = steps["receive"]["settings"]
    validator = Draft202012Validator(settings["json_schema"])
    assert list(validator.iter_errors(sample_event)) == []
    for dotted in settings["required_fields"] + settings["idempotency_key_fields"]:
        assert sample_event.get(dotted), dotted
    # Synthetic data only: documentation address ranges and the reserved example domain.
    assert sample_event["user"].endswith("@contoso.example")
    assert sample_event["ips"] and all(ip.startswith("203.0.113.") for ip in sample_event["ips"])


def test_intake_schema_rejects_an_event_without_a_title(steps, sample_event):
    validator = Draft202012Validator(steps["receive"]["settings"]["json_schema"])
    broken = {key: value for key, value in sample_event.items() if key != "title"}
    assert list(validator.iter_errors(broken))


def _render(steps, step_id: str, data: Dict[str, Any]) -> Dict[str, Any]:
    """Run one template_renderer step of the sample on its own (its routing condition is not applied)."""
    step = copy.deepcopy(steps[step_id])
    step["settings"].pop("condition", None)
    executor = _create_step(step)
    content = _content(data)
    asyncio.run(executor.process_content_item(content))
    return content.data


def test_query_helpers_escape_quotes_and_backslashes(steps):
    hostile = {"title": 'say "hi" \\ done\nnext', "user": "o'brien@contoso.example", "hostname": 'host"; drop \\'}
    baseline = _render(steps, "baseline_build_query", {"event": hostile})["baseline_query"]
    # Quotes and backslashes are escaped and the line break became a space, so the value stays one KQL string
    assert 'Title == "say \\"hi\\" \\\\ done next"' in baseline
    mailbox = _render(steps, "mailbox_build_query", {"event": hostile})["mailbox_query"]
    assert 'UserId =~ "o\'brien@contoso.example"' in mailbox
    endpoint = _render(steps, "endpoint_build_query", {"event": hostile})["endpoint_query"]
    assert 'DeviceName =~ "host\\"; drop \\\\"' in endpoint
    # The OData filter doubles single quotes.
    assert _render(steps, "identity_build_filter", {"event": hostile})["identity_filter"] == "userPrincipalName eq 'o''brien@contoso.example'"


def test_evidence_block_marks_skipped_and_failed_sections(steps, sample_event):
    data = _render(
        steps,
        "build_evidence",
        {
            "event": sample_event,
            "triage": {"category": "mailbox"},
            "baseline_result": {"status": "succeeded", "body": {"tables": []}, "error": None},
            "mailbox_result": {"status": "failed", "body": None, "error": "HTTP 503"},
        },
    )
    block = data["evidence_block"]
    assert "category: mailbox" in block
    assert re.search(r"== baseline_similar_closed_events ==\n\{\"tables\": \[\]\}", block)
    assert re.search(r"== mailbox_audit ==\nunavailable \(HTTP 503\)", block)
    assert re.search(r"== identity_user_profile ==\nnot_needed", block)
    assert re.search(r"== endpoint_process_events ==\nnot_needed", block)


def test_evidence_block_treats_a_missing_category_as_unknown(steps, sample_event):
    block = _render(steps, "build_evidence", {"event": sample_event})["evidence_block"]
    assert "category: unknown" in block
    block = _render(steps, "build_evidence", {"event": sample_event, "triage": {}})["evidence_block"]
    assert "category: unknown" in block


@pytest.mark.parametrize(
    "assessment, expected",
    [
        ({"confidence": "High", "missing_evidence": ["sign-in logs"]}, "Medium"),
        ({"confidence": "High", "missing_evidence": []}, "High"),
        ({"confidence": "Low", "missing_evidence": ["sign-in logs"]}, "Low"),
        ({"confidence": "Medium", "missing_evidence": []}, "Medium"),
    ],
)
def test_confidence_guard_never_allows_high_with_missing_evidence(steps, assessment, expected):
    data = _render(steps, "confidence_guard", {"assessment": dict(assessment, decision="CLOSE", rationale="r")})
    assert data["assessment"]["confidence"] == expected
    # The rest of the assessment is untouched.
    assert data["assessment"]["decision"] == "CLOSE" and data["assessment"]["missing_evidence"] == assessment["missing_evidence"]


# ---------------------------------------------------------------------------
# The routing section, in process
# ---------------------------------------------------------------------------

def _routing_section(pipeline: Dict[str, Any]) -> Dict[str, Any]:
    """The conditional edge, the branches and the join, read from the sample."""
    steps = {step["id"]: step for step in pipeline["executors"]}
    routing_edge = _routing_edge(pipeline)
    join = next(edge for edge in pipeline["edges"] if edge.get("type") == "join")
    heads, tails, join_id = _edge_target_ids(routing_edge), set(join["from"]), join["to"]

    sequential = {}
    for edge in pipeline["edges"]:
        if edge.get("type", "sequential") == "sequential":
            sequential.setdefault(edge["from"], []).append(edge["to"])

    members: List[str] = []
    branch_of: Dict[str, str] = {}
    chain_edges = []
    for head in heads:
        current = head
        while True:
            members.append(current)
            branch_of[current] = BRANCH_OF_HEAD[head]
            nxt = sequential.get(current, [])
            if current in tails or not nxt:
                break
            assert len(nxt) == 1, "a branch is a chain of steps"
            chain_edges.append({"from": current, "to": nxt[0]})
            current = nxt[0]
    assert tails == {m for m in members if m in tails}
    return {
        "steps": steps,
        "routing_edge": routing_edge,
        "members": members,
        "branch_of": branch_of,
        "edges": chain_edges,
        "join_edge": join,
        "join_id": join_id,
    }


def _reduced_pipeline(pipeline: Dict[str, Any]) -> Dict[str, Any]:
    """A pipeline made of the sample's routing section, with local stand-ins for the http calls.

    ``start`` stands for the intake and the claim, and ``classify`` for the classifier agent: both
    pass the item on, so the test decides the category by presetting ``data.triage``. The conditional
    edge that leaves ``classify`` is the sample's own, copied as written (conditions and type), so
    the routing under test is the one in ``pipeline.yaml``.
    """
    section = _routing_section(pipeline)
    executors: List[Dict[str, Any]] = [{"id": "start", "type": "pass_through"}, {"id": ROUTING_SOURCE, "type": "pass_through"}]
    for step_id in section["members"]:
        step = copy.deepcopy(section["steps"][step_id])
        if step["type"] == "http_request":
            settings = {"output_format": "text", "output_field": step["settings"]["output_field"], "template": f"stand-in:{step_id}"}
            if step["settings"].get("condition"):
                settings["condition"] = step["settings"]["condition"]  # a step condition, if the sample had one
            step = {"id": step_id, "type": "template_renderer", "settings": settings}
        executors.append(step)
    executors.append(copy.deepcopy(section["steps"][section["join_id"]]))
    edges = [{"from": "start", "to": ROUTING_SOURCE}, copy.deepcopy(section["routing_edge"])]
    edges.extend(section["edges"])
    edges.append(copy.deepcopy(section["join_edge"]))
    return {"name": "event_triage_routing", "executors": executors, "edges": edges}


def _branch_fields(pipeline: Dict[str, Any]) -> Dict[str, Set[str]]:
    """Fields written by each branch: the output field of each of its steps, read from the sample."""
    section = _routing_section(pipeline)
    fields: Dict[str, Set[str]] = {}
    for step_id in section["members"]:
        output_field = section["steps"][step_id]["settings"]["output_field"]
        fields.setdefault(section["branch_of"][step_id], set()).add(output_field)
    return fields


async def _run_items(pipeline: Dict[str, Any], message):
    """Run the routing section with a message: a list of items, or a single item."""
    reduced = _reduced_pipeline(pipeline)
    async with PipelineExecutor.from_pipeline_definition_dict(reduced, executor_catalog_path=CATALOG_PATH) as executor:
        return await executor.execute(message)


async def _run_routing(pipeline: Dict[str, Any], data: Dict[str, Any]):
    # The input is a list, the way vault runs feed a pipeline.
    return await _run_items(pipeline, [_content(data)])


def _present_branches(pipeline: Dict[str, Any], item: Content) -> Set[str]:
    return {branch for branch, fields in _branch_fields(pipeline).items() if fields & set(item.data)}


def _invocations(result, step_id: str) -> int:
    return sum(1 for event in result.events if event.event_type == "executor_invoked" and event.executor_id == step_id)


def test_routing_section_covers_all_four_branches(pipeline):
    fields = _branch_fields(pipeline)
    assert set(fields) == {"baseline", "identity", "mailbox", "endpoint"}
    assert fields["identity"] == {"identity_filter", "identity_user_result", "identity_signin_result"}
    assert fields["baseline"] == {"baseline_query", "baseline_result"}


@pytest.mark.parametrize("category", sorted(BRANCHES_BY_CATEGORY))
async def test_only_the_matching_branches_run(pipeline, sample_event, category):
    result = await _run_routing(pipeline, {"event": sample_event, "triage": {"category": category}})

    assert result.status == PipelineStatus.COMPLETED, result.error
    # The join fired once and produced one item
    assert _invocations(result, "join") == 1
    assert isinstance(result.content, list) and len(result.content) == 1
    item = result.content[0]
    # Every field of a matching branch is there, and no field of any other branch
    expected = BRANCHES_BY_CATEGORY[category]
    fields = _branch_fields(pipeline)
    for branch, branch_fields in fields.items():
        if branch in expected:
            assert branch_fields <= set(item.data), f"{category}: branch '{branch}' did not run completely"
        else:
            assert not (branch_fields & set(item.data)), f"{category}: branch '{branch}' ran but should have been skipped"
    # The event is untouched by the routing
    assert item.data["event"] == sample_event


async def test_a_batch_is_routed_item_by_item(pipeline, sample_event):
    categories = {"evt-identity": "identity", "evt-mailbox": "mailbox", "evt-endpoint": "endpoint", "evt-other": "other"}
    items = [_content({"event": sample_event, "triage": {"category": category}}, canonical_id=cid) for cid, category in categories.items()]

    result = await _run_items(pipeline, items)

    assert result.status == PipelineStatus.COMPLETED, result.error
    assert _invocations(result, "join") == 1
    # Every item comes out of the join once, with the fields of its own branches only
    assert sorted(item.id.canonical_id for item in result.content) == sorted(categories)
    for item in result.content:
        assert _present_branches(pipeline, item) == BRANCHES_BY_CATEGORY[categories[item.id.canonical_id]], item.id.canonical_id


async def test_a_single_item_is_routed_like_a_one_item_batch(pipeline, sample_event):
    result = await _run_items(pipeline, _content({"event": sample_event, "triage": {"category": "endpoint"}}))

    assert result.status == PipelineStatus.COMPLETED, result.error
    assert len(result.content) == 1
    assert _present_branches(pipeline, result.content[0]) == BRANCHES_BY_CATEGORY["endpoint"]


async def test_the_run_follows_the_conditions_written_on_the_connection(pipeline, sample_event):
    """The routing comes from the edge: change a condition there and the branches that run change with it."""
    changed = copy.deepcopy(pipeline)
    for target in _edge_targets(_routing_edge(changed)):
        if target["target"] == "endpoint_build_query":
            target["condition"] = "data.triage.category == 'other'"  # the endpoint branch now serves 'other'
        if target["target"] == "identity_build_filter":
            del target["condition"]  # an unconditional target receives every item

    other = await _run_routing(changed, {"event": sample_event, "triage": {"category": "other"}})
    assert _present_branches(changed, other.content[0]) == {"baseline", "identity", "endpoint"}
    endpoint = await _run_routing(changed, {"event": sample_event, "triage": {"category": "endpoint"}})
    assert _present_branches(changed, endpoint.content[0]) == {"baseline", "identity"}


@pytest.mark.parametrize(
    "preset",
    [
        pytest.param({}, id="classifier-failed-no-triage"),
        pytest.param({"triage": {}}, id="triage-without-category"),
        pytest.param({"triage": {"category": "something-new"}}, id="unlisted-category"),
        pytest.param({"triage": {"category": None}}, id="null-category"),
    ],
)
async def test_unknown_or_missing_category_runs_only_the_baseline(pipeline, sample_event, preset):
    result = await _run_routing(pipeline, {"event": sample_event, **preset})

    assert result.status == PipelineStatus.COMPLETED, result.error
    assert len(result.content) == 1
    assert _present_branches(pipeline, result.content[0]) == {"baseline"}


@pytest.mark.parametrize(
    "category, removed_field, expected",
    [
        ("identity", "user", {"baseline"}),
        ("mailbox", "user", {"baseline"}),
        ("endpoint", "hostname", {"baseline"}),
        ("endpoint", "user", {"baseline", "endpoint"}),
    ],
)
async def test_a_branch_needs_the_entity_it_looks_up(pipeline, sample_event, category, removed_field, expected):
    event = {key: value for key, value in sample_event.items() if key != removed_field}
    result = await _run_routing(pipeline, {"event": event, "triage": {"category": category}})

    assert result.status == PipelineStatus.COMPLETED, result.error
    assert len(result.content) == 1
    assert _present_branches(pipeline, result.content[0]) == expected


async def test_the_stand_ins_write_the_same_fields_the_http_steps_write(pipeline, sample_event):
    result = await _run_routing(pipeline, {"event": sample_event, "triage": {"category": "mailbox"}})
    item = result.content[0]
    http_fields = {step["settings"]["output_field"] for step in pipeline["executors"] if step["type"] == "http_request"}
    assert http_fields == {"baseline_result", "identity_user_result", "identity_signin_result", "mailbox_result", "endpoint_result"}
    # The mailbox category ran every http stand-in except the endpoint one
    assert (http_fields - {"endpoint_result"}) <= set(item.data)
    assert "endpoint_result" not in item.data
