"""Unit tests for infra/scripts/publish_foundry_agents.py.

The script is loaded from its file (it is not part of the library package). The
Azure AI Projects client and the credential are patched on the loaded module, so
no test calls a real Azure or Foundry endpoint.
"""

import codecs
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

SCRIPT_PATH = Path(__file__).resolve().parents[2] / "infra" / "scripts" / "publish_foundry_agents.py"
ENDPOINT = "https://example-account.services.ai.azure.com/api/projects/example-project"

TRIAGE_YAML = """\
name: content-triage
description: Classifies incident reports
model: gpt-4.1-mini
instructions: |
  Classify the incident described in the data block.
output_schema:
  name: triage_result
  description: Triage result
  strict: true
  schema:
    type: object
    properties:
      severity:
        type: string
        enum: [low, medium, high]
    required: [severity]
    additionalProperties: false
tools:
  - type: web_search
"""

SUMMARY_JSON = {
    "name": "summary-agent",
    "model": "example-connection/gpt-4.1",
    "instructions": "Summarize the data block in two sentences.",
}


@pytest.fixture
def script():
    spec = importlib.util.spec_from_file_location("publish_foundry_agents", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def sdk(script, monkeypatch):
    """Patch the project client class and the credential class on the loaded script."""
    client = MagicMock(name="project_client")
    versions = iter(["1", "2", "3", "4"])

    def create_version(agent_name, **kwargs):
        return SimpleNamespace(name=agent_name, version=next(versions), id=f"{agent_name}:1")

    client.agents.create_version.side_effect = create_version
    credential = MagicMock(name="credential")
    client_class = MagicMock(name="AIProjectClient", return_value=client)
    credential_class = MagicMock(name="DefaultAzureCredential", return_value=credential)
    monkeypatch.setattr(script, "AIProjectClient", client_class)
    monkeypatch.setattr(script, "DefaultAzureCredential", credential_class)
    return SimpleNamespace(
        client=client, credential=credential, client_class=client_class, credential_class=credential_class
    )


def _definitions_dir(tmp_path: Path, files: dict) -> Path:
    folder = tmp_path / "agents"
    folder.mkdir()
    for file_name, content in files.items():
        (folder / file_name).write_text(content if isinstance(content, str) else json.dumps(content), encoding="utf-8")
    return folder


# ---------------------------------------------------------------------------
# Dry run
# ---------------------------------------------------------------------------

def test_dry_run_validates_without_service_calls(script, sdk, tmp_path, capsys):
    folder = _definitions_dir(
        tmp_path,
        {"b-summary.json": SUMMARY_JSON, "a-triage.yaml": TRIAGE_YAML, "c-notes.txt": "not a definition: {{"},
    )

    exit_code = script.main(["--definitions", str(folder), "--dry-run"])

    captured = capsys.readouterr()
    assert exit_code == 0
    lines = captured.out.strip().splitlines()
    # Name order of the files; the .txt file is not read
    assert len(lines) == 2
    assert lines[0].startswith("valid content-triage") and "a-triage.yaml" in lines[0]
    assert lines[1].startswith("valid summary-agent") and "b-summary.json" in lines[1]
    assert captured.err == ""
    # No service client and no credential are created
    sdk.client_class.assert_not_called()
    sdk.credential_class.assert_not_called()


def test_dry_run_accepts_a_single_file_and_yml_extension(script, sdk, tmp_path, capsys):
    path = tmp_path / "triage.yml"
    path.write_text(TRIAGE_YAML, encoding="utf-8")
    assert script.main(["--definitions", str(path), "--dry-run"]) == 0
    assert "valid content-triage" in capsys.readouterr().out
    sdk.client_class.assert_not_called()


# ---------------------------------------------------------------------------
# Invalid definitions
# ---------------------------------------------------------------------------

def _without(definition: dict, key: str) -> dict:
    return {k: v for k, v in definition.items() if k != key}


_INVALID_DEFINITIONS = [
    pytest.param(_without(SUMMARY_JSON, "name"), "name", id="missing-name"),
    pytest.param(_without(SUMMARY_JSON, "model"), "model", id="missing-model"),
    pytest.param(_without(SUMMARY_JSON, "instructions"), "instructions", id="missing-instructions"),
    pytest.param({**SUMMARY_JSON, "instructions": "   "}, "instructions", id="blank-instructions"),
    pytest.param({**SUMMARY_JSON, "name": "bad name!"}, "name", id="invalid-agent-name"),
    pytest.param({**SUMMARY_JSON, "name": "a" * 64}, "name", id="agent-name-too-long"),
    pytest.param({**SUMMARY_JSON, "name": "-leading-hyphen"}, "name", id="agent-name-starts-with-hyphen"),
    pytest.param({**SUMMARY_JSON, "temperature": 0.2}, "unknown key 'temperature'", id="unknown-key"),
    pytest.param(
        {**SUMMARY_JSON, "output_schema": {"name": "result", "schema": {"type": "not-a-type"}}},
        "output_schema",
        id="invalid-output-schema",
    ),
    pytest.param(
        {**SUMMARY_JSON, "output_schema": {"name": "result", "schema": {"$schema": ["not", "a", "uri"], "type": "object"}}},
        "output_schema.schema",
        id="output-schema-unhashable-dialect",
    ),
    pytest.param(
        {**SUMMARY_JSON, "output_schema": {"name": "result", "schema": {"$schema": 5, "type": "object"}}},
        "output_schema.schema",
        id="output-schema-non-string-dialect",
    ),
    pytest.param(
        {**SUMMARY_JSON, "output_schema": {"name": "r" * 65, "schema": {"type": "object"}}},
        "output_schema.name",
        id="output-schema-name-too-long",
    ),
    pytest.param(
        {**SUMMARY_JSON, "output_schema": {"schema": {"type": "object"}}},
        "output_schema",
        id="output-schema-without-name",
    ),
    pytest.param(
        {**SUMMARY_JSON, "output_schema": {"name": "result", "schema": {"type": "object"}, "extra": 1}},
        "output_schema",
        id="output-schema-unknown-key",
    ),
    pytest.param({**SUMMARY_JSON, "tools": "web_search"}, "tools", id="tools-not-a-list"),
    pytest.param({**SUMMARY_JSON, "tools": ["web_search"]}, "tools", id="tool-not-a-mapping"),
    pytest.param(["not", "a", "mapping"], "mapping", id="not-a-mapping"),
]


@pytest.mark.parametrize("dry_run", [True, False], ids=["dry-run", "real-run"])
@pytest.mark.parametrize("definition, reason", _INVALID_DEFINITIONS)
def test_invalid_definitions_rejected(script, sdk, tmp_path, capsys, definition, reason, dry_run):
    folder = _definitions_dir(tmp_path, {"a-valid.yaml": TRIAGE_YAML, "b-invalid.json": definition})
    argv = ["--definitions", str(folder)] + (["--dry-run"] if dry_run else ["--project-endpoint", ENDPOINT])

    exit_code = script.main(argv)

    captured = capsys.readouterr()
    assert exit_code != 0
    assert "invalid" in captured.err and "b-invalid.json" in captured.err
    assert reason in captured.err
    # Nothing is published, not even the valid file, and no client or credential is created
    sdk.client_class.assert_not_called()
    sdk.credential_class.assert_not_called()
    sdk.client.agents.create_version.assert_not_called()
    assert "published" not in captured.out


def test_unparseable_and_missing_files_are_reported(script, sdk, tmp_path, capsys):
    folder = _definitions_dir(tmp_path, {"a-broken.yaml": "name: [unclosed", "b-broken.json": "{not json"})
    exit_code = script.main(["--definitions", str(folder), str(tmp_path / "missing.yaml"), "--dry-run"])

    err = capsys.readouterr().err
    assert exit_code == 1
    assert "a-broken.yaml" in err and "b-broken.json" in err and "missing.yaml" in err
    sdk.client_class.assert_not_called()


def test_every_invalid_file_is_reported_with_its_reason(script, sdk, tmp_path, capsys):
    folder = _definitions_dir(
        tmp_path,
        {"a.json": _without(SUMMARY_JSON, "model"), "b.json": {**SUMMARY_JSON, "unexpected": True}},
    )
    assert script.main(["--definitions", str(folder), "--dry-run"]) == 1
    err = capsys.readouterr().err
    assert "a.json" in err and "model" in err
    assert "b.json" in err and "unknown key 'unexpected'" in err


def test_empty_folder_is_an_error(script, sdk, tmp_path, capsys):
    folder = _definitions_dir(tmp_path, {"notes.txt": "nothing to publish"})
    assert script.main(["--definitions", str(folder), "--dry-run"]) == 1
    assert "no definition files" in capsys.readouterr().err


@pytest.mark.parametrize("bad_schema", [{"$schema": ["not", "a", "uri"]}, {"$schema": 5}, {"$schema": {}}], ids=["list", "int", "dict"])
def test_malformed_schema_dialect_is_reported_and_other_files_are_still_checked(script, sdk, tmp_path, capsys, bad_schema):
    """A non-string '$schema' fails inside the JSON schema library; it must be one invalid file, not a crash."""
    folder = _definitions_dir(
        tmp_path,
        {
            "a-bad-dialect.json": {
                **SUMMARY_JSON,
                "output_schema": {"name": "result", "schema": {**bad_schema, "type": "object"}},
            },
            "b-no-model.json": _without(SUMMARY_JSON, "model"),
            "c-valid.yaml": TRIAGE_YAML,
        },
    )

    exit_code = script.main(["--definitions", str(folder), "--dry-run"])

    captured = capsys.readouterr()
    assert exit_code == 1
    assert "invalid" in captured.err and "a-bad-dialect.json" in captured.err
    assert "not a valid JSON schema" in captured.err
    # The remaining files were still checked
    assert "b-no-model.json" in captured.err and "model" in captured.err
    assert "c-valid.yaml" not in captured.err
    assert "2 of 3 definition file(s) invalid" in captured.err
    sdk.client_class.assert_not_called()


def test_unexpected_validation_failure_is_reported_for_that_file_only(script, sdk, tmp_path, capsys, monkeypatch):
    folder = _definitions_dir(tmp_path, {"a.json": SUMMARY_JSON, "b.json": {**SUMMARY_JSON, "name": "other-agent"}})
    original = script.validate_definition

    def flaky(definition):
        if definition.get("name") == "summary-agent":
            raise RuntimeError("boom with details that must not be printed")
        return original(definition)

    monkeypatch.setattr(script, "validate_definition", flaky)

    assert script.main(["--definitions", str(folder), "--dry-run"]) == 1
    err = capsys.readouterr().err
    assert "a.json" in err and "RuntimeError" in err and "boom with details" not in err
    assert "b.json" not in err  # the other file was validated and is fine
    sdk.client_class.assert_not_called()


@pytest.mark.parametrize("length, valid", [(1, True), (63, True), (64, False)])
def test_agent_name_length_limit(script, sdk, tmp_path, capsys, length, valid):
    folder = _definitions_dir(tmp_path, {"a.json": {**SUMMARY_JSON, "name": "a" * length}})
    exit_code = script.main(["--definitions", str(folder), "--dry-run"])
    captured = capsys.readouterr()
    assert (exit_code == 0) is valid
    assert ("valid " + "a" * length in captured.out) if valid else ("'name' must be 1-63" in captured.err)


@pytest.mark.parametrize("length, valid", [(1, True), (64, True), (65, False)])
def test_output_schema_name_length_limit(script, sdk, tmp_path, capsys, length, valid):
    definition = {**SUMMARY_JSON, "output_schema": {"name": "s" * length, "schema": {"type": "object"}}}
    folder = _definitions_dir(tmp_path, {"a.json": definition})
    exit_code = script.main(["--definitions", str(folder), "--dry-run"])
    captured = capsys.readouterr()
    assert (exit_code == 0) is valid
    assert valid or "'output_schema.name' must be 1-64" in captured.err


def test_definition_files_with_a_byte_order_mark_are_read(script, sdk, tmp_path, capsys):
    folder = tmp_path / "agents"
    folder.mkdir()
    (folder / "a-bom.json").write_bytes(codecs.BOM_UTF8 + json.dumps(SUMMARY_JSON).encode("utf-8"))
    (folder / "b-bom.yaml").write_bytes(codecs.BOM_UTF8 + TRIAGE_YAML.encode("utf-8"))

    exit_code = script.main(["--definitions", str(folder), "--dry-run"])

    captured = capsys.readouterr()
    assert exit_code == 0, captured.err
    assert "valid summary-agent" in captured.out and "valid content-triage" in captured.out
    assert captured.err == ""
    sdk.client_class.assert_not_called()


# ---------------------------------------------------------------------------
# Real run
# ---------------------------------------------------------------------------

def test_publish_creates_one_version_per_file(script, sdk, tmp_path, capsys):
    folder = _definitions_dir(tmp_path, {"a-triage.yaml": TRIAGE_YAML, "b-summary.json": SUMMARY_JSON})

    exit_code = script.main(["--definitions", str(folder), "--project-endpoint", ENDPOINT])

    captured = capsys.readouterr()
    assert exit_code == 0
    # Default Azure credential, project endpoint
    sdk.credential_class.assert_called_once_with()
    sdk.client_class.assert_called_once_with(endpoint=ENDPOINT, credential=sdk.credential)

    # One new version per file
    assert sdk.client.agents.create_version.call_count == 2
    first, second = sdk.client.agents.create_version.call_args_list

    assert first.kwargs["agent_name"] == "content-triage" or first.args == ("content-triage",)
    triage = first.kwargs["definition"]
    assert first.kwargs["description"] == "Classifies incident reports"
    assert triage.as_dict() == {
        "kind": "prompt",
        "model": "gpt-4.1-mini",
        "instructions": "Classify the incident described in the data block.\n",
        "text": {
            "format": {
                "type": "json_schema",
                "name": "triage_result",
                "description": "Triage result",
                "strict": True,
                "schema": {
                    "type": "object",
                    "properties": {"severity": {"type": "string", "enum": ["low", "medium", "high"]}},
                    "required": ["severity"],
                    "additionalProperties": False,
                },
            }
        },
        "tools": [{"type": "web_search"}],
    }

    # A connected model reference is passed unchanged; no schema, tools, or description are invented
    summary = second.kwargs["definition"]
    assert summary.as_dict() == {
        "kind": "prompt",
        "model": "example-connection/gpt-4.1",
        "instructions": "Summarize the data block in two sentences.",
    }
    assert "description" not in second.kwargs

    # The script prints each agent name and new version
    assert captured.out.strip().splitlines() == [
        "published content-triage version 1",
        "published summary-agent version 2",
    ]
    # Clients are released
    sdk.client.close.assert_called_once()
    sdk.credential.close.assert_called_once()


def test_service_error_stops_at_that_file(script, sdk, tmp_path, capsys):
    folder = _definitions_dir(
        tmp_path,
        {
            "a.json": {**SUMMARY_JSON, "name": "agent-a"},
            "b.json": {**SUMMARY_JSON, "name": "agent-b"},
            "c.json": {**SUMMARY_JSON, "name": "agent-c"},
        },
    )
    original = sdk.client.agents.create_version.side_effect
    calls = {"n": 0}

    def flaky(agent_name, **kwargs):
        calls["n"] += 1
        if agent_name == "agent-b":
            raise RuntimeError("service unavailable")
        return original(agent_name, **kwargs)

    sdk.client.agents.create_version.side_effect = flaky

    exit_code = script.main(["--definitions", str(folder), "--project-endpoint", ENDPOINT])

    captured = capsys.readouterr()
    assert exit_code == 1
    assert calls["n"] == 2  # stopped at the failing file; agent-c is not attempted
    assert "published agent-a version 1" in captured.out
    assert "agent-c" not in captured.out
    assert "b.json" in captured.err and "agent-b" in captured.err and "service unavailable" in captured.err
    sdk.client.close.assert_called_once()
    sdk.credential.close.assert_called_once()


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------

def test_project_endpoint_required_unless_dry_run(script, sdk, tmp_path, capsys):
    folder = _definitions_dir(tmp_path, {"a.yaml": TRIAGE_YAML})
    with pytest.raises(SystemExit) as excinfo:
        script.main(["--definitions", str(folder)])
    assert excinfo.value.code == 2
    assert "--project-endpoint" in capsys.readouterr().err
    sdk.client_class.assert_not_called()


def test_project_endpoint_must_be_https(script, sdk, tmp_path, capsys):
    folder = _definitions_dir(tmp_path, {"a.yaml": TRIAGE_YAML})
    with pytest.raises(SystemExit) as excinfo:
        script.main(["--definitions", str(folder), "--project-endpoint", "http://example.invalid"])
    assert excinfo.value.code == 2
    sdk.client_class.assert_not_called()


def test_help_exits_zero(script, capsys):
    with pytest.raises(SystemExit) as excinfo:
        script.main(["--help"])
    assert excinfo.value.code == 0
    out = capsys.readouterr().out
    assert "--definitions" in out and "--project-endpoint" in out and "--dry-run" in out
