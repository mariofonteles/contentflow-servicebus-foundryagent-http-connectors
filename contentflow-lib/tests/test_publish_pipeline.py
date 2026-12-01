"""Unit tests for infra/scripts/publish_pipeline.py.

The script is loaded from its file (it is not part of the library package). The HTTP opener is
replaced by an in-memory fake of the ContentFlow API, so no test makes a network call.
"""

import importlib.util
import io
import json
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

SCRIPT_PATH = Path(__file__).resolve().parents[2] / "infra" / "scripts" / "publish_pipeline.py"
API_URL = "https://api.example.test"
TOKEN = "tok-9f8e7d6c5b4a"  # synthetic; must never appear in any output

PIPELINE_YAML = """\
# A demo pipeline
pipeline:
  name: demo_pipeline
  description: Demo pipeline
  executors:
    - id: first
      type: pass_through
    - id: second
      type: template_renderer
      settings:
        template: |-
          line one
          line two
  edges:
    - {from: first, to: second}
"""


@pytest.fixture
def script():
    spec = importlib.util.spec_from_file_location("publish_pipeline", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch):
    monkeypatch.delenv("CONTENTFLOW_API_URL", raising=False)
    monkeypatch.delenv("CONTENTFLOW_API_TOKEN", raising=False)


class FakeResponse:
    def __init__(self, payload, status=200):
        self._raw = json.dumps(payload).encode("utf-8")
        self.status = status

    def read(self):
        return self._raw

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False


class FakeApi:
    """An in-memory ContentFlow API behind the opener interface (`open(request, timeout=...)`)."""

    def __init__(self, pipelines=None, vaults=None, fail=None):
        self.pipelines = list(pipelines or [])
        self.vaults = list(vaults or [])
        self.fail = fail or {}  # (method, path) -> HTTP status, or an exception instance
        self.requests = []  # SimpleNamespace(method, path, headers, body)

    def open(self, request, timeout=None):
        method = request.get_method()
        path = urllib.parse.urlsplit(request.full_url).path
        body = json.loads(request.data) if request.data else None
        self.requests.append(SimpleNamespace(method=method, path=path, headers=dict(request.header_items()), body=body, timeout=timeout))

        failure = self.fail.get((method, path))
        if isinstance(failure, BaseException):
            raise failure
        if failure:
            raise urllib.error.HTTPError(
                request.full_url, failure, "error", {}, io.BytesIO(b'{"detail": "SECRET-RESPONSE-BODY"}')
            )

        if (method, path) == ("GET", "/api/pipelines/"):
            return FakeResponse(self.pipelines)
        if (method, path) == ("POST", "/api/pipelines/"):
            record = dict(body)
            record.setdefault("id", "demo_pipeline_ab12cd34")
            self.pipelines = [p for p in self.pipelines if p["id"] != record["id"]] + [record]
            return FakeResponse(record)
        if (method, path) == ("GET", "/api/vaults/"):
            return FakeResponse(self.vaults)
        if (method, path) == ("POST", "/api/vaults/"):
            record = dict(body, id="vault-0001")
            self.vaults.append(record)
            return FakeResponse(record, status=201)
        raise AssertionError(f"unexpected request {method} {path}")

    def calls(self, method=None):
        return [r for r in self.requests if method is None or r.method == method]


def _write(tmp_path: Path, text: str, name: str = "pipeline.yaml") -> Path:
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


@pytest.fixture
def pipeline_file(tmp_path):
    return _write(tmp_path, PIPELINE_YAML)


def _run(script, api, *args):
    return script.main(list(args), opener=api)


# ---------------------------------------------------------------------------
# Offline validation
# ---------------------------------------------------------------------------

def _yaml(pipeline: dict) -> str:
    return yaml.safe_dump({"pipeline": pipeline}, sort_keys=False)


GOOD_EXECUTORS = [{"id": "a", "type": "pass_through"}, {"id": "b", "type": "pass_through"}]

INVALID_FILES = [
    pytest.param("{}", "'pipeline'", id="no-pipeline-key"),
    pytest.param("pipeline: just text", "mapping", id="pipeline-not-a-mapping"),
    pytest.param("pipelines:\n  - name: x\n    executors: []\n", "pipelines", id="pipelines-list-not-supported"),
    pytest.param("- a\n- b\n", "mapping", id="top-level-list"),
    pytest.param("name: [unclosed", "YAML", id="unparseable"),
    pytest.param(_yaml({"executors": GOOD_EXECUTORS}), "name", id="no-name"),
    pytest.param(_yaml({"name": "  ", "executors": GOOD_EXECUTORS}), "name", id="blank-name"),
    pytest.param(_yaml({"name": "x"}), "executors", id="no-executors"),
    pytest.param(_yaml({"name": "x", "executors": []}), "executors", id="empty-executors"),
    pytest.param(_yaml({"name": "x", "executors": "a"}), "executors", id="executors-not-a-list"),
    pytest.param(_yaml({"name": "x", "executors": ["a"]}), "executors[0]", id="executor-not-a-mapping"),
    pytest.param(_yaml({"name": "x", "executors": [{"type": "pass_through"}]}), "'id'", id="executor-without-id"),
    pytest.param(_yaml({"name": "x", "executors": [{"id": "a"}]}), "'type'", id="executor-without-type"),
    pytest.param(
        _yaml({"name": "x", "executors": [{"id": "a", "type": "t"}, {"id": "a", "type": "t"}]}),
        "duplicate executor id 'a'",
        id="duplicate-ids",
    ),
    pytest.param(
        _yaml({"name": "x", "executors": GOOD_EXECUTORS, "edges": [{"from": "a", "to": "missing"}]}),
        "'missing'",
        id="edge-target-missing",
    ),
    pytest.param(
        _yaml({"name": "x", "executors": GOOD_EXECUTORS, "edges": [{"from": "missing", "to": "b"}]}),
        "'missing'",
        id="edge-source-missing",
    ),
    pytest.param(
        _yaml({"name": "x", "executors": GOOD_EXECUTORS, "edges": [{"from": "a", "to": ["b", "gone"], "type": "parallel"}]}),
        "'gone'",
        id="parallel-target-missing",
    ),
    pytest.param(
        _yaml({"name": "x", "executors": GOOD_EXECUTORS, "edges": [{"from": ["a", "gone"], "to": "b", "type": "join"}]}),
        "'gone'",
        id="join-source-missing",
    ),
    pytest.param(
        _yaml({"name": "x", "executors": GOOD_EXECUTORS, "edges": [{"from": "a", "to": [{"target": "gone", "condition": "x"}]}]}),
        "'gone'",
        id="conditional-target-missing",
    ),
    pytest.param(
        _yaml({"name": "x", "executors": GOOD_EXECUTORS, "edges": [{"from": "a"}]}),
        "'to'",
        id="edge-without-target",
    ),
    pytest.param(
        _yaml({"name": "x", "executors": GOOD_EXECUTORS, "edges": "a-b"}),
        "edges",
        id="edges-not-a-list",
    ),
    pytest.param(
        _yaml({"name": "x", "executors": GOOD_EXECUTORS, "execution_sequence": ["a", "gone"]}),
        "'gone'",
        id="sequence-unknown-step",
    ),
]


@pytest.mark.parametrize("dry_run", [True, False], ids=["dry-run", "real-run"])
@pytest.mark.parametrize("content, reason", INVALID_FILES)
def test_invalid_yaml_is_rejected_before_any_call(script, tmp_path, capsys, content, reason, dry_run):
    path = _write(tmp_path, content)
    api = FakeApi()
    args = ["--file", str(path)] + (["--dry-run"] if dry_run else ["--api-url", API_URL])

    exit_code = _run(script, api, *args)

    captured = capsys.readouterr()
    assert exit_code == 1
    assert "invalid" in captured.err and reason in captured.err
    assert api.requests == []


def test_missing_file_is_reported_without_a_call(script, tmp_path, capsys):
    api = FakeApi()
    assert _run(script, api, "--file", str(tmp_path / "absent.yaml"), "--dry-run") == 1
    assert "absent.yaml" in capsys.readouterr().err
    assert api.requests == []


def test_every_problem_is_listed(script, tmp_path, capsys):
    path = _write(
        tmp_path,
        _yaml({"executors": [{"id": "a", "type": "t"}, {"id": "a", "type": "t"}], "edges": [{"from": "a", "to": "gone"}]}),
    )
    assert _run(script, FakeApi(), "--file", str(path), "--dry-run") == 1
    err = capsys.readouterr().err
    assert "name" in err and "duplicate executor id 'a'" in err and "'gone'" in err


def test_a_valid_file_with_edge_variants_passes(script, tmp_path):
    path = _write(
        tmp_path,
        _yaml(
            {
                "name": "x",
                "executors": [{"id": n, "type": "t"} for n in "abcde"],
                "execution_sequence": ["a", "b"],
                "edges": [
                    {"from": "a", "to": ["b", "c"], "type": "parallel"},
                    {"from": ["b", "c"], "to": "d", "type": "join", "wait_strategy": "all"},
                    {"from": "d", "to": [{"target": "e", "condition": "data.x == 1"}]},
                ],
            }
        ),
    )
    assert _run(script, FakeApi(), "--file", str(path), "--dry-run") == 0


def test_the_sample_pipeline_is_valid(script):
    sample = Path(__file__).resolve().parents[1] / "samples" / "47-event-triage" / "pipeline.yaml"
    assert _run(script, FakeApi(), "--file", str(sample), "--dry-run") == 0


# ---------------------------------------------------------------------------
# Dry run
# ---------------------------------------------------------------------------

def test_dry_run_validates_and_contacts_nothing(script, pipeline_file, capsys):
    api = FakeApi()

    exit_code = _run(script, api, "--file", str(pipeline_file), "--dry-run", "--vault", "demo-vault")

    out = capsys.readouterr().out
    assert exit_code == 0
    assert api.requests == []  # no API address is even needed
    assert "demo_pipeline" in out and "2 executors" in out and "1 edge" in out
    assert "demo-vault" in out and "dry run" in out.lower()


def test_dry_run_shows_the_name_override(script, pipeline_file, capsys):
    assert _run(script, FakeApi(), "--file", str(pipeline_file), "--dry-run", "--name", "renamed") == 0
    out = capsys.readouterr().out
    assert "renamed" in out


# ---------------------------------------------------------------------------
# Create and update
# ---------------------------------------------------------------------------

def test_real_run_needs_an_api_address(script, pipeline_file, capsys):
    api = FakeApi()
    with pytest.raises(SystemExit) as excinfo:
        _run(script, api, "--file", str(pipeline_file))
    assert excinfo.value.code == 2
    assert "--api-url" in capsys.readouterr().err
    assert api.requests == []


def test_creates_a_new_pipeline(script, pipeline_file, capsys):
    api = FakeApi()

    exit_code = _run(script, api, "--file", str(pipeline_file), "--api-url", API_URL)

    out = capsys.readouterr().out
    assert exit_code == 0
    assert [(r.method, r.path) for r in api.requests] == [("GET", "/api/pipelines/"), ("POST", "/api/pipelines/")]
    post = api.calls("POST")[0]
    assert post.headers.get("Content-type") == "application/json"
    assert set(post.body) == {"name", "description", "yaml", "enabled"}  # no id: this is a create
    assert post.body["name"] == "demo_pipeline"
    assert post.body["description"] == "Demo pipeline"
    assert post.body["enabled"] is True
    # The YAML is sent as written (comments and block scalars intact)
    assert post.body["yaml"] == PIPELINE_YAML
    assert "created" in out and "demo_pipeline_ab12cd34" in out


def test_updates_an_existing_pipeline_by_name(script, pipeline_file, capsys):
    existing = [
        {"id": "other_00000001", "name": "other"},
        {"id": "demo_pipeline_11112222", "name": "demo_pipeline", "description": "old"},
    ]
    api = FakeApi(pipelines=existing)

    exit_code = _run(script, api, "--file", str(pipeline_file), "--api-url", API_URL)

    out = capsys.readouterr().out
    assert exit_code == 0
    post = api.calls("POST")[0]
    assert post.body["id"] == "demo_pipeline_11112222"
    assert post.body["name"] == "demo_pipeline" and post.body["yaml"] == PIPELINE_YAML
    assert len(api.pipelines) == 2  # updated in place, not duplicated
    assert "updated" in out and "demo_pipeline_11112222" in out


def test_name_matching_is_exact(script, pipeline_file):
    api = FakeApi(pipelines=[{"id": "x", "name": "Demo_Pipeline"}, {"id": "y", "name": "demo_pipeline_v2"}])
    assert _run(script, api, "--file", str(pipeline_file), "--api-url", API_URL) == 0
    assert "id" not in api.calls("POST")[0].body  # a create


def test_options_set_description_and_enabled(script, pipeline_file):
    api = FakeApi()
    _run(script, api, "--file", str(pipeline_file), "--api-url", API_URL, "--description", "Custom text", "--disabled")
    body = api.calls("POST")[0].body
    assert body["description"] == "Custom text" and body["enabled"] is False


def test_name_override_renames_the_pipeline_and_its_yaml(script, pipeline_file):
    api = FakeApi()

    assert _run(script, api, "--file", str(pipeline_file), "--api-url", API_URL, "--name", "renamed_pipeline") == 0

    body = api.calls("POST")[0].body
    assert body["name"] == "renamed_pipeline"
    sent = yaml.safe_load(body["yaml"])["pipeline"]
    assert sent["name"] == "renamed_pipeline"
    # Everything else is preserved, including the multi-line template
    original = yaml.safe_load(PIPELINE_YAML)["pipeline"]
    assert {k: v for k, v in sent.items() if k != "name"} == {k: v for k, v in original.items() if k != "name"}


def test_api_address_forms_reach_the_same_routes(script, pipeline_file, monkeypatch):
    for address in (API_URL, API_URL + "/", API_URL + "/api", API_URL + "/api/"):
        api = FakeApi()
        assert _run(script, api, "--file", str(pipeline_file), "--api-url", address) == 0
        assert [r.path for r in api.requests] == ["/api/pipelines/", "/api/pipelines/"]
    # The address can come from the environment
    monkeypatch.setenv("CONTENTFLOW_API_URL", API_URL)
    api = FakeApi()
    assert _run(script, api, "--file", str(pipeline_file)) == 0
    assert api.requests


@pytest.mark.parametrize("address", ["http://api.example.test", "ftp://api.example.test", "https://user:pw@api.example.test", "api.example.test"])
def test_unsafe_api_addresses_are_refused(script, pipeline_file, capsys, address):
    api = FakeApi()
    with pytest.raises(SystemExit) as excinfo:
        _run(script, api, "--file", str(pipeline_file), "--api-url", address)
    assert excinfo.value.code == 2
    assert api.requests == []
    assert "pw" not in capsys.readouterr().err  # credentials in an address are never echoed


@pytest.mark.parametrize("address", ["http://localhost:8090", "http://127.0.0.1:8000/api"])
def test_plain_http_is_allowed_for_loopback(script, pipeline_file, address):
    api = FakeApi()
    assert _run(script, api, "--file", str(pipeline_file), "--api-url", address) == 0


# ---------------------------------------------------------------------------
# Vaults
# ---------------------------------------------------------------------------

def test_creates_a_vault_bound_to_the_pipeline(script, pipeline_file, capsys):
    api = FakeApi()

    exit_code = _run(
        script, api, "--file", str(pipeline_file), "--api-url", API_URL, "--vault", "demo-vault", "--vault-description", "Demo vault"
    )

    out = capsys.readouterr().out
    assert exit_code == 0
    assert [(r.method, r.path) for r in api.requests] == [
        ("GET", "/api/pipelines/"),
        ("GET", "/api/vaults/"),
        ("POST", "/api/pipelines/"),
        ("POST", "/api/vaults/"),
    ]
    assert api.calls("POST")[1].body == {
        "name": "demo-vault",
        "description": "Demo vault",
        "pipeline_id": "demo_pipeline_ab12cd34",
        "pipeline_name": "demo_pipeline",
        "tags": [],
        "save_execution_output": True,
        "enabled": True,
    }
    assert "demo_pipeline_ab12cd34" in out and "vault-0001" in out


def test_vault_can_keep_execution_output_off(script, pipeline_file):
    api = FakeApi()
    _run(script, api, "--file", str(pipeline_file), "--api-url", API_URL, "--vault", "v", "--no-save-execution-output")
    assert api.calls("POST")[1].body["save_execution_output"] is False


def test_vault_is_bound_to_the_existing_pipeline_id_on_update(script, pipeline_file):
    api = FakeApi(pipelines=[{"id": "demo_pipeline_11112222", "name": "demo_pipeline"}])
    assert _run(script, api, "--file", str(pipeline_file), "--api-url", API_URL, "--vault", "v") == 0
    assert api.calls("POST")[1].body["pipeline_id"] == "demo_pipeline_11112222"


def test_existing_vault_on_the_same_pipeline_is_left_alone(script, pipeline_file, capsys):
    api = FakeApi(
        pipelines=[{"id": "demo_pipeline_11112222", "name": "demo_pipeline"}],
        vaults=[{"id": "vault-0007", "name": "v", "pipeline_id": "demo_pipeline_11112222", "pipeline_name": "demo_pipeline"}],
    )

    exit_code = _run(script, api, "--file", str(pipeline_file), "--api-url", API_URL, "--vault", "v")

    out = capsys.readouterr().out
    assert exit_code == 0
    assert [r.path for r in api.calls("POST")] == ["/api/pipelines/"]  # the vault is not created again
    assert "vault-0007" in out and "already exists" in out


def test_vault_bound_to_another_pipeline_is_a_conflict_and_nothing_is_changed(script, pipeline_file, capsys):
    api = FakeApi(
        pipelines=[{"id": "demo_pipeline_11112222", "name": "demo_pipeline"}, {"id": "other_00000001", "name": "other"}],
        vaults=[{"id": "vault-0007", "name": "v", "pipeline_id": "other_00000001", "pipeline_name": "other"}],
    )

    exit_code = _run(script, api, "--file", str(pipeline_file), "--api-url", API_URL, "--vault", "v")

    captured = capsys.readouterr()
    assert exit_code == 1
    assert "'v'" in captured.err and "other" in captured.err and "another pipeline" in captured.err
    assert api.calls("POST") == []  # neither the pipeline update nor a vault was written


def test_vault_name_exists_while_the_pipeline_is_new_is_a_conflict(script, pipeline_file, capsys):
    api = FakeApi(vaults=[{"id": "vault-0007", "name": "v", "pipeline_id": "other_00000001", "pipeline_name": "other"}])
    assert _run(script, api, "--file", str(pipeline_file), "--api-url", API_URL, "--vault", "v") == 1
    assert "another pipeline" in capsys.readouterr().err
    assert api.calls("POST") == []


@pytest.mark.parametrize("vault, description", [("v" * 101, ""), ("ok", "d" * 501), ("  ", "")])
def test_vault_limits_are_checked_before_any_call(script, pipeline_file, capsys, vault, description):
    api = FakeApi()
    with pytest.raises(SystemExit) as excinfo:
        _run(script, api, "--file", str(pipeline_file), "--api-url", API_URL, "--vault", vault, "--vault-description", description)
    assert excinfo.value.code == 2
    assert api.requests == []


# ---------------------------------------------------------------------------
# Errors and secrets
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "failing, status",
    [
        (("GET", "/api/pipelines/"), 500),
        (("POST", "/api/pipelines/"), 400),
        (("GET", "/api/vaults/"), 503),
        (("POST", "/api/vaults/"), 404),
    ],
)
def test_http_errors_give_a_short_message_and_a_nonzero_exit(script, pipeline_file, capsys, monkeypatch, failing, status):
    monkeypatch.setenv("CONTENTFLOW_API_TOKEN", TOKEN)
    api = FakeApi(fail={failing: status})

    exit_code = _run(script, api, "--file", str(pipeline_file), "--api-url", API_URL, "--vault", "v")

    captured = capsys.readouterr()
    assert exit_code == 1
    assert f"HTTP {status}" in captured.err and failing[1] in captured.err
    # Neither the response body nor the token is ever printed
    assert "SECRET-RESPONSE-BODY" not in captured.err + captured.out
    assert TOKEN not in captured.err + captured.out


def test_connection_errors_report_the_error_type_only(script, pipeline_file, capsys):
    api = FakeApi(fail={("GET", "/api/pipelines/"): urllib.error.URLError("secret-host-detail refused")})
    assert _run(script, api, "--file", str(pipeline_file), "--api-url", API_URL) == 1
    err = capsys.readouterr().err
    assert "URLError" in err and "secret-host-detail" not in err


def test_bearer_token_is_sent_when_configured_and_never_printed(script, pipeline_file, capsys, monkeypatch):
    monkeypatch.setenv("CONTENTFLOW_API_TOKEN", TOKEN)
    api = FakeApi()

    assert _run(script, api, "--file", str(pipeline_file), "--api-url", API_URL, "--vault", "v") == 0

    assert api.requests and all(r.headers.get("Authorization") == f"Bearer {TOKEN}" for r in api.requests)
    captured = capsys.readouterr()
    assert TOKEN not in captured.out + captured.err


def test_no_authorization_header_without_a_token(script, pipeline_file):
    api = FakeApi()
    _run(script, api, "--file", str(pipeline_file), "--api-url", API_URL)
    assert all("Authorization" not in r.headers for r in api.requests)


def test_requests_have_a_timeout(script, pipeline_file):
    api = FakeApi()
    _run(script, api, "--file", str(pipeline_file), "--api-url", API_URL)
    assert all(r.timeout and r.timeout > 0 for r in api.requests)


def test_redirects_are_never_followed(script):
    """A redirect would forward the bearer token to another host; the default opener refuses to follow it."""
    handler = script._NoRedirect()
    request = urllib.request.Request(API_URL + "/api/pipelines/", headers={"Authorization": "Bearer x"})
    assert handler.redirect_request(request, None, 302, "Found", {}, "https://elsewhere.example.test/") is None
    assert any(isinstance(h, script._NoRedirect) for h in script.build_opener().handlers)


def test_help_exits_zero(script, capsys):
    with pytest.raises(SystemExit) as excinfo:
        script.main(["--help"])
    assert excinfo.value.code == 0
    out = capsys.readouterr().out
    for option in ("--file", "--api-url", "--name", "--vault", "--dry-run", "--save-execution-output", "--disabled"):
        assert option in out
