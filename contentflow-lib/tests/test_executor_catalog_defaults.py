"""Regression tests for the defaults declared in executor_catalog.yaml.

The API validates every catalog entry with its own catalog model, whose setting
``default`` accepts a scalar (str, int, float, bool), a list, or None, but not an
object. An entry that declares an object default is skipped as an invalid executor
definition, so the executor disappears from the designer (its steps show as unknown).
The executors themselves treat a null default the same as an empty list or object.
"""

from pathlib import Path

import pytest
import yaml

from contentflow.executors.http_request_executor import HttpRequestExecutor

CATALOG_PATH = Path(__file__).resolve().parents[1] / "executor_catalog.yaml"

# Settings whose catalog default is null: the executor must treat them as empty.
EMPTY_BY_DEFAULT = ("headers", "body_mapping", "body_static", "query_mapping", "allowed_hosts")


def _load_executors() -> list:
    with open(CATALOG_PATH, encoding="utf-8") as catalog_file:
        return yaml.safe_load(catalog_file)["executor_catalog"]


def test_catalog_setting_defaults_are_accepted_by_the_api_catalog_model():
    """Every setting default is None, a str/int/float/bool, or a list, never an object."""
    offenders = []
    for executor in _load_executors():
        for name, schema in (executor.get("settings_schema") or {}).items():
            if "default" not in schema:
                continue
            default = schema["default"]
            if default is not None and not isinstance(default, (str, int, float, bool, list)):
                offenders.append(f"{executor.get('id')}.{name}: {type(default).__name__} default {default!r}")
    assert not offenders, (
        "Catalog defaults must be scalar, list or null (the API skips the whole executor "
        "entry otherwise): " + "; ".join(offenders)
    )


def test_http_request_catalog_entry_is_present():
    """The entry the API must be able to list exists in the catalog."""
    assert "http_request" in {executor.get("id") for executor in _load_executors()}


def test_http_output_entry_is_http_request_as_an_output_step():
    """`http_output` is the same executor and settings as `http_request`, listed as an output that fails the pipeline on error."""
    by_id = {executor["id"]: executor for executor in _load_executors()}
    request, output = by_id["http_request"], by_id["http_output"]

    assert output["category"] == "output"
    assert (output["module_path"], output["class_name"]) == (request["module_path"], request["class_name"])
    assert output["settings_schema"]["fail_pipeline_on_error"]["default"] is True
    assert output["settings_schema"]["continue_on_error"]["default"] is False

    # Only the two error defaults differ, so the entries cannot drift apart.
    def without_error_defaults(schema):
        trimmed = {name: dict(setting) for name, setting in schema.items()}
        for name in ("fail_pipeline_on_error", "continue_on_error"):
            trimmed[name].pop("default", None)
            trimmed[name].pop("description", None)
        return trimmed

    assert without_error_defaults(output["settings_schema"]) == without_error_defaults(request["settings_schema"])


@pytest.mark.parametrize("applied_default", [False, True], ids=["settings_absent", "catalog_null_default_applied"])
def test_http_request_executor_builds_with_empty_optional_settings(applied_default):
    """Without the object/list settings, or with the null catalog default applied, the executor builds with empty values."""
    settings = {"url": "https://example.test/api/run", "token_scope": "api://example-service/.default"}
    if applied_default:
        settings.update({name: None for name in EMPTY_BY_DEFAULT})

    executor = HttpRequestExecutor(id="http_test", settings=settings)

    assert executor._static_headers == {}
    assert executor._body_mapping == {}
    assert executor._body_static == {}
    assert executor._query_mapping == {}
    # Only the host of the URL is allowed when no extra hosts are configured.
    assert executor._allowed_hosts == {"example.test"}
