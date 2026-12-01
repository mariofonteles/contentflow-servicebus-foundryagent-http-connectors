"""Regression tests for the defaults declared in executor_catalog.yaml.

The API validates every catalog entry with its own catalog model, whose setting
``default`` accepts only a scalar (str, int, float, bool) or None. An entry that
declares a list or an object default is skipped as an invalid executor definition,
so the executor disappears from the designer (its steps show as unknown). The
executors themselves treat a null default the same as an empty list or object.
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


def test_catalog_setting_defaults_are_scalar_or_null():
    """Every setting default is None or a str/int/float/bool, never a list or object."""
    offenders = []
    for executor in _load_executors():
        for name, schema in (executor.get("settings_schema") or {}).items():
            if "default" not in schema:
                continue
            default = schema["default"]
            if default is not None and not isinstance(default, (str, int, float, bool)):
                offenders.append(f"{executor.get('id')}.{name}: {type(default).__name__} default {default!r}")
    assert not offenders, (
        "Catalog defaults must be scalar or null (the API skips the whole executor "
        "entry otherwise): " + "; ".join(offenders)
    )


def test_http_request_catalog_entry_is_present():
    """The entry the API must be able to list exists in the catalog."""
    assert "http_request" in {executor.get("id") for executor in _load_executors()}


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
