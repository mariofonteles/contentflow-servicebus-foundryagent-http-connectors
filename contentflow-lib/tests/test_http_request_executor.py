"""Unit tests for HttpRequestExecutor.

The tests use a local aiohttp test server on 127.0.0.1 (no external network), a fake
Azure credential, and a fake clock, so no real endpoint, identity, or wall-clock wait
is involved. All hosts, tokens, and values are synthetic.
"""

import asyncio
import email.utils
import json
import logging
import re
import socket
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import parse_qs

import aiohttp
import pytest
import pytest_asyncio
from aiohttp import web
from aiohttp.test_utils import TestServer
from azure.core.credentials import AccessToken
from yarl import URL as URL_

from contentflow.models import Content, ContentIdentifier
from contentflow.executors import http_request_executor as module
from contentflow.executors.http_request_executor import (
    HttpRequestError,
    HttpRequestExecutor,
)

TOKEN = "test-token-value"
SCOPE = "api://example-service/.default"
RESULT_KEYS = {"status", "http_status", "body", "error", "elapsed_ms"}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_content(data: Optional[dict] = None, canonical_id: str = "test-item") -> Content:
    return Content(
        id=ContentIdentifier(canonical_id=canonical_id, unique_id=canonical_id),
        data=data if data is not None else {},
    )


def _settings(**overrides) -> dict:
    """Minimal valid settings with synthetic values, merged with overrides."""
    settings = {
        "url": "https://example.test/api/run",
        "token_scope": SCOPE,
    }
    settings.update(overrides)
    return settings


@dataclass
class Reply:
    """One scripted answer of the local endpoint."""

    status: int = 200
    json_body: Any = None
    text: Optional[str] = None
    headers: Dict[str, str] = field(default_factory=dict)


@dataclass
class Seen:
    """One request received by the local endpoint."""

    method: str
    path: str
    raw_query: str
    headers: Dict[str, str]  # header names lower-cased
    body: Any  # parsed JSON body, or None
    raw_body: bytes


class LocalEndpoint:
    """Scripted HTTP endpoint with a request log. The last scripted reply repeats."""

    def __init__(self) -> None:
        self.requests: List[Seen] = []
        self.events: List[str] = []
        self.server: Optional[TestServer] = None
        self._scripts: Dict[str, List[Reply]] = {}
        self._positions: Dict[str, int] = {}
        self._dynamic: Dict[str, Callable[[Seen], Any]] = {}

    def script(self, path: str, *replies: Reply) -> None:
        self._scripts[path] = list(replies)
        self._positions[path] = 0

    def on(self, path: str, fn: Callable[[Seen], Any]) -> None:
        """Answer with an async function (Seen) -> Reply."""
        self._dynamic[path] = fn

    def url(self, path: str = "/run") -> str:
        assert self.server is not None
        return f"http://127.0.0.1:{self.server.port}{path}"

    def paths(self) -> List[str]:
        return [r.path for r in self.requests]

    async def _handle(self, request: web.Request) -> web.StreamResponse:
        raw = await request.read()
        body = None
        if raw:
            try:
                body = json.loads(raw)
            except ValueError:
                body = None
        seen = Seen(
            method=request.method,
            path=request.path,
            raw_query=request.rel_url.raw_query_string,
            headers={k.lower(): v for k, v in request.headers.items()},
            body=body,
            raw_body=raw,
        )
        self.requests.append(seen)

        if request.path in self._dynamic:
            reply = await self._dynamic[request.path](seen)
        elif request.path in self._scripts:
            replies = self._scripts[request.path]
            position = self._positions[request.path]
            self._positions[request.path] = position + 1
            reply = replies[min(position, len(replies) - 1)]
        else:
            reply = Reply(200, json_body={"ok": True})

        if reply.json_body is not None:
            return web.json_response(reply.json_body, status=reply.status, headers=reply.headers)
        if reply.text is not None:
            return web.Response(text=reply.text, status=reply.status, headers=reply.headers)
        return web.Response(status=reply.status, headers=reply.headers)


@pytest_asyncio.fixture
async def local_endpoint():
    endpoint = LocalEndpoint()
    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", endpoint._handle)
    server = TestServer(app)
    await server.start_server(access_log=None)
    endpoint.server = server
    try:
        yield endpoint
    finally:
        await server.close()


class FakeTime:
    """Recording replacement for the executor's `_sleep`, `_monotonic`, and `_wall_clock`."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.wall = float(int(time.time()))
        self.sleeps: List[float] = []

    def monotonic(self) -> float:
        return self.now

    def wall_clock(self) -> float:
        return self.wall

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds
        self.wall += seconds
        await asyncio.sleep(0)

    def install(self, executor: HttpRequestExecutor) -> HttpRequestExecutor:
        executor._sleep = self.sleep
        executor._monotonic = self.monotonic
        executor._wall_clock = self.wall_clock
        return executor


@pytest.fixture
def fake_time() -> FakeTime:
    return FakeTime()


class FakeCredential:
    """Stands in for azure.identity.aio.DefaultAzureCredential."""

    def __init__(self, fake_time: FakeTime) -> None:
        self._fake_time = fake_time
        self.scopes: List[tuple] = []
        self.fail_with: Optional[BaseException] = None
        self.delay: float = 0.0  # real seconds `get_token` takes
        self.on_get_token: Optional[Callable[[], None]] = None  # runs inside `get_token`
        self.close = AsyncMock()
        self.factory: Optional[MagicMock] = None

    async def get_token(self, *scopes, **kwargs) -> AccessToken:
        self.scopes.append(scopes)
        if self.on_get_token is not None:
            self.on_get_token()
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.fail_with is not None:
            raise self.fail_with
        return AccessToken(TOKEN, int(self._fake_time.wall + 3600))


@pytest.fixture
def fake_credential(fake_time):
    credential = FakeCredential(fake_time)
    factory = MagicMock(return_value=credential)
    credential.factory = factory
    with patch("contentflow.executors.http_request_executor.DefaultAzureCredential", factory):
        yield credential


def _make_executor(fake_time: FakeTime, **overrides) -> HttpRequestExecutor:
    executor = HttpRequestExecutor(id="http_test", settings=_settings(**overrides))
    return fake_time.install(executor)


async def _run(executor: HttpRequestExecutor, items):
    """Run the batch the way the workflow does (`process_input`)."""
    return await executor.process_input(items, MagicMock())


def _record(content: Content, field_name: str = "http_response") -> dict:
    return content.data[field_name]


def _closed_loopback_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def test_helpers_collect_and_build_executor(fake_time):
    """Smoke check: the helpers build a valid executor."""
    executor = _make_executor(fake_time)
    assert executor.id == "http_test"


# ---------------------------------------------------------------------------
# Invalid configuration rejected
# ---------------------------------------------------------------------------

_SECRET = "SECRETVALUE"

INVALID_CONFIGS = [
    ("missing_url", {"url": ""}, "url", []),
    ("http_non_loopback", {"url": f"http://secret-host.example.test/p?t={_SECRET}"}, "url", [_SECRET, "secret-host"]),
    ("relative_url", {"url": f"/relative/{_SECRET}"}, "url", [_SECRET]),
    ("url_with_credentials", {"url": f"https://user:{_SECRET}@example.test/x"}, "url", [_SECRET]),
    ("unsupported_method", {"method": f"TRACE{_SECRET}"}, "method", [_SECRET]),
    ("unsupported_auth", {"auth_type": f"basic{_SECRET}"}, "auth_type", [_SECRET]),
    ("managed_identity_without_scope", {"token_scope": ""}, "token_scope", []),
    ("scope_without_default_suffix", {"token_scope": f"api://example-service/{_SECRET}"}, "token_scope", [_SECRET]),
    ("embedded_placeholder_in_url", {"url": f"https://example.test/${{{_SECRET}}}/x"}, "url", [_SECRET]),
    ("embedded_placeholder_in_header", {"headers": {"X-Key": f"prefix-${{{_SECRET}}}"}}, "headers", [_SECRET]),
    ("unresolved_whole_header_variable", {"headers": {"X-Key": "${HTTP_TEST_UNSET_VARIABLE_ZZ}"}}, "headers", ["HTTP_TEST_UNSET_VARIABLE_ZZ"]),
    ("embedded_placeholder_in_body_static", {"body_static": {"a": {"b": [f"x-${{{_SECRET}}}"]}}}, "body_static", [_SECRET]),
    ("embedded_placeholder_in_scope", {"token_scope": f"api://${{{_SECRET}}}/.default"}, "token_scope", [_SECRET]),
    ("embedded_placeholder_in_allowed_hosts", {"allowed_hosts": [f"${{{_SECRET}}}.example.test"]}, "allowed_hosts", [_SECRET]),
    ("body_key_in_mapping_and_static", {"body_mapping": {f"k{_SECRET}": "a"}, "body_static": {f"k{_SECRET}": 1}}, "body_mapping", [_SECRET]),
    ("static_authorization_with_managed_identity", {"headers": {"authorization": f"Bearer {_SECRET}"}}, "headers", [_SECRET]),
    ("allowed_host_with_scheme", {"allowed_hosts": [f"https://{_SECRET}.example.test"]}, "allowed_hosts", [_SECRET]),
    ("allowed_host_with_port", {"allowed_hosts": [f"{_SECRET}.example.test:443"]}, "allowed_hosts", [_SECRET]),
    ("allowed_host_with_path", {"allowed_hosts": [f"{_SECRET}.example.test/x"]}, "allowed_hosts", [_SECRET]),
    ("allowed_host_label_too_long", {"allowed_hosts": ["a" * 70 + ".example.test"]}, "allowed_hosts", []),
    ("no_continue_without_fail_pipeline", {"continue_on_error": False, "fail_pipeline_on_error": False}, "continue_on_error", []),
    ("max_retries_too_high", {"max_retries": 11}, "max_retries", []),
    ("timeout_seconds_zero", {"timeout_seconds": 0}, "timeout_seconds", []),
    ("poll_interval_zero", {"poll_interval_seconds": 0}, "poll_interval_seconds", []),
    ("backoff_below_one_second", {"retry_backoff_seconds": 0.5}, "retry_backoff_seconds", []),
    ("max_concurrent_zero", {"max_concurrent": 0}, "max_concurrent", []),
]


@pytest.mark.parametrize(
    "overrides,setting,forbidden",
    [pytest.param(o, s, f, id=i) for i, o, s, f in INVALID_CONFIGS],
)
def test_invalid_configuration_rejected(overrides, setting, forbidden):
    with pytest.raises(ValueError) as excinfo:
        HttpRequestExecutor(id="http_test", settings=_settings(**overrides))
    message = str(excinfo.value)
    assert setting in message
    for fragment in forbidden:
        assert fragment not in message


@pytest.mark.parametrize(
    "overrides",
    [
        {"url": "http://127.0.0.1:8080/hook"},
        {"url": "http://localhost/hook"},
        {"url": "http://[::1]:8080/hook"},
        {"auth_type": "none", "token_scope": ""},
        {"method": "get"},
        {"allowed_hosts": ["status.example.test", "::1"]},
        {"allowed_hosts": "a.example.test, b.example.test"},
        {"allowed_hosts": ["b\u00fccher.example.test"]},
        {"url": "https://b\u00fccher.example.test/run"},
        {"headers": json.dumps({"X-Trace": "abc"})},
        {"continue_on_error": False, "fail_pipeline_on_error": True},
    ],
)
def test_valid_configurations_accepted(overrides):
    HttpRequestExecutor(id="http_test", settings=_settings(**overrides))


# ---------------------------------------------------------------------------
# Resources released
# ---------------------------------------------------------------------------

async def test_resources_released_after_run(local_endpoint, fake_credential, fake_time):
    events = local_endpoint.events
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))
    original_send = executor._send_once

    async def spy_send(*args, **kwargs):
        response = await original_send(*args, **kwargs)
        events.append(f"response_read:{response.status}")
        return response

    executor._send_once = spy_send
    original_close = aiohttp.ClientSession.close

    async def spy_close(session):
        events.append("session_closed")
        await original_close(session)

    fake_credential.close.side_effect = lambda: events.append("credential_closed")

    items = [_make_content({"n": i}, canonical_id=f"item-{i}") for i in range(3)]
    with patch.object(aiohttp.ClientSession, "close", spy_close):
        result = await _run(executor, items)

    assert [_record(c)["status"] for c in result] == ["succeeded"] * 3
    fake_credential.close.assert_awaited_once()
    assert events.count("session_closed") == 1
    last_response = max(i for i, e in enumerate(events) if e.startswith("response_read"))
    assert events.index("session_closed") > last_response
    assert events.index("credential_closed") > last_response
    assert module._RESOURCES.get() is None


async def test_failing_batch_waits_for_in_flight_item_then_raises(local_endpoint, fake_credential, fake_time):
    events = local_endpoint.events

    async def answer(seen: Seen) -> Reply:
        if seen.body and seen.body.get("mode") == "slow":
            await asyncio.sleep(0.3)
            return Reply(200, json_body={"done": "slow"})
        return Reply(400, json_body={"error": "bad request"})

    local_endpoint.on("/run", answer)
    executor = _make_executor(
        fake_time,
        url=local_endpoint.url("/run"),
        body_mapping={"mode": "mode"},
        continue_on_error=False,
        fail_pipeline_on_error=True,
    )
    original_send = executor._send_once

    async def spy_send(*args, **kwargs):
        response = await original_send(*args, **kwargs)
        events.append(f"response_read:{response.status}")
        return response

    executor._send_once = spy_send
    original_close = aiohttp.ClientSession.close

    async def spy_close(session):
        events.append("session_closed")
        await original_close(session)

    fake_credential.close.side_effect = lambda: events.append("credential_closed")

    failing = _make_content({"mode": "fail"}, canonical_id="failing")
    slow = _make_content({"mode": "slow"}, canonical_id="slow")
    with patch.object(aiohttp.ClientSession, "close", spy_close):
        with pytest.raises(HttpRequestError) as excinfo:
            await _run(executor, [failing, slow])

    # The slow item finished (and is recorded) before anything was closed.
    assert _record(slow)["status"] == "succeeded"
    assert _record(failing)["status"] == "failed"
    assert events[:2] == ["response_read:400", "response_read:200"]
    assert events.index("session_closed") > events.index("response_read:200")
    assert events.index("credential_closed") > events.index("response_read:200")
    fake_credential.close.assert_awaited_once()
    assert module._RESOURCES.get() is None
    assert str(excinfo.value) == "HTTP 400"


async def test_resources_closed_when_every_item_fails_fast(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", Reply(500, text="boom"))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), max_retries=0)
    await _run(executor, [_make_content({"a": 1})])
    fake_credential.close.assert_awaited_once()
    assert module._RESOURCES.get() is None


# ---------------------------------------------------------------------------
# Call per item and store the response
# ---------------------------------------------------------------------------

async def test_managed_identity_bearer_token_for_scope(local_endpoint, fake_credential, fake_time):
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))
    content = _make_content({"a": 1})

    await _run(executor, content)

    assert len(local_endpoint.requests) == 1
    assert local_endpoint.requests[0].headers["authorization"] == f"Bearer {TOKEN}"
    assert fake_credential.scopes == [(SCOPE,)]
    fake_credential.close.assert_awaited_once()


async def test_token_cached_per_batch_and_refreshed_near_expiry(local_endpoint, fake_credential, fake_time):
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), max_concurrent=1)

    await _run(executor, [_make_content({"n": 1}, "a"), _make_content({"n": 2}, "b")])
    assert len(fake_credential.scopes) == 1  # cached for the second item

    # Within one batch: expire the cached token between two calls.
    async def advance(seen: Seen) -> Reply:
        fake_time.wall += 3400  # less than 300 s of validity left afterwards
        return Reply(200, json_body={"ok": True})

    local_endpoint.on("/run", advance)
    fake_credential.scopes.clear()
    await _run(executor, [_make_content({"n": 1}, "a"), _make_content({"n": 2}, "b")])
    assert len(fake_credential.scopes) == 2


async def test_auth_none_sends_static_headers_without_token(local_endpoint, fake_credential, fake_time, monkeypatch):
    monkeypatch.setenv("HTTP_TEST_HEADER_VALUE", "value-from-environment")
    executor = _make_executor(
        fake_time,
        url=local_endpoint.url("/run"),
        auth_type="none",
        token_scope="",
        headers={"X-Static": "plain", "X-From-Env": "${HTTP_TEST_HEADER_VALUE}"},
    )

    await _run(executor, _make_content({"a": 1}))

    seen = local_endpoint.requests[0]
    assert "authorization" not in seen.headers
    assert seen.headers["x-static"] == "plain"
    assert seen.headers["x-from-env"] == "value-from-environment"
    assert fake_credential.scopes == []
    fake_credential.factory.assert_not_called()


async def test_body_from_mapping_and_static_omits_missing(local_endpoint, fake_credential, fake_time, monkeypatch):
    monkeypatch.setenv("HTTP_TEST_STATIC_VALUE", "static-from-environment")
    executor = _make_executor(
        fake_time,
        url=local_endpoint.url("/run"),
        body_mapping={"title": "doc.title", "owner": "doc.owner"},
        body_static={"source": "pipeline", "key": "${HTTP_TEST_STATIC_VALUE}", "nested": {"flag": True}},
    )
    content = _make_content({"doc": {"title": "Quarterly report"}})

    await _run(executor, content)

    assert local_endpoint.requests[0].body == {
        "title": "Quarterly report",
        "source": "pipeline",
        "key": "static-from-environment",
        "nested": {"flag": True},
    }


async def test_edge_item_without_data_still_calls(local_endpoint, fake_credential, fake_time):
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), body_mapping={"title": "doc.title"})
    content = _make_content({})

    await _run(executor, content)

    assert len(local_endpoint.requests) == 1
    assert local_endpoint.requests[0].body == {}
    assert _record(content)["status"] == "succeeded"


async def test_missing_paths_sent_as_null_when_enabled(local_endpoint, fake_credential, fake_time):
    executor = _make_executor(
        fake_time,
        url=local_endpoint.url("/run"),
        body_mapping={"title": "doc.title", "owner": "doc.owner"},
        body_static={"source": "pipeline"},
        include_missing_as_null=True,
    )

    await _run(executor, _make_content({"doc": {"title": "Quarterly report"}}))

    assert local_endpoint.requests[0].body == {
        "title": "Quarterly report",
        "owner": None,
        "source": "pipeline",
    }


async def test_query_mapping_adds_query_parameters(local_endpoint, fake_credential, fake_time):
    executor = _make_executor(
        fake_time,
        url=local_endpoint.url("/run?existing=1"),
        method="GET",
        query_mapping={
            "q": "search.term",
            "n": "count",
            "flag": "enabled",
            "tags": "tags",
            "missing": "does.not.exist",
        },
    )
    content = _make_content(
        {"search": {"term": "hello world & more"}, "count": 3, "enabled": True, "tags": ["a", "b"]}
    )

    await _run(executor, content)

    seen = local_endpoint.requests[0]
    assert seen.method == "GET"
    assert parse_qs(seen.raw_query) == {
        "existing": ["1"],
        "q": ["hello world & more"],
        "n": ["3"],
        "flag": ["true"],
        "tags": ['["a","b"]'],
    }
    assert seen.raw_query.count("&") == 4  # five parameters; the '&' in the value is encoded
    assert " " not in seen.raw_query
    assert seen.body is None  # no body configured


async def test_json_2xx_response_stored(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", Reply(200, json_body={"verdict": "ok", "items": [1, 2]}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))
    content = _make_content({"a": 1})

    result = await _run(executor, content)

    assert result is content
    record = _record(content)
    assert set(record) == RESULT_KEYS
    assert record["status"] == "succeeded"
    assert record["http_status"] == 200
    assert record["body"] == {"verdict": "ok", "items": [1, 2]}
    assert record["error"] is None
    assert isinstance(record["elapsed_ms"], int) and record["elapsed_ms"] >= 0


async def test_custom_output_field_and_only_that_field_written(local_endpoint, fake_credential, fake_time):
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), output_field="triage_result")
    content = _make_content({"a": 1})

    await _run(executor, content)

    assert set(content.data) == {"a", "triage_result"}
    assert set(content.data["triage_result"]) == RESULT_KEYS


async def test_text_and_empty_responses_stored(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/text", Reply(200, text="plain text answer"))
    local_endpoint.script("/empty", Reply(204))
    local_endpoint.script("/badjson", Reply(200, text="{not json", headers={"Content-Type": "application/json"}))

    text_item, empty_item, bad_item = _make_content({}, "t"), _make_content({}, "e"), _make_content({}, "b")
    await _run(_make_executor(fake_time, url=local_endpoint.url("/text")), text_item)
    await _run(_make_executor(fake_time, url=local_endpoint.url("/empty")), empty_item)
    await _run(_make_executor(fake_time, url=local_endpoint.url("/badjson")), bad_item)

    assert (_record(text_item)["status"], _record(text_item)["body"]) == ("succeeded", "plain text answer")
    assert (_record(empty_item)["status"], _record(empty_item)["body"]) == ("succeeded", None)
    assert _record(empty_item)["http_status"] == 204
    assert (_record(bad_item)["status"], _record(bad_item)["body"]) == ("succeeded", "{not json")


async def test_response_path_extracts_value(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", Reply(200, json_body={"a": {"b": {"verdict": "ok"}, "c": 1}, "z": 0}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), response_path="a.b")
    content = _make_content({})

    await _run(executor, content)

    record = _record(content)
    assert record["status"] == "succeeded"
    assert record["body"] == {"verdict": "ok"}


@pytest.mark.parametrize(
    "reply",
    [
        Reply(200, json_body={"a": {"c": 1}}),
        Reply(200, json_body={"a": 5}),
        Reply(200, text="not json at all"),
        Reply(204),
    ],
    ids=["missing_key", "path_through_scalar", "non_json_body", "empty_body"],
)
async def test_response_path_missing_gives_failed_result(local_endpoint, fake_credential, fake_time, reply):
    local_endpoint.script("/run", reply)
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), response_path="a.b")
    content = _make_content({})

    await _run(executor, content)

    record = _record(content)
    assert record["status"] == "failed"
    assert record["http_status"] == reply.status
    assert record["error"] == "response_path 'a.b' not found"
    assert record["body"] == (reply.json_body if reply.json_body is not None else reply.text)


async def test_condition_not_met_passes_item_unchanged(local_endpoint, fake_credential, fake_time):
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), condition="data.run == true")
    skipped = _make_content({"run": False}, "skipped")
    ctx = MagicMock()
    ctx.send_message = AsyncMock()
    ctx.yield_output = AsyncMock()

    await executor.handle_content(skipped, ctx)

    assert local_endpoint.requests == []
    assert "http_response" not in skipped.data
    ctx.send_message.assert_awaited_once_with(skipped)
    ctx.yield_output.assert_awaited_once_with(skipped)

    # The same executor calls the endpoint for an item that meets the condition.
    ctx2 = MagicMock()
    ctx2.send_message = AsyncMock()
    ctx2.yield_output = AsyncMock()
    matching = _make_content({"run": True}, "matching")
    await executor.handle_content(matching, ctx2)
    assert len(local_endpoint.requests) == 1
    assert _record(matching)["status"] == "succeeded"


# ---------------------------------------------------------------------------
# Transient failures, time budget, error propagation
# ---------------------------------------------------------------------------

async def test_redirect_not_followed(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", Reply(302, headers={"Location": "/elsewhere"}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))
    content = _make_content({})

    await _run(executor, content)

    assert local_endpoint.paths() == ["/run"]  # the redirect target is never requested
    record = _record(content)
    assert record["status"] == "failed"
    assert record["http_status"] == 302
    assert record["error"] == "redirect not followed (HTTP 302)"
    assert fake_time.sleeps == []


async def test_429_and_5xx_retried_then_succeeded(local_endpoint, fake_credential, fake_time):
    local_endpoint.script(
        "/run",
        Reply(429, text="slow down", headers={"Retry-After": "3"}),
        Reply(503, text="unavailable"),
        Reply(200, json_body={"done": True}),
    )
    executor = _make_executor(
        fake_time, url=local_endpoint.url("/run"), max_retries=3, retry_backoff_seconds=1, retry_backoff_factor=2
    )
    content = _make_content({})

    await _run(executor, content)

    assert len(local_endpoint.requests) == 3
    assert fake_time.sleeps == [3, 2]
    record = _record(content)
    assert (record["status"], record["http_status"], record["body"]) == ("succeeded", 200, {"done": True})


async def test_retry_after_http_date_honored_for_retry(local_endpoint, fake_credential, fake_time):
    when = email.utils.formatdate(fake_time.wall + 7, usegmt=True)
    local_endpoint.script("/run", Reply(503, headers={"Retry-After": when}), Reply(200, json_body={"ok": 1}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))

    await _run(executor, _make_content({}))

    assert fake_time.sleeps == [7]
    assert len(local_endpoint.requests) == 2


async def test_retry_after_capped_at_sixty_seconds(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", Reply(429, headers={"Retry-After": "120"}), Reply(200, json_body={"ok": 1}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))

    await _run(executor, _make_content({}))

    assert fake_time.sleeps == [60]


@pytest.mark.parametrize("retry_after", ["abc", "0", "-5", "PAST_DATE", "1.5", ""])
async def test_edge_invalid_retry_after_falls_back(local_endpoint, fake_credential, fake_time, retry_after):
    if retry_after == "PAST_DATE":
        retry_after = email.utils.formatdate(fake_time.wall - 120, usegmt=True)
    local_endpoint.script("/run", Reply(429, headers={"Retry-After": retry_after}), Reply(200, json_body={"ok": 1}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), retry_backoff_seconds=1)
    content = _make_content({})

    await _run(executor, content)

    assert fake_time.sleeps == [1]  # the backoff applies, never less than one second
    assert all(wait >= 1 for wait in fake_time.sleeps)
    assert _record(content)["status"] == "succeeded"


async def test_edge_5xx_retries_exhausted_keeps_last_status(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", Reply(503, json_body={"error": "unavailable"}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), max_retries=2)
    content = _make_content({})

    await _run(executor, content)

    assert len(local_endpoint.requests) == 3  # 1 + max_retries
    assert fake_time.sleeps == [1, 2]
    record = _record(content)
    assert record["status"] == "failed"
    assert record["http_status"] == 503
    assert record["body"] == {"error": "unavailable"}
    assert record["error"] == "HTTP 503"


async def test_edge_max_retries_zero_sends_one_request(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", Reply(503, text="no"))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), max_retries=0)

    await _run(executor, _make_content({}))

    assert len(local_endpoint.requests) == 1
    assert fake_time.sleeps == []


def _ok_response() -> "module._Response":
    return module._Response(status=200, retry_after=None, location=None, body={"ok": True})


@pytest.mark.parametrize(
    "error",
    [aiohttp.ClientConnectionError(), aiohttp.ClientPayloadError(), asyncio.TimeoutError()],
    ids=["connection_error", "payload_error", "request_timeout"],
)
async def test_network_error_retried_then_succeeded(fake_credential, fake_time, error):
    executor = _make_executor(fake_time)
    send = AsyncMock(side_effect=[error, _ok_response()])
    with patch.object(executor, "_send_once", send):
        content = _make_content({})
        await _run(executor, content)

    assert send.await_count == 2
    assert fake_time.sleeps == [1]
    assert _record(content)["status"] == "succeeded"


async def test_network_error_exhausted_gives_failed_result(fake_credential, fake_time):
    port = _closed_loopback_port()
    executor = _make_executor(fake_time, url=f"http://127.0.0.1:{port}/secret/path?token=abc", max_retries=1)
    content = _make_content({})

    await _run(executor, content)

    record = _record(content)
    assert record["status"] == "failed"
    assert record["http_status"] is None
    assert re.fullmatch(r"network error \(Client\w+\) after 2 attempts", record["error"])
    assert "127.0.0.1" not in record["error"] and "secret" not in record["error"]
    assert fake_time.sleeps == [1]


async def test_other_client_error_not_retried(fake_credential, fake_time):
    executor = _make_executor(fake_time)
    send = AsyncMock(side_effect=aiohttp.InvalidURL("https://example.test/secret"))
    with patch.object(executor, "_send_once", send):
        content = _make_content({})
        await _run(executor, content)

    assert send.await_count == 1
    assert fake_time.sleeps == []
    record = _record(content)
    assert record["status"] == "failed"
    assert record["error"] == "request failed (InvalidURL)"


async def test_edge_token_failure_gives_failed_result(local_endpoint, fake_credential, fake_time):
    fake_credential.fail_with = RuntimeError("tenant-secret-detail")
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))
    content = _make_content({})

    await _run(executor, content)

    record = _record(content)
    assert record["status"] == "failed"
    assert record["http_status"] is None
    assert record["error"] == "token acquisition failed (RuntimeError)"
    assert local_endpoint.requests == []
    assert len(fake_credential.scopes) == 1  # not retried
    fake_credential.close.assert_awaited_once()


@pytest.mark.parametrize("status", [400, 401, 403, 404])
async def test_client_error_not_retried(local_endpoint, fake_credential, fake_time, status):
    local_endpoint.script("/run", Reply(status, json_body={"error": f"code {status}"}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))
    content = _make_content({})

    await _run(executor, content)

    assert len(local_endpoint.requests) == 1
    assert fake_time.sleeps == []
    record = _record(content)
    assert record["status"] == "failed"
    assert record["http_status"] == status
    assert record["body"] == {"error": f"code {status}"}
    assert record["error"] == f"HTTP {status}"


async def test_continue_on_error_writes_failed_result_and_batch_continues(local_endpoint, fake_credential, fake_time):
    async def answer(seen: Seen) -> Reply:
        if seen.body and seen.body.get("mode") == "bad":
            return Reply(400, json_body={"error": "rejected"})
        return Reply(200, json_body={"mode": seen.body.get("mode")})

    local_endpoint.on("/run", answer)
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), body_mapping={"mode": "mode"})
    items = [
        _make_content({"mode": "first"}, "one"),
        _make_content({"mode": "bad"}, "two"),
        _make_content({"mode": "third"}, "three"),
    ]

    result = await _run(executor, items)  # must not raise

    assert [c.id.canonical_id for c in result] == ["one", "two", "three"]
    assert [_record(c)["status"] for c in result] == ["succeeded", "failed", "succeeded"]
    assert _record(result[1])["http_status"] == 400
    assert _record(result[0])["body"] == {"mode": "first"}
    assert _record(result[2])["body"] == {"mode": "third"}


async def test_edge_unexpected_error_reports_type_only(fake_credential, fake_time):
    executor = _make_executor(fake_time)
    send = AsyncMock(side_effect=RuntimeError("https://example.test/secret-path?sig=abc"))
    with patch.object(executor, "_send_once", send):
        content = _make_content({})
        await _run(executor, content)

    record = _record(content)
    assert record["status"] == "failed"
    assert record["error"] == "unexpected error (RuntimeError)"
    assert "secret" not in json.dumps(record)


async def test_without_continue_on_error_raises(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", Reply(400, json_body={"error": "rejected"}))
    executor = _make_executor(
        fake_time, url=local_endpoint.url("/run"), continue_on_error=False, fail_pipeline_on_error=True
    )
    content = _make_content({})

    with pytest.raises(HttpRequestError) as excinfo:
        await _run(executor, content)

    error = excinfo.value
    assert str(error) == "HTTP 400"
    assert "127.0.0.1" not in str(error)
    assert error.__cause__ is None and error.__suppress_context__ is True
    assert error.__context__ is None
    record = _record(content)  # the failed result is written before the error is raised
    assert (record["status"], record["http_status"], record["error"]) == ("failed", 400, "HTTP 400")
    fake_credential.close.assert_awaited_once()


async def test_item_time_budget_gives_failed_result(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", Reply(503, json_body={"error": "unavailable"}))
    executor = _make_executor(
        fake_time,
        url=local_endpoint.url("/run"),
        timeout_secs=8,  # item budget: 8 - 5 = 3 seconds
        max_retries=10,
        retry_backoff_seconds=1,
        retry_backoff_factor=2,
        async_polling=False,
    )
    content = _make_content({})
    start = fake_time.now

    await _run(executor, content)

    record = _record(content)
    assert record["status"] == "failed"
    assert record["error"].startswith("time budget exceeded")
    assert record["http_status"] == 503  # the last status is kept
    assert record["body"] == {"error": "unavailable"}
    assert sum(fake_time.sleeps) <= 3
    assert fake_time.now - start <= 3
    assert len(local_endpoint.requests) < 11  # retrying stopped before max_retries ran out


async def test_budget_caps_every_wait_to_time_left(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", Reply(429, headers={"Retry-After": "60"}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), timeout_secs=10, async_polling=False)
    content = _make_content({})

    await _run(executor, content)

    assert fake_time.sleeps == [5]  # one wait, capped to the 5 seconds of budget
    assert _record(content)["error"].startswith("time budget exceeded")
    assert len(local_endpoint.requests) == 1


def test_worst_case_warning_logged(caplog):
    with caplog.at_level(logging.WARNING, logger="contentflow.executors.http_request_executor"):
        HttpRequestExecutor(id="http_test", settings=_settings(timeout_secs=60))
    messages = [r.getMessage() for r in caplog.records if r.name == "contentflow.executors.http_request_executor"]
    assert any("time budget" in m and "worst" in m for m in messages)

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="contentflow.executors.http_request_executor"):
        HttpRequestExecutor(
            id="http_test",
            settings=_settings(max_retries=0, timeout_seconds=1, async_polling=False, timeout_secs=600),
        )
    assert not [r for r in caplog.records if r.name == "contentflow.executors.http_request_executor"]


# ---------------------------------------------------------------------------
# Concurrency and resource lifetime details
# ---------------------------------------------------------------------------

async def test_items_processed_concurrently_up_to_max_concurrent(local_endpoint, fake_credential, fake_time):
    state = {"in_flight": 0, "peak": 0}

    async def answer(seen: Seen) -> Reply:
        state["in_flight"] += 1
        state["peak"] = max(state["peak"], state["in_flight"])
        await asyncio.sleep(0.05)
        state["in_flight"] -= 1
        return Reply(200, json_body={"ok": True})

    local_endpoint.on("/run", answer)
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), max_concurrent=2)
    items = [_make_content({"n": i}, f"item-{i}") for i in range(6)]

    result = await _run(executor, items)

    assert [_record(c)["status"] for c in result] == ["succeeded"] * 6
    assert state["peak"] == 2


async def test_edge_direct_process_content_item_opens_and_closes_own_resources(local_endpoint, fake_credential, fake_time):
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))
    content = _make_content({"a": 1})

    result = await executor.process_content_item(content)

    assert result is content
    assert _record(content)["status"] == "succeeded"
    fake_credential.close.assert_awaited_once()
    assert module._RESOURCES.get() is None


async def test_concurrent_batches_use_separate_resources(local_endpoint, fake_credential, fake_time):
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))
    first = [_make_content({"n": 1}, "a")]
    second = [_make_content({"n": 2}, "b")]

    await asyncio.gather(_run(executor, first), _run(executor, second))

    assert fake_credential.factory.call_count == 2
    assert fake_credential.close.await_count == 2
    assert _record(first[0])["status"] == _record(second[0])["status"] == "succeeded"
    assert module._RESOURCES.get() is None


async def test_edge_empty_batch_returns_empty_list_without_opening_resources(fake_credential, fake_time):
    executor = _make_executor(fake_time)

    assert await _run(executor, []) == []
    fake_credential.factory.assert_not_called()


def test_default_configuration_logs_no_worst_case_warning(caplog):
    """Conductor decision: the default item timeout (720 s) fits the default worst case (about 630 s)."""
    with caplog.at_level(logging.WARNING, logger="contentflow.executors.http_request_executor"):
        executor = HttpRequestExecutor(id="http_test", settings=_settings())
    assert executor.timeout_secs == 720
    assert not [r for r in caplog.records if r.name == "contentflow.executors.http_request_executor"]


# ---------------------------------------------------------------------------
# Follow long-running operations
# ---------------------------------------------------------------------------

def _accepted(endpoint: LocalEndpoint, location: str = "/status/1", **headers) -> Reply:
    """A 202 answer whose Location is the absolute address of a path on the local endpoint."""
    return Reply(202, headers={"Location": endpoint.url(location), **headers})


async def test_202_location_polled_until_200_honoring_retry_after(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", _accepted(local_endpoint, "/status/1", **{"Retry-After": "2"}))
    local_endpoint.script(
        "/status/1",
        Reply(202, headers={"Retry-After": "1"}),
        Reply(200, json_body={"result": "done"}),
    )
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), body_mapping={"a": "a"})
    content = _make_content({"a": 1})

    await _run(executor, content)

    assert [(r.method, r.path) for r in local_endpoint.requests] == [
        ("POST", "/run"), ("GET", "/status/1"), ("GET", "/status/1"),
    ]
    for poll in local_endpoint.requests[1:]:
        assert poll.headers["authorization"] == f"Bearer {TOKEN}"  # same authentication
        assert poll.raw_body == b""
    assert fake_time.sleeps == [2, 1]
    record = _record(content)
    assert (record["status"], record["http_status"], record["body"], record["error"]) == (
        "succeeded", 200, {"result": "done"}, None,
    )
    assert fake_credential.scopes == [(SCOPE,)]


async def test_relative_location_resolved(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/api/run", Reply(202, headers={"Location": "../status/7?x=1"}))
    local_endpoint.script("/status/7", Reply(200, json_body={"ok": 1}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/api/run"))
    content = _make_content({})

    await _run(executor, content)

    assert local_endpoint.paths() == ["/api/run", "/status/7"]
    assert local_endpoint.requests[1].raw_query == "x=1"
    assert _record(content)["status"] == "succeeded"


async def test_poll_202_without_location_keeps_previous_location(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", _accepted(local_endpoint, "/status/1"))
    local_endpoint.script("/status/1", _accepted(local_endpoint, "/status/2"))
    local_endpoint.script("/status/2", Reply(202), Reply(200, json_body={"final": True}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))
    content = _make_content({})

    await _run(executor, content)

    assert local_endpoint.paths() == ["/run", "/status/1", "/status/2", "/status/2"]
    record = _record(content)
    assert (record["status"], record["body"]) == ("succeeded", {"final": True})


async def test_relative_previous_location_kept_unchanged_when_poll_has_no_location(
    local_endpoint, fake_credential, fake_time
):
    local_endpoint.script("/api/run", Reply(202, headers={"Location": "status/9"}))
    local_endpoint.script("/api/status/9", Reply(202), Reply(202), Reply(200, json_body={"ok": 1}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/api/run"))

    await _run(executor, _make_content({}))

    assert local_endpoint.paths() == ["/api/run"] + ["/api/status/9"] * 3


async def test_retry_after_http_date(local_endpoint, fake_credential, fake_time):
    when = email.utils.formatdate(fake_time.wall + 5, usegmt=True)
    local_endpoint.script("/run", _accepted(local_endpoint, "/status/1", **{"Retry-After": when}))
    local_endpoint.script("/status/1", Reply(200, json_body={"ok": 1}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))

    await _run(executor, _make_content({}))

    assert fake_time.sleeps == [5]


async def test_response_path_applies_to_final_poll_answer(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", _accepted(local_endpoint, "/status/1"))
    local_endpoint.script("/status/1", Reply(200, json_body={"outer": {"inner": "value"}}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), response_path="outer.inner")
    content = _make_content({})

    await _run(executor, content)

    assert _record(content)["body"] == "value"


@pytest.mark.parametrize("status,expected_error", [(404, "HTTP 404"), (302, "redirect not followed (HTTP 302)")])
async def test_final_non_success_poll_answer_gives_failed_result(
    local_endpoint, fake_credential, fake_time, status, expected_error
):
    local_endpoint.script("/run", _accepted(local_endpoint, "/status/1"))
    local_endpoint.script("/status/1", Reply(status, json_body={"detail": "x"}, headers={"X-Unused": "1"}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))
    content = _make_content({})

    await _run(executor, content)

    record = _record(content)
    assert (record["status"], record["http_status"], record["error"]) == ("failed", status, expected_error)
    assert local_endpoint.paths() == ["/run", "/status/1"]


async def test_poll_interval_used_without_retry_after(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", _accepted(local_endpoint, "/status/1"))
    local_endpoint.script("/status/1", Reply(202), Reply(200, json_body={"ok": 1}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), poll_interval_seconds=7)

    await _run(executor, _make_content({}))

    assert fake_time.sleeps == [7, 7]


@pytest.mark.parametrize("retry_after", ["abc", "0", "-5", "PAST_DATE", "1.5"])
async def test_edge_invalid_retry_after_falls_back_polling(local_endpoint, fake_credential, fake_time, retry_after):
    if retry_after == "PAST_DATE":
        retry_after = email.utils.formatdate(fake_time.wall - 120, usegmt=True)
    local_endpoint.script("/run", _accepted(local_endpoint, "/status/1", **{"Retry-After": retry_after}))
    local_endpoint.script(
        "/status/1", Reply(202, headers={"Retry-After": retry_after}), Reply(200, json_body={"ok": 1})
    )
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), poll_interval_seconds=4)
    content = _make_content({})

    await _run(executor, content)

    assert fake_time.sleeps == [4, 4]  # the poll interval applies, never less than one second
    assert _record(content)["status"] == "succeeded"


async def test_polling_timeout_gives_failed_result(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", _accepted(local_endpoint, "/status/1"))
    local_endpoint.script("/status/1", Reply(202))
    executor = _make_executor(
        fake_time, url=local_endpoint.url("/run"), poll_interval_seconds=3, polling_timeout_seconds=10
    )
    content = _make_content({})

    await _run(executor, content)

    record = _record(content)
    assert record["status"] == "failed"
    assert record["http_status"] == 202
    assert record["error"] == "polling timed out after 10 s"
    assert fake_time.sleeps == [3, 3, 3, 1]  # the last wait is cut by the limit
    assert local_endpoint.paths() == ["/run"] + ["/status/1"] * 3  # no request after the deadline


async def test_retry_after_beyond_polling_limit_times_out(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", _accepted(local_endpoint, "/status/1", **{"Retry-After": "120"}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), polling_timeout_seconds=10)
    content = _make_content({})

    await _run(executor, content)

    assert fake_time.sleeps == [10]  # never waits past the limit
    assert local_endpoint.paths() == ["/run"]
    record = _record(content)
    assert (record["status"], record["http_status"]) == ("failed", 202)
    assert record["error"].startswith("polling timed out")


async def test_poll_retries_stop_at_polling_deadline(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", _accepted(local_endpoint, "/status/1", **{"Retry-After": "1"}))
    local_endpoint.script("/status/1", Reply(503, text="busy", headers={"Retry-After": "60"}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), polling_timeout_seconds=10, max_retries=3)
    content = _make_content({})
    start = fake_time.now

    await _run(executor, content)

    assert fake_time.sleeps == [1, 9]  # the 60 s Retry-After is cut to the polling time left
    assert fake_time.now - start == 10
    assert local_endpoint.paths() == ["/run", "/status/1"]  # no request after the deadline
    record = _record(content)
    assert record["status"] == "failed"
    assert record["http_status"] == 202
    assert record["error"].startswith("polling timed out")


@pytest.mark.parametrize(
    "location,allowed_hosts,expected_error",
    [
        ("http://localhost:{port}/status/secret", [], "Location host 'localhost' is not allowed"),
        ("//other-host.example.test/status/secret", [], "Location host 'other-host.example.test' is not allowed"),
        ("http://status.example.test/status/secret", ["status.example.test"], "Location scheme not allowed"),
        ("ftp://127.0.0.1/status/secret", [], "Location scheme not allowed"),
        ("http://[invalid/status/secret", [], "invalid Location"),
        ("http://user:secret@127.0.0.1:{port}/status/secret", [], "invalid Location"),
        ("https://m\u00fcnchen.example.test/status/secret", [], "Location host 'xn--mnchen-3ya.example.test' is not allowed"),
    ],
    ids=[
        "host_not_allowed", "scheme_relative_other_host", "http_non_loopback_allowed_host", "other_scheme",
        "unparsable", "credentials_in_location", "internationalized_host_not_allowed",
    ],
)
async def test_location_rejected_without_request(
    local_endpoint, fake_credential, fake_time, location, allowed_hosts, expected_error
):
    location = location.replace("{port}", str(local_endpoint.server.port))
    local_endpoint.script("/run", Reply(202, headers={"Location": location}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), allowed_hosts=allowed_hosts)
    content = _make_content({})

    await _run(executor, content)

    assert local_endpoint.paths() == ["/run"]  # one request: nothing was sent to the Location
    record = _record(content)
    assert (record["status"], record["http_status"], record["error"]) == ("failed", 202, expected_error)
    assert "secret" not in record["error"]
    assert fake_time.sleeps == []


async def test_new_location_while_polling_is_checked(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", _accepted(local_endpoint, "/status/1"))
    local_endpoint.script("/status/1", Reply(202, headers={"Location": "http://elsewhere.example.test/s"}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))
    content = _make_content({})

    await _run(executor, content)

    assert local_endpoint.paths() == ["/run", "/status/1"]
    assert _record(content)["error"] == "Location host 'elsewhere.example.test' is not allowed"


async def test_location_on_allowed_host_is_polled(local_endpoint, fake_credential, fake_time):
    port = local_endpoint.server.port
    local_endpoint.script("/run", Reply(202, headers={"Location": f"http://LocalHost:{port}/status/1"}))
    local_endpoint.script("/status/1", Reply(200, json_body={"ok": 1}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), allowed_hosts=["localhost"])
    content = _make_content({})

    await _run(executor, content)

    assert local_endpoint.paths() == ["/run", "/status/1"]
    assert _record(content)["status"] == "succeeded"


@pytest.mark.parametrize(
    "overrides,reply",
    [
        ({"async_polling": False}, Reply(202, headers={"Location": "/status/1"})),
        ({"async_polling": True}, Reply(202)),
    ],
    ids=["polling_disabled", "initial_202_without_location"],
)
async def test_202_without_polling_is_succeeded(local_endpoint, fake_credential, fake_time, overrides, reply):
    local_endpoint.script("/run", reply)
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), **overrides)
    content = _make_content({})

    await _run(executor, content)

    assert local_endpoint.paths() == ["/run"]
    record = _record(content)
    assert (record["status"], record["http_status"], record["body"], record["error"]) == ("succeeded", 202, None, None)


# --- Signed status addresses are polled without authorization ---

_SIGNED_QUERY = "api-version=2016-06-01&sp=%2Ftriggers%2Fmanual&sig=abc%2Bdef%3D"


@pytest.mark.parametrize(
    "auth_type,headers,query",
    [
        ("managed_identity", {"X-Static": "keep"}, "api-version=1&sig=abc"),
        ("managed_identity", {"X-Static": "keep"}, "api-version=1&SIG=abc"),
        ("managed_identity", {"X-Static": "keep"}, _SIGNED_QUERY),
        ("none", {"Authorization": "Basic c3ludGhldGlj", "X-Static": "keep"}, "sig=abc"),
    ],
    ids=["managed_identity_sig", "managed_identity_SIG_uppercase", "encoded_signature_exact_query", "none_with_static_authorization"],
)
async def test_signed_location_polled_without_authorization(
    local_endpoint, fake_credential, fake_time, auth_type, headers, query
):
    local_endpoint.script("/run", _accepted(local_endpoint, f"/status/1?{query}"))
    local_endpoint.script("/status/1", Reply(202), Reply(200, json_body={"final": "answer"}))
    executor = _make_executor(
        fake_time,
        url=local_endpoint.url("/run"),
        auth_type=auth_type,
        token_scope=SCOPE if auth_type == "managed_identity" else "",
        headers=headers,
    )
    content = _make_content({})

    await _run(executor, content)

    initial, *polls = local_endpoint.requests
    if auth_type == "managed_identity":
        assert initial.headers["authorization"] == f"Bearer {TOKEN}"
    else:
        assert initial.headers["authorization"] == headers["Authorization"]
    assert len(polls) == 2
    for poll in polls:
        assert "authorization" not in poll.headers  # neither the token nor the static header
        assert poll.headers["x-static"] == "keep"  # other static headers are still sent
        assert poll.raw_query == query  # exactly as received, not re-encoded
    assert fake_credential.scopes == ([(SCOPE,)] if auth_type == "managed_identity" else [])
    record = _record(content)
    assert (record["status"], record["body"]) == ("succeeded", {"final": "answer"})


async def test_signed_location_followed_by_poll_answer_failure(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", _accepted(local_endpoint, "/status/1?sig=abc"))
    local_endpoint.script("/status/1", Reply(403, text="no"))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))
    content = _make_content({})

    await _run(executor, content)

    assert "authorization" not in local_endpoint.requests[1].headers
    record = _record(content)
    assert (record["status"], record["http_status"], record["error"]) == ("failed", 403, "HTTP 403")


async def test_initial_url_with_sig_keeps_authentication(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", _accepted(local_endpoint, "/status/1"))
    local_endpoint.script("/status/1", Reply(200, json_body={"ok": 1}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run?sig=abc"))

    await _run(executor, _make_content({}))

    initial, poll = local_endpoint.requests
    assert initial.headers["authorization"] == f"Bearer {TOKEN}"  # the rule covers poll requests only
    assert poll.headers["authorization"] == f"Bearer {TOKEN}"  # unsigned Location: authenticated again


async def test_signed_then_unsigned_location_gets_token_again(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", _accepted(local_endpoint, "/status/1?sig=abc"))
    local_endpoint.script("/status/1", _accepted(local_endpoint, "/status/2?api-version=1"))
    local_endpoint.script("/status/2", _accepted(local_endpoint, "/status/3?sig=def"), )
    local_endpoint.script("/status/3", Reply(200, json_body={"ok": 1}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))

    await _run(executor, _make_content({}))

    has_auth = [("authorization" in r.headers) for r in local_endpoint.requests]
    assert local_endpoint.paths() == ["/run", "/status/1", "/status/2", "/status/3"]
    assert has_auth == [True, False, True, False]  # decided per poll request from its own Location
    assert len(fake_credential.scopes) == 1  # the cached token is reused


# --- Time budget while polling ---

async def test_item_time_budget_during_polling_gives_failed_result(local_endpoint, fake_credential, fake_time):
    local_endpoint.script("/run", _accepted(local_endpoint, "/status/1"))
    local_endpoint.script("/status/1", Reply(202))
    executor = _make_executor(
        fake_time,
        url=local_endpoint.url("/run"),
        timeout_secs=8,  # item budget: 3 seconds, below the 300 s polling limit
        poll_interval_seconds=2,
        polling_timeout_seconds=300,
    )
    content = _make_content({})
    start = fake_time.now

    await _run(executor, content)

    record = _record(content)
    assert record["status"] == "failed"
    assert record["http_status"] == 202
    assert record["error"].startswith("time budget exceeded")
    assert fake_time.sleeps == [2, 1]
    assert fake_time.now - start <= 3


# ---------------------------------------------------------------------------
# Catalog entry
# ---------------------------------------------------------------------------

CATALOG_DEFAULTS = {
    "enabled": True,
    "condition": "",
    "fail_pipeline_on_error": False,
    "debug_mode": False,
    "url": "",
    "method": "POST",
    "headers": None,
    "auth_type": "managed_identity",
    "token_scope": "",
    "body_mapping": None,
    "body_static": None,
    "include_missing_as_null": False,
    "query_mapping": None,
    "timeout_seconds": 30,
    "async_polling": True,
    "poll_interval_seconds": 5,
    "polling_timeout_seconds": 300,
    "allowed_hosts": None,
    "max_retries": 3,
    "retry_backoff_seconds": 1,
    "retry_backoff_factor": 2,
    "output_field": "http_response",
    "response_path": "",
    "continue_on_error": True,
    "max_concurrent": 5,
    "timeout_secs": 720,
}


def test_catalog_entry_registered():
    from contentflow.executors.executor_registry import ExecutorRegistry

    registry = ExecutorRegistry.load_default_catalog()

    assert "http_request" in registry
    config = registry.get_executor_config("http_request")
    assert config.module_path == "contentflow.executors.http_request_executor"
    assert config.class_name == "HttpRequestExecutor"
    assert registry._load_executor_class(config) is HttpRequestExecutor
    assert config.category == "transform"
    assert config.ui_metadata is not None and config.ui_metadata.icon
    assert set(config.settings_schema) == set(CATALOG_DEFAULTS)  # every setting of the spec, no other
    for name, default in CATALOG_DEFAULTS.items():
        schema = config.settings_schema[name]
        assert schema.default == default, name
        assert schema.title and schema.description, name
    assert config.settings_schema["url"].required is True
    assert config.settings_schema["method"].options == ["POST", "GET", "PUT", "PATCH", "DELETE"]
    assert config.settings_schema["auth_type"].options == ["managed_identity", "none"]
    assert (config.settings_schema["max_retries"].min, config.settings_schema["max_retries"].max) == (0, 10)
    assert config.settings_schema["allowed_hosts"].type == "array"
    for name in ("headers", "body_mapping", "body_static", "query_mapping"):
        assert config.settings_schema[name].type == "object"
    # The descriptions carry the rules pipeline builders need.
    described = " ".join(s.description for s in config.settings_schema.values()) + config.description
    assert "whole ${ENV_VAR}" in described
    assert "shared access signature" in described
    assert "idempotency" in described


def test_catalog_defaults_create_the_executor_without_warning(caplog):
    from contentflow.executors.executor_config import ExecutorInstanceConfig
    from contentflow.executors.executor_registry import ExecutorRegistry

    registry = ExecutorRegistry.load_default_catalog()
    instance_config = ExecutorInstanceConfig(
        id="from_catalog",
        type="http_request",
        settings={"url": "https://example.test/hook", "token_scope": SCOPE},
    )

    with caplog.at_level(logging.WARNING, logger="contentflow.executors.http_request_executor"):
        executor = registry.create_executor_instance("http_request", instance_config)

    assert isinstance(executor, HttpRequestExecutor)
    assert (executor.method, executor.auth_type, executor.output_field) == ("POST", "managed_identity", "http_response")
    assert (executor.max_retries, executor.timeout_seconds, executor.timeout_secs) == (3, 30, 720)
    assert (executor.async_polling, executor.poll_interval_seconds, executor.polling_timeout_seconds) == (True, 5, 300)
    assert executor.continue_on_error is True and executor.max_concurrent == 5
    assert not [r for r in caplog.records if r.name == "contentflow.executors.http_request_executor"]


def test_catalog_requires_the_url():
    from contentflow.executors.executor_registry import ExecutorRegistry

    config = ExecutorRegistry.load_default_catalog().get_executor_config("http_request")
    with pytest.raises(ValueError, match="url"):
        config.validate_settings({"token_scope": SCOPE})


async def test_http_output_fails_the_pipeline_when_the_call_fails(local_endpoint, fake_credential, fake_time):
    """A step created from the `http_output` catalog entry stops the run on a failed call instead of continuing."""
    from contentflow.executors.executor_config import ExecutorInstanceConfig
    from contentflow.executors.executor_registry import ExecutorRegistry

    local_endpoint.script("/hook", Reply(400, json_body={"error": "rejected"}))
    registry = ExecutorRegistry.load_default_catalog()
    executor = registry.create_executor_instance(
        "http_output",
        ExecutorInstanceConfig(
            id="deliver",
            type="http_output",
            settings={"url": local_endpoint.url("/hook"), "token_scope": SCOPE, "max_retries": 0, "async_polling": False},
        ),
    )
    assert isinstance(executor, HttpRequestExecutor)
    assert executor.continue_on_error is False
    fake_time.install(executor)

    content = _make_content({})
    with pytest.raises(HttpRequestError):
        await _run(executor, content)
    assert _record(content)["status"] == "failed"


# ---------------------------------------------------------------------------
# No secrets in logs or results
# ---------------------------------------------------------------------------

SECRET_HEADER = "secret-header-value"
SECRET_BODY = "secret-body-value"
SECRET_PATH = "secret-path-segment"
SECRET_QUERY = "secret-query-value"
SECRET_SIG = "secret-sig-value"
ALL_SECRETS = (TOKEN, SECRET_HEADER, SECRET_BODY, SECRET_PATH, SECRET_QUERY, SECRET_SIG)


async def test_logs_and_results_contain_no_secrets(local_endpoint, fake_credential, fake_time, caplog, monkeypatch):
    monkeypatch.setenv("HTTP_TEST_SECRET_HEADER", SECRET_HEADER)
    caplog.set_level(logging.DEBUG)
    ep = local_endpoint
    query = f"k={SECRET_QUERY}"
    ep.script(f"/ok/{SECRET_PATH}", Reply(200, json_body={"r": SECRET_BODY}))
    ep.script(
        f"/retry/{SECRET_PATH}",
        Reply(503, text=SECRET_BODY),
        Reply(429, headers={"Retry-After": "2"}),
        Reply(200, json_body={"r": SECRET_BODY}),
    )
    ep.script(
        f"/async/{SECRET_PATH}",
        Reply(202, headers={"Location": ep.url(f"/poll/{SECRET_PATH}?{query}"), "Retry-After": "1"}),
    )
    ep.script(f"/poll/{SECRET_PATH}", Reply(202), Reply(200, json_body={"r": SECRET_BODY}))
    ep.script(f"/signed/{SECRET_PATH}", Reply(202, headers={"Location": ep.url(f"/signedpoll/{SECRET_PATH}?sig={SECRET_SIG}%2B")}))
    ep.script(f"/signedpoll/{SECRET_PATH}", Reply(202), Reply(200, json_body={"r": SECRET_BODY}))
    ep.script(f"/bad/{SECRET_PATH}", Reply(400, text=SECRET_BODY))
    ep.script(f"/forever/{SECRET_PATH}", Reply(202, headers={"Location": ep.url(f"/waiting/{SECRET_PATH}?{query}")}))
    ep.script(f"/waiting/{SECRET_PATH}", Reply(202))
    ep.script(
        f"/elsewhere/{SECRET_PATH}",
        Reply(202, headers={"Location": f"http://other.example.test/{SECRET_PATH}?sig={SECRET_SIG}"}),
    )
    common = dict(
        debug_mode=True,
        headers={"X-Secret": "${HTTP_TEST_SECRET_HEADER}"},
        body_static={"s": SECRET_BODY},
        query_mapping={"q": "q"},
        polling_timeout_seconds=20,
        poll_interval_seconds=2,
    )
    content_data = {"q": SECRET_QUERY}
    errors: List[str] = []

    async def run_case(path: str, **overrides) -> dict:
        executor = _make_executor(fake_time, url=ep.url(f"{path}/{SECRET_PATH}?{query}"), **{**common, **overrides})
        content = _make_content(dict(content_data))
        await _run(executor, content)
        record = _record(content)
        if record["error"]:
            errors.append(record["error"])
        return record

    assert (await run_case("/ok"))["status"] == "succeeded"
    assert (await run_case("/retry"))["status"] == "succeeded"
    assert (await run_case("/async"))["status"] == "succeeded"
    assert (await run_case("/signed"))["status"] == "succeeded"
    assert (await run_case("/bad"))["status"] == "failed"
    assert "polling timed out" in (await run_case("/forever"))["error"]
    assert "is not allowed" in (await run_case("/elsewhere"))["error"]
    assert (await run_case("/ok", auth_type="none", token_scope=""))["status"] == "succeeded"

    # A connection failure on an address with a secret path and query.
    port = _closed_loopback_port()
    executor = _make_executor(fake_time, url=f"http://127.0.0.1:{port}/{SECRET_PATH}?{query}", max_retries=1, **common)
    content = _make_content(dict(content_data))
    await _run(executor, content)
    errors.append(_record(content)["error"])

    # A token failure and an unexpected error whose own messages hold secrets.
    fake_credential.fail_with = RuntimeError(f"{SECRET_HEADER} {SECRET_PATH} {SECRET_QUERY} {SECRET_SIG}")
    errors.append((await run_case("/ok"))["error"])
    fake_credential.fail_with = None
    executor = _make_executor(fake_time, url=ep.url(f"/ok/{SECRET_PATH}?{query}"), **common)
    content = _make_content(dict(content_data))
    with patch.object(executor, "_send_once", AsyncMock(side_effect=RuntimeError(f"{ep.url('/x')}?{query} {TOKEN}"))):
        await _run(executor, content)
    errors.append(_record(content)["error"])

    # Raising mode: the error text and the framework's own log of it.
    executor = _make_executor(
        fake_time,
        url=ep.url(f"/bad/{SECRET_PATH}?{query}"),
        continue_on_error=False,
        fail_pipeline_on_error=True,
        **common,
    )
    with pytest.raises(HttpRequestError) as excinfo:
        await _run(executor, _make_content(dict(content_data)))
    errors.append(str(excinfo.value))

    formatter = logging.Formatter("%(name)s %(levelname)s %(message)s")
    log_text = "\n".join(formatter.format(r) for r in caplog.records if r.name.startswith("contentflow"))
    assert "without authorization (signed status URL)" in log_text  # the signed path was exercised and logged
    assert "polling" in log_text and "127.0.0.1" in log_text and "retry" in log_text
    for secret in ALL_SECRETS:
        assert secret not in log_text, f"secret value leaked into logs: {secret}"
        for error in errors:
            assert secret not in error, f"secret value leaked into a result error: {secret}"


# ---------------------------------------------------------------------------
# Token time budget, credential failures, Retry-After limits, internationalized hosts
# ---------------------------------------------------------------------------

async def test_slow_token_acquisition_near_budget_end_gives_failed_result(local_endpoint, fake_time, fake_credential):
    """The token call is bounded by the item budget: the result is written before the item timeout."""
    fake_credential.delay = 5  # real seconds; the budget below is 1 second
    executor = HttpRequestExecutor(
        id="http_test",
        settings=_settings(url=local_endpoint.url("/run"), timeout_secs=6, async_polling=False),  # budget: 1 s
    )
    content = _make_content({})
    began = time.monotonic()

    await _run(executor, content)  # must not raise or be cancelled

    assert time.monotonic() - began < 4  # ended by the budget, long before the 5 s credential or 6 s item limit
    record = _record(content)
    assert record["status"] == "failed"
    assert record["error"].startswith("time budget exceeded")
    assert local_endpoint.requests == []
    fake_credential.close.assert_awaited_once()


async def test_token_lock_wait_is_bounded_by_the_budget(local_endpoint, fake_time, fake_credential):
    """An item waiting for the token lock ends at the budget too, not after the first item's token call."""
    fake_credential.delay = 5
    executor = HttpRequestExecutor(
        id="http_test",
        settings=_settings(url=local_endpoint.url("/run"), timeout_secs=6, async_polling=False, max_concurrent=2),
    )
    items = [_make_content({}, "first"), _make_content({}, "second")]
    began = time.monotonic()

    await _run(executor, items)

    assert time.monotonic() - began < 3  # both end at about 1 s
    for item in items:
        assert _record(item)["error"].startswith("time budget exceeded"), _record(item)["error"]
    assert local_endpoint.requests == []


async def test_no_time_left_after_the_token_gives_failed_result_without_request(local_endpoint, fake_time, fake_credential):
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), timeout_secs=8, async_polling=False)  # 3 s
    fake_credential.on_get_token = lambda: setattr(fake_time, "now", fake_time.now + 10)  # the token call is slow
    content = _make_content({})

    await _run(executor, content)

    assert local_endpoint.requests == []  # no request is sent without time left
    record = _record(content)
    assert (record["status"], record["http_status"]) == ("failed", None)
    assert record["error"] == "time budget exceeded after 10 s"


async def test_request_timeout_is_computed_after_the_token_is_acquired(local_endpoint, fake_time, fake_credential):
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), timeout_secs=8, async_polling=False)  # 3 s
    fake_credential.on_get_token = lambda: setattr(fake_time, "now", fake_time.now + 2)  # 1 s of budget is left
    timeouts: List[float] = []
    original_request = aiohttp.ClientSession.request

    def spy_request(session, method, url, **kwargs):
        timeouts.append(kwargs["timeout"].total)
        return original_request(session, method, url, **kwargs)

    content = _make_content({})
    with patch.object(aiohttp.ClientSession, "request", spy_request):
        await _run(executor, content)

    assert timeouts == [1]  # the 30 s request timeout is capped to the time left after the token call
    assert _record(content)["status"] == "succeeded"


async def test_token_timeout_before_the_deadline_is_a_token_failure(local_endpoint, fake_time, fake_credential):
    """When the request timeout (not the budget) is the limit, the failure stays a token failure."""
    fake_credential.delay = 5
    executor = HttpRequestExecutor(
        id="http_test",
        settings=_settings(url=local_endpoint.url("/run"), timeout_seconds=1, async_polling=False),  # budget 715 s
    )
    content = _make_content({})

    await _run(executor, content)

    assert _record(content)["error"] == "token acquisition failed (TimeoutError)"
    assert local_endpoint.requests == []


def _spy_session_close(counter: List[int]):
    original_close = aiohttp.ClientSession.close

    async def spy_close(session):
        counter.append(1)
        await original_close(session)

    return spy_close


async def test_credential_constructor_failure_gives_failed_results_and_closes_session(local_endpoint, fake_time):
    closed: List[int] = []
    factory = MagicMock(side_effect=RuntimeError("secret-detail"))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"))
    items = [_make_content({}, "a"), _make_content({}, "b")]

    with patch("contentflow.executors.http_request_executor.DefaultAzureCredential", factory):
        with patch.object(aiohttp.ClientSession, "close", _spy_session_close(closed)):
            await _run(executor, items)

    for item in items:
        record = _record(item)
        assert (record["status"], record["http_status"]) == ("failed", None)
        assert record["error"] == "token acquisition failed (RuntimeError)"
        assert "secret-detail" not in json.dumps(record)
    assert local_endpoint.requests == []
    assert closed == [1]  # the session was released
    assert module._RESOURCES.get() is None


async def test_credential_constructor_failure_raises_sanitized_error_without_continue(local_endpoint, fake_time):
    closed: List[int] = []
    factory = MagicMock(side_effect=RuntimeError("secret-detail"))
    executor = _make_executor(
        fake_time, url=local_endpoint.url("/run"), continue_on_error=False, fail_pipeline_on_error=True
    )

    with patch("contentflow.executors.http_request_executor.DefaultAzureCredential", factory):
        with patch.object(aiohttp.ClientSession, "close", _spy_session_close(closed)):
            with pytest.raises(HttpRequestError) as excinfo:
                await _run(executor, [_make_content({})])

    assert str(excinfo.value) == "token acquisition failed (RuntimeError)"
    assert excinfo.value.__cause__ is None and excinfo.value.__context__ is None
    assert closed == [1]
    assert module._RESOURCES.get() is None


async def test_auth_none_does_not_create_a_credential(local_endpoint, fake_time):
    factory = MagicMock(side_effect=RuntimeError("must not be called"))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), auth_type="none", token_scope="")
    content = _make_content({})

    with patch("contentflow.executors.http_request_executor.DefaultAzureCredential", factory):
        await _run(executor, content)

    factory.assert_not_called()
    assert _record(content)["status"] == "succeeded"


@pytest.mark.parametrize("huge", ["9" * 400, "9" * 5000], ids=["overflows_float", "exceeds_int_digit_limit"])
async def test_overlong_retry_after_digits_fall_back(local_endpoint, fake_credential, fake_time, huge):
    local_endpoint.script("/run", Reply(429, headers={"Retry-After": huge}), Reply(200, json_body={"ok": 1}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), retry_backoff_seconds=1)
    content = _make_content({})

    await _run(executor, content)

    assert fake_time.sleeps == [1]  # the backoff applies
    assert _record(content)["status"] == "succeeded"


@pytest.mark.parametrize("huge", ["9" * 400, "9" * 5000], ids=["overflows_float", "exceeds_int_digit_limit"])
async def test_overlong_retry_after_digits_fall_back_while_polling(local_endpoint, fake_credential, fake_time, huge):
    local_endpoint.script("/run", _accepted(local_endpoint, "/status/1", **{"Retry-After": huge}))
    local_endpoint.script("/status/1", Reply(202, headers={"Retry-After": huge}), Reply(200, json_body={"ok": 1}))
    executor = _make_executor(fake_time, url=local_endpoint.url("/run"), poll_interval_seconds=4)
    content = _make_content({})

    await _run(executor, content)

    assert fake_time.sleeps == [4, 4]  # the poll interval applies
    assert _record(content)["status"] == "succeeded"


def test_extreme_http_date_retry_after_is_invalid(fake_time):
    executor = _make_executor(fake_time)

    assert executor._parse_retry_after("Fri, 31 Dec 9999 23:59:59 GMT") is not None  # far future: valid, capped later
    assert executor._parse_retry_after("Mon, 01 Jan 0001 00:00:00 GMT") is None  # far past: invalid
    assert executor._parse_retry_after("99999999999999999999999999999999999999999999") is not None


_UNICODE_HOST = "b\u00fccher.example.test"
_ASCII_HOST = "xn--bcher-kva.example.test"


@pytest.mark.parametrize(
    "allowed",
    [[_UNICODE_HOST], [_ASCII_HOST], ["B\u00dcCHER.Example.Test"]],
    ids=["unicode_entry", "punycode_entry", "uppercase_unicode_entry"],
)
@pytest.mark.parametrize(
    "location",
    [
        f"https://{_ASCII_HOST}/status/1?x=1&sig=a%2Bb%3D",
        f"https://{_UNICODE_HOST}/status/1?x=1&sig=a%2Bb%3D",
        f"https://{_UNICODE_HOST.upper()}:8443/status/1?x=1&sig=a%2Bb%3D",
        f"//{_UNICODE_HOST}/status/1?x=1&sig=a%2Bb%3D",
    ],
    ids=["punycode_location", "unicode_location", "uppercase_unicode_location_with_port", "scheme_relative_unicode"],
)
def test_idna_hosts_are_compared_in_ascii_form(allowed, location):
    executor = HttpRequestExecutor(id="http_test", settings=_settings(allowed_hosts=allowed))

    target = executor._resolve_location(URL_("https://example.test/run"), location)

    assert target.raw_host == _ASCII_HOST  # normalized for logging and for the request
    assert target.raw_query_string == "x=1&sig=a%2Bb%3D"  # the received query is kept exactly
    assert target.raw_path == "/status/1"


def test_configured_url_host_in_unicode_matches_a_punycode_location():
    executor = HttpRequestExecutor(id="http_test", settings=_settings(url=f"https://{_UNICODE_HOST}/run"))

    target = executor._resolve_location(URL_(f"https://{_UNICODE_HOST}/run"), f"https://{_ASCII_HOST}/status/1")

    assert target.raw_host == _ASCII_HOST


def test_other_internationalized_host_is_rejected_by_its_ascii_name():
    executor = HttpRequestExecutor(id="http_test", settings=_settings(allowed_hosts=[_UNICODE_HOST]))
    other = "m\u00fcnchen.example.test"

    with pytest.raises(module._LocationRejected) as excinfo:
        executor._resolve_location(URL_("https://example.test/run"), f"https://{other}/status/1")

    assert excinfo.value.message == f"Location host '{other.encode('idna').decode()}' is not allowed"
