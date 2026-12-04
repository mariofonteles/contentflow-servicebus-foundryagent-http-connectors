"""
HTTP Request Executor.

Calls one configured HTTP endpoint for every content item (typically an Azure
Logic App Request trigger or an Azure REST API), authenticating with a Microsoft
Entra token of the ContentFlow identity, and stores the outcome in
``content.data[output_field]``.

The catalog lists this executor twice: ``http_request`` (transform; a failed call
is recorded and the run continues) and ``http_output`` (output; a failed call fails
the run by default), for the delivery step at the end of a pipeline.
"""

import asyncio
import contextvars
import ipaddress
import json
import logging
import math
import re
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import timezone
from email.utils import parsedate_to_datetime
from typing import Any, AsyncIterator, Dict, List, Optional, Set, Union

import aiohttp
from agent_framework import WorkflowContext
from azure.identity.aio import DefaultAzureCredential
from yarl import URL

from .parallel_executor import ParallelExecutor
from ..models import Content
from ..utils.make_safe_json import make_safe_json

logger = logging.getLogger("contentflow.executors.http_request_executor")

LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
ALLOWED_METHODS = ("POST", "GET", "PUT", "PATCH", "DELETE")
AUTH_TYPES = ("none", "managed_identity")

DEFAULT_ITEM_TIMEOUT_SECS = 720
ITEM_BUDGET_MARGIN_SECS = 5  # the item budget is kept this far below the item timeout
MIN_WAIT_SECS = 1  # no retry or poll wait is shorter than this, unless a deadline cuts it
MAX_RETRY_WAIT_SECS = 60
TOKEN_REFRESH_MARGIN_SECS = 300

_HOST_NAME = re.compile(r"[a-z0-9]([a-z0-9._-]*[a-z0-9])?")
_DELTA_SECONDS = re.compile(r"[0-9]+")

# Client-side errors that are retried; every other aiohttp.ClientError is final.
_RETRYABLE_ERRORS = (aiohttp.ClientConnectionError, aiohttp.ClientPayloadError, asyncio.TimeoutError)


class HttpRequestError(Exception):
    """Raised for an item whose call finally failed when ``continue_on_error`` is false.

    The message equals the ``error`` of the failed result; it never contains an address,
    a header value, a token, or a body.
    """


class _CallFailed(Exception):
    """Internal: the call ended without a usable answer (never leaves the executor)."""

    def __init__(self, error: str, http_status: Optional[int] = None, body: Any = None):
        super().__init__(error)
        self.error = error
        self.http_status = http_status
        self.body = body


class _DeadlineReached(Exception):
    """Internal: no time is left before the deadline the caller passed."""

    def __init__(self, http_status: Optional[int] = None, body: Any = None):
        super().__init__("deadline reached")
        self.http_status = http_status
        self.body = body


class _TokenError(Exception):
    """Internal: token acquisition failed; only the error type is kept."""

    def __init__(self, type_name: str):
        super().__init__(type_name)
        self.type_name = type_name


class _LocationRejected(Exception):
    """Internal: a status address must not be called; ``message`` is the result error."""

    def __init__(self, message: str):
        super().__init__(message)
        self.message = message


@dataclass
class _Response:
    """What `_send_once` returns for one HTTP answer."""

    status: int
    retry_after: Optional[str]
    location: Optional[str]
    body: Any


@dataclass
class _Outcome:
    """The final outcome of one item, before it becomes the result record."""

    status: str  # "succeeded" | "failed"
    http_status: Optional[int]
    body: Any
    error: Optional[str]


@dataclass
class _BatchResources:
    """HTTP connections and identity credential held for the duration of one batch."""

    owner: Any
    session: aiohttp.ClientSession
    credential: Optional[Any]
    token: Optional[str] = None
    token_expires_on: float = 0.0
    token_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    credential_error: Optional[str] = None  # error type when the credential could not be created


# One batch at a time per asyncio task: concurrent batches never share a session.
_RESOURCES: "contextvars.ContextVar[Optional[_BatchResources]]" = contextvars.ContextVar(
    "http_request_executor_resources", default=None
)


class HttpRequestExecutor(ParallelExecutor):
    """
    Call an HTTP endpoint for every content item and store the response.

    Typical targets are an Azure Logic App with a Request trigger, an Azure management
    operation, or any other JSON-over-HTTPS service. For each item the executor builds a JSON
    body and query parameters from the item's data, sends one request, retries transient
    failures, follows long-running (202 + Location) operations, and writes the outcome to
    ``content.data[output_field]``. The address always comes from the settings, never from
    item content.

    Environment variables:
        A setting value written as a *whole* ``${ENV_VAR}`` is replaced by the value of that
        environment variable (for ``url``, ``headers`` values, ``body_static`` string values at
        any depth, and ``allowed_hosts`` entries). Placeholders embedded in a longer string are
        not resolved: any value that still contains ``${`` after resolution is rejected when the
        step is created, with a message that names the setting but not the value. Give the
        address and every secret header value as a whole ``${ENV_VAR}``.

    Configuration (settings dict):
        Request:
            - url (str): Endpoint address. Required. ``https``, or ``http`` only for the
              loopback hosts ``localhost``, ``127.0.0.1``, and ``::1``; must not contain
              credentials.
            - method (str): ``POST`` (default), ``GET``, ``PUT``, ``PATCH``, or ``DELETE``.
            - headers (dict): Static headers (name -> value). Never logged. An ``Authorization``
              header is not allowed with ``managed_identity``.
            - body_mapping (dict): JSON body key -> dotted path in ``content.data``. A missing
              field is omitted unless ``include_missing_as_null`` is true. A mapped field whose
              value is ``null`` counts as missing.
            - body_static (dict): Fixed values merged into the body; a key must not also be in
              ``body_mapping``. No body is sent when both are empty.
            - include_missing_as_null (bool): Send missing mapped fields as ``null``
              (default false).
            - query_mapping (dict): Query parameter -> dotted path in ``content.data``. Values are
              URL-encoded and added to the parameters already in ``url``; missing fields are
              omitted; lists and dicts are sent as compact JSON.

        Authentication:
            - auth_type (str): ``managed_identity`` (default) sends ``Authorization: Bearer`` with
              a Microsoft Entra token requested from the default Azure credential (honors
              ``AZURE_CLIENT_ID``); ``none`` sends no authorization.
            - token_scope (str): Scope of the token, ending in ``/.default``; required for
              ``managed_identity``. The token is cached for the batch and refreshed shortly
              before it expires. Getting the token is bounded by the request timeout and by the
              item time budget (a slow identity ends the item as ``time budget exceeded``); a
              credential that cannot be created gives every item ``token acquisition failed
              (<ErrorType>)``.

        Long-running operations:
            - async_polling (bool): Follow 202 answers (default true).
            - poll_interval_seconds (int): Wait between polls without a valid ``Retry-After``
              (default 5).
            - polling_timeout_seconds (int): Longest time spent polling one item (default 300).
            - allowed_hosts (list or comma-separated str): Extra bare host names (no scheme,
              port, or path) that status addresses may use; the host of ``url`` is always allowed.
              Hosts are compared case-insensitively in their ASCII (IDNA) form, so an
              internationalized name and its ``xn--`` form are the same host.

        Reliability:
            - timeout_seconds (int): Timeout of one request (default 30).
            - max_retries (int): Retries (default 3, at most 10) for connection errors, response
              payload errors, request timeouts, ``429``, and ``5xx``; every other answer or error
              is final. ``retry_backoff_seconds`` (default 1) and ``retry_backoff_factor``
              (default 2) set the waits; a valid ``Retry-After`` replaces the backoff (one that
              cannot be parsed, is shorter than a second, or is out of range is ignored).

        Output and errors:
            - output_field (str): Field that receives the result (default ``http_response``).
            - response_path (str): Dotted path of the value to store as ``body`` from a JSON
              response; a missing path (or a non-JSON response) gives a failed result.
            - continue_on_error (bool): Write a failed result and go on (default true). When
              false, the failed result is written and the step raises ``HttpRequestError`` for the
              item once every other item of the batch has finished; this requires
              ``fail_pipeline_on_error: true``.
            - max_concurrent (int): Items processed at the same time (default 5).
            - timeout_secs (int): The pipeline's limit per item (default 720). The step enforces
              its own budget of ``timeout_secs - 5`` seconds and ends the item as failed
              (``time budget exceeded``) before that limit can cancel it. A warning is logged when
              the worst case of the retry and polling settings exceeds the budget.
            - condition (str): Items that do not meet it pass through unchanged and no request is
              sent. ``enabled``, ``fail_pipeline_on_error``, and ``debug_mode`` are inherited.

    Result record (``content.data[output_field]``):
        ``{"status": "succeeded" | "failed", "http_status": int | None, "body": Any,
        "error": str | None, "elapsed_ms": int}``. A ``2xx`` answer is ``succeeded`` (a ``202``
        that is not polled counts as ``2xx``); anything else is ``failed`` and keeps the last HTTP
        status and response body. ``body`` is parsed JSON, text, the ``response_path`` value, or
        ``null`` for an empty body. ``elapsed_ms`` covers the whole call including retries and
        polling. Errors are short fixed messages (for example ``HTTP 503``,
        ``network error (ClientConnectorError) after 4 attempts``, ``polling timed out after
        300 s``, ``time budget exceeded after 715 s``); they never contain addresses, header
        values, tokens, or bodies, and unexpected errors report the exception type only.

    Polling (202 + Location):
        When the first answer is ``202`` with a ``Location`` header and ``async_polling`` is true,
        the executor polls that address with ``GET`` and the same authentication, waiting for the
        valid ``Retry-After`` of the previous answer or else ``poll_interval_seconds``, until a
        non-202 answer (the final result), or ``polling_timeout_seconds`` (failed,
        ``http_status`` 202), or the item budget. A 202 poll answer with a new ``Location``
        switches to that address; one without a ``Location`` keeps polling the current address.
        A first ``202`` without a ``Location``, or with polling disabled, is a ``succeeded`` result
        with ``http_status`` 202. Retries use the same policy while polling, with every wait
        capped to the polling time left.

    Status addresses and redirects:
        A ``Location`` (absolute, relative, or scheme-relative) is resolved against the address
        that returned it and called only when its scheme is ``https`` (``http`` for loopback
        hosts) and its host is allowed. Otherwise the result is ``failed`` without any request
        (``Location host '<host>' is not allowed``, ``Location scheme not allowed``, or
        ``invalid Location``, which also covers an address that cannot be parsed or that contains
        credentials). HTTP redirects (``3xx``) are never followed; they give a failed
        result.

    Signed status addresses (Logic Apps):
        A ``Location`` whose query has a ``sig`` parameter (any letter case) is polled with its
        query exactly as received and without any ``Authorization`` header (no bearer token, no
        static ``Authorization`` header); other static headers are still sent. The rule is decided
        for each poll request from that request's own ``Location``, and applies to polling only.
        A Logic App Request trigger rejects calls that combine a shared access signature and an
        OAuth token: when calling it with ``managed_identity``, use the trigger address without
        the ``sp``, ``sv``, and ``sig`` parameters.

    Logging and security:
        Logs (logger ``contentflow.executors.http_request_executor``) record only the executor
        id, method, host, status or exception type, attempt, wait, and elapsed time. They never
        contain tokens, header values, request or response bodies, or the address path and query
        (including ``sig``). Item processing never writes tokens, header values, or addresses to
        results. The HTTP session and the credential are created for each batch, closed after
        every item has finished, and never shared between batches.

    Idempotency:
        A retry sends the request again. For a ``POST`` that starts work (for example a workflow
        run), add an idempotency key to the body: a field that is already in ``content.data``
        (``body_mapping: {"request_id": "document.id"}``; mappings read ``content.data`` only,
        not ``content.id``) or a static key, or set ``max_retries: 0`` when the endpoint is not
        idempotent.

    Example workflow YAML:
        ```yaml
        - id: call_workflow
          type: http_request
          settings:
            url: "${WORKFLOW_URL}"
            token_scope: "https://management.azure.com/.default"
            headers:
              X-Correlation-Source: "contentflow"
            body_mapping:
              subject: "document.title"
              request_id: "document.id"
            body_static:
              environment: "${TARGET_ENVIRONMENT}"
            output_field: "workflow_result"
            response_path: "outputs.summary"
            polling_timeout_seconds: 300
            max_retries: 2
        ```
    """

    def __init__(
        self,
        id: str,
        settings: Optional[Dict[str, Any]] = None,
        **kwargs,
    ):
        settings = dict(settings or {})
        if settings.get("timeout_secs") in (None, ""):
            settings["timeout_secs"] = DEFAULT_ITEM_TIMEOUT_SECS
        super().__init__(id=id, settings=settings, **kwargs)

        # Time sources are replaceable so tests run without real waiting.
        self._sleep = asyncio.sleep
        self._monotonic = time.monotonic
        self._wall_clock = time.time

        # ---- Concurrency, time limits, error behavior ----
        self.max_concurrent = self._number_setting("max_concurrent", 5, 1)
        self.timeout_secs = self._number_setting("timeout_secs", DEFAULT_ITEM_TIMEOUT_SECS, 1)
        self.continue_on_error = self._bool_setting("continue_on_error", True)
        if not self.continue_on_error and not self.fail_pipeline_on_error:
            raise self._invalid(
                "continue_on_error",
                "false requires fail_pipeline_on_error to be true, "
                "otherwise the error would be swallowed by the pipeline",
            )
        self._item_budget = max(1, self.timeout_secs - ITEM_BUDGET_MARGIN_SECS)

        # ---- Address and method ----
        self._url, self._url_host = self._parse_url()
        self.method = self._string_setting("method", "POST").upper()
        if self.method not in ALLOWED_METHODS:
            raise self._invalid("method", f"must be one of {', '.join(ALLOWED_METHODS)}")

        # ---- Authentication and headers ----
        self.auth_type = self._string_setting("auth_type", "managed_identity").lower()
        if self.auth_type not in AUTH_TYPES:
            raise self._invalid("auth_type", f"must be one of {', '.join(AUTH_TYPES)}")
        self.token_scope = self._string_setting("token_scope", "")
        if self.auth_type == "managed_identity" and not self.token_scope.endswith("/.default"):
            raise self._invalid("token_scope", "is required for managed_identity and must end with '/.default'")
        self._static_headers = self._parse_headers()
        if self.auth_type == "managed_identity" and any(k.lower() == "authorization" for k in self._static_headers):
            raise self._invalid("headers", "must not contain an Authorization header with managed_identity")

        # ---- Request body and query ----
        self._body_mapping = self._parse_mapping("body_mapping")
        self._query_mapping = self._parse_mapping("query_mapping")
        self._body_static = self._parse_body_static()
        if set(self._body_mapping) & set(self._body_static):
            raise self._invalid("body_mapping", "has a key that is also in body_static")
        self.include_missing_as_null = self._bool_setting("include_missing_as_null", False)

        # ---- Timeouts, retries ----
        self.timeout_seconds = self._number_setting("timeout_seconds", 30, 1)
        self.async_polling = self._bool_setting("async_polling", True)
        self.poll_interval_seconds = self._number_setting("poll_interval_seconds", 5, 1)
        self.polling_timeout_seconds = self._number_setting("polling_timeout_seconds", 300, 1)
        self.max_retries = self._number_setting("max_retries", 3, 0, 10)
        self.retry_backoff_seconds = self._number_setting("retry_backoff_seconds", 1, 1, integer=False)
        self.retry_backoff_factor = self._number_setting("retry_backoff_factor", 2, 1, integer=False)

        # ---- Hosts that may be called ----
        self._allowed_hosts: Set[str] = {self._url_host} | self._parse_allowed_hosts()

        # ---- Output ----
        self.output_field = self._string_setting("output_field", "http_response")
        if not self.output_field:
            raise self._invalid("output_field", "must not be empty")
        self.response_path = self._string_setting("response_path", "")

        self._warn_if_worst_case_exceeds_budget()

    # ------------------------------------------------------------------
    # Settings parsing and validation
    # ------------------------------------------------------------------

    def _invalid(self, setting: str, problem: str) -> ValueError:
        """A configuration error that names the setting, never its value."""
        return ValueError(f"Invalid setting '{setting}' for executor '{self.id}': {problem}")

    def _opt(self, name: str, default: Any) -> Any:
        value = self.get_setting(name, default=default)
        return default if value is None else value

    def _string_setting(self, name: str, default: str) -> str:
        value = self._opt(name, default)
        if not isinstance(value, str):
            raise self._invalid(name, "must be a string")
        self._reject_placeholder(name, value)
        return value.strip()

    def _bool_setting(self, name: str, default: bool) -> bool:
        value = self._opt(name, default)
        if isinstance(value, bool):
            return value
        if isinstance(value, str) and value.strip().lower() in ("true", "false"):
            return value.strip().lower() == "true"
        raise self._invalid(name, "must be true or false")

    def _number_setting(
        self,
        name: str,
        default: Union[int, float],
        minimum: Union[int, float],
        maximum: Optional[Union[int, float]] = None,
        integer: bool = True,
    ) -> Union[int, float]:
        value = self._opt(name, default)
        if isinstance(value, str):
            try:
                value = float(value.strip())
            except ValueError:
                raise self._invalid(name, "must be a number") from None
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise self._invalid(name, "must be a number")
        if integer:
            if int(value) != value:
                raise self._invalid(name, "must be a whole number")
            value = int(value)
        if value < minimum or (maximum is not None and value > maximum):
            limits = f"at least {minimum}" if maximum is None else f"between {minimum} and {maximum}"
            raise self._invalid(name, f"must be {limits}")
        return value

    def _dict_setting(self, name: str) -> Dict[str, Any]:
        value = self._opt(name, {})
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except ValueError:
                raise self._invalid(name, "must be an object (or a JSON object string)") from None
        if not isinstance(value, dict):
            raise self._invalid(name, "must be an object")
        for key in value:
            if not isinstance(key, str) or not key.strip():
                raise self._invalid(name, "keys must be non-empty strings")
            self._reject_placeholder(name, key)
        return value

    def _reject_placeholder(self, setting: str, value: Any) -> None:
        """Only whole ``${ENV_VAR}`` values are resolved; any ``${`` left over is an error."""
        if isinstance(value, str):
            if "${" in value:
                raise self._invalid(
                    setting,
                    "contains a '${' placeholder that is not a whole, resolvable ${ENV_VAR} value",
                )
        elif isinstance(value, dict):
            for key, item in value.items():
                self._reject_placeholder(setting, key)
                self._reject_placeholder(setting, item)
        elif isinstance(value, (list, tuple)):
            for item in value:
                self._reject_placeholder(setting, item)

    def _resolve_deep(self, value: Any) -> Any:
        if isinstance(value, str):
            return self._resolve_setting_value(value)
        if isinstance(value, dict):
            return {key: self._resolve_deep(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [self._resolve_deep(item) for item in value]
        return value

    def _parse_url(self) -> "tuple[URL, str]":
        raw = self.get_setting("url", default=None)
        if not isinstance(raw, str) or not raw.strip():
            raise self._invalid("url", "is required")
        self._reject_placeholder("url", raw)
        try:
            url = URL(raw.strip())
        except (ValueError, TypeError):
            raise self._invalid("url", "is not a valid address") from None
        if not url.is_absolute() or url.scheme not in ("http", "https") or not url.raw_host:
            raise self._invalid("url", "must be an absolute http(s) address")
        if url.user is not None or url.password is not None:
            raise self._invalid("url", "must not contain credentials (use headers or managed_identity)")
        host = self._ascii_host(url.raw_host)
        if host is None:
            raise self._invalid("url", "is not a valid address")
        if url.scheme == "http" and host not in LOOPBACK_HOSTS:
            raise self._invalid("url", "must use https (http is allowed only for loopback hosts)")
        return url, host

    def _parse_headers(self) -> Dict[str, str]:
        raw = self._dict_setting("headers")
        headers: Dict[str, str] = {}
        for name, value in raw.items():
            value = self._resolve_setting_value(value)
            if isinstance(value, bool) or not isinstance(value, (str, int, float)):
                raise self._invalid("headers", "values must be strings")
            value = str(value)
            self._reject_placeholder("headers", value)
            headers[name.strip()] = value
        return headers

    def _parse_mapping(self, setting: str) -> Dict[str, str]:
        raw = self._dict_setting(setting)
        mapping: Dict[str, str] = {}
        for key, path in raw.items():
            if not isinstance(path, str) or not path.strip():
                raise self._invalid(setting, "values must be non-empty field paths")
            self._reject_placeholder(setting, path)
            mapping[key] = path.strip()
        return mapping

    def _parse_body_static(self) -> Dict[str, Any]:
        resolved = self._resolve_deep(self._dict_setting("body_static"))
        self._reject_placeholder("body_static", resolved)
        return resolved

    def _parse_allowed_hosts(self) -> Set[str]:
        raw = self._opt("allowed_hosts", [])
        if isinstance(raw, str):
            raw = [part for part in raw.split(",") if part.strip()]
        if not isinstance(raw, (list, tuple)):
            raise self._invalid("allowed_hosts", "must be a list of host names")
        hosts: Set[str] = set()
        for entry in raw:
            entry = self._resolve_setting_value(entry)
            if not isinstance(entry, str) or not entry.strip():
                raise self._invalid("allowed_hosts", "entries must be non-empty strings")
            self._reject_placeholder("allowed_hosts", entry)
            host = self._ascii_host(entry)  # compared in ASCII (IDNA) form, like the hosts of addresses
            if host is None or not (_HOST_NAME.fullmatch(host) or self._is_ipv6(host)):
                raise self._invalid(
                    "allowed_hosts", "entries must be bare host names (no scheme, port, or path)"
                )
            hosts.add(host)
        return hosts

    @staticmethod
    def _ascii_host(host: str) -> Optional[str]:
        """Lower-case ASCII (IDNA) form of a host name, or None when it cannot be encoded."""
        host = host.strip().lower()
        if not host:
            return None
        try:
            ipaddress.ip_address(host)
            return host
        except ValueError:
            pass
        try:
            return host.encode("idna").decode("ascii").lower()
        except UnicodeError:
            return None

    @staticmethod
    def _is_ipv6(value: str) -> bool:
        try:
            ipaddress.IPv6Address(value)
            return True
        except ValueError:
            return False

    def _warn_if_worst_case_exceeds_budget(self) -> None:
        worst = (1 + self.max_retries) * self.timeout_seconds + self.max_retries * MAX_RETRY_WAIT_SECS
        if self.async_polling:
            worst += self.polling_timeout_seconds + self.timeout_seconds
        if worst > self._item_budget:
            logger.warning(
                f"{self.id}: worst-case duration of one item ({worst} s) exceeds its time budget "
                f"({self._item_budget} s); an item that runs out of time ends as failed"
            )

    # ------------------------------------------------------------------
    # Batch processing and resource lifetime
    # ------------------------------------------------------------------

    def _current_resources(self) -> Optional[_BatchResources]:
        resources = _RESOURCES.get()
        return resources if resources is not None and resources.owner is self else None

    @asynccontextmanager
    async def _open_resources(self) -> AsyncIterator[_BatchResources]:
        """Open the HTTP session and identity credential; always close them on exit.

        Everything is created inside the ``try`` so that a failure part-way never leaks the session.
        A credential that cannot be created is not a batch failure: every item then ends with
        ``token acquisition failed (<Type>)``.
        """
        session: Optional[aiohttp.ClientSession] = None
        credential: Optional[Any] = None
        context_token = None
        try:
            session = aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar())
            credential_error: Optional[str] = None
            if self.auth_type == "managed_identity":
                try:
                    credential = DefaultAzureCredential()
                except Exception as exc:  # report the type only: the message may hold details
                    credential_error = type(exc).__name__
                    logger.warning(f"{self.id}: creating the Azure credential failed ({credential_error})")
            resources = _BatchResources(
                owner=self, session=session, credential=credential, credential_error=credential_error
            )
            context_token = _RESOURCES.set(resources)
            yield resources
        finally:
            try:
                if session is not None:
                    await self._close_quietly(session.close())
            finally:
                try:
                    if credential is not None:
                        await self._close_quietly(credential.close())
                finally:
                    if context_token is not None:
                        _RESOURCES.reset(context_token)

    async def _close_quietly(self, closing) -> None:
        try:
            await closing
        except Exception as exc:  # closing must never hide the batch result or error
            logger.warning(f"{self.id}: closing a resource failed ({type(exc).__name__})")

    async def process_input(
        self,
        input: Union[Content, List[Content]],
        ctx: WorkflowContext[Union[Content, List[Content]], Union[Content, List[Content]]],
    ) -> Union[Content, List[Content]]:
        """Process the batch; every item finishes before resources are released."""
        items = input if isinstance(input, list) else [input]
        if not items:
            return input

        semaphore = asyncio.Semaphore(self.max_concurrent)

        async def run_item(item: Content) -> Content:
            async with semaphore:
                return await self._process_content_item_internal(item)

        async with self._open_resources():
            results = await asyncio.gather(*(run_item(item) for item in items), return_exceptions=True)

        for result in results:  # the first error is raised only after the resources are closed
            if isinstance(result, BaseException):
                raise result
        return list(results) if isinstance(input, list) else results[0]

    async def process_content_item(self, content: Content) -> Content:
        """Call the endpoint for one item and write the result record."""
        if self._current_resources() is None:  # called outside `process_input`
            async with self._open_resources():
                return await self._process_one(content)
        return await self._process_one(content)

    async def _process_one(self, content: Content) -> Content:
        start = self._monotonic()
        try:
            url = self._build_url(content)
            body = self._build_body(content)
            outcome = await self._call(url, body, start, start + self._item_budget)
        except Exception as exc:  # report the error type only: messages may hold secrets
            outcome = _Outcome("failed", None, None, f"unexpected error ({type(exc).__name__})")

        content.data[self.output_field] = {
            "status": outcome.status,
            "http_status": outcome.http_status,
            "body": outcome.body,
            "error": outcome.error,
            "elapsed_ms": max(0, int((self._monotonic() - start) * 1000)),
        }
        if outcome.status == "failed" and not self.continue_on_error:
            raise HttpRequestError(outcome.error) from None
        return content

    # ------------------------------------------------------------------
    # Request building
    # ------------------------------------------------------------------

    def _build_url(self, content: Content) -> URL:
        params: Dict[str, str] = {}
        for name, path in self._query_mapping.items():
            value = self.try_extract_nested_field_from_content(content, path)
            if value is not None:
                params[name] = self._query_value(value)
        return self._url.extend_query(params) if params else self._url

    @staticmethod
    def _query_value(value: Any) -> str:
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, (dict, list, tuple)):
            return json.dumps(make_safe_json(value), separators=(",", ":"), ensure_ascii=False)
        return str(value)

    def _build_body(self, content: Content) -> Optional[Dict[str, Any]]:
        if not self._body_mapping and not self._body_static:
            return None
        body: Dict[str, Any] = {}
        for key, path in self._body_mapping.items():
            value = self.try_extract_nested_field_from_content(content, path)
            if value is not None:
                body[key] = value
            elif self.include_missing_as_null:
                body[key] = None
        body.update(self._body_static)
        return make_safe_json(body)

    # ------------------------------------------------------------------
    # Authentication
    # ------------------------------------------------------------------

    async def _get_token(self, deadline: float) -> str:
        """Bearer token for the configured scope, cached for the batch and refreshed near expiry.

        The wait for the token lock and the token call share one bound: the request timeout, or the time
        left until ``deadline`` when that is shorter. Running out of time because of the deadline raises
        `_DeadlineReached` (the item ends with the time-budget result); running out of the request timeout
        is a token failure.
        """
        resources = self._current_resources()
        if resources.credential is None:
            raise _TokenError(resources.credential_error or "CredentialUnavailable")
        remaining = deadline - self._monotonic()
        if remaining <= 0:
            raise _DeadlineReached()
        try:
            return await asyncio.wait_for(
                self._cached_token(resources), timeout=min(self.timeout_seconds, remaining)
            )
        except asyncio.TimeoutError:
            if remaining <= self.timeout_seconds:  # the deadline, not the request timeout, ended the wait
                raise _DeadlineReached() from None
            raise _TokenError("TimeoutError") from None

    async def _cached_token(self, resources: _BatchResources) -> str:
        async with resources.token_lock:
            if resources.token is None or resources.token_expires_on - self._wall_clock() < TOKEN_REFRESH_MARGIN_SECS:
                try:
                    access = await resources.credential.get_token(self.token_scope)
                except Exception as exc:
                    raise _TokenError(type(exc).__name__) from None
                resources.token = access.token
                resources.token_expires_on = access.expires_on
            return resources.token

    async def _headers(self, authenticated: bool, deadline: float) -> Dict[str, str]:
        """Static headers plus, when ``authenticated``, the bearer token.

        With ``authenticated=False`` no token is requested and no ``Authorization`` header
        (static or otherwise) is sent.
        """
        headers = dict(self._static_headers)
        if authenticated:
            if self.auth_type == "managed_identity":
                headers["Authorization"] = f"Bearer {await self._get_token(deadline)}"
        else:
            headers = {k: v for k, v in headers.items() if k.lower() != "authorization"}
        return headers

    # ------------------------------------------------------------------
    # Sending
    # ------------------------------------------------------------------

    async def _send_once(
        self,
        method: str,
        url: URL,
        body: Optional[Dict[str, Any]],
        authenticated: bool,
        deadline: float,
    ) -> _Response:
        """Send one request (no redirects) and read the whole answer.

        The headers (and so the token) are built first; the request timeout is then computed from the time
        left until ``deadline``. Raises `_DeadlineReached` when no time is left.
        """
        resources = self._current_resources()
        headers = await self._headers(authenticated, deadline)
        remaining = deadline - self._monotonic()
        if remaining <= 0:
            raise _DeadlineReached()
        timeout = min(self.timeout_seconds, remaining)
        kwargs: Dict[str, Any] = {} if body is None else {"json": body}
        async with resources.session.request(
            method,
            url,
            headers=headers,
            timeout=aiohttp.ClientTimeout(total=timeout),
            allow_redirects=False,
            **kwargs,
        ) as response:
            parsed = await self._read_body(response)
            return _Response(
                status=response.status,
                retry_after=response.headers.get("Retry-After"),
                location=response.headers.get("Location"),
                body=parsed,
            )

    @staticmethod
    async def _read_body(response: aiohttp.ClientResponse) -> Any:
        raw = await response.read()
        if not raw:
            return None
        text = await response.text(errors="replace")
        if "json" in response.headers.get("Content-Type", "").lower():
            try:
                return json.loads(text)
            except ValueError:
                return text
        return text

    def _parse_retry_after(self, value: Optional[str]) -> Optional[float]:
        """Seconds to wait from a ``Retry-After`` value, or None when it is not valid (>= 1 s).

        Anything that cannot be converted (garbage, an over-long digit string, a date out of range) is
        invalid, so the backoff or the poll interval applies.
        """
        if not value or not value.strip():
            return None
        value = value.strip()
        try:
            if _DELTA_SECONDS.fullmatch(value):
                seconds = float(int(value))
            else:
                when = parsedate_to_datetime(value)
                if when.tzinfo is None:
                    when = when.replace(tzinfo=timezone.utc)
                seconds = when.timestamp() - self._wall_clock()
        except (TypeError, ValueError, IndexError, OverflowError, OSError):
            return None
        return seconds if seconds >= MIN_WAIT_SECS else None

    def _retry_wait(self, retry_number: int, response: Optional[_Response]) -> float:
        """Wait before retry number ``retry_number`` (1-based): Retry-After, else the backoff."""
        wait = self._parse_retry_after(response.retry_after) if response is not None else None
        if wait is None:
            wait = self.retry_backoff_seconds * (self.retry_backoff_factor ** (retry_number - 1))
        return min(max(wait, MIN_WAIT_SECS), MAX_RETRY_WAIT_SECS)

    async def _send_with_retries(
        self,
        method: str,
        url: URL,
        body: Optional[Dict[str, Any]],
        authenticated: bool,
        deadline: float,
    ) -> _Response:
        """Send with retries; every request and wait is capped to the time left until ``deadline``.

        Returns the last HTTP answer (also a final 429 or 5xx). Raises `_CallFailed` for a token or
        network failure and `_DeadlineReached` when no time is left to get a token, send, or retry.
        """
        host = url.raw_host
        last_status: Optional[int] = None
        last_body: Any = None
        attempt = 0
        while True:
            attempt += 1
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                raise _DeadlineReached(last_status, last_body)

            request_started = self._monotonic()
            response: Optional[_Response] = None
            error_type = ""
            try:
                response = await self._send_once(method, url, body, authenticated, deadline)
            except _DeadlineReached:
                raise _DeadlineReached(last_status, last_body) from None
            except _TokenError as exc:
                raise _CallFailed(f"token acquisition failed ({exc.type_name})", last_status, last_body) from None
            except _RETRYABLE_ERRORS as exc:
                error_type = type(exc).__name__
            except aiohttp.ClientError as exc:
                raise _CallFailed(f"request failed ({type(exc).__name__})", last_status, last_body) from None

            elapsed_ms = max(0, int((self._monotonic() - request_started) * 1000))
            if response is not None:
                last_status, last_body = response.status, response.body
                logger.info(
                    f"{self.id}: {method} {host} -> {response.status} in {elapsed_ms} ms (attempt {attempt})"
                )
                if response.status != 429 and not 500 <= response.status <= 599:
                    return response
                reason = str(response.status)
            else:
                reason = error_type

            if attempt > self.max_retries:  # 1 + max_retries attempts have been made
                if response is not None:
                    return response
                raise _CallFailed(f"network error ({error_type}) after {attempt} attempts", last_status, last_body)

            wait = min(self._retry_wait(attempt, response), deadline - self._monotonic())
            logger.warning(
                f"{self.id}: {method} {host} attempt {attempt} failed ({reason}); "
                f"retry {attempt}/{self.max_retries} in {max(wait, 0):.1f} s"
            )
            if wait > 0:
                await self._sleep(wait)

    # ------------------------------------------------------------------
    # Outcome
    # ------------------------------------------------------------------

    async def _call(
        self,
        url: URL,
        body: Optional[Dict[str, Any]],
        start: float,
        budget_deadline: float,
    ) -> _Outcome:
        """Send the item's request and turn the answer into the item outcome.

        The initial request uses the item budget as its deadline. A 202 answer that carries a
        status address starts polling (when enabled); any other answer is final.
        """
        try:
            response = await self._send_with_retries(self.method, url, body, True, budget_deadline)
        except _CallFailed as failure:
            return _Outcome("failed", failure.http_status, failure.body, failure.error)
        except _DeadlineReached as reached:
            return self._budget_outcome(start, reached.http_status, reached.body)
        if response.status == 202 and self.async_polling and response.location:
            return await self._poll(url, response, start, budget_deadline)
        return self._outcome_from_response(response)

    def _budget_outcome(self, start: float, http_status: Optional[int], body: Any) -> _Outcome:
        elapsed = max(0, round(self._monotonic() - start))
        return _Outcome("failed", http_status, body, f"time budget exceeded after {elapsed} s")

    # ------------------------------------------------------------------
    # Asynchronous polling (202 + Location)
    # ------------------------------------------------------------------

    async def _poll(self, request_url: URL, accepted: _Response, start: float, budget_deadline: float) -> _Outcome:
        """Poll the status address of a 202 answer with GET until a final answer or a deadline.

        Each wait is the valid ``Retry-After`` of the latest 202 answer, else the poll interval,
        capped to the time left. Every request is capped to the same deadline: the polling limit,
        or the item budget when that ends first. A 202 answer with a Location replaces the status
        address; a 202 without one keeps polling the current address.
        """
        polling_started = self._monotonic()
        polling_limit = polling_started + self.polling_timeout_seconds
        deadline = min(polling_limit, budget_deadline)

        try:
            target = self._resolve_location(request_url, accepted.location)
        except _LocationRejected as rejected:
            return _Outcome("failed", 202, accepted.body, rejected.message)
        logger.info(
            f"{self.id}: {self.method} {request_url.raw_host} -> 202; polling a status address on {target.raw_host}"
        )

        last = accepted
        poll_count = 0
        while True:
            wait = self._parse_retry_after(last.retry_after) or self.poll_interval_seconds
            wait = min(wait, deadline - self._monotonic())
            if self.debug_mode:
                logger.debug(f"{self.id}: poll {poll_count + 1} on {target.raw_host} after a wait of {max(wait, 0):.1f} s")
            if wait > 0:
                await self._sleep(wait)
            if self._monotonic() >= deadline:
                return self._polling_deadline_outcome(start, polling_started, polling_limit, budget_deadline, last)

            signed = self._is_signed(target)
            if signed:
                logger.info(f"{self.id}: polling {target.raw_host} without authorization (signed status URL)")
            try:
                response = await self._send_with_retries("GET", target, None, not signed, deadline)
            except _CallFailed as failure:
                return _Outcome("failed", failure.http_status, failure.body, failure.error)
            except _DeadlineReached as reached:
                return self._polling_deadline_outcome(
                    start, polling_started, polling_limit, budget_deadline, last, reached
                )
            poll_count += 1

            if response.status != 202:
                elapsed = max(0, round(self._monotonic() - polling_started))
                logger.info(
                    f"{self.id}: polling {target.raw_host} finished with HTTP {response.status} "
                    f"after {poll_count} poll(s) and {elapsed} s"
                )
                return self._outcome_from_response(response)

            last = response
            if response.location:
                try:
                    target = self._resolve_location(target, response.location)
                except _LocationRejected as rejected:
                    return _Outcome("failed", 202, response.body, rejected.message)

    def _polling_deadline_outcome(
        self,
        start: float,
        polling_started: float,
        polling_limit: float,
        budget_deadline: float,
        last: _Response,
        reached: Optional[_DeadlineReached] = None,
    ) -> _Outcome:
        """The result when polling ran out of time: the item budget if it ended first, else the polling limit."""
        if budget_deadline < polling_limit:
            if reached is not None and reached.http_status is not None:
                return self._budget_outcome(start, reached.http_status, reached.body)
            return self._budget_outcome(start, last.status, last.body)
        elapsed = max(0, round(self._monotonic() - polling_started))
        return _Outcome("failed", 202, last.body, f"polling timed out after {elapsed} s")

    def _resolve_location(self, base: URL, location: str) -> URL:
        """Resolve a Location against the address that returned it and check that it may be called.

        The received encoding is kept (signatures are never re-encoded). The host is compared in its
        ASCII (IDNA) form, and the returned address carries that form. Raises `_LocationRejected`
        with an error that names at most the host, never the address path or query.
        """
        try:
            target = base.join(URL(location.strip(), encoded=True))
            raw_host = target.raw_host or ""
            scheme = (target.scheme or "").lower()
            has_credentials = target.user is not None or target.password is not None
            host = self._ascii_host(raw_host)
            if host is not None and host != raw_host:
                target = target.with_host(host)
        except (ValueError, TypeError):
            raise _LocationRejected("invalid Location") from None
        if not host or not scheme or has_credentials:
            raise _LocationRejected("invalid Location")
        if host not in self._allowed_hosts:
            raise _LocationRejected(f"Location host '{host}' is not allowed")
        if scheme != "https" and not (scheme == "http" and host in LOOPBACK_HOSTS):
            raise _LocationRejected("Location scheme not allowed")
        return target

    @staticmethod
    def _is_signed(url: URL) -> bool:
        """True when the query has a ``sig`` parameter (shared access signature), in any letter case."""
        return any(name.lower() == "sig" for name in url.query)

    def _outcome_from_response(self, response: _Response) -> _Outcome:
        status = response.status
        if 200 <= status < 300:
            body = response.body
            if self.response_path:
                found, extracted = self._extract_path(body, self.response_path)
                if not found:
                    return _Outcome("failed", status, body, f"response_path '{self.response_path}' not found")
                body = extracted
            return _Outcome("succeeded", status, body, None)
        if 300 <= status < 400:
            return _Outcome("failed", status, response.body, f"redirect not followed (HTTP {status})")
        return _Outcome("failed", status, response.body, f"HTTP {status}")

    @staticmethod
    def _extract_path(body: Any, path: str) -> "tuple[bool, Any]":
        current = body
        for part in path.split("."):
            if isinstance(current, dict) and part in current:
                current = current[part]
            else:
                return False, None
        return True, current
