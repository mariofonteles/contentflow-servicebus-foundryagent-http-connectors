#!/usr/bin/env python3
"""Publish a ContentFlow pipeline (a YAML file) through the ContentFlow API, and optionally create a vault.

The script validates the file offline first, then creates the pipeline, or updates it when a
pipeline with the same name exists. With --vault it also creates a vault bound to the pipeline,
unless a vault with that name already exists on the same pipeline (an existing vault bound to
another pipeline is an error and nothing is changed). It prints the pipeline id and the vault id.
With --dry-run it only validates the file and prints a summary: it reads no environment address,
creates no connection, and calls no service.

Usage (from the repository root, using the library environment):

    uv run --project contentflow-lib python infra/scripts/publish_pipeline.py \\
        --file contentflow-lib/samples/47-event-triage/pipeline.yaml --dry-run

    uv run --project contentflow-lib python infra/scripts/publish_pipeline.py \\
        --file contentflow-lib/samples/47-event-triage/pipeline.yaml \\
        --api-url https://<contentflow-api-host> --vault event-triage

The pipeline file holds a single `pipeline:` mapping with a name and a list of executors (and
optionally `edges` and `execution_sequence`), the form the API stores:

    pipeline:
      name: my_pipeline
      description: What it does
      executors:
        - {id: first, type: pass_through}
      edges: []

API address: --api-url, or the CONTENTFLOW_API_URL environment variable. Give the address of the
API host (the value `azd` prints as API_ENDPOINT); the script adds the /api route prefix (an
address that already ends in /api works too). Plain http is accepted only for loopback hosts.

Authentication: the default ContentFlow deployment has no authentication of its own (the API is
reachable only inside the network). When a service in front of the API requires a bearer token, set
it in the CONTENTFLOW_API_TOKEN environment variable; the script sends it as `Authorization: Bearer`
and never prints it. Redirects are never followed, so the token cannot be forwarded to another host.

Errors: an HTTP error is reported with its status code and the request path only, never with the
response body; other failures report the error type only. Exit codes: 0 success, 1 invalid file or
API error, 2 usage error.

The designer builds the canvas from the YAML when a pipeline has no saved nodes, so no nodes or
edges are sent. With --name the pipeline is published under another name and the `pipeline.name` of
the YAML is changed to match; the file is then re-serialized (comments are not kept).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import yaml

URL_ENVIRONMENT_VARIABLE = "CONTENTFLOW_API_URL"
TOKEN_ENVIRONMENT_VARIABLE = "CONTENTFLOW_API_TOKEN"
REQUEST_TIMEOUT_SECONDS = 30
LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
VAULT_NAME_MAX = 100  # the API limits (VaultCreateRequest)
VAULT_DESCRIPTION_MAX = 500


class ApiError(Exception):
    """An API call failed. The message holds the method, the path, and a status code or error type only."""


# ---------------------------------------------------------------------------
# Offline validation
# ---------------------------------------------------------------------------

def _is_text(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _edge_references(edge: Dict[str, Any], key: str) -> Tuple[List[Any], List[str]]:
    """The ids an edge names under 'from' or 'to', and the problems with the way they are written."""
    value = edge.get(key)
    problems: List[str] = []
    if value is None:
        return [], [f"has no '{key}'"]
    items = value if isinstance(value, list) else [value]
    if not items:
        problems.append(f"'{key}' must be an executor id or a non-empty list of ids")
    references: List[Any] = []
    for item in items:
        if isinstance(item, dict) and key == "to":
            # Conditional form: {target: id, condition: ...}
            if not _is_text(item.get("target")):
                problems.append("'to' has an entry without a 'target'")
            else:
                references.append(item["target"])
        elif _is_text(item):
            references.append(item)
        else:
            problems.append(f"'{key}' has an entry that is not an executor id")
    return references, problems


def validate_pipeline(document: Any) -> List[str]:
    """Return the reasons a pipeline file is invalid; an empty list means valid."""
    if not isinstance(document, dict):
        kind = type(document).__name__
        return [f"the file must contain a mapping with a 'pipeline' key (found {kind})"]
    if "pipeline" not in document:
        if "pipelines" in document:
            return ["the 'pipelines' list is not supported: use a single 'pipeline' mapping (the form the API stores)"]
        return ["missing the 'pipeline' key"]

    pipeline = document["pipeline"]
    if not isinstance(pipeline, dict):
        return ["'pipeline' must be a mapping with a name and a list of executors"]

    problems: List[str] = []
    if not _is_text(pipeline.get("name")):
        problems.append("'pipeline.name' is required and must be non-empty text")
    if pipeline.get("description") is not None and not isinstance(pipeline["description"], str):
        problems.append("'pipeline.description' must be text")

    executors = pipeline.get("executors")
    ids: List[str] = []
    if not isinstance(executors, list) or not executors:
        problems.append("'pipeline.executors' must be a non-empty list")
    else:
        for index, executor in enumerate(executors):
            where = f"executors[{index}]"
            if not isinstance(executor, dict):
                problems.append(f"{where} must be a mapping with an 'id' and a 'type'")
                continue
            if not _is_text(executor.get("id")):
                problems.append(f"{where} has no 'id' (non-empty text)")
            else:
                if executor["id"] in ids:
                    problems.append(f"duplicate executor id '{executor['id']}'")
                ids.append(executor["id"])
            if not _is_text(executor.get("type")):
                problems.append(f"{where} has no 'type' (non-empty text)")

    known = set(ids)
    edges = pipeline.get("edges")
    if edges is not None:
        if not isinstance(edges, list):
            problems.append("'pipeline.edges' must be a list")
        else:
            for index, edge in enumerate(edges):
                where = f"edges[{index}]"
                if not isinstance(edge, dict):
                    problems.append(f"{where} must be a mapping with 'from' and 'to'")
                    continue
                for key in ("from", "to"):
                    references, edge_problems = _edge_references(edge, key)
                    problems.extend(f"{where} {problem}" for problem in edge_problems)
                    for reference in references:
                        if reference not in known:
                            problems.append(f"{where} '{key}' refers to unknown executor '{reference}'")

    sequence = pipeline.get("execution_sequence")
    if sequence is not None:
        if not isinstance(sequence, list):
            problems.append("'pipeline.execution_sequence' must be a list of executor ids")
        else:
            for reference in sequence:
                if reference not in known:
                    problems.append(f"execution_sequence refers to unknown executor '{reference}'")
    return problems


class _BlockDumper(yaml.SafeDumper):
    """Writes multi-line text as block scalars, so templates stay readable when the file is re-serialized."""


def _represent_text(dumper: yaml.SafeDumper, value: str):
    style = "|" if "\n" in value else None
    return dumper.represent_scalar("tag:yaml.org,2002:str", value, style=style)


_BlockDumper.add_representer(str, _represent_text)


def render_yaml(document: Dict[str, Any]) -> str:
    return yaml.dump(document, Dumper=_BlockDumper, sort_keys=False, allow_unicode=True, width=120)


def load_pipeline_file(path: Path) -> Tuple[Optional[str], Any, List[str]]:
    """Read and parse the file: (text, parsed document, load problems)."""
    try:
        # utf-8-sig: a byte order mark (written by some Windows editors) is skipped
        text = path.read_text(encoding="utf-8-sig")
    except (OSError, UnicodeDecodeError) as error:
        return None, None, [f"cannot read file ({type(error).__name__})"]
    try:
        return text, yaml.safe_load(text), []
    except yaml.YAMLError as error:
        first_line = str(error).strip().splitlines()[0] if str(error).strip() else "invalid YAML"
        return text, None, [f"cannot parse YAML: {first_line}"]


# ---------------------------------------------------------------------------
# API access
# ---------------------------------------------------------------------------

class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Never follow a redirect: urllib would forward the Authorization header to the new address."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: D102 - urllib interface
        return None


def build_opener() -> urllib.request.OpenerDirector:
    return urllib.request.build_opener(_NoRedirect())


def normalize_api_url(raw: str) -> str:
    """The API host address without a trailing slash or /api; raises ValueError for an unsafe address."""
    parsed = urllib.parse.urlsplit(raw.strip())
    host = (parsed.hostname or "").lower()
    if parsed.scheme not in ("http", "https") or not host:
        raise ValueError("the API address must be an absolute https address")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("the API address must not contain credentials")
    if parsed.scheme == "http" and host not in LOOPBACK_HOSTS:
        raise ValueError("the API address must use https (http is allowed only for localhost)")
    if parsed.query or parsed.fragment:
        raise ValueError("the API address must not contain a query or a fragment")
    path = parsed.path.rstrip("/")
    if path.endswith("/api"):
        path = path[: -len("/api")]
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, path, "", ""))


class ApiClient:
    """Calls the ContentFlow API with JSON bodies; never exposes a response body or a header in an error."""

    def __init__(self, base_url: str, token: Optional[str], opener: Any):
        self._base = base_url
        self._token = token
        self._opener = opener

    def request(self, method: str, path: str, body: Optional[Dict[str, Any]] = None) -> Any:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {"Accept": "application/json"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        request = urllib.request.Request(f"{self._base}{path}", data=data, headers=headers, method=method)
        try:
            with self._opener.open(request, timeout=REQUEST_TIMEOUT_SECONDS) as response:
                raw = response.read()
        except urllib.error.HTTPError as error:
            status = error.code
            try:
                error.close()
            except Exception:
                pass
            raise ApiError(f"{method} {path} failed with HTTP {status}") from None
        except (urllib.error.URLError, OSError, TimeoutError, ValueError) as error:
            raise ApiError(f"{method} {path} failed ({type(error).__name__})") from None
        try:
            return json.loads(raw) if raw else None
        except ValueError:
            raise ApiError(f"{method} {path} returned a response that is not JSON") from None

    def list_items(self, path: str) -> List[Dict[str, Any]]:
        items = self.request("GET", path)
        if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
            raise ApiError(f"GET {path} returned an unexpected response")
        return items

    def save(self, path: str, body: Dict[str, Any]) -> Dict[str, Any]:
        record = self.request("POST", path, body)
        if not isinstance(record, dict) or not isinstance(record.get("id"), str) or not record["id"]:
            raise ApiError(f"POST {path} returned a response without an id")
        return record


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------

def _plural(count: int, word: str) -> str:
    return f"{count} {word}" if count == 1 else f"{count} {word}s"


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="publish_pipeline.py",
        description="Validate a ContentFlow pipeline YAML file and publish it through the ContentFlow API "
        "(create or update by name), optionally creating a vault bound to it.",
    )
    parser.add_argument("--file", required=True, metavar="PATH", help="pipeline YAML file (a single 'pipeline:' mapping)")
    parser.add_argument(
        "--api-url",
        metavar="URL",
        help=f"address of the ContentFlow API host, for example https://<host> (default: ${URL_ENVIRONMENT_VARIABLE}); "
        "required unless --dry-run",
    )
    parser.add_argument("--name", help="publish under this pipeline name instead of the name in the file")
    parser.add_argument("--description", help="pipeline description (default: the file's description)")
    parser.add_argument("--vault", metavar="NAME", help="also create a vault with this name, bound to the pipeline")
    parser.add_argument("--vault-description", default="", metavar="TEXT", help="description of the vault")
    parser.add_argument(
        "--save-execution-output",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="whether the vault keeps the output of its executions (default: on)",
    )
    parser.add_argument("--disabled", action="store_true", help="publish the pipeline disabled (default: enabled)")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="validate the file offline and print a summary: read no API address and call no service",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None, opener: Any = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)

    if args.name is not None and not args.name.strip():
        parser.error("--name must not be blank")
    if args.vault is not None:
        if not args.vault.strip():
            parser.error("--vault must not be blank")
        if len(args.vault) > VAULT_NAME_MAX:
            parser.error(f"--vault must have at most {VAULT_NAME_MAX} characters")
        if len(args.vault_description) > VAULT_DESCRIPTION_MAX:
            parser.error(f"--vault-description must have at most {VAULT_DESCRIPTION_MAX} characters")

    base_url: Optional[str] = None
    if not args.dry_run:
        raw_url = args.api_url or os.environ.get(URL_ENVIRONMENT_VARIABLE)
        if not raw_url:
            parser.error(f"--api-url (or {URL_ENVIRONMENT_VARIABLE}) is required unless --dry-run is set")
    else:
        raw_url = args.api_url
    if raw_url:
        try:
            base_url = normalize_api_url(raw_url)
        except ValueError as error:
            parser.error(str(error))  # the message never repeats the address

    # Validate the file before any call
    path = Path(args.file)
    text, document, problems = load_pipeline_file(path)
    if not problems:
        problems = validate_pipeline(document)
    if problems:
        for problem in problems:
            print(f"invalid {path}: {problem}", file=sys.stderr)
        print(f"{_plural(len(problems), 'problem')} found; nothing was published", file=sys.stderr)
        return 1

    pipeline = document["pipeline"]
    name = args.name.strip() if args.name else pipeline["name"].strip()

    if args.dry_run:
        print(
            f"valid {path}: pipeline '{name}', {_plural(len(pipeline['executors']), 'executor')}, "
            f"{_plural(len(pipeline.get('edges') or []), 'edge')}"
        )
        if args.vault:
            print(f"vault '{args.vault}' would be created and bound to the pipeline")
        print("dry run: no API address was used and nothing was sent")
        return 0

    # YAML sent to the API: the file as written, unless the name changes
    if name != pipeline["name"].strip():
        document["pipeline"]["name"] = name
        yaml_text = render_yaml(document)
        print(f"note: pipeline.name changed to '{name}'; the YAML was re-serialized (comments are not kept)")
    else:
        yaml_text = text

    client = ApiClient(base_url, os.environ.get(TOKEN_ENVIRONMENT_VARIABLE) or None, opener or build_opener())
    try:
        return _publish(client, args, pipeline, name, yaml_text)
    except ApiError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1


def _publish(client: ApiClient, args: argparse.Namespace, pipeline: Dict[str, Any], name: str, yaml_text: str) -> int:
    existing = next((item for item in client.list_items("/api/pipelines/") if item.get("name") == name), None)

    # Check the vault before anything is written, so a conflict leaves everything unchanged
    vault = None
    if args.vault:
        vault = next((item for item in client.list_items("/api/vaults/") if item.get("name") == args.vault), None)
        if vault is not None and (existing is None or vault.get("pipeline_id") != existing.get("id")):
            bound_to = vault.get("pipeline_name") or vault.get("pipeline_id") or "unknown"
            print(
                f"error: vault '{args.vault}' already exists and is bound to another pipeline ('{bound_to}'); "
                "choose another --vault name or change that vault in ContentFlow. Nothing was changed.",
                file=sys.stderr,
            )
            return 1

    description = args.description
    if description is None:
        description = pipeline.get("description") if isinstance(pipeline.get("description"), str) else None
    if description is None and existing is not None:
        description = existing.get("description")
    body: Dict[str, Any] = {
        "name": name,
        "description": description or "",
        "yaml": yaml_text,
        "enabled": not args.disabled,
    }
    if existing is not None:
        body["id"] = existing["id"]

    saved = client.save("/api/pipelines/", body)
    verb = "updated" if existing is not None else "created"
    print(f"pipeline {verb}: name={name} id={saved['id']}")

    if args.vault:
        if vault is not None:
            print(f"vault '{args.vault}' already exists (id {vault.get('id')}) and is bound to this pipeline; left unchanged")
        else:
            created = client.save(
                "/api/vaults/",
                {
                    "name": args.vault,
                    "description": args.vault_description,
                    "pipeline_id": saved["id"],
                    "pipeline_name": name,
                    "tags": [],
                    "save_execution_output": args.save_execution_output,
                    "enabled": True,
                },
            )
            print(f"vault created: name={args.vault} id={created['id']} pipeline_id={saved['id']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
