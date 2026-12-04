#!/usr/bin/env python3
"""Publish Microsoft Foundry prompt agent definitions as new agent versions ("agents as code").

Each definition is a YAML or JSON file kept in source control. A real run creates one new
version of the named agent per file (the first version creates the agent) and prints the
agent name and the new version, which you then pin in the pipeline (`agent_version` of the
`foundry_agent` executor). A dry run validates the files offline: it creates no client and
no credential and contacts no service.

Usage (from the repository root, using the library environment):

    uv run --project contentflow-lib python infra/scripts/publish_foundry_agents.py \\
        --definitions agents/ --dry-run

    uv run --project contentflow-lib python infra/scripts/publish_foundry_agents.py \\
        --definitions agents/ \\
        --project-endpoint https://<account>.services.ai.azure.com/api/projects/<project>

`--definitions` takes files or folders. Folders are read without recursion: only `.yaml`,
`.yml`, and `.json` files, in name order. All files are validated before the first service
call; publishing stops at the first service error (versions already published stay published,
and a rerun creates new versions).

Authentication uses the default Azure credential (Azure CLI login, environment, or managed
identity). The identity needs a role on the Foundry project that allows creating agent versions.

Definition file (unknown keys are rejected):

    name: content-triage                  # required: 1-63 letters, digits, hyphens
    description: Classifies incident reports   # optional
    model: gpt-4.1-mini                   # required: deployment name or "<connection>/<deployment>"
    instructions: |                       # required
      Classify the incident described in the data block.
    output_schema:                        # optional: structured JSON output
      name: triage_result                 # required with output_schema: letters, digits, _ and -
      description: Triage result          # optional
      strict: true                        # optional
      schema:                             # required: a valid JSON schema
        type: object
        properties:
          severity: {type: string, enum: [low, medium, high]}
        required: [severity]
        additionalProperties: false
    tools: []                             # optional: list of tool definitions, passed through unchanged

Exit codes: 0 success, 1 invalid definition or service error, 2 usage error.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import yaml
from azure.ai.projects import AIProjectClient
from azure.ai.projects.models import (
    PromptAgentDefinition,
    PromptAgentDefinitionTextOptions,
    TextResponseFormatJsonSchema,
)
from azure.identity import DefaultAzureCredential
from jsonschema.exceptions import SchemaError
from jsonschema.validators import validator_for

DEFINITION_SUFFIXES = (".yaml", ".yml", ".json")
ALLOWED_KEYS = ("name", "description", "model", "instructions", "output_schema", "tools")
OUTPUT_SCHEMA_KEYS = ("name", "description", "strict", "schema")

AGENT_NAME_RE = re.compile(r"^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?$")
SCHEMA_NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")

# (file, parsed definition or None, load error or None)
LoadedDefinition = Tuple[Path, Any, Optional[str]]


class PublishError(Exception):
    """A service error while publishing one definition."""

    def __init__(self, path: Path, name: str, cause: BaseException):
        super().__init__(f"{type(cause).__name__}: {cause}")
        self.path = path
        self.name = name


# ---------------------------------------------------------------------------
# Loading and validation
# ---------------------------------------------------------------------------

def _definition_files(folder: Path) -> List[Path]:
    return sorted(
        (p for p in folder.iterdir() if p.is_file() and p.suffix.lower() in DEFINITION_SUFFIXES),
        key=lambda p: p.name,
    )


def _read_definition(path: Path) -> LoadedDefinition:
    try:
        # utf-8-sig: a byte order mark (written by some Windows editors) is skipped
        text = path.read_text(encoding="utf-8-sig")
    except (OSError, UnicodeDecodeError) as error:
        return path, None, f"cannot read file ({type(error).__name__})"
    try:
        if path.suffix.lower() == ".json":
            return path, json.loads(text), None
        return path, yaml.safe_load(text), None
    except json.JSONDecodeError as error:
        return path, None, f"cannot parse JSON: {error}"
    except yaml.YAMLError as error:
        problem = str(error).strip().splitlines()[0] if str(error).strip() else "invalid YAML"
        return path, None, f"cannot parse YAML: {problem}"


def load_definitions(paths: Sequence[str]) -> List[LoadedDefinition]:
    """Read definition files from files and folders (folders without recursion, in name order)."""
    loaded: List[LoadedDefinition] = []
    seen = set()
    for raw in paths:
        path = Path(raw)
        if not path.exists():
            loaded.append((path, None, "path not found"))
            continue
        if path.is_dir():
            files = _definition_files(path)
            if not files:
                loaded.append((path, None, "no definition files (.yaml, .yml, .json) found"))
                continue
        elif path.suffix.lower() in DEFINITION_SUFFIXES:
            files = [path]
        else:
            loaded.append((path, None, "unsupported file type (use .yaml, .yml, or .json)"))
            continue
        for file in files:
            key = file.resolve()
            if key in seen:
                continue
            seen.add(key)
            loaded.append(_read_definition(file))
    return loaded


def _validate_output_schema(output_schema: Any) -> List[str]:
    if not isinstance(output_schema, dict):
        return ["'output_schema' must be a mapping with 'name' and 'schema'"]
    errors = [f"'output_schema' has unknown key '{key}'" for key in output_schema if key not in OUTPUT_SCHEMA_KEYS]

    name = output_schema.get("name")
    if name is None:
        errors.append("missing required key 'output_schema.name'")
    elif not isinstance(name, str) or not SCHEMA_NAME_RE.fullmatch(name):
        errors.append("'output_schema.name' must be 1-64 letters, digits, underscores, or hyphens")

    schema = output_schema.get("schema")
    if schema is None:
        errors.append("missing required key 'output_schema.schema'")
    elif not isinstance(schema, dict):
        errors.append("'output_schema.schema' must be a JSON schema object")
    else:
        try:
            validator_for(schema).check_schema(schema)
        except SchemaError as error:
            errors.append(f"'output_schema.schema' is not a valid JSON schema: {error.message}")
        except Exception as error:
            # For example a '$schema' that is not a string: validator_for fails before the check
            errors.append(f"'output_schema.schema' is not a valid JSON schema ({type(error).__name__})")

    if output_schema.get("strict") is not None and not isinstance(output_schema["strict"], bool):
        errors.append("'output_schema.strict' must be true or false")
    if output_schema.get("description") is not None and not isinstance(output_schema["description"], str):
        errors.append("'output_schema.description' must be a string")
    return errors


def validate_definition(definition: Any) -> List[str]:
    """Return the reasons a definition is invalid; an empty list means valid."""
    if not isinstance(definition, dict):
        return ["definition must be a mapping of keys to values"]

    errors = [f"unknown key '{key}'" for key in definition if key not in ALLOWED_KEYS]

    name = definition.get("name")
    if name is None:
        errors.append("missing required key 'name'")
    elif not isinstance(name, str) or not AGENT_NAME_RE.fullmatch(name):
        errors.append(
            "'name' must be 1-63 letters, digits, or hyphens, starting and ending with a letter or digit"
        )

    model = definition.get("model")
    if model is None:
        errors.append("missing required key 'model'")
    elif not isinstance(model, str) or not model.strip():
        errors.append("'model' must be a non-empty string (deployment name or '<connection>/<deployment>')")

    instructions = definition.get("instructions")
    if instructions is None:
        errors.append("missing required key 'instructions'")
    elif not isinstance(instructions, str) or not instructions.strip():
        errors.append("'instructions' must be a non-empty string")

    if definition.get("description") is not None and not isinstance(definition["description"], str):
        errors.append("'description' must be a string")

    if definition.get("output_schema") is not None:
        errors.extend(_validate_output_schema(definition["output_schema"]))

    tools = definition.get("tools")
    if tools is not None:
        if not isinstance(tools, list):
            errors.append("'tools' must be a list of tool definitions")
        else:
            errors.extend(f"'tools[{i}]' must be a mapping" for i, tool in enumerate(tools) if not isinstance(tool, dict))
    return errors


# ---------------------------------------------------------------------------
# Publishing
# ---------------------------------------------------------------------------

def build_definition(definition: Dict[str, Any]) -> PromptAgentDefinition:
    """Build the prompt agent definition of the service from a validated definition file."""
    kwargs: Dict[str, Any] = {"model": definition["model"], "instructions": definition["instructions"]}

    output_schema = definition.get("output_schema")
    if output_schema is not None:
        format_kwargs: Dict[str, Any] = {"name": output_schema["name"], "schema": output_schema["schema"]}
        for key in ("strict", "description"):
            if output_schema.get(key) is not None:
                format_kwargs[key] = output_schema[key]
        kwargs["text"] = PromptAgentDefinitionTextOptions(format=TextResponseFormatJsonSchema(**format_kwargs))

    if definition.get("tools") is not None:
        kwargs["tools"] = definition["tools"]  # passed through unchanged
    return PromptAgentDefinition(**kwargs)


def _close_quietly(resource: Any) -> None:
    try:
        resource.close()
    except Exception:
        pass


def publish(endpoint: str, definitions: Sequence[Tuple[Path, Dict[str, Any]]]) -> List[Tuple[str, str]]:
    """Create one new agent version per definition; stops at the first service error."""
    published: List[Tuple[str, str]] = []
    credential = DefaultAzureCredential()
    client = AIProjectClient(endpoint=endpoint, credential=credential)
    try:
        for path, definition in definitions:
            kwargs: Dict[str, Any] = {
                "agent_name": definition["name"],
                "definition": build_definition(definition),
            }
            if definition.get("description") is not None:
                kwargs["description"] = definition["description"]
            try:
                details = client.agents.create_version(**kwargs)
            except Exception as error:
                raise PublishError(path, definition["name"], error) from None
            name = getattr(details, "name", None) or definition["name"]
            version = str(details.version)
            published.append((name, version))
            print(f"published {name} version {version}", flush=True)
    finally:
        _close_quietly(client)
        _close_quietly(credential)
    return published


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------

def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="publish_foundry_agents.py",
        description="Publish Foundry prompt agent definition files (YAML or JSON) as new agent versions.",
    )
    parser.add_argument(
        "--definitions",
        nargs="+",
        required=True,
        metavar="PATH",
        help="definition files or folders (folders: .yaml, .yml, .json files, not recursive, in name order)",
    )
    parser.add_argument(
        "--project-endpoint",
        help="Foundry project endpoint, https://<account>.services.ai.azure.com/api/projects/<project> "
        "(required unless --dry-run)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="validate the definitions offline: create no client or credential and call no service",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)

    if not args.dry_run and not args.project_endpoint:
        parser.error("--project-endpoint is required unless --dry-run is set")
    if args.project_endpoint and not args.project_endpoint.lower().startswith("https://"):
        parser.error("--project-endpoint must start with https://")

    # Validate every file before any service call
    loaded = load_definitions(args.definitions)
    valid: List[Tuple[Path, Dict[str, Any]]] = []
    invalid = 0
    for path, definition, load_error in loaded:
        if load_error:
            reasons = [load_error]
        else:
            try:
                reasons = validate_definition(definition)
            except Exception as error:
                # An unexpected failure on one file is reported for that file; the others are still checked
                reasons = [f"definition could not be validated ({type(error).__name__})"]
        if reasons:
            invalid += 1
            for reason in reasons:
                print(f"invalid {path}: {reason}", file=sys.stderr)
        else:
            valid.append((path, definition))

    if invalid:
        print(f"{invalid} of {len(loaded)} definition file(s) invalid; nothing was published", file=sys.stderr)
        return 1

    if args.dry_run:
        for path, definition in valid:
            print(f"valid {definition['name']} ({path})")
        return 0

    try:
        publish(args.project_endpoint, valid)
    except PublishError as error:
        print(f"error publishing {error.path} (agent {error.name}): {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
