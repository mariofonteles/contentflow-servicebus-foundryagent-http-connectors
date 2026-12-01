#!/usr/bin/env python3
"""Send a JSON file as one message to an Azure Service Bus queue (for testing event-driven pipelines).

The file must hold valid JSON; it is sent exactly as written (content type application/json), so
the pipeline under test receives what is in the file. The message ID, correlation ID, session ID and
subject are optional. With --count the same body is sent several times, each with its own message ID
(`<message-id>-<n>` when --message-id is given, otherwise a new UUID each time).

Authentication uses the default Azure credential (Azure CLI login, environment, or managed
identity). The identity needs the "Azure Service Bus Data Sender" role on the queue. No key or
connection string is used.

Usage (from the repository root, using the library environment):

    uv run --project contentflow-lib python infra/scripts/send_service_bus_message.py \\
        --namespace example-namespace --queue events-in \\
        --file contentflow-lib/samples/47-event-triage/sample-event.json \\
        --message-id EVT-20260101-0001 --correlation-id EVT-20260101-0001 --dry-run

Remove --dry-run to send. A dry run validates the file and prints the message properties and the
body size only (never the body); it creates no credential and no client and contacts no service.

Namespace: --namespace, or the SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE environment variable. A short
name (`example-namespace`), a host name (`example-namespace.servicebus.windows.net`), and an
`sb://` or `https://` address are accepted.

Exit codes: 0 success, 1 invalid file or service error, 2 usage error.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import uuid
from pathlib import Path
from typing import Any, List, Optional, Sequence

from azure.identity import DefaultAzureCredential
from azure.servicebus import ServiceBusClient, ServiceBusMessage

NAMESPACE_ENVIRONMENT_VARIABLE = "SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE"
DEFAULT_NAMESPACE_SUFFIX = ".servicebus.windows.net"
CONTENT_TYPE = "application/json"
ID_MAX_LENGTH = 128  # Service Bus limit for message, correlation, and session IDs
MAX_COUNT = 1000
NAMESPACE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9.-]*$")


class SendError(Exception):
    """A service error while sending one message; the message ID is kept for the report."""

    def __init__(self, message_id: str, cause: BaseException):
        super().__init__(f"{type(cause).__name__}: {_first_line(cause)}")
        self.message_id = message_id


def _first_line(error: BaseException) -> str:
    text = str(error).strip().splitlines()[0] if str(error).strip() else ""
    return text[:300]


# ---------------------------------------------------------------------------
# Input and message construction (no network)
# ---------------------------------------------------------------------------

def normalize_namespace(raw: str) -> str:
    """Return the fully qualified namespace host; raises ValueError for text that cannot be one."""
    text = raw.strip()
    for prefix in ("sb://", "https://"):
        if text.lower().startswith(prefix):
            text = text[len(prefix):]
            break
    text = text.rstrip("/")
    if not NAMESPACE_RE.fullmatch(text):
        raise ValueError("the namespace must be a namespace name or a host name")
    if "." not in text:
        text += DEFAULT_NAMESPACE_SUFFIX
    return text


def read_json_text(path: Path) -> str:
    """The text of a JSON file, unchanged (a byte order mark is dropped). Raises ValueError with a safe message."""
    try:
        text = path.read_bytes().decode("utf-8-sig")
    except OSError as error:
        raise ValueError(f"cannot read {path} ({type(error).__name__})") from None
    except UnicodeDecodeError:
        raise ValueError(f"cannot read {path} as UTF-8 text") from None
    try:
        json.loads(text)
    except json.JSONDecodeError as error:
        # Position only: the content is never echoed
        raise ValueError(f"invalid JSON in {path}: {error.msg} at line {error.lineno} column {error.colno}") from None
    except (RecursionError, ValueError):
        raise ValueError(f"invalid JSON in {path}") from None
    return text


def build_message(
    body_text: str,
    *,
    message_id: Optional[str] = None,
    correlation_id: Optional[str] = None,
    session_id: Optional[str] = None,
    subject: Optional[str] = None,
) -> ServiceBusMessage:
    """One message with the JSON text as its body."""
    return ServiceBusMessage(
        body_text,
        content_type=CONTENT_TYPE,
        message_id=message_id or str(uuid.uuid4()),
        correlation_id=correlation_id,
        session_id=session_id,
        subject=subject,
    )


def message_ids(base: Optional[str], count: int) -> List[str]:
    """The message IDs of the sends: the given ID as is for one message, `<id>-<n>` for several, or new UUIDs."""
    if base is None:
        return [str(uuid.uuid4()) for _ in range(count)]
    if count == 1:
        return [base]
    return [f"{base}-{index}" for index in range(1, count + 1)]


# ---------------------------------------------------------------------------
# Sending
# ---------------------------------------------------------------------------

def _close_quietly(resource: Any) -> None:
    if resource is None:
        return
    try:
        resource.close()
    except Exception:
        pass


def send(namespace: str, queue: str, messages: Sequence[ServiceBusMessage]) -> None:
    """Send the messages one by one with the default Azure credential; stops at the first service error."""
    credential = DefaultAzureCredential()
    client = None
    sender = None
    try:
        client = ServiceBusClient(fully_qualified_namespace=namespace, credential=credential)
        sender = client.get_queue_sender(queue_name=queue)
        for index, message in enumerate(messages, start=1):
            try:
                sender.send_messages(message)
            except Exception as error:
                raise SendError(message.message_id, error) from None
            print(f"sent message {message.message_id} ({index} of {len(messages)})", flush=True)
    finally:
        _close_quietly(sender)
        _close_quietly(client)
        _close_quietly(credential)


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------

def _count(value: str) -> int:
    try:
        count = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("must be a whole number") from None
    if not 1 <= count <= MAX_COUNT:
        raise argparse.ArgumentTypeError(f"must be between 1 and {MAX_COUNT}")
    return count


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="send_service_bus_message.py",
        description="Send a JSON file as one message to an Azure Service Bus queue, authenticating with the "
        "default Azure credential (Microsoft Entra).",
    )
    parser.add_argument(
        "--namespace",
        help=f"Service Bus namespace (name or host name; default: ${NAMESPACE_ENVIRONMENT_VARIABLE}); required unless --dry-run",
    )
    parser.add_argument("--queue", required=True, help="queue to send to")
    parser.add_argument("--file", required=True, metavar="PATH", help="JSON file; its text is the message body")
    parser.add_argument("--message-id", help="message ID (with --count above 1: the prefix of '<id>-<n>'); default: a new UUID")
    parser.add_argument("--correlation-id", help="correlation ID")
    parser.add_argument("--session-id", help="session ID (the queue must have sessions enabled)")
    parser.add_argument("--subject", help="message subject (label)")
    parser.add_argument("--count", type=_count, default=1, help=f"send the body this many times, 1-{MAX_COUNT} (default: 1)")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="validate the file and print the message properties only: create no credential or client, send nothing",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)

    if not args.queue.strip():
        parser.error("--queue must not be blank")
    for option, value in (
        ("--message-id", args.message_id),
        ("--session-id", args.session_id),
        ("--correlation-id", args.correlation_id),
    ):
        if value is not None and not value.strip():
            parser.error(f"{option} must not be blank")
        if value is not None and len(value) > ID_MAX_LENGTH:
            parser.error(f"{option} must have at most {ID_MAX_LENGTH} characters")

    ids = message_ids(args.message_id, args.count)
    if max(len(message_id) for message_id in ids) > ID_MAX_LENGTH:
        parser.error(f"--message-id with --count must give message IDs of at most {ID_MAX_LENGTH} characters")

    raw_namespace = args.namespace or os.environ.get(NAMESPACE_ENVIRONMENT_VARIABLE)
    namespace: Optional[str] = None
    if raw_namespace:
        try:
            namespace = normalize_namespace(raw_namespace)
        except ValueError as error:
            parser.error(str(error))  # the message never repeats the value
    elif not args.dry_run:
        parser.error(f"--namespace (or {NAMESPACE_ENVIRONMENT_VARIABLE}) is required unless --dry-run is set")

    # Validate the file before any service call
    try:
        body_text = read_json_text(Path(args.file))
    except ValueError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1

    messages = [
        build_message(
            body_text,
            message_id=message_id,
            correlation_id=args.correlation_id,
            session_id=args.session_id,
            subject=args.subject,
        )
        for message_id in ids
    ]

    if args.dry_run:
        size = len(body_text.encode("utf-8"))
        print("dry run: nothing was sent")
        print(f"namespace: {namespace or '(not set)'}")
        print(f"queue: {args.queue}")
        for index, message in enumerate(messages, start=1):
            print(
                f"message {index}: id={message.message_id} correlation_id={message.correlation_id or '-'} "
                f"session_id={message.session_id or '-'} subject={message.subject or '-'} "
                f"content_type={message.content_type} body={size} bytes"
            )
        return 0

    try:
        send(namespace, args.queue, messages)
    except SendError as error:
        print(f"error sending message {error.message_id} to queue {args.queue}: {error}", file=sys.stderr)
        return 1
    except Exception as error:
        print(f"error connecting to queue {args.queue}: {type(error).__name__}: {_first_line(error)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
