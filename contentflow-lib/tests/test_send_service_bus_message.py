"""Unit tests for infra/scripts/send_service_bus_message.py.

The script is loaded from its file (it is not part of the library package). The Service Bus client
and the credential are patched on the loaded module, so no test calls a real Azure endpoint. The
message objects are the real SDK message class, built locally.
"""

import codecs
import importlib.util
import json
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

SCRIPT_PATH = Path(__file__).resolve().parents[2] / "infra" / "scripts" / "send_service_bus_message.py"
NAMESPACE = "example-namespace.servicebus.windows.net"
QUEUE = "events-in"

# Whitespace and non-ASCII characters on purpose: the body must reach the queue exactly as written.
EVENT_TEXT = '{\n  "id": "EVT-1",\n  "title": "Sign-in from b\u00fcro network",\n  "ips": ["203.0.113.24"]\n}\n'


@pytest.fixture
def script():
    spec = importlib.util.spec_from_file_location("send_service_bus_message", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch):
    monkeypatch.delenv("SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE", raising=False)


@pytest.fixture
def sdk(script, monkeypatch):
    """Patch the Service Bus client class and the credential class on the loaded script."""
    sender = MagicMock(name="sender")
    client = MagicMock(name="client")
    client.get_queue_sender.return_value = sender
    credential = MagicMock(name="credential")
    client_class = MagicMock(name="ServiceBusClient", return_value=client)
    credential_class = MagicMock(name="DefaultAzureCredential", return_value=credential)
    monkeypatch.setattr(script, "ServiceBusClient", client_class)
    monkeypatch.setattr(script, "DefaultAzureCredential", credential_class)
    return SimpleNamespace(
        sender=sender, client=client, credential=credential, client_class=client_class, credential_class=credential_class
    )


@pytest.fixture
def event_file(tmp_path):
    path = tmp_path / "event.json"
    path.write_bytes(EVENT_TEXT.encode("utf-8"))
    return path


def _sent(sdk):
    """The messages passed to the sender, in order."""
    return [call.args[0] for call in sdk.sender.send_messages.call_args_list]


def _body(message) -> bytes:
    return b"".join(message.body)


# ---------------------------------------------------------------------------
# One message with Microsoft Entra authentication
# ---------------------------------------------------------------------------

def test_sends_one_message_with_the_properties_and_the_body_unchanged(script, sdk, event_file, capsys):
    exit_code = script.main(
        [
            "--namespace", NAMESPACE,
            "--queue", QUEUE,
            "--file", str(event_file),
            "--message-id", "EVT-1-v1",
            "--correlation-id", "EVT-1",
            "--session-id", "session-a",
            "--subject", "security-event",
        ]
    )

    out = capsys.readouterr().out
    assert exit_code == 0
    # Default Azure credential (Microsoft Entra), namespace, and queue
    sdk.credential_class.assert_called_once_with()
    sdk.client_class.assert_called_once_with(fully_qualified_namespace=NAMESPACE, credential=sdk.credential)
    sdk.client.get_queue_sender.assert_called_once_with(queue_name=QUEUE)

    (message,) = _sent(sdk)
    assert message.message_id == "EVT-1-v1"
    assert message.correlation_id == "EVT-1"
    assert message.session_id == "session-a"
    assert message.subject == "security-event"
    assert message.content_type == "application/json"
    assert _body(message) == EVENT_TEXT.encode("utf-8")  # the JSON text, byte for byte
    assert json.loads(_body(message))["title"] == "Sign-in from b\u00fcro network"
    assert "EVT-1-v1" in out
    assert EVENT_TEXT.strip() not in out  # the body is not echoed

    # Resources are released
    sdk.sender.close.assert_called_once()
    sdk.client.close.assert_called_once()
    sdk.credential.close.assert_called_once()


def test_optional_properties_are_left_unset_and_the_message_id_is_generated(script, sdk, event_file):
    assert script.main(["--namespace", NAMESPACE, "--queue", QUEUE, "--file", str(event_file)]) == 0

    (message,) = _sent(sdk)
    assert message.correlation_id is None and message.session_id is None and message.subject is None
    assert message.content_type == "application/json"
    uuid.UUID(message.message_id)  # a generated id is a UUID


def test_a_byte_order_mark_is_not_sent(script, sdk, tmp_path):
    path = tmp_path / "bom.json"
    path.write_bytes(codecs.BOM_UTF8 + b'{"id": "EVT-2"}')
    assert script.main(["--namespace", NAMESPACE, "--queue", QUEUE, "--file", str(path)]) == 0
    assert _body(_sent(sdk)[0]) == b'{"id": "EVT-2"}'


def test_build_message_is_a_pure_function(script):
    message = script.build_message(EVENT_TEXT, message_id="m", correlation_id="c", session_id="s", subject="t")
    assert (message.message_id, message.correlation_id, message.session_id, message.subject) == ("m", "c", "s", "t")
    assert _body(message) == EVENT_TEXT.encode("utf-8")


# ---------------------------------------------------------------------------
# Namespace
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "given, expected",
    [
        ("example-namespace", "example-namespace.servicebus.windows.net"),
        (NAMESPACE, NAMESPACE),
        ("sb://" + NAMESPACE + "/", NAMESPACE),
        ("https://" + NAMESPACE, NAMESPACE),
        ("  " + NAMESPACE + "  ", NAMESPACE),
    ],
)
def test_namespace_forms_are_normalized(script, sdk, event_file, given, expected):
    assert script.main(["--namespace", given, "--queue", QUEUE, "--file", str(event_file)]) == 0
    sdk.client_class.assert_called_once_with(fully_qualified_namespace=expected, credential=sdk.credential)


def test_namespace_can_come_from_the_environment(script, sdk, event_file, monkeypatch):
    monkeypatch.setenv("SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE", NAMESPACE)
    assert script.main(["--queue", QUEUE, "--file", str(event_file)]) == 0
    sdk.client_class.assert_called_once_with(fully_qualified_namespace=NAMESPACE, credential=sdk.credential)


def test_namespace_is_required_to_send(script, sdk, event_file, capsys):
    with pytest.raises(SystemExit) as excinfo:
        script.main(["--queue", QUEUE, "--file", str(event_file)])
    assert excinfo.value.code == 2
    assert "--namespace" in capsys.readouterr().err
    sdk.client_class.assert_not_called()
    sdk.credential_class.assert_not_called()


@pytest.mark.parametrize("bad", ["ftp://example.test", "name with spaces", "a/b", "user:pw@host"])
def test_unusable_namespaces_are_refused(script, sdk, event_file, bad):
    with pytest.raises(SystemExit) as excinfo:
        script.main(["--namespace", bad, "--queue", QUEUE, "--file", str(event_file)])
    assert excinfo.value.code == 2
    sdk.client_class.assert_not_called()


# ---------------------------------------------------------------------------
# Invalid input
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("content", ["{not json", "", "   \n", '{"a": 1} trailing', "[1, 2"], ids=["garbage", "empty", "blank", "trailing", "truncated"])
def test_invalid_json_exits_nonzero_and_sends_nothing(script, sdk, tmp_path, capsys, content):
    path = tmp_path / "bad.json"
    path.write_text(content, encoding="utf-8")

    exit_code = script.main(["--namespace", NAMESPACE, "--queue", QUEUE, "--file", str(path)])

    captured = capsys.readouterr()
    assert exit_code != 0
    assert "bad.json" in captured.err and "JSON" in captured.err
    sdk.credential_class.assert_not_called()
    sdk.client_class.assert_not_called()
    sdk.sender.send_messages.assert_not_called()


def test_invalid_json_never_echoes_the_content(script, sdk, tmp_path, capsys):
    path = tmp_path / "bad.json"
    path.write_text('{"secret-looking-value": nope}', encoding="utf-8")
    assert script.main(["--namespace", NAMESPACE, "--queue", QUEUE, "--file", str(path)]) == 1
    captured = capsys.readouterr()
    assert "secret-looking-value" not in captured.err + captured.out


def test_missing_file_and_non_utf8_file_are_reported(script, sdk, tmp_path, capsys):
    assert script.main(["--namespace", NAMESPACE, "--queue", QUEUE, "--file", str(tmp_path / "absent.json")]) == 1
    assert "absent.json" in capsys.readouterr().err
    binary = tmp_path / "binary.json"
    binary.write_bytes(b"\xff\xfe\x00\x00")
    assert script.main(["--namespace", NAMESPACE, "--queue", QUEUE, "--file", str(binary)]) == 1
    sdk.client_class.assert_not_called()


@pytest.mark.parametrize(
    "extra",
    [["--message-id", "m" * 129], ["--session-id", "s" * 129], ["--correlation-id", "c" * 129], ["--count", "0"], ["--count", "1001"], ["--count", "x"], ["--queue", ""]],
    ids=["long-message-id", "long-session-id", "long-correlation-id", "zero-count", "huge-count", "text-count", "empty-queue"],
)
def test_usage_errors_exit_2_before_any_call(script, sdk, event_file, extra):
    argv = ["--namespace", NAMESPACE, "--queue", QUEUE, "--file", str(event_file)] + extra
    with pytest.raises(SystemExit) as excinfo:
        script.main(argv)
    assert excinfo.value.code == 2
    sdk.client_class.assert_not_called()
    sdk.credential_class.assert_not_called()


# ---------------------------------------------------------------------------
# Dry run
# ---------------------------------------------------------------------------

def test_dry_run_prints_the_metadata_only_and_sends_nothing(script, sdk, event_file, capsys):
    exit_code = script.main(
        [
            "--queue", QUEUE,
            "--file", str(event_file),
            "--message-id", "EVT-1-v1",
            "--correlation-id", "EVT-1",
            "--session-id", "session-a",
            "--subject", "security-event",
            "--dry-run",
        ]
    )

    out = capsys.readouterr().out
    assert exit_code == 0
    for expected in (QUEUE, "EVT-1-v1", "EVT-1", "session-a", "security-event", "application/json", f"{len(EVENT_TEXT.encode('utf-8'))} bytes"):
        assert expected in out
    assert "title" not in out and "203.0.113.24" not in out  # no body content
    assert "dry run" in out.lower()
    sdk.credential_class.assert_not_called()
    sdk.client_class.assert_not_called()
    sdk.sender.send_messages.assert_not_called()


def test_dry_run_still_validates_the_json(script, sdk, tmp_path, capsys):
    path = tmp_path / "bad.json"
    path.write_text("{oops", encoding="utf-8")
    assert script.main(["--queue", QUEUE, "--file", str(path), "--dry-run"]) == 1
    assert "JSON" in capsys.readouterr().err
    sdk.client_class.assert_not_called()


def test_dry_run_shows_the_namespace_when_it_is_given(script, sdk, event_file, capsys):
    assert script.main(["--namespace", "example-namespace", "--queue", QUEUE, "--file", str(event_file), "--dry-run"]) == 0
    assert NAMESPACE in capsys.readouterr().out


# ---------------------------------------------------------------------------
# Repeated sends
# ---------------------------------------------------------------------------

def test_count_sends_that_many_messages_with_distinct_ids_derived_from_the_message_id(script, sdk, event_file):
    assert script.main(["--namespace", NAMESPACE, "--queue", QUEUE, "--file", str(event_file), "--message-id", "load", "--count", "3"]) == 0

    messages = _sent(sdk)
    assert [m.message_id for m in messages] == ["load-1", "load-2", "load-3"]
    assert all(_body(m) == EVENT_TEXT.encode("utf-8") for m in messages)
    # One client for all of them
    sdk.client_class.assert_called_once()


def test_count_without_a_message_id_generates_a_distinct_id_for_each(script, sdk, event_file):
    assert script.main(["--namespace", NAMESPACE, "--queue", QUEUE, "--file", str(event_file), "--count", "4"]) == 0
    ids = [m.message_id for m in _sent(sdk)]
    assert len(ids) == 4 and len(set(ids)) == 4


def test_count_keeps_the_other_properties_on_every_message(script, sdk, event_file):
    script.main(
        ["--namespace", NAMESPACE, "--queue", QUEUE, "--file", str(event_file), "--count", "2", "--correlation-id", "c", "--session-id", "s", "--subject", "t"]
    )
    for message in _sent(sdk):
        assert (message.correlation_id, message.session_id, message.subject) == ("c", "s", "t")


def test_a_single_send_uses_the_message_id_as_given(script, sdk, event_file):
    script.main(["--namespace", NAMESPACE, "--queue", QUEUE, "--file", str(event_file), "--message-id", "exact", "--count", "1"])
    assert _sent(sdk)[0].message_id == "exact"


def test_dry_run_with_count_lists_the_ids_without_sending(script, sdk, event_file, capsys):
    assert script.main(["--queue", QUEUE, "--file", str(event_file), "--message-id", "load", "--count", "2", "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "load-1" in out and "load-2" in out
    sdk.client_class.assert_not_called()


# ---------------------------------------------------------------------------
# Service errors
# ---------------------------------------------------------------------------

def test_service_error_stops_at_that_message_and_exits_nonzero(script, sdk, event_file, capsys):
    calls = {"n": 0}

    def flaky(message):
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("entity not found")

    sdk.sender.send_messages.side_effect = flaky

    exit_code = script.main(["--namespace", NAMESPACE, "--queue", QUEUE, "--file", str(event_file), "--count", "3", "--message-id", "m"])

    captured = capsys.readouterr()
    assert exit_code == 1
    assert calls["n"] == 2  # the third message is not attempted
    assert "m-1" in captured.out and "m-3" not in captured.out
    assert "RuntimeError" in captured.err and "m-2" in captured.err
    # Resources are released even on failure
    sdk.sender.close.assert_called_once()
    sdk.client.close.assert_called_once()
    sdk.credential.close.assert_called_once()


def test_credential_failure_is_reported_and_resources_are_released(script, sdk, event_file, capsys):
    sdk.client_class.side_effect = RuntimeError("cannot create client")
    assert script.main(["--namespace", NAMESPACE, "--queue", QUEUE, "--file", str(event_file)]) == 1
    assert "RuntimeError" in capsys.readouterr().err
    sdk.credential.close.assert_called_once()


def test_help_exits_zero(script, capsys):
    with pytest.raises(SystemExit) as excinfo:
        script.main(["--help"])
    assert excinfo.value.code == 0
    out = capsys.readouterr().out
    for option in ("--namespace", "--queue", "--file", "--message-id", "--correlation-id", "--session-id", "--subject", "--count", "--dry-run"):
        assert option in out
