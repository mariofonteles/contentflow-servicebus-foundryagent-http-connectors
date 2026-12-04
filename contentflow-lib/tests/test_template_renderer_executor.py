"""Unit tests for TemplateRendererExecutor.

Only synthetic values are used: ``example.com`` / ``example.net`` /
``example.org`` domains and documentation IPv4 ranges (192.0.2.0/24,
198.51.100.0/24).
"""

import builtins
import copy
import logging
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from contentflow.models import Content, ContentIdentifier
from contentflow.executors.executor_config import ExecutorInstanceConfig
from contentflow.executors.executor_registry import ExecutorRegistry
from contentflow.executors.template_renderer_executor import (
    TemplateRenderError,
    TemplateRendererExecutor,
)

SENTINEL = "Zq9-sentinel-value-Xk4"
BASIC_TEMPLATE = "<h1>{{ title }}</h1><p>Ref {{ content_id }}</p>"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_content(data: dict, canonical_id: str = "item-1") -> Content:
    return Content(
        id=ContentIdentifier(canonical_id=canonical_id, unique_id=canonical_id),
        data=data,
    )


def _settings(**overrides) -> dict:
    """Return minimal valid settings (inline template), merged with overrides."""
    settings = {"template": BASIC_TEMPLATE}
    settings.update(overrides)
    return settings


def _make_ctx() -> MagicMock:
    ctx = MagicMock()
    ctx.send_message = AsyncMock()
    ctx.yield_output = AsyncMock()
    return ctx


async def _run(executor: TemplateRendererExecutor, content: Content) -> Content:
    return await executor.process_input(content, _make_ctx())


# ---------------------------------------------------------------------------
# Scenario 1 - render from content fields
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_renders_content_fields_and_content_id():
    executor = TemplateRendererExecutor(id="t", settings=_settings())
    original = {"title": "Suspicious sign-in", "severity": "high", "tags": ["a"]}
    content = _make_content(copy.deepcopy(original))

    result = await _run(executor, content)

    assert result.data["rendered"] == "<h1>Suspicious sign-in</h1><p>Ref item-1</p>"
    unchanged = {k: v for k, v in result.data.items() if k != "rendered"}
    assert unchanged == original
    assert result.executor_logs[-1].status == "completed"


@pytest.mark.asyncio
async def test_output_field_supports_dot_notation():
    executor = TemplateRendererExecutor(
        id="t", settings=_settings(output_field="email.body")
    )
    content = _make_content({"title": "T", "email": {"subject": "S"}})

    result = await _run(executor, content)

    assert result.data["email"] == {
        "subject": "S",
        "body": "<h1>T</h1><p>Ref item-1</p>",
    }


@pytest.mark.asyncio
async def test_dot_notation_creates_intermediate_objects():
    executor = TemplateRendererExecutor(
        id="t", settings=_settings(output_field="email.body")
    )
    content = _make_content({"title": "T"})

    result = await _run(executor, content)

    assert result.data["email"] == {"body": "<h1>T</h1><p>Ref item-1</p>"}


@pytest.mark.asyncio
async def test_processes_a_list_of_items():
    executor = TemplateRendererExecutor(id="t", settings=_settings())
    items = [
        _make_content({"title": "A"}, canonical_id="item-1"),
        _make_content({"title": "B"}, canonical_id="item-2"),
    ]

    results = await executor.process_input(items, _make_ctx())

    assert [r.data["rendered"] for r in results] == [
        "<h1>A</h1><p>Ref item-1</p>",
        "<h1>B</h1><p>Ref item-2</p>",
    ]


@pytest.mark.asyncio
async def test_html_escapes_markup_in_values():
    executor = TemplateRendererExecutor(
        id="t",
        settings=_settings(template='<p>{{ a }}</p><a title="{{ b }}">{{ c }}</a>'),
    )
    content = _make_content(
        {"a": "<script>alert(1)</script>", "b": '" onmouseover="x', "c": "R&D <b>"}
    )

    result = await _run(executor, content)
    out = result.data["rendered"]

    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in out
    assert "&#34; onmouseover=&#34;x" in out
    assert "R&amp;D &lt;b&gt;" in out
    assert '<a title="&#34; onmouseover=&#34;x">' in out
    assert "<script" not in out
    assert "<b>" not in out


@pytest.mark.asyncio
async def test_text_format_does_not_escape():
    executor = TemplateRendererExecutor(
        id="t",
        settings=_settings(template="{{ a }}|{{ b }}|{{ c }}", output_format="text"),
    )
    content = _make_content(
        {"a": "<script>alert(1)</script>", "b": '" onmouseover="x', "c": "R&D <b>"}
    )

    result = await _run(executor, content)

    assert result.data["rendered"] == '<script>alert(1)</script>|" onmouseover="x|R&D <b>'


# ---------------------------------------------------------------------------
# Scenario 3 - errors
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_render_failure_stops_pipeline_by_default():
    executor = TemplateRendererExecutor(
        id="t", settings=_settings(template="Line one\n{{ missing }}")
    )
    assert executor.continue_on_error is False
    assert executor.fail_pipeline_on_error is True
    content = _make_content({"title": SENTINEL})

    with pytest.raises(TemplateRenderError) as exc_info:
        await _run(executor, content)

    expected = "Template rendering failed: UndefinedError at template line 2"
    assert str(exc_info.value) == expected
    last_log = content.executor_logs[-1]
    assert last_log.status == "failed"
    assert last_log.errors == [expected]
    assert "rendered" not in content.data
    assert "rendered_error" not in content.data
    assert SENTINEL not in str(exc_info.value)
    assert exc_info.value.__context__ is None
    assert exc_info.value.__cause__ is None


@pytest.mark.asyncio
async def test_lenient_undefined_renders_empty():
    executor = TemplateRendererExecutor(
        id="t", settings=_settings(template="[{{ missing }}]", strict_undefined=False)
    )

    result = await _run(executor, _make_content({"title": "T"}))

    assert result.data["rendered"] == "[]"


@pytest.mark.asyncio
async def test_continue_on_error_sets_null_and_error_field():
    executor = TemplateRendererExecutor(
        id="t",
        settings=_settings(template="{{ missing }}", continue_on_error=True),
    )
    content = _make_content({"title": SENTINEL})

    result = await _run(executor, content)

    assert result.data["rendered"] is None
    error = result.data["rendered_error"]
    assert "UndefinedError" in error
    assert "line 1" in error
    assert SENTINEL not in error
    assert result.executor_logs[-1].status == "completed"


@pytest.mark.asyncio
async def test_error_field_follows_a_dotted_output_field():
    executor = TemplateRendererExecutor(
        id="t",
        settings=_settings(
            template="{{ missing }}", continue_on_error=True, output_field="email.body"
        ),
    )

    result = await _run(executor, _make_content({"title": "T"}))

    assert result.data["email"]["body"] is None
    assert "UndefinedError" in result.data["email"]["body_error"]


@pytest.mark.asyncio
async def test_condition_not_met_passes_item_unchanged():
    executor = TemplateRendererExecutor(
        id="t", settings=_settings(condition="data.severity == 'high'")
    )
    content = _make_content({"title": "T", "severity": "low"})
    ctx = _make_ctx()

    await executor.handle_content(content, ctx)

    ctx.send_message.assert_awaited_once()
    sent = ctx.send_message.await_args.args[0]
    assert sent is content
    assert "rendered" not in sent.data
    assert sent.executor_logs == []


@pytest.mark.asyncio
async def test_condition_met_renders_item():
    executor = TemplateRendererExecutor(
        id="t", settings=_settings(condition="data.severity == 'high'")
    )
    content = _make_content({"title": "T", "severity": "high"})
    ctx = _make_ctx()

    await executor.handle_content(content, ctx)

    sent = ctx.send_message.await_args.args[0]
    assert sent.data["rendered"] == "<h1>T</h1><p>Ref item-1</p>"


# ---------------------------------------------------------------------------
# Initialization
# ---------------------------------------------------------------------------

def test_syntax_error_detected_at_init():
    with pytest.raises(ValueError) as exc_info:
        TemplateRendererExecutor(
            id="t", settings=_settings(template="<p>ok</p>\n{% if x %}no end")
        )

    message = str(exc_info.value)
    assert "template" in message.lower()
    assert "line 2" in message


@pytest.mark.parametrize(
    "overrides, setting_name",
    [
        ({"template": None}, "template"),
        ({"template": "x", "template_file": "a.html", "template_base_dir": "."}, "template_file"),
        ({"output_format": "pdf"}, "output_format"),
        ({"template": None, "template_file": "a.html"}, "template_base_dir"),
        ({"output_field": ""}, "output_field"),
        ({"output_field": ".a"}, "output_field"),
        ({"output_field": "a."}, "output_field"),
        ({"output_field": "a..b"}, "output_field"),
        ({"fail_pipeline_on_error": False, "continue_on_error": False}, "continue_on_error"),
    ],
)
def test_invalid_configuration_rejected(overrides, setting_name):
    with pytest.raises(ValueError, match=setting_name):
        TemplateRendererExecutor(id="t", settings=_settings(**overrides))


def test_fail_pipeline_off_requires_continue_on_error():
    executor = TemplateRendererExecutor(
        id="t",
        settings=_settings(fail_pipeline_on_error=False, continue_on_error=True),
    )
    assert executor.fail_pipeline_on_error is False
    assert executor.continue_on_error is True


@pytest.mark.asyncio
async def test_settings_from_environment_variables(monkeypatch, tmp_path):
    monkeypatch.setenv("TR_TEMPLATE", "{{ title }} / {{ content_id }}")
    monkeypatch.setenv("TR_OUTPUT_FIELD", "email.body")
    monkeypatch.setenv("TR_OUTPUT_FORMAT", "text")
    executor = TemplateRendererExecutor(
        id="t",
        settings={
            "template": "${TR_TEMPLATE}",
            "output_field": "${TR_OUTPUT_FIELD}",
            "output_format": "${TR_OUTPUT_FORMAT}",
        },
    )
    result = await _run(executor, _make_content({"title": "<T>"}))
    assert result.data["email"]["body"] == "<T> / item-1"

    base = tmp_path / "templates"
    (base / "alerts").mkdir(parents=True)
    (base / "alerts" / "incident.html").write_text("<h1>{{ title }}</h1>", encoding="utf-8")
    monkeypatch.setenv("TR_BASE_DIR", str(base))
    monkeypatch.setenv("TR_FILE", "alerts/incident.html")
    file_executor = TemplateRendererExecutor(
        id="t",
        settings={"template_base_dir": "${TR_BASE_DIR}", "template_file": "${TR_FILE}"},
    )
    result = await _run(file_executor, _make_content({"title": "T"}))
    assert result.data["rendered"] == "<h1>T</h1>"


# ---------------------------------------------------------------------------
# Scenario 3 - containment of template and data misuse
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_sandbox_blocks_unsafe_attribute_strict():
    for template in ("{{ title.__class__.__mro__ }}", "{{ title.__class__ }}"):
        executor = TemplateRendererExecutor(id="t", settings=_settings(template=template))
        content = _make_content({"title": "T"})

        with pytest.raises(TemplateRenderError) as exc_info:
            await _run(executor, content)

        assert "SecurityError" in str(exc_info.value)
        assert "rendered" not in content.data


@pytest.mark.asyncio
async def test_sandbox_blocks_unsafe_attribute_lenient():
    executor = TemplateRendererExecutor(
        id="t", settings=_settings(template="{{ title.__class__ }}", strict_undefined=False)
    )

    result = await _run(executor, _make_content({"title": "T"}))

    out = result.data["rendered"]
    assert out == ""
    assert "class" not in out and "str" not in out


@pytest.mark.asyncio
@pytest.mark.parametrize("strict_undefined", [True, False])
async def test_template_cannot_modify_content(strict_undefined):
    executor = TemplateRendererExecutor(
        id="t",
        settings=_settings(
            template="{{ tags.append('x') }}{{ meta.update({'k': 1}) }}",
            strict_undefined=strict_undefined,
        ),
    )
    content = _make_content({"tags": [], "meta": {}})

    with pytest.raises(TemplateRenderError) as exc_info:
        await _run(executor, content)

    assert "SecurityError" in str(exc_info.value)
    assert content.data["tags"] == []
    assert content.data["meta"] == {}
    assert "rendered" not in content.data


@pytest.mark.asyncio
@pytest.mark.parametrize("continue_on_error", [False, True])
async def test_logs_and_errors_exclude_values(caplog, continue_on_error):
    caplog.set_level(logging.DEBUG)
    executor = TemplateRendererExecutor(
        id="t",
        settings=_settings(
            template="{% if ok %}Hello {{ secret }}{% else %}{{ lookup[key] }}{% endif %}",
            debug_mode=True,
            continue_on_error=continue_on_error,
        ),
    )
    ok_item = _make_content({"ok": True, "secret": SENTINEL}, canonical_id="item-ok")
    bad_item = _make_content(
        {"ok": False, "secret": SENTINEL, "lookup": {}, "key": SENTINEL},
        canonical_id="item-bad",
    )

    ok_result = await _run(executor, ok_item)
    assert ok_result.data["rendered"] == f"Hello {SENTINEL}"

    if continue_on_error:
        bad_result = await _run(executor, bad_item)
        assert bad_result.data["rendered"] is None
        assert SENTINEL not in bad_result.data["rendered_error"]
    else:
        with pytest.raises(TemplateRenderError):
            await _run(executor, bad_item)

    for item in (ok_item, bad_item):
        for entry in item.executor_logs:
            assert all(SENTINEL not in error for error in entry.errors)
    assert bad_item.executor_logs[-1].status == ("completed" if continue_on_error else "failed")
    assert SENTINEL not in caplog.text
    assert ok_result.data["rendered"] not in caplog.text
    assert "Hello" not in caplog.text


@pytest.mark.asyncio
async def test_error_field_write_failure_is_sanitized(caplog):
    caplog.set_level(logging.DEBUG)
    executor = TemplateRendererExecutor(
        id="t",
        settings=_settings(
            template="{{ missing }}", continue_on_error=True, output_field="email.body"
        ),
    )
    content = _make_content({"email": SENTINEL})

    with pytest.raises(TemplateRenderError) as exc_info:
        await _run(executor, content)

    message = str(exc_info.value)
    assert message == "Template rendering failed: UndefinedError at template line 1"
    assert content.executor_logs[-1].status == "failed"
    assert content.executor_logs[-1].errors == [message]
    assert content.data == {"email": SENTINEL}
    assert SENTINEL not in caplog.text
    assert exc_info.value.__context__ is None
    assert exc_info.value.__cause__ is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "settings, data",
    [
        # Engine message quotes the sentinel key.
        ({"template": "{{ lookup[key] }}"}, {"lookup": {}, "key": SENTINEL}),
        # Unsafe attribute (security error).
        ({"template": "{{ title.__class__.__mro__ }}"}, {"title": SENTINEL}),
        # The error field cannot be written either.
        (
            {"template": "{{ missing }}", "continue_on_error": True, "output_field": "email.body"},
            {"email": SENTINEL},
        ),
        # The output field cannot be written after a successful render.
        ({"template": "ok", "output_field": "email.body"}, {"email": SENTINEL}),
    ],
)
async def test_sanitized_errors_carry_no_original_exception(settings, data):
    executor = TemplateRendererExecutor(id="t", settings=_settings(**settings))

    with pytest.raises(TemplateRenderError) as exc_info:
        await _run(executor, _make_content(dict(data)))

    error = exc_info.value
    assert error.__context__ is None
    assert error.__cause__ is None
    assert SENTINEL not in str(error)
    # No traceback frame belongs to the template engine or holds its error.
    frames = []
    tb = error.__traceback__
    while tb is not None:
        frames.append(tb.tb_frame.f_code.co_filename)
        tb = tb.tb_next
    assert not any("jinja2" in name for name in frames)


@pytest.mark.asyncio
@pytest.mark.parametrize("continue_on_error", [False, True])
async def test_render_timeout_follows_the_render_error_path(continue_on_error):
    executor = TemplateRendererExecutor(
        id="t", settings=_settings(timeout_secs=2, continue_on_error=continue_on_error)
    )
    assert executor._render_timeout() == pytest.approx(1.8)

    def slow_render(context):
        time.sleep(2.6)  # longer than the item timeout; the thread finishes in the background
        return SENTINEL

    executor._template = SimpleNamespace(render=slow_render)
    content = _make_content({"title": "T"})
    message = "Template rendering failed: TimeoutError"

    if continue_on_error:
        result = await _run(executor, content)
        assert result.data["rendered"] is None
        assert result.data["rendered_error"] == message
        assert result.executor_logs[-1].status == "completed"
    else:
        with pytest.raises(TemplateRenderError) as exc_info:
            await _run(executor, content)
        # The internal timeout fired first: a sanitized render error, not the
        # bare TimeoutError of the item-level wait.
        assert str(exc_info.value) == message
        assert exc_info.value.__context__ is None
        assert content.executor_logs[-1].status == "failed"
        assert content.executor_logs[-1].errors == [message]
        assert "rendered" not in content.data


def test_render_timeout_is_slightly_shorter_than_timeout_secs():
    for timeout_secs, expected in [(300, 299.0), (10, 9.0), (1, 0.9)]:
        executor = TemplateRendererExecutor(id="t", settings=_settings(timeout_secs=timeout_secs))
        assert executor._render_timeout() == pytest.approx(expected)
        assert executor._render_timeout() < timeout_secs


def test_extensions_disabled():
    with pytest.raises(ValueError, match="unknown tag"):
        TemplateRendererExecutor(
            id="t", settings=_settings(template="{% do items.append(1) %}")
        )


@pytest.mark.asyncio
async def test_inline_template_cannot_include(tmp_path, monkeypatch):
    (tmp_path / "other.html").write_text("INCLUDED", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    executor = TemplateRendererExecutor(
        id="t", settings=_settings(template="{% include 'other.html' %}")
    )
    content = _make_content({"title": "T"})

    with pytest.raises(TemplateRenderError):
        await _run(executor, content)

    assert content.executor_logs[-1].status == "failed"
    assert "rendered" not in content.data
    assert "INCLUDED" not in str(content.executor_logs[-1].errors)


# ---------------------------------------------------------------------------
# Scenario 4 - template files
# ---------------------------------------------------------------------------

def _make_template_folder(tmp_path):
    """Create base/alerts/{incident,footer}.html and outside.html beside base."""
    base = tmp_path / "base"
    (base / "alerts").mkdir(parents=True)
    (base / "alerts" / "incident.html").write_text(
        "<h1>{{ title }}</h1>{% include 'alerts/footer.html' %}", encoding="utf-8"
    )
    (base / "alerts" / "footer.html").write_text(
        "<footer>{{ content_id }}</footer>", encoding="utf-8"
    )
    (tmp_path / "outside.html").write_text("OUTSIDE {{ title }}", encoding="utf-8")
    return base


@pytest.mark.asyncio
@pytest.mark.parametrize("template_file", ["alerts/incident.html", "alerts/../alerts/incident.html"])
async def test_renders_template_file_under_base_dir(tmp_path, template_file):
    base = _make_template_folder(tmp_path)
    executor = TemplateRendererExecutor(
        id="t",
        settings={"template_base_dir": str(base), "template_file": template_file},
    )

    result = await _run(executor, _make_content({"title": "Suspicious sign-in"}))

    assert result.data["rendered"] == "<h1>Suspicious sign-in</h1><footer>item-1</footer>"


@pytest.mark.parametrize(
    "template_file",
    [
        "../outside.html",
        "alerts/../../outside.html",
        "ABSOLUTE",
        "/outside.html",
        "C:outside.html",
        "C:\\outside.html",
        "\\\\server\\share\\outside.html",
    ],
)
def test_template_file_traversal_rejected(tmp_path, monkeypatch, template_file):
    base = _make_template_folder(tmp_path)
    if template_file == "ABSOLUTE":
        template_file = str(tmp_path / "outside.html")
    opened = []
    real_open = builtins.open

    def recording_open(file, *args, **kwargs):
        opened.append(str(file))
        return real_open(file, *args, **kwargs)

    with monkeypatch.context() as patched:
        patched.setattr(builtins, "open", recording_open)
        with pytest.raises(ValueError, match="inside the template folder"):
            TemplateRendererExecutor(
                id="t",
                settings={"template_base_dir": str(base), "template_file": template_file},
            )

    assert not any("outside.html" in path for path in opened)


@pytest.mark.asyncio
async def test_include_outside_template_folder_is_not_loaded(tmp_path):
    base = _make_template_folder(tmp_path)
    (base / "alerts" / "escape.html").write_text(
        "{% include '../outside.html' %}", encoding="utf-8"
    )
    executor = TemplateRendererExecutor(
        id="t",
        settings={"template_base_dir": str(base), "template_file": "alerts/escape.html"},
    )
    content = _make_content({"title": "T"})

    with pytest.raises(TemplateRenderError) as exc_info:
        await _run(executor, content)

    assert str(exc_info.value) == (
        "Template rendering failed: TemplateNotFound at template line 1"
    )
    assert "rendered" not in content.data


def _link_directory(link, target):
    """Make ``link`` point at the folder ``target`` (symlink, or junction on Windows)."""
    try:
        link.symlink_to(target, target_is_directory=True)
        return
    except (OSError, NotImplementedError):
        pass
    try:
        import _winapi  # Windows only: junctions need no special privilege

        _winapi.CreateJunction(str(target), str(link))
    except (ImportError, OSError, AttributeError):
        pytest.skip("neither symbolic links nor junctions are available on this machine")


def _make_folder_link_to_outside(tmp_path):
    base = _make_template_folder(tmp_path)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "secret.html").write_text("SECRET {{ title }}", encoding="utf-8")
    _link_directory(base / "alerts" / "linked", elsewhere)
    return base


def test_link_pointing_outside_the_folder_is_rejected(tmp_path):
    base = _make_folder_link_to_outside(tmp_path)

    with pytest.raises(ValueError, match="inside the template folder"):
        TemplateRendererExecutor(
            id="t",
            settings={
                "template_base_dir": str(base),
                "template_file": "alerts/linked/secret.html",
            },
        )


@pytest.mark.asyncio
async def test_include_through_a_link_outside_the_folder_is_not_loaded(tmp_path):
    base = _make_folder_link_to_outside(tmp_path)
    (base / "alerts" / "via_link.html").write_text(
        "{% include 'alerts/linked/secret.html' %}", encoding="utf-8"
    )
    executor = TemplateRendererExecutor(
        id="t",
        settings={"template_base_dir": str(base), "template_file": "alerts/via_link.html"},
    )
    content = _make_content({"title": "T"})

    with pytest.raises(TemplateRenderError) as exc_info:
        await _run(executor, content)

    assert str(exc_info.value) == (
        "Template rendering failed: TemplateNotFound at template line 1"
    )
    assert "rendered" not in content.data


def test_template_file_or_folder_not_found(tmp_path):
    base = _make_template_folder(tmp_path)
    with pytest.raises(ValueError, match="template_file"):
        TemplateRendererExecutor(
            id="t",
            settings={"template_base_dir": str(base), "template_file": "alerts/missing.html"},
        )
    with pytest.raises(ValueError, match="template_base_dir"):
        TemplateRendererExecutor(
            id="t",
            settings={
                "template_base_dir": str(tmp_path / "no-such-folder"),
                "template_file": "alerts/incident.html",
            },
        )


def test_syntax_error_in_template_file_detected_at_init(tmp_path):
    base = _make_template_folder(tmp_path)
    (base / "broken.html").write_text("<p>ok</p>\n{% if x %}no end", encoding="utf-8")

    with pytest.raises(ValueError, match="line 2"):
        TemplateRendererExecutor(
            id="t",
            settings={"template_base_dir": str(base), "template_file": "broken.html"},
        )


# ---------------------------------------------------------------------------
# Scenario 5 - catalog
# ---------------------------------------------------------------------------

EXPECTED_SETTINGS = {
    "enabled": ("boolean", True),
    "condition": ("string", None),
    "fail_pipeline_on_error": ("boolean", True),
    "debug_mode": ("boolean", False),
    "template": ("string", None),
    "template_file": ("string", None),
    "template_base_dir": ("string", None),
    "output_field": ("string", "rendered"),
    "output_format": ("string", "html"),
    "strict_undefined": ("boolean", True),
    "max_concurrent": ("integer", 5),
    "timeout_secs": ("integer", 300),
    "continue_on_error": ("boolean", False),
}


@pytest.mark.asyncio
async def test_catalog_entry_registered_and_complete():
    registry = ExecutorRegistry.load_default_catalog()
    assert "template_renderer" in registry

    config = registry.get_executor_config("template_renderer")
    assert config.name == "Template Renderer"
    assert config.class_name == "TemplateRendererExecutor"
    assert config.module_path == "contentflow.executors.template_renderer_executor"
    assert set(config.settings_schema) == set(EXPECTED_SETTINGS)
    for name, (setting_type, default) in EXPECTED_SETTINGS.items():
        schema = config.settings_schema[name]
        assert schema.type == setting_type, name
        assert schema.default == default, name
        assert schema.title and schema.description, name
    assert config.settings_schema["output_format"].options == ["html", "text"]

    # The safe and unsafe escaping contexts are stated.
    text = config.description + " " + config.ui_metadata.description_long
    for fragment in ("quoted attribute", "javascript:", "data:", "href", "<script>", "<style>"):
        assert fragment in text, fragment
    # The catalog is read with the platform default encoding: keep it ASCII.
    assert text.isascii()

    instance = registry.create_executor_instance(
        "template_renderer",
        ExecutorInstanceConfig(
            id="r1", type="template_renderer", settings={"template": BASIC_TEMPLATE}
        ),
    )
    assert isinstance(instance, TemplateRendererExecutor)
    assert instance.fail_pipeline_on_error is True
    assert instance.continue_on_error is False
    result = await _run(instance, _make_content({"title": "Suspicious sign-in"}))
    assert result.data["rendered"] == "<h1>Suspicious sign-in</h1><p>Ref item-1</p>"
