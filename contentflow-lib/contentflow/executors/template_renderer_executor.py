"""
Template renderer executor.

Renders a text or HTML document from the fields of each content item with a
Jinja2 template that runs in an immutable sandbox, and writes the result back
into the item. Typical use: the body of a notification email.

Content values are untrusted and templates are written by pipeline builders,
so the executor is secure by default:

- HTML output is escaped (``output_format: html``, the default). Escaping makes
  values safe in HTML text and in quoted attribute values. It does NOT make
  values safe as ``javascript:`` or ``data:`` URLs in ``href``/``src``, nor
  inside ``<script>`` or ``<style>`` blocks.
- Templates run in ``ImmutableSandboxedEnvironment``: unsafe attributes are
  blocked, the item's data cannot be modified, no extensions are enabled, and
  no template outside the allowed source (the inline template, or one folder)
  can be loaded.
- Rendered output and content values are never written to logs, processing
  logs or error fields. Error messages hold only the error kind and the
  template line.
"""

import asyncio
import logging
import traceback
from pathlib import Path, PurePath, PurePosixPath, PureWindowsPath
from typing import Any, Dict, Optional

from jinja2 import FileSystemLoader, StrictUndefined, Undefined
from jinja2.exceptions import TemplateNotFound, TemplateSyntaxError
from jinja2.loaders import split_template_path
from jinja2.sandbox import ImmutableSandboxedEnvironment

from .parallel_executor import ParallelExecutor
from ..models import Content

logger = logging.getLogger("contentflow.executors.template_renderer")

_INLINE_TEMPLATE_NAME = "<template>"
_OUTPUT_FORMATS = ("html", "text")
# Margin between the internal render timeout and timeout_secs (seconds).
_TIMEOUT_MARGIN_SECS = 1.0


class TemplateRenderError(Exception):
    """A template failed to render.

    The message holds only the error kind and the template line, never content
    values: engine messages can quote the data that caused the error.
    """


class _OutputPathError(Exception):
    """The output field path crosses an existing value that is not an object."""


class _ConfinedFileSystemLoader(FileSystemLoader):
    """File loader that only serves files that resolve inside its base folder.

    Covers ``include``/``extends`` from a file template, and symbolic links
    that point outside the folder. The check runs before the file is read.
    """

    def __init__(self, base: Path):
        super().__init__(str(base))
        self._base = base

    def get_source(self, environment, template):
        pieces = split_template_path(template)  # rejects ".." and separators
        candidate = self._base.joinpath(*pieces).resolve()
        if not candidate.is_relative_to(self._base) or not candidate.is_file():
            raise TemplateNotFound(template)
        return super().get_source(environment, template)


class TemplateRendererExecutor(ParallelExecutor):
    """
    Render a text or HTML template against the fields of each content item.

    The template sees the item's fields (``content.data``) as top-level
    variables plus ``content_id`` (the item's canonical identifier, which
    shadows a data key of the same name). The result is written to
    ``output_field``; other fields are unchanged.

    Configuration (settings dict):
        - template (str): Inline template. Required unless ``template_file``
          is set. Supports ${ENV_VAR}.
        - template_file (str): Template file, relative to ``template_base_dir``.
          Paths that resolve outside that folder are rejected. Supports
          ${ENV_VAR}.
        - template_base_dir (str): Folder that holds the template files.
          Required with ``template_file``. Supports ${ENV_VAR}.
        - output_field (str): Field that receives the rendered text; dot
          notation creates intermediate objects. Default: "rendered".
          Supports ${ENV_VAR}.
        - output_format (str): "html" (default, expression output is escaped)
          or "text" (not escaped). Supports ${ENV_VAR}.
        - strict_undefined (bool): A missing variable fails the render
          (default true); false renders it as empty text.
        - continue_on_error (bool): On a render failure set the output field
          to null and ``<output_field>_error`` to a message instead of failing
          the item. Default: false.
        - fail_pipeline_on_error (bool): Default true. false requires
          ``continue_on_error`` true.
        - max_concurrent (int), timeout_secs (int), enabled, condition,
          debug_mode: as for every parallel executor. A render that takes
          longer than slightly less than ``timeout_secs`` fails like any other
          render error ("Template rendering failed: TimeoutError").

    Example:
        ```yaml
        - id: build_body
          type: template_renderer
          settings:
            template: |
              <h1>{{ title }}</h1>
              <p>Reported by {{ reporter }}</p>
            output_field: email.body
        ```
    """

    def __init__(
        self,
        id: str,
        settings: Optional[Dict[str, Any]] = None,
        **kwargs
    ):
        super().__init__(id=id, settings=settings, **kwargs)

        # Error defaults differ from the base classes: render errors must be
        # visible unless the builder opts out.
        self.continue_on_error = self._bool_setting("continue_on_error", False)
        self.fail_pipeline_on_error = self._bool_setting("fail_pipeline_on_error", True)
        if not self.continue_on_error and not self.fail_pipeline_on_error:
            raise ValueError(
                f"Invalid settings for executor '{self.id}': "
                f"'fail_pipeline_on_error' false requires 'continue_on_error' true; "
                f"otherwise render failures would be ignored silently"
            )

        self.output_format = self.get_setting("output_format", default="html")
        if self.output_format not in _OUTPUT_FORMATS:
            raise ValueError(
                f"Invalid setting 'output_format' for executor '{self.id}': "
                f"must be 'html' or 'text'"
            )

        self.output_field = self._read_output_field()
        self._error_field = f"{self.output_field}_error"
        self._validate_dot_path(self._error_field, "output_field")

        self.strict_undefined = self._bool_setting("strict_undefined", True)

        template = self.get_setting("template")
        template_file = self.get_setting("template_file")
        template_base_dir = self.get_setting("template_base_dir")

        if template is not None and template_file is not None:
            raise ValueError(
                f"Invalid settings for executor '{self.id}': set either 'template' "
                f"or 'template_file', not both"
            )
        if template is None and template_file is None:
            raise ValueError(
                f"Invalid settings for executor '{self.id}': "
                f"'template' or 'template_file' is required"
            )
        if template is not None and not isinstance(template, str):
            raise ValueError(
                f"Invalid setting 'template' for executor '{self.id}': must be text"
            )

        self._base: Optional[Path] = None
        self._template_name = _INLINE_TEMPLATE_NAME
        loader = None
        relative_name = None
        if template_file is not None:
            self._base = self._resolve_base_dir(template_file, template_base_dir)
            relative_name = self._resolve_template_file(template_file)
            self._template_name = relative_name
            loader = _ConfinedFileSystemLoader(self._base)

        self._env = ImmutableSandboxedEnvironment(
            autoescape=(self.output_format == "html"),
            undefined=StrictUndefined if self.strict_undefined else Undefined,
            loader=loader,
            auto_reload=False,
        )

        self._template = self._compile(template, relative_name)

    # ------------------------------------------------------------------
    # Initialization helpers
    # ------------------------------------------------------------------

    def _bool_setting(self, key: str, default: bool) -> bool:
        value = self.get_setting(key, default=default)
        if value is None:
            return default
        if isinstance(value, str):
            return value.strip().lower() in ("true", "1", "yes")
        return bool(value)

    def _read_output_field(self) -> str:
        # Read the raw value: get_setting would turn an empty value into the
        # default, but an empty output field must be rejected.
        raw = self.settings.get("output_field")
        if raw is None:
            return "rendered"
        if not isinstance(raw, str):
            raise ValueError(
                f"Invalid setting 'output_field' for executor '{self.id}': must be text"
            )
        output_field = self._resolve_setting_value(raw.strip())
        self._validate_dot_path(output_field, "output_field")
        return output_field

    def _validate_dot_path(self, path: str, setting_name: str) -> None:
        if (
            not isinstance(path, str)
            or not path
            or path.startswith(".")
            or path.endswith(".")
            or any(segment == "" for segment in path.split("."))
        ):
            raise ValueError(
                f"Invalid setting '{setting_name}' for executor '{self.id}': "
                f"must be a field name or a dot path without empty segments"
            )

    def _resolve_base_dir(self, template_file: Any, template_base_dir: Any) -> Path:
        if template_base_dir is None:
            raise ValueError(
                f"Invalid settings for executor '{self.id}': "
                f"'template_base_dir' is required with 'template_file'"
            )
        if not isinstance(template_file, str) or not isinstance(template_base_dir, str):
            raise ValueError(
                f"Invalid settings for executor '{self.id}': "
                f"'template_file' and 'template_base_dir' must be text"
            )
        try:
            base = Path(template_base_dir).resolve(strict=True)
        except (OSError, ValueError):
            base = None
        if base is None or not base.is_dir():
            raise ValueError(
                f"Invalid setting 'template_base_dir' for executor '{self.id}': "
                f"folder not found"
            )
        return base

    def _resolve_template_file(self, template_file: str) -> str:
        """Confine ``template_file`` to the base folder; return its relative name."""
        assert self._base is not None
        outside_message = (
            f"Invalid setting 'template_file' for executor '{self.id}': "
            f"the template must be inside the template folder (template_base_dir)"
        )

        # Reject drive-qualified, UNC and rooted paths before any resolution,
        # for both path flavors, so the result does not depend on the host OS.
        for flavor in (PureWindowsPath, PurePosixPath):
            candidate_path = flavor(template_file)
            if candidate_path.drive or candidate_path.root:
                raise ValueError(outside_message)

        try:
            candidate = (self._base / template_file).resolve()
        except (OSError, ValueError):
            raise ValueError(outside_message) from None
        if not candidate.is_relative_to(self._base):
            raise ValueError(outside_message)
        if not candidate.is_file():
            raise ValueError(
                f"Invalid setting 'template_file' for executor '{self.id}': "
                f"template file not found inside the template folder"
            )
        return candidate.relative_to(self._base).as_posix()

    def _compile(self, template: Optional[str], relative_name: Optional[str]):
        """Compile the template now so errors are reported at creation."""
        try:
            if relative_name is not None:
                return self._env.get_template(relative_name)
            return self._env.from_string(template)
        except TemplateSyntaxError as e:
            raise ValueError(
                f"Invalid template for executor '{self.id}': {e.message} (line {e.lineno})"
            ) from None
        except TemplateNotFound:
            raise ValueError(
                f"Invalid setting 'template_file' for executor '{self.id}': "
                f"template file not found inside the template folder"
            ) from None
        except (OSError, UnicodeDecodeError):
            raise ValueError(
                f"Invalid setting 'template_file' for executor '{self.id}': "
                f"template file could not be read as UTF-8 text"
            ) from None

    # ------------------------------------------------------------------
    # Processing
    # ------------------------------------------------------------------

    async def process_content_item(self, content: Content) -> Content:
        canonical_id = content.id.canonical_id if content.id else None

        context = dict(content.data or {})
        context["content_id"] = canonical_id

        # The failure path below runs outside the ``except`` block on purpose:
        # an exception raised there carries no ``__context__`` or ``__cause__``,
        # so nothing (traceback, frames, engine message) keeps the original
        # exception, which can quote content values, reachable.
        message = None
        try:
            # Render off the event loop, with an internal timeout slightly
            # shorter than timeout_secs, so that a slow render follows the
            # render-error path (the worker thread cannot be cancelled and
            # finishes in the background).
            rendered = await asyncio.wait_for(
                asyncio.to_thread(self._template.render, context),
                timeout=self._render_timeout(),
            )
            self._set_nested(content.data, self.output_field, rendered)
        except Exception as exc:
            message = self._safe_error_message(exc)

        if message is None:
            if self.debug_mode:
                logger.debug(
                    f"{self.id}: rendered {canonical_id} from {self._template_name} "
                    f"({len(rendered)} characters)"
                )
            return content

        if not self.continue_on_error:
            raise TemplateRenderError(message) from None

        error_field_written = False
        try:
            self._set_nested(content.data, self.output_field, None)
            self._set_nested(content.data, self._error_field, message)
            error_field_written = True
        except Exception:
            pass
        if not error_field_written:
            raise TemplateRenderError(message) from None

        logger.warning(
            f"{self.id}: template rendering failed for {canonical_id}; "
            f"continuing ({message})"
        )
        return content

    def _render_timeout(self) -> float:
        """Render time limit: slightly shorter than ``timeout_secs``."""
        timeout = float(self.timeout_secs)
        return max(timeout - _TIMEOUT_MARGIN_SECS, timeout * 0.9)

    @staticmethod
    def _set_nested(data: Dict[str, Any], path: str, value: Any) -> None:
        """Set ``value`` at the dot path, creating intermediate objects.

        An existing intermediate value that is not an object fails the write.
        Nothing is created before a failure can occur, so a failed write
        leaves ``data`` unchanged.
        """
        parts = path.split(".")
        current = data
        for part in parts[:-1]:
            if part in current:
                next_level = current[part]
                if not isinstance(next_level, dict):
                    raise _OutputPathError()
            else:
                next_level = {}
                current[part] = next_level
            current = next_level
        current[parts[-1]] = value

    def _safe_error_message(self, exc: BaseException) -> str:
        """Error kind and template line only; engine messages can quote values."""
        message = f"Template rendering failed: {type(exc).__name__}"
        line = self._template_line(exc)
        if line is not None:
            message += f" at template line {line}"
        return message

    def _template_line(self, exc: BaseException) -> Optional[int]:
        """Line of the innermost template frame of the traceback, if any."""
        line = None
        for frame in traceback.extract_tb(exc.__traceback__):
            if self._is_template_file(frame.filename):
                line = frame.lineno
        return line

    def _is_template_file(self, filename: str) -> bool:
        if filename == _INLINE_TEMPLATE_NAME:
            return True
        if self._base is None:
            return False
        try:
            return PurePath(filename).is_relative_to(self._base)
        except (TypeError, ValueError):
            return False
