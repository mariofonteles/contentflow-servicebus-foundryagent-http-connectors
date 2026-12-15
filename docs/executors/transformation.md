# Transformation executors

Transformation executors reshape items between extraction and output: chunking text for retrieval, fanning tables (or chunks) out into one item per row, renaming and pruning fields, building Azure AI Search documents, and enriching items from Cosmos DB. None of them call an AI model.

Back to the [executor reference](../07-executor-reference.md) · Related: [Output executors](output.md) · [Pipeline authoring](../06-pipeline-authoring.md)

**Contents**

- [Recursive Text Chunker (`recursive_text_chunker`)](#recursive-text-chunker-recursive_text_chunker)
- [Table Row Splitter (`table_row_splitter`)](#table-row-splitter-table_row_splitter)
- [Field Mapper (`field_mapper`)](#field-mapper-field_mapper)
- [Field Selector (`field_selector`)](#field-selector-field_selector)
- [Template Renderer (`template_renderer`)](#template-renderer-template_renderer)
- [GPT-RAG Search Index Document Generator (`gptrag_search_index_document_generator`)](#gpt-rag-search-index-document-generator-gptrag_search_index_document_generator)
- [Cosmos DB Lookup (`cosmos_db_lookup`)](#cosmos-db-lookup-cosmos_db_lookup)
- [HTTP Request (`http_request`)](#http-request-http_request)

The [Fan-In Aggregator](control-flow-and-pipelines.md#fan-in-aggregator-fan_in_aggregator) is also in the catalog's `transform` category; it is documented with the control-flow executors.

## Recursive Text Chunker (`recursive_text_chunker`)

**Type:** `recursive_text_chunker` · **Catalog category:** `transform` · **Class:** `RecursiveTextChunkerExecutor` (ParallelExecutor) · **Source:** [recursive_text_chunker_executor.py](../../contentflow-lib/contentflow/executors/recursive_text_chunker_executor.py)

Splits a text field into chunks of roughly `chunk_size` using a hierarchy of separators, adds overlap from the previous chunk, merges chunks smaller than `min_chunk_size`, and tracks the page numbers each chunk came from.

**When to use:** before embeddings, AI Search indexing or per-chunk AI analysis. Works on the output of any extractor.

**Reads:** `data[input_field]` (dot path, must be a non-empty string). For page tracking it also reads a `pages` list (each entry with `page_number` and `text`) next to the input field — for `input_field: pdf_output.text` that is `pdf_output.pages` — or a top-level `data.pages`. That means page numbers are available after `pdf_extractor` and (approximately, because the text is markdown) after `azure_document_intelligence_extractor`; Word, PowerPoint and Content Understanding output have no `pages` list in that shape.

**Writes:**

| Field | Content |
|---|---|
| `data[output_field][]` | `text`, `chunk_index`, `page_number` (first page or `null`), `metadata` (`char_count`, `word_count`, `split_level`, `separator_used`, `page_numbers`) when `add_metadata` |
| `summary_data` | `chunks_created`, `avg_chunk_size`, `chunking_method: recursive` |

**Common settings** ([semantics](../07-executor-reference.md#common-settings)): `enabled` (`true`), `condition`, `fail_pipeline_on_error` (`true`), `debug_mode` (`false`). **Concurrency:** `max_concurrent` (`3`, 1–10), `timeout_secs` (`300`), `continue_on_error` (`true`).

| Setting | Type | Default | Required | Description |
|---|---|---|---|---|
| `input_field` | string | `"text"` | no | Field containing extracted text (supports nested paths like 'pdf_output.text') |
| `output_field` | string | `"chunks"` | no | Field to store chunks |
| `chunk_size` | integer | `1000` | no | Target maximum chunk size (in characters, words, or tokens based on length_function). Range: 100–10000. |
| `chunk_overlap` | integer | `200` | no | Overlap between consecutive chunks for context continuity. Range: 0–2000. |
| `separators` | array | `"\n\n,\n,. , ,"` | no | Separators to try in order, as a list or comma-separated text with escapes (e.g., '\n\n,\n,. , ,' — \n newline, \t tab, \, a literal comma; a trailing empty item splits by character) |
| `length_function` | string | `"characters"` | no | How to measure text length. Options: `characters`, `words`, `tokens`. |
| `keep_separator` | boolean | `true` | no | Keep separators in the resulting chunks |
| `strip_whitespace` | boolean | `true` | no | Strip leading/trailing whitespace from chunks |
| `min_chunk_size` | integer | `100` | no | Minimum chunk size (merge smaller chunks). Range: 0–5000. |
| `add_metadata` | boolean | `true` | no | Include detailed chunk metadata (split level, separator used, etc.) |
| `include_page_numbers` | boolean | `true` | no | Track page numbers for chunks (when available from extractors) |

**How it splits.** If the text fits in `chunk_size` it becomes one chunk. Otherwise the text is split on the first separator, pieces are packed into chunks up to `chunk_size`, and any piece that is still too large is split again with the next separator. Overlap is then added by prefixing each chunk with the tail of the previous one (up to `chunk_overlap`, starting at a word boundary), so final chunks can be up to `chunk_size + chunk_overlap` long. `length_function: tokens` approximates tokens as characters ÷ 4.

**Example** (verified locally: two sample PDFs produced 5 and 7 chunks split on sentence boundaries)

```yaml
pipeline:
  name: chunk-for-rag
  executors:
    - id: retrieve
      type: content_retriever
      settings:
        blob_storage_account: "${BLOB_STORAGE_ACCOUNT_NAME}"
        blob_container_name: "${BLOB_STORAGE_CONTAINER_NAME}"
        temp_folder: /tmp/contentflow
    - id: extract
      type: pdf_extractor
    - id: chunk
      type: recursive_text_chunker
      settings:
        input_field: pdf_output.text
        output_field: chunks
        chunk_size: 1000
        chunk_overlap: 150
        separators: ["\n\n", "\n", ". ", " "]
        min_chunk_size: 200
  execution_sequence: [retrieve, extract, chunk]
```

**Notes and gotchas**

- **Separators** are tried in order: the default is paragraph (`"\n\n"`) → line (`"\n"`) → sentence (`". "`) → word (`" "`) → character (`""`). Give a YAML list (whitespace is kept), or comma-separated text with escapes as the web UI stores it — `\n` newline, `\t` tab, `\,` a literal comma, and a trailing comma adds the character-level fallback (`"\n\n,\n,. , ,"` equals the default).
- `chunk_overlap` must be less than `chunk_size`, and `min_chunk_size` must not exceed `chunk_size`, or executor creation fails.
- Chunk `text` keeps separators when `keep_separator` is `true`.
- To embed or analyse each chunk separately, fan chunks out with [`table_row_splitter`](#table-row-splitter-table_row_splitter) (`table_field: chunks`).

## Table Row Splitter (`table_row_splitter`)

**Type:** `table_row_splitter` · **Catalog category:** `transform` · **Class:** `TableRowSplitterExecutor` (BaseExecutor) · **Source:** [table_row_splitter_executor.py](../../contentflow-lib/contentflow/executors/table_row_splitter_executor.py)

Turns a table — or any list of dictionaries — inside each item into **new items, one per row**, so that later steps (AI analysis, embeddings, lookups, output) run per row. Runs over the whole batch sequentially (it is not a `ParallelExecutor`).

**When to use:** spreadsheet and CSV row processing, Word/Excel tables, and the chunk fan-out pattern for per-chunk embeddings.

**Reads:** `data[table_field]` (dot path). Supported formats: `list_of_dicts`, `list_of_lists`, `csv` (string), `word_tables` (list of `{table_number?, data: [[...]]}` — also works for `excel_output.tables`), `excel_rows` (same as `list_of_dicts`); `auto` detects a string as CSV, a list of dicts with `table_number` and `data` as Word tables, other lists of dicts as `list_of_dicts`, and lists of lists as `list_of_lists`.

**Writes:** the output list replaces the input. For each row:

| Field | Value |
|---|---|
| `id.canonical_id` | `<parent canonical_id>_<row_id_prefix>_<row_id_field value or row index>` |
| `id.unique_id` | SHA-1 of `<parent canonical_id>-<canonical_id>` (stable; safe as a search key) |
| `id.source_name`, `source_type`, `container`, `path` | copied from the parent |
| `id.metadata` | `parent_id`, `row_index`, `is_table_row: true` |
| `data.row_data` / `data.row_values` | row as a dict / list (per `output_format`) |
| `data.row_index`, `data.headers`, `data.parent_id` | when enabled; `parent_id` always |
| `summary_data` | `row_number`, `total_rows`, `parent_document` |

**Common settings** ([semantics](../07-executor-reference.md#common-settings)): `enabled` (`true`), `condition`, `fail_pipeline_on_error` (`true`), `debug_mode` (`false`).

| Setting | Type | Default | Required | Description |
|---|---|---|---|---|
| `table_field` | string | `"table"` | no | Field in data containing the table (dot path; numeric segments index into lists, e.g. 'excel_output.tables.1.data'). Items without this field pass through unchanged with a 'skipped' log entry. |
| `table_format` | string | `"auto"` | no | Format of the table data. Options: `auto`, `list_of_lists`, `list_of_dicts`, `csv`, `word_tables`, `excel_rows`. |
| `has_header` | boolean | `true` | no | Whether first row contains column headers |
| `header_row_index` | integer | `0` | no | Index of the header row (for list_of_lists format). Minimum: 0. |
| `skip_empty_rows` | boolean | `true` | no | Skip rows with all empty/null values |
| `row_id_field` | string | — | no | Field name to use as unique row identifier (for list_of_dicts) |
| `row_id_prefix` | string | `"row"` | no | Prefix for generated row IDs |
| `include_row_index` | boolean | `true` | no | Include original row index in output |
| `include_headers` | boolean | `true` | no | Include header information in each row content |
| `preserve_parent_data` | boolean | `false` | no | Copy parent document's data fields to each row |
| `parent_data_fields` | array | — | no | Specific parent fields to copy (if preserve_parent_data is true), as a list or comma-separated text |
| `output_format` | string | `"dict"` | no | How to structure row data in Content item. Options: `dict`, `list`, `both`. |
| `csv_delimiter` | string | `","` | no | Delimiter for CSV parsing |
| `csv_quotechar` | string | `"""` | no | Quote character for CSV parsing |
| `max_rows` | integer | — | no | Maximum number of rows to process. Minimum: 1. |
| `start_row` | integer | `0` | no | Row index to start from (after header). Minimum: 0. |

**Example — chunk fan-out with stable keys** (verified locally)

```yaml
pipeline:
  name: chunks-to-items
  executors:
    - id: retrieve
      type: content_retriever
      settings:
        blob_storage_account: "${BLOB_STORAGE_ACCOUNT_NAME}"
        blob_container_name: "${BLOB_STORAGE_CONTAINER_NAME}"
        temp_folder: /tmp/contentflow
    - id: extract
      type: pdf_extractor
    - id: chunk
      type: recursive_text_chunker
      settings:
        input_field: pdf_output.text
        separators: ["\n\n", "\n", ". ", " "]
    - id: chunk_items
      type: table_row_splitter
      settings:
        table_field: chunks
        table_format: list_of_dicts
        row_id_prefix: chunk
        include_headers: false
  execution_sequence: [retrieve, extract, chunk, chunk_items]
```

**Notes and gotchas**

- An item whose `table_field` is missing passes through **unchanged** with a `skipped` log entry (and a warning), so it is not lost; later row-level steps can skip it with a `condition` such as `data.row_data is_not_empty`. A table with no rows produces no row items.
- Rows carry no `executor_logs` from the parent; the parent's history ends at the splitter.
- `start_row` and `max_rows` are applied after the header is removed; `row_index` is counted after slicing.
- `parent_data_fields` takes a YAML list or comma-separated text; with `preserve_parent_data: true` only those parent fields are copied (without it, every parent field except the table).
- `csv_delimiter` accepts a tab: `csv_delimiter: "\t"` (a real tab or the two characters `\t`).
- `table_field` is a dot path; numeric segments index into lists (`excel_output.tables.1.data` is the second table's cells).

## Field Mapper (`field_mapper`)

**Type:** `field_mapper` · **Catalog category:** `transform` · **Class:** `FieldMapperExecutor` (ParallelExecutor) · **Source:** [field_mapper_executor.py](../../contentflow-lib/contentflow/executors/field_mapper_executor.py)

Renames, moves and copies fields inside `data`, builds lists of objects from parallel lists, copies identifier fields from `id` into `data`, and supports `{placeholder}` templates. Use it to normalise extractor output into the shape an index, API or downstream prompt expects.

**Reads / writes:** paths are relative to `data` (do not prefix with `data.`), except `source_id_mappings` sources, which start with `id.`. Processing order per item: `source_id_mappings` → `object_mappings` → `mappings`.

**Common settings** ([semantics](../07-executor-reference.md#common-settings)): `enabled` (`true`), `condition`, `fail_pipeline_on_error` (`true`), `debug_mode` (`false`).

| Setting | Type | Default | Required | Description |
|---|---|---|---|---|
| `mappings` | string | — | no | Dictionary of source → target field mappings in JSON format (use dot notation for nested fields), either this or 'object_mappings' is required. |
| `object_mappings` | string | — | no | Dictionary of source → target object field mappings in JSON format for nested structures (use dot notation), either this or 'mappings' is required. |
| `source_id_mappings` | string | — | no | Dictionary of target → source ID field mappings in JSON format (use dot notation for nested fields) to remap Content IDs. |
| `copy_mode` | string | `"copy"` | no | How to handle source fields after mapping, move: Delete source field \| copy: Keep source field. Options: `move`, `copy`. |
| `create_nested` | boolean | `true` | no | Automatically create nested dictionary structures when target path includes dots |
| `overwrite_existing` | boolean | `true` | no | Overwrite target field if it already exists |
| `template_fields` | boolean | `true` | no | Allow using {field_name} placeholders in target paths for dynamic naming. Example: content → {source_type}_content |
| `nested_delimiter` | string | `"."` | no | Delimiter for nested field paths |
| `list_handling` | string | `"merge"` | no | How to handle lists when mapping fields, first: Use first element from source list \| merge: Merge source and target lists \| concatenate: Concatenate source and target lists \| all: Keep all values as nested lists. Options: `first`, `merge`, `concatenate`, `all`. |
| `join_separator` | string | `"\n"` | no | Separator used when joining list elements into a string |
| `merge_filter_empty` | boolean | `true` | no | Exclude empty/null values from source lists during mapping |
| `merge_deduplicate` | boolean | `false` | no | Remove duplicate values from source lists during mapping |
| `case_transform` | string | — | no | Transform field name case during mapping, lower: lowercase \| upper: UPPERCASE \| title: Title Case \| camel: camelCase \| snake: snake_case. Options: `lower`, `upper`, `title`, `camel`, `snake`. |
| `fail_on_missing_source` | boolean | `false` | no | Raise error if source field doesn't exist |
| `remove_empty_objects` | boolean | `false` | no | Remove empty nested objects after moving fields |

**Mapping types**

| Setting | Shape (JSON string) | Example |
|---|---|---|
| `mappings` | `{ "<source path>": "<target path>" }` | `{ "content_understanding_result.result.contents.markdown": "markdown" }` |
| `object_mappings` | `{ "<target list>": { "<key>": "<source path>", … } }` — zips values from list paths into a list of objects | `{ "pages": { "page_number": "doc.pages.pageNumber", "text": "doc.pages.text" } }` |
| `source_id_mappings` | `{ "<target>": "id.<field>" \| "<template with {id.*}>" \| "<literal>" }` | `{ "doc_id": "id.unique_id", "blob_path": "/{id.container}/{id.path}", "source": "blob" }` |

**List handling** when a source path crosses a list: `first` takes the first element, `merge` (default) collects values from all elements into a flat list (with `merge_filter_empty` and `merge_deduplicate`), `concatenate` joins them into one string with `join_separator`, `all` keeps nested lists. Numeric indexes such as `pages.0.text` are not supported.

**Example — normalise identifiers and Content Understanding markdown** (behaviour verified locally on a synthetic Content Understanding result)

```yaml
pipeline:
  name: normalise-for-index
  executors:
    - id: retrieve
      type: content_retriever
      settings:
        blob_storage_account: "${BLOB_STORAGE_ACCOUNT_NAME}"
        blob_container_name: "${BLOB_STORAGE_CONTAINER_NAME}"
        temp_folder: /tmp/contentflow
    - id: analyze
      type: azure_content_understanding_extractor
      settings:
        analyzer_id: prebuilt-documentSearch
    - id: normalise
      type: field_mapper
      settings:
        source_id_mappings: |-
          {
            "doc_id": "id.unique_id",
            "url": "id.canonical_id",
            "blob_path": "/{id.container}/{id.path}",
            "last_modified": "{id.metadata.last_modified}",
            "source": "blob"
          }
        mappings: |-
          { "content_understanding_result.result.contents.markdown": "markdown" }
        list_handling: concatenate
        copy_mode: copy
  execution_sequence: [retrieve, analyze, normalise]
```

**Notes and gotchas**

- `mappings`, `object_mappings` and `source_id_mappings` take a YAML mapping or JSON text (the web UI stores JSON in a block scalar `|-`). At least one of the three is required.
- `copy_mode` defaults to `copy` (keep the source field), in the catalog and in code. With `move`, set `remove_empty_objects: true` to clean up emptied parents.
- `case_transform` changes the **target** path's case.
- `template_fields` (default `true`) resolves `{field}` placeholders in mapping paths from `data`; unresolvable placeholders are left as is.
- `join_separator` keeps whitespace and accepts `\n`/`\t` escapes typed as text.

## Field Selector (`field_selector`)

**Type:** `field_selector` · **Catalog category:** `transform` · **Class:** `FieldSelectorExecutor` (ParallelExecutor) · **Source:** [field_selector_executor.py](../../contentflow-lib/contentflow/executors/field_selector_executor.py)

Keeps (`include`) or removes (`exclude`) fields in `data` by exact path, parent path or wildcard (`fnmatch`), optionally only when a condition on a field holds. Use it to drop large intermediate fields (raw service results, bytes, images) before output, and to remove sensitive values.

**Reads / writes:** `data` only; `id` is never modified.

**Common settings** ([semantics](../07-executor-reference.md#common-settings)): `enabled` (`true`), `condition`, `fail_pipeline_on_error` (`true`), `debug_mode` (`false`).

| Setting | Type | Default | Required | Description |
|---|---|---|---|---|
| `mode` | string | `"include"` | no | Select mode: include - Keep only specified fields \| exclude - Remove specified fields. Options: `include`, `exclude`. |
| `fields` | array | — | **yes** | Field names or patterns to select/exclude, as a list, a JSON array or comma-separated text. Supports wildcards (temp_*, internal_*) and nested paths (metadata.author.name) |
| `nested_delimiter` | string | `"."` | no | Delimiter for nested field paths |
| `preserve_structure` | boolean | `true` | no | Preserve nested dictionary structures (true) or flatten to top level (false) |
| `conditional_selection` | boolean | `false` | no | Enable conditional field selection based on field values |
| `condition_field` | string | — | no | Field to evaluate for conditional selection (required when conditional_selection is true) |
| `condition_operator` | string | `"equals"` | no | Comparison operator for conditional selection. Options: `equals`, `not_equals`, `contains`, `not_contains`, `exists`, `not_exists`. |
| `condition_value` | string | — | no | Value to compare against for conditional selection |
| `keep_id_fields` | boolean | `true` | no | Always preserve Content ID and core fields regardless of selection |
| `bulk_operations` | boolean | `false` | no | Enable bulk field operations for optimized processing of large field sets |
| `fail_on_missing_field` | boolean | `false` | no | Raise error if specified field doesn't exist in content |
| `add_selection_metadata` | boolean | `false` | no | Add metadata about field selection to content.summary_data |

**Example — keep only what the index needs**

```yaml
pipeline:
  name: slim-output
  executors:
    - id: retrieve
      type: content_retriever
      settings:
        blob_storage_account: "${BLOB_STORAGE_ACCOUNT_NAME}"
        blob_container_name: "${BLOB_STORAGE_CONTAINER_NAME}"
        temp_folder: /tmp/contentflow
    - id: extract
      type: pdf_extractor
    - id: summarize
      type: text_summarizer
      settings:
        input_field: pdf_output.text
    - id: keep
      type: field_selector
      settings:
        mode: include
        fields: '["summary", "pdf_output.pages"]'
        add_selection_metadata: true
  execution_sequence: [retrieve, extract, summarize, keep]
```

**Notes and gotchas**

- `fields` is a **JSON array in a string** and is required. Including a parent path keeps the whole subtree; including a nested path (`pdf_output.pages`) keeps only that branch.
- In `exclude` mode, excluding an object field only removes it if you also exclude its children: list both `"raw_result"` and `"raw_result.*"`. Excluding a nested key inside an object that is otherwise kept (for example `metadata.path`) has no effect — use `include` with the nested paths you want instead. (Both behaviours verified locally.)
- `keep_id_fields` protects the data keys `id`, `canonical_id` and `source_id` if present; it does not relate to `Content.id`.
- `conditional_selection` compares values as strings (`equals`, `contains`, …) or checks existence; items that do not meet the condition are left unchanged.

## Template Renderer (`template_renderer`)

**Type:** `template_renderer` · **Catalog category:** `transform` · **Class:** `TemplateRendererExecutor` (ParallelExecutor) · **Source:** [template_renderer_executor.py](../../contentflow-lib/contentflow/executors/template_renderer_executor.py)

Renders a Jinja2 template from the fields of each item and writes the result into an item field, as plain text or
escaped HTML.

**When to use:** building values that other steps take from item fields: query text (KQL for Log Analytics, a
Microsoft Graph `$filter`), request bodies, one text block that merges the results of several branches for a model, a
small deterministic rule after a model step, or a notification body.

**Reads:** every field of `data` (the template's variables are the top-level keys of `data`).

**Writes:** `data.<output_field>` (dotted paths allowed); other fields are unchanged. With `continue_on_error: true`,
a failed item gets `null` in the output field and the error kind in `<output_field>_error`.

**Safe by default**, because item content is untrusted:

- templates run in Jinja2's `ImmutableSandboxedEnvironment`: unsafe attributes are blocked and item data can't be
  modified;
- `template_file` (and `include`/`extends`) are confined to `template_base_dir`, and symbolic links that leave it are
  refused;
- `output_format: html` escapes values; escaping protects HTML text and quoted attributes, not `javascript:` or
  `data:` URLs, or `<script>` and `<style>` blocks;
- rendered output and content values are never logged; errors give the error kind and the template line only;
- `strict_undefined` (default `true`) fails on a missing field instead of rendering it empty.

**Common settings** ([semantics](../07-executor-reference.md#common-settings)): `enabled` (`true`), `condition`, `fail_pipeline_on_error` (`true`), `debug_mode` (`false`), `max_concurrent` (`5`), `timeout_secs` (`300`), `continue_on_error` (`false`).

| Setting | Type | Default | Required | Description |
|---|---|---|---|---|
| `template` | string | — | no | Inline Jinja2 template rendered against each content item. Content fields are available as variables, plus content_id (the canonical identifier of the item). Required unless Template File is set. With Strict Undefined on, test optional fields with 'is defined'. Supports ${ENV_VAR} syntax. |
| `template_file` | string | — | no | Template file to render, relative to Template Folder (for example alerts/incident.html). Paths that resolve outside the folder are rejected, and files included or extended by the template must be inside the same folder. The file is read when the executor is created. Set either Template or Template File, not both. Supports ${ENV_VAR} syntax. |
| `template_base_dir` | string | — | no | Folder that holds the template files (for example a folder mounted into the container). Required when Template File is set. Supports ${ENV_VAR} syntax. |
| `output_field` | string | `"rendered"` | no | Field in content.data that receives the rendered text. Dot notation (for example email.body) creates intermediate objects. With Continue On Error, a failure message is written to <output_field>_error. Supports ${ENV_VAR} syntax. |
| `output_format` | string | `"html"` | no | html escapes the output of every expression (default); text does not escape. Supports ${ENV_VAR} syntax. Options: `html`, `text`. |
| `strict_undefined` | boolean | `true` | no | Fail the render when the template uses a field the content item does not have. When off, missing fields render as empty text. |

**Example — a KQL query with escaped values**

```yaml
    - id: build_query
      type: template_renderer
      settings:
        output_format: text
        output_field: query
        template: |-
          {%- set user = event.user | replace('\\', '\\\\') | replace('"', '\\"') -%}
          SigninLogs | where UserPrincipalName =~ "{{ user }}" | take 20
```

**Notes and gotchas**

- Escape values yourself for the target language when rendering text (KQL, OData, shell): the sandbox protects the
  worker, not the query.
- Rendering runs off the event loop, within the step's `timeout_secs`.

## GPT-RAG Search Index Document Generator (`gptrag_search_index_document_generator`)

**Type:** `gptrag_search_index_document_generator` · **Catalog category:** `transform` · **Class:** `GPTRAGSearchIndexDocumentGeneratorExecutor` (ParallelExecutor) · **Source:** [gptrag_search_index_doc_generator.py](../../contentflow-lib/contentflow/executors/gptrag_search_index_doc_generator.py)

Converts each item (or each of its chunks) into documents that match the [GPT-RAG](https://github.com/Azure/GPT-RAG) Azure AI Search index schema, ready for [`ai_search_index_output`](output.md#ai-search-index-output-ai_search_index_output).

**Reads:** the chunk list at the **top-level** key `chunk_field` (each chunk's text at `content_field`, plus `page_number` and `offset` if present). If `chunk_field` is empty or not a top-level key, one document is built from `data[content_field]` (dot path). Optional `title_field`, `summary_field`, `category_field`, `url_field`, `parent_id_field`, `related_images_field`, `related_files_field`.

**Writes:** `data[output_field]` — a list of documents with these fields:

`id`, `parent_id`, `metadata_storage_path`, `metadata_storage_name`, `metadata_storage_last_modified`, `metadata_security_group_ids`, `metadata_security_user_ids`, `metadata_security_rbac_scope`, `chunk_id`, `content`, `imageCaptions`, `page`, `offset`, `length`, `title`, `category`, `filepath`, `url`, `summary`, `relatedImages`, `relatedFiles`, `source`

| Field | How it is set |
|---|---|
| `id` | `id_prefix` + `canonical_id` (or `path`) with characters outside `[A-Za-z0-9_-]` replaced by `-`, + `-c<chunk index, 5 digits>`; long bases are shortened with a SHA-256 suffix |
| `parent_id`, `filepath`, `metadata_storage_path` | `/<container>/<path>` (or `parent_id_field`) |
| `url` | `url_field` or `id.canonical_id` |
| `title` | `title_field`, else first `# ` heading in `data[content_field]`, else filename without extension (max `max_title_length`) |
| `category`, `summary`, `source` | `category_field` → `default_category`; `summary_field`; `source_value` or `id.source_type` |
| `metadata_security_*` | empty lists (security trimming is not populated) |

**Common settings** ([semantics](../07-executor-reference.md#common-settings)): `enabled` (`true`), `condition`, `fail_pipeline_on_error` (`true`), `debug_mode` (`false`).

| Setting | Type | Default | Required | Description |
|---|---|---|---|---|
| `chunk_field` | string | `"chunks"` | no | Field path to chunks array in content.data (dot notation, e.g., 'chunks' or 'results.chunks'). Genereates from full content if not present. |
| `content_field` | string | `"text"` | no | Field path to content text in each chunk or content.data (dot notation, e.g., 'text' or 'full_content.text') |
| `max_chunk_size` | integer | `32766` | no | Maximum size in characters for each chunk (Azure AI Search limit is 32766 characters) |
| `extract_title` | boolean | `true` | no | Extract title from title_field or first heading in content if not provided |
| `title_field` | string | — | no | Field path to pre-extracted title in content.data (optional, overrides extraction) |
| `max_title_length` | integer | `50` | no | Maximum length for extracted title |
| `category_field` | string | — | no | Field path to document category in content metadata |
| `default_category` | string | `"document"` | no | Default category for documents without extracted category |
| `summary_field` | string | `"summary"` | no | Field path to document summary in content data |
| `source_value` | string | — | no | Static source value to set in each document's source field (overrides content field) |
| `related_images_field` | string | — | no | Field path to related images list in chunk or content data |
| `related_files_field` | string | — | no | Field path to related files list in chunk or content data |
| `id_prefix` | string | — | no | Prefix for generated document IDs (e.g., 'doc-' results in 'doc-sha256hash') |
| `parent_id_field` | string | — | no | Field path for parent document ID (links chunks to parent when chunks are used) |
| `url_field` | string | — | no | Field path to URL in content metadata for ID generation |
| `output_field` | string | `"search_documents"` | no | Field path to write generated search index documents (dot notation, e.g., 'search_documents') |
| `add_output_metadata` | boolean | `false` | no | Add metadata about document preparation to content.summary_data |

**Example — chunks to GPT-RAG documents and into the index**

```yaml
pipeline:
  name: gpt-rag-ingestion
  executors:
    - id: discover
      type: azure_blob_input_discovery
      settings:
        blob_storage_account: "${BLOB_STORAGE_ACCOUNT_NAME}"
        blob_container_name: "${BLOB_STORAGE_CONTAINER_NAME}"
        file_extensions: ".pdf"
    - id: retrieve
      type: azure_blob_content_retriever
      settings:
        temp_folder: /tmp/contentflow
    - id: layout
      type: azure_document_intelligence_extractor
      settings:
        doc_intelligence_endpoint: "https://<foundry-account>.cognitiveservices.azure.com/"
        output_format: markdown
    - id: chunk
      type: recursive_text_chunker
      settings:
        input_field: doc_intell_output.text
        chunk_size: 2000
        chunk_overlap: 200
        separators: ["\n\n", "\n", ". ", " "]
    - id: to_search_docs
      type: gptrag_search_index_document_generator
      settings:
        chunk_field: chunks
        content_field: text
        id_prefix: "kb-"
        default_category: policy
    - id: index
      type: ai_search_index_output
      settings:
        ai_search_account: <search-service-name>
        ai_search_index: <gpt-rag-index>
        index_mode: chunks
        chunk_iterator_field: search_documents
        content_to_index_mappings: |-
          {"id": "id", "parent_id": "parent_id", "chunk_id": "chunk_id", "content": "content",
           "title": "title", "category": "category", "filepath": "filepath", "url": "url",
           "page": "page", "summary": "summary", "source": "source",
           "metadata_storage_path": "metadata_storage_path", "metadata_storage_name": "metadata_storage_name"}
  execution_sequence: [discover, retrieve, layout, chunk, to_search_docs, index]
```

**Notes and gotchas**

- No vectors are produced. Use integrated vectorization in the index, or add embeddings per chunk (see the chunk fan-out pattern in [AI analysis](ai-analysis.md#azure-openai-embeddings-azure_openai_embeddings)).
- Chunk text longer than `max_chunk_size` **bytes** (UTF-8) is truncated with a warning.
- `related_images_field` / `related_files_field` first look for the fixed keys `related_images` / `related_files` on each chunk, then at the configured path on the item.
- The security fields are empty lists. If the customer needs document-level security trimming, populate them with a [custom executor](../08-custom-executors.md) or `field_mapper` before indexing.

## Cosmos DB Lookup (`cosmos_db_lookup`)

**Type:** `cosmos_db_lookup` · **Catalog category:** `transform` · **Class:** `CosmosDBLookupExecutor` (ParallelExecutor) · **Source:** [cosmos_db_lookup_executor.py](../../contentflow-lib/contentflow/executors/cosmos_db_lookup_executor.py)

Looks up reference data in an Azure Cosmos DB for NoSQL container — by point read (`id` + partition key) or parameterised SQL query — and writes the result to the item. Typical uses: validating extracted values against master data, enriching rows with customer or product records.

**Reads:** values at the dot paths named in `field_mappings` (and `partition_key_field`). **Writes:** `data[output_field]` (a document, a list, or `null`), `summary_data.cosmos_lookup_status` (`success`/`error`) and `cosmos_lookup_error`.

**Common settings** ([semantics](../07-executor-reference.md#common-settings)): `enabled` (`true`), `condition`, `fail_pipeline_on_error` (`false`), `debug_mode` (`false`). **Concurrency:** `max_concurrent` (`5`, 1–50), `timeout_secs` (`300`), `continue_on_error` (`true`).

| Setting | Type | Default | Required | Description |
|---|---|---|---|---|
| `cosmos_endpoint` | string | `""` | **yes** | Azure Cosmos DB account endpoint URL. Supports ${ENV_VAR} syntax. |
| `cosmos_key` | string | `""` | no | Cosmos DB account key. Required when credential_type is 'key'. Supports ${ENV_VAR} syntax. |
| `credential_type` | string | `"key"` | no | Authentication method for Cosmos DB. Options: `key`, `default_azure_credential`. |
| `cosmos_database` | string | `""` | **yes** | Cosmos DB database name |
| `cosmos_container` | string | `""` | **yes** | Cosmos DB container name to query |
| `lookup_mode` | string | `"query"` | no | Use 'point_read' for direct id+partition key reads, or 'query' for SQL queries. Options: `point_read`, `query`. |
| `query_template` | string | `""` | no | Cosmos DB SQL query with @param placeholders. Example: SELECT * FROM c WHERE c.sku = @sku |
| `field_mappings` | string | `"{}"` | no | Maps @param names (or 'id'/'partition_key' for point_read) to dot-paths in content.data, as a YAML mapping or JSON text. Example: {"@sku": "product.sku"} |
| `partition_key_field` | string | `""` | no | Dot-path in content.data to use as partition key for query mode (enables single-partition queries) |
| `output_field` | string | `"cosmos_lookup_result"` | no | Field name in content.data where lookup results are stored |
| `result_mode` | string | `"all"` | no | Return 'first' match only or 'all' matches. Options: `first`, `all`. |
| `flatten_single` | boolean | `false` | no | When result_mode is 'all' and one result is returned, store the dict directly instead of a one-element list |
| `max_results` | integer | `50` | no | Maximum number of items returned per query. Range: 1–1000. |

**Azure prerequisites:** with `credential_type: default_azure_credential` (recommended), assign the workload identity the Cosmos DB data-plane role **Cosmos DB Built-in Data Reader** on the account (`az cosmosdb sql role assignment create`). With `credential_type: key`, `cosmos_key` must be a secret reference. In private mode the account needs a private endpoint reachable from the workload VNet.

**Example — enrich invoice rows with supplier master data**

```yaml
pipeline:
  name: supplier-enrichment
  executors:
    - id: retrieve
      type: content_retriever
      settings:
        blob_storage_account: "${BLOB_STORAGE_ACCOUNT_NAME}"
        blob_container_name: "${BLOB_STORAGE_CONTAINER_NAME}"
        temp_folder: /tmp/contentflow
    - id: csv
      type: csv_extractor
    - id: rows
      type: table_row_splitter
      settings:
        table_field: csv_output.rows
        table_format: list_of_dicts
    - id: supplier
      type: cosmos_db_lookup
      settings:
        cosmos_endpoint: "https://<cosmos-account>.documents.azure.com:443/"
        credential_type: default_azure_credential
        cosmos_database: masterdata
        cosmos_container: suppliers
        lookup_mode: query
        query_template: "SELECT c.id, c.name, c.status, c.paymentTerms FROM c WHERE c.vatId = @vat"
        field_mappings: '{"@vat": "row_data.SupplierVatId"}'
        output_field: supplier
        result_mode: first
        max_concurrent: 10
  execution_sequence: [retrieve, csv, rows, supplier]
```

**Notes and gotchas**

- `field_mappings` takes a YAML mapping or JSON text (`{"@sku": "product.sku"}`); invalid JSON fails executor creation.
- The catalog default `credential_type` is `key`; prefer managed identity.
- In `point_read` mode `field_mappings` must contain `id` and `partition_key`; a missing value returns `null` without querying.
- Parameters are passed as Cosmos DB query parameters (no string concatenation), so values from documents cannot inject SQL.

## HTTP Request (`http_request`)

**Type:** `http_request` · **Catalog category:** `transform` · **Class:** `HttpRequestExecutor` (ParallelExecutor) · **Source:** [http_request_executor.py](../../contentflow-lib/contentflow/executors/http_request_executor.py)

Calls one configured HTTP endpoint for each item, with a Microsoft Entra token of the workload identity, and stores the
response in the item. Typical targets are Microsoft Graph, Log Analytics, Azure Resource Manager and Logic Apps with
an Entra-protected Request trigger. The same executor is also listed as [`http_output`](output.md#http-output-http_output).

**When to use:** enriching items with data from a REST API (evidence lookups), calling a Logic App or another service
as a pipeline step, or starting a long-running operation and waiting for its result.

**Reads:** the fields named in `body_mapping` and `query_mapping` (dot paths into `data`).

**Writes:** `data.<output_field>` (default `http_response`), a result record: `status` (`succeeded` or `failed`),
`http_status`, `body` (JSON, or text), `error` (a short fixed message) and `elapsed_ms`. `response_path` stores only a
part of a JSON response as `body`.

**Behaviour.**

- The address always comes from the settings, never from item content. Addresses and secret header values are given
  as a whole `${ENV_VAR}` (or `${keyvault:<name>}`); a placeholder inside a longer string is rejected.
- `auth_type: managed_identity` (default) sends a token for `token_scope`; `none` sends no authorization.
- Connection errors, timeouts, `429` and `5xx` are retried with back-off, honouring `Retry-After`.
- `202` with a `Location` header is followed (polled) until the operation completes, only on the endpoint's host and
  `allowed_hosts`.
- Each item has a time budget (`timeout_secs` minus 5 seconds). Errors, logs and results contain no addresses, tokens
  or bodies of failed calls.
- `continue_on_error: true` (default) writes a failed result and goes on; `false` raises for the item.

**Common settings** ([semantics](../07-executor-reference.md#common-settings)): `enabled` (`true`), `condition` (`""`), `fail_pipeline_on_error` (`false`), `debug_mode` (`false`), `max_concurrent` (`5`), `timeout_secs` (`720`), `continue_on_error` (`true`).

| Setting | Type | Default | Required | Description |
|---|---|---|---|---|
| `url` | string | `""` | **yes** | Endpoint address. Use a whole ${ENV_VAR} value (for example ${WORKFLOW_URL}) so the address is not stored in the pipeline. Must be https (http only for localhost, 127.0.0.1, or ::1) and must not contain credentials. With Microsoft Entra authentication, give a Logic App Request trigger address without its shared access signature parameters (sp, sv, sig): Logic Apps reject calls that combine both schemes |
| `method` | string | `"POST"` | no | HTTP method. Retried requests are sent again: for POST, put an idempotency key in the body (a unique field of the item through 'Body Mapping', which reads content.data) or set 'Max Retries' to 0 when the endpoint is not idempotent Options: `POST`, `GET`, `PUT`, `PATCH`, `DELETE`. |
| `headers` | object | — | no | Static request headers (name to value). Give secret values as a whole ${ENV_VAR}; they are never logged. An Authorization header is not allowed with managed_identity |
| `auth_type` | string | `"managed_identity"` | no | 'managed_identity' sends a Microsoft Entra bearer token of the ContentFlow identity (default Azure credential); 'none' sends no authorization Options: `managed_identity`, `none`. |
| `token_scope` | string | `""` | no | Entra scope for the token; required for managed_identity and must end with /.default, for example https://management.azure.com/.default or an application ID URI followed by /.default |
| `body_mapping` | object | — | no | JSON body keys mapped to dotted paths in content.data, for example {"subject": "document.title"}. Missing fields (and fields whose value is null) are omitted unless 'Include Missing As Null' is enabled |
| `body_static` | object | — | no | Fixed values merged into the JSON body; string values may be a whole ${ENV_VAR}. A key must not also appear in 'Body Mapping' |
| `include_missing_as_null` | boolean | `false` | no | Send mapped body keys whose field is missing as null instead of omitting them |
| `query_mapping` | object | — | no | Query parameters mapped to dotted paths in content.data. Values are URL-encoded and added to the parameters already in the address; missing fields are omitted |
| `timeout_seconds` | integer | `30` | no | Timeout of one HTTP request Minimum: 1. |
| `async_polling` | boolean | `true` | no | When the endpoint answers 202 with a Location header, poll that address with GET (same authentication, except that a Location carrying a 'sig' query parameter is polled without authorization) until a final answer or the polling limit |
| `poll_interval_seconds` | integer | `5` | no | Wait between polls when the endpoint sends no valid Retry-After Minimum: 1. |
| `polling_timeout_seconds` | integer | `300` | no | Longest time spent polling one item; polling then ends with a failed result Minimum: 1. |
| `allowed_hosts` | array | — | no | Extra bare host names (no scheme, port, or path) that status addresses may point to, comma-separated. The host of 'URL' is always allowed; a Location on any other host is never called. Redirects are never followed |
| `max_retries` | integer | `3` | no | Retries for connection errors, timeouts, 429, and 5xx answers (other answers are final). Retries re-send the request, so use an idempotency key for non-idempotent endpoints Range: 0–10. |
| `retry_backoff_seconds` | number | `1` | no | Wait before the first retry; a valid Retry-After replaces it. Every wait is at least 1 second and at most 60 seconds Minimum: 1. |
| `retry_backoff_factor` | number | `2` | no | Multiplier applied to the backoff for each further retry Minimum: 1. |
| `output_field` | string | `"http_response"` | no | Field in content.data that receives {status, http_status, body, error, elapsed_ms} |
| `response_path` | string | `""` | no | Dotted path of the value to store as the result body from a JSON response; a missing path gives a failed result. Empty stores the whole response |

**Azure prerequisites:** the workload identity needs the target's permission: for example Microsoft Graph application
permissions (granted by an administrator), **Log Analytics Reader** on a workspace, or an authorization policy on a
Logic App trigger that accepts the identity.

**Example — a Log Analytics query built in an earlier step**

```yaml
    - id: lookup
      type: http_request
      settings:
        method: POST
        url: "${LOG_ANALYTICS_QUERY_URL}"          # https://api.loganalytics.azure.com/v1/workspaces/<id>/query
        token_scope: "https://api.loganalytics.io/.default"
        body_mapping:
          query: query                              # built by a template_renderer step
        body_static:
          timespan: "P7D"
        output_field: sign_ins
```

**Notes and gotchas**

- One fixed address per step: per-item paths need a value built into the query or body instead.
- Build query text (KQL, OData filters) in a [`template_renderer`](#template-renderer-template_renderer) step, escaping
  item values for the target language.
