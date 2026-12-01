# Conditional Routing Sample

Conditions on the connections between executors route each content item to the branch it
belongs to. The sample runs **offline** with catalog executors only (`pass_through`,
`field_mapper`, `fan_in_aggregator`): no Azure services or credentials are needed.

## What it shows

| Pipeline | Edge type | Behavior |
|---|---|---|
| `first_match_routing` | `conditional` | Each ticket goes to the **first** target, in the order written, whose condition it meets; tickets that meet none go to the `default` target |
| `every_match_routing` | `conditional_parallel` | Each ticket goes to **every** target whose condition it meets; a target without a condition gets every ticket; the `default` target gets the tickets that met no condition |

Both end in a join (`fan_in_aggregator`) that fires once and merges what the branches received.

## Run it

From this folder, with the library environment active:

```bash
python conditional_example.py
```

Expected output (abridged):

```text
First match (type: conditional), with a default target
  T-100  billing   high  -> billing_queue
  T-102  technical high  -> tech_urgent_queue      # also meets the tech_queue condition: first match wins
  T-104  account   low   -> general_queue          # default

Every match (type: conditional_parallel), an unconditional target and a default
  T-100  billing   high  -> audit_log, billing_review, escalate, notify_billing
  T-103  technical low   -> audit_log, triage      # met no condition: default
```

`field_mapper` steps mark each ticket they process (`data.handled_by.<step id>`), which is how the
script shows the branches a ticket went through.

## Syntax

```yaml
edges:
  - from: classify
    to:
      - target: billing_queue
        condition: "data.category == 'billing'"
      - target: tech_queue
        condition: "data.category == 'technical'"
      - target: general_queue
        condition: default          # the items that met no other condition
    type: conditional               # or conditional_parallel
```

- `type: conditional` (also when `type` is left out or is `sequential`, and `to` holds objects):
  first match. Every target needs a `condition` or `default`.
- `type: conditional_parallel` (also `type: parallel` with objects): every match. A target without a
  `condition` receives every item.
- `condition: default` marks the default target; an edge has at most one.
- An item that meets no condition, with no default, does not continue past that edge.
- Conditions use the same language as the per-step `condition` setting: `data.*`, `id.*` and
  `summary_data.*` fields; operators `==`, `!=`, `>`, `>=`, `<`, `<=`, `contains`, `not_contains`,
  `in`, `not_in`, `starts_with`, `ends_with`, `regex_match`, `is_empty`, `is_not_empty`, combined
  with `and` / `or`.

## How it works

- Conditions are evaluated **per item**: a batch of tickets is split across the branches, and each
  branch only sees the tickets routed to it (so the steps after the first one in a branch need no
  condition of their own).
- A branch that gets no tickets still receives an empty "not routed" batch. Every executor passes it
  on without processing it, so a join after the branches receives a message from every branch and
  fires once. The join ignores the empty batches.
- The factory adds an internal routing step for each conditional edge. It is not part of the pipeline
  definition and does not appear in the events or results of `PipelineExecutor`. The branches run at
  the same time, as with a `parallel` edge.
- A conditional edge can start at the input executor of a pipeline. When the worker resumes a pipeline
  whose input executor already ran, it keeps that executor as a `pass_through` step so the
  conditions still apply (otherwise it removes the input executor and its edges, as before).
- Conditions are checked when the pipeline is built: a target without `target`, a condition that
  cannot be parsed (including an invalid `regex_match` pattern), two defaults, or an unknown key raise
  a `ValueError` that names the edge and the target.

See `samples/PARALLEL_WORKFLOWS_GUIDE.md` for more patterns.
