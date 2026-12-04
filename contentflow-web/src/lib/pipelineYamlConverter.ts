import { Node, Edge, MarkerType } from "reactflow";
import yaml from "js-yaml";
import type { ExecutorWithUI } from "./executorUiMapper";
import { pipeline } from "stream";

/** A target of a conditional edge: the executor id and, optionally, its routing condition. */
export interface ConditionalEdgeTarget {
  target: string;
  condition?: string;
}

/**
 * How a source routes items over its conditional connections:
 * "first" = first match (YAML `conditional`), "all" = every match (YAML `conditional_parallel`).
 */
export type EdgeRoutingMode = "first" | "all";

/** Condition data carried by a canvas edge (`edge.data`). */
export interface EdgeConditionData {
  condition?: string;
  isDefault?: boolean;
  routingMode?: EdgeRoutingMode;
}

export interface EdgeConditionUpdate {
  condition?: string;
  isDefault?: boolean;
  routingMode: EdgeRoutingMode;
  /** Make the connection an ordinary one again (its condition, default flag and mode are dropped). */
  removeFromRouting?: boolean;
}

/** YAML condition value that marks the default route of a conditional edge. */
export const DEFAULT_ROUTE_CONDITION = "default";

/**
 * Edge type of the connections that carry a condition. It looks like the default connection and adds the
 * full condition as its hover text. Ordinary connections keep the default type.
 */
export const CONDITIONAL_EDGE_TYPE = "conditional";

const EDGE_LABEL_MAX_LENGTH = 32;
const PLAIN_EDGE_STYLE = { stroke: "hsl(var(--secondary))", strokeWidth: 2 };
// Conditional connections flow like the others; the colour and the condition label set them apart
const CONDITIONAL_EDGE_STYLE = { stroke: "hsl(var(--primary))", strokeWidth: 2 };

export interface PipelineYamlFormat {
  pipeline: {
    name?: string;
    description?: string;
    executors: Array<{
      id: string;
      name: string;
      type: string;
      position: { x: number; y: number };
      description?: string;
      settings?: Record<string, any>;
    }>;
    edges: Array<{
      from: string | string[];
      to: string | Array<string | ConditionalEdgeTarget>;
      type?: "sequential" | "parallel" | "join" | "conditional" | "conditional_parallel";
      wait_strategy?: "all" | "any";
      description?: string;
    }>;
    execution_sequence?: string[];
  };
}

type YamlEdge = PipelineYamlFormat["pipeline"]["edges"][number];

const isTargetObject = (value: unknown): value is ConditionalEdgeTarget =>
  typeof value === "object" && value !== null && !Array.isArray(value);

/** True when the edge carries a condition or is the default route. */
export function hasEdgeCondition(edge: Edge): boolean {
  const data = edge.data as EdgeConditionData | undefined;
  return !!data?.isDefault || !!data?.condition?.trim();
}

/**
 * True when the edge belongs to the conditional routing of its source: it has a condition, is the default
 * route, or carries the routing mode (an unconditional target of a conditional edge). The other connections
 * of the same source are ordinary edges, written as sequential, parallel or join edges.
 */
export function isInConditionalRouting(edge: Edge): boolean {
  const mode = (edge.data as EdgeConditionData | undefined)?.routingMode;
  return hasEdgeCondition(edge) || mode === "first" || mode === "all";
}

/** The connections of `source` that take part in its conditional routing. */
export function getConditionalRoutingEdges(edges: Edge[], source: string): Edge[] {
  return edges.filter((edge) => edge.source === source && isInConditionalRouting(edge));
}

function buildEdgeLabel(data: EdgeConditionData): string {
  const text = data.isDefault ? DEFAULT_ROUTE_CONDITION : (data.condition ?? "").replace(/\s+/g, " ").trim();
  return text.length > EDGE_LABEL_MAX_LENGTH ? `${text.slice(0, EDGE_LABEL_MAX_LENGTH - 1).trimEnd()}…` : text;
}

/**
 * Return the edge carrying the given condition data and the presentation that matches it:
 * the conditional colour, a label (the condition, or `default`) and the conditional edge type when it has a
 * condition, the plain connection style (and the default edge type) otherwise. Empty data makes the edge an
 * ordinary connection (no condition, default flag or routing mode). Data with only a routing mode keeps the
 * edge in its source's conditional routing as an unconditional target.
 */
export function setEdgeConditionData(edge: Edge, data: EdgeConditionData): Edge {
  const clean: EdgeConditionData = {};
  const condition = data.isDefault ? undefined : data.condition?.trim() || undefined;
  if (condition) clean.condition = condition;
  if (data.isDefault) clean.isDefault = true;
  if (data.routingMode) clean.routingMode = data.routingMode;

  const nextData: Record<string, unknown> = { ...(edge.data ?? {}) };
  delete nextData.condition;
  delete nextData.isDefault;
  delete nextData.routingMode;
  Object.assign(nextData, clean);

  // Drop the previous label and data; they are rebuilt from the condition below
  const {
    label, labelStyle, labelShowBg, labelBgStyle, labelBgPadding, labelBgBorderRadius, ariaLabel, data: previousData,
    ...rest
  } = edge;
  const base: Edge = Object.keys(nextData).length > 0 ? { ...rest, data: nextData } : rest;

  if (!hasEdgeCondition({ ...base, data: clean } as Edge)) {
    const plain: Edge = { ...base, animated: true, style: { ...PLAIN_EDGE_STYLE } };
    if (plain.type === CONDITIONAL_EDGE_TYPE) plain.type = "default";
    return plain;
  }

  return {
    ...base,
    type: CONDITIONAL_EDGE_TYPE,
    animated: true,
    style: { ...CONDITIONAL_EDGE_STYLE },
    label: buildEdgeLabel(clean),
    labelStyle: {
      fontSize: 11,
      fontWeight: 600,
      fontStyle: clean.isDefault ? "italic" : "normal",
      fill: "hsl(var(--foreground))",
    },
    labelShowBg: true,
    labelBgStyle: { fill: "hsl(var(--card))", stroke: "hsl(var(--primary))", strokeWidth: 1 },
    labelBgPadding: [6, 3],
    labelBgBorderRadius: 4,
    ariaLabel: `Condition: ${clean.isDefault ? DEFAULT_ROUTE_CONDITION : clean.condition}`,
  };
}

/**
 * Apply an edit of the condition dialog: set the condition or default flag of one connection and the
 * routing mode of the conditional routing of its source. Saving makes the connection part of that routing
 * (the other, untouched connections of the source stay ordinary). `removeFromRouting` makes it ordinary
 * again. When no connection of the routing keeps a condition or default, all of them go back to ordinary
 * connections.
 */
export function applyEdgeCondition(edges: Edge[], edgeId: string, update: EdgeConditionUpdate): Edge[] {
  const edited = edges.find((edge) => edge.id === edgeId);
  if (!edited) return edges;
  const remove = !!update.removeFromRouting;

  const fieldsOf = (edge: Edge): EdgeConditionData => {
    const data = edge.data as EdgeConditionData | undefined;
    if (edge.id !== edgeId) return { condition: data?.condition, isDefault: data?.isDefault };
    return remove ? {} : { condition: update.condition, isDefault: update.isDefault };
  };

  const routing = edges.filter(
    (edge) => edge.source === edited.source && (edge.id === edgeId ? !remove : isInConditionalRouting(edge))
  );
  const routingIds = new Set(routing.map((edge) => edge.id));
  const routingIsConditional = routing.some((edge) => hasEdgeCondition({ ...edge, data: fieldsOf(edge) } as Edge));

  return edges.map((edge) => {
    if (edge.source !== edited.source) return edge;

    // Nothing conditional is left: every connection that took part goes back to an ordinary one
    if (!routingIsConditional) {
      return edge.id === edgeId || isInConditionalRouting(edge) ? setEdgeConditionData(edge, {}) : edge;
    }
    if (edge.id === edgeId) {
      return setEdgeConditionData(edge, remove ? {} : { ...fieldsOf(edge), routingMode: update.routingMode });
    }
    if (remove || !routingIds.has(edge.id)) return edge;
    return setEdgeConditionData(edge, { ...fieldsOf(edge), routingMode: update.routingMode });
  });
}

/** Routing mode of a conditional routing, from its connections ("all" when none records one). */
export function getSourceRoutingMode(routingEdges: Edge[]): EdgeRoutingMode {
  const recorded = routingEdges
    .map((edge) => (edge.data as EdgeConditionData | undefined)?.routingMode)
    .find((mode) => mode === "first" || mode === "all");
  return recorded ?? "all";
}

/**
 * Problems that make the conditional connections of a pipeline invalid (the pipeline engine rejects them
 * when it builds the pipeline). Only the connections that take part in a source's conditional routing are
 * checked; its ordinary connections are not. `nodeName` turns an executor id into a readable name.
 */
export function findConditionalEdgeIssues(edges: Edge[], nodeName: (nodeId: string) => string = (id) => id): string[] {
  const routingBySource = new Map<string, Edge[]>();
  edges.filter(isInConditionalRouting).forEach((edge) => {
    routingBySource.set(edge.source, [...(routingBySource.get(edge.source) ?? []), edge]);
  });

  const issues: string[] = [];
  routingBySource.forEach((routing, source) => {
    if (!routing.some(hasEdgeCondition)) return;

    const defaults = routing.filter((edge) => (edge.data as EdgeConditionData | undefined)?.isDefault);
    if (defaults.length > 1) {
      issues.push(`"${nodeName(source)}" has more than one default connection.`);
    }
    if (getSourceRoutingMode(routing) === "first") {
      routing
        .filter((edge) => !hasEdgeCondition(edge))
        .forEach((edge) => {
          issues.push(
            `First match: the connection "${nodeName(source)}" → "${nodeName(edge.target)}" needs a condition or must be the default route.`
          );
        });
    }
  });
  return issues;
}

function toConditionalYamlEdge(source: string, routing: Edge[]): YamlEdge {
  return {
    from: source,
    to: routing.map((edge) => {
      const data = edge.data as EdgeConditionData | undefined;
      const target: ConditionalEdgeTarget = { target: edge.target };
      if (data?.isDefault) {
        target.condition = DEFAULT_ROUTE_CONDITION;
      } else if (data?.condition?.trim()) {
        target.condition = data.condition.trim();
      }
      return target;
    }),
    type: getSourceRoutingMode(routing) === "first" ? "conditional" : "conditional_parallel",
  };
}

/**
 * Convert ReactFlow nodes and edges to YAML format
 */
export function nodesToYaml(
  nodes: Node[],
  edges: Edge[],
  pipelineName?: string,
  pipelineDescription?: string
): string {
  // The connections of a source that take part in its conditional routing (a condition, the default route or
  // the routing mode on the edge) are written as one conditional edge. The other connections of that source
  // stay ordinary and go through the sequential, parallel and join logic below. A routing without any
  // condition or default is not conditional.
  const routingBySource = new Map<string, Edge[]>();
  edges.filter(isInConditionalRouting).forEach((edge) => {
    routingBySource.set(edge.source, [...(routingBySource.get(edge.source) ?? []), edge]);
  });
  const conditionalRoutings = new Map<string, Edge[]>();
  routingBySource.forEach((routing, source) => {
    if (routing.some(hasEdgeCondition)) conditionalRoutings.set(source, routing);
  });
  const isConditionalEdge = (edge: Edge) => conditionalRoutings.get(edge.source)?.includes(edge) ?? false;

  // Group the ordinary edges by source to detect parallel patterns
  const edgesBySource = new Map<string, string[]>();
  const edgesByTarget = new Map<string, string[]>();
  
  edges.forEach((edge) => {
    if (isConditionalEdge(edge)) return;

    // Group by source
    if (!edgesBySource.has(edge.source)) {
      edgesBySource.set(edge.source, []);
    }
    edgesBySource.get(edge.source)!.push(edge.target);
    
    // Group by target
    if (!edgesByTarget.has(edge.target)) {
      edgesByTarget.set(edge.target, []);
    }
    edgesByTarget.get(edge.target)!.push(edge.source);
  });
  
  // Convert edges to YAML format
  const yamlEdges: YamlEdge[] = [];
  
  const processedPairs = new Set<string>();
  
  edges.forEach((edge) => {
    // Conditional routing: one edge per source with a target object per connection
    if (isConditionalEdge(edge)) {
      const pairKey = `conditional:${edge.source}`;
      if (!processedPairs.has(pairKey)) {
        yamlEdges.push(toConditionalYamlEdge(edge.source, conditionalRoutings.get(edge.source)!));
        processedPairs.add(pairKey);
      }
      return;
    }

    const sourceTargets = edgesBySource.get(edge.source) || [];
    const targetSources = edgesByTarget.get(edge.target) || [];
    
    // Check if this is a parallel fan-out (one source, multiple targets)
    if (sourceTargets.length > 1) {
      const pairKey = `${edge.source}->${sourceTargets.sort().join(",")}`;
      if (!processedPairs.has(pairKey)) {
        yamlEdges.push({
          from: edge.source,
          to: sourceTargets,
          type: "parallel",
        });
        processedPairs.add(pairKey);
      }
    }
    // Check if this is a join fan-in (multiple sources, one target)
    else if (targetSources.length > 1) {
      const pairKey = `${targetSources.sort().join(",")}->${edge.target}`;
      if (!processedPairs.has(pairKey)) {
        yamlEdges.push({
          from: targetSources,
          to: edge.target,
          type: "join",
          wait_strategy: "all",
        });
        processedPairs.add(pairKey);
      }
    }
    // Simple sequential edge
    else {
      const pairKey = `${edge.source}->${edge.target}`;
      if (!processedPairs.has(pairKey)) {
        yamlEdges.push({
          from: edge.source,
          to: edge.target,
          type: "sequential",
        });
        processedPairs.add(pairKey);
      }
    }
  });

  const pipelineData: PipelineYamlFormat = {
    pipeline: {
      name: pipelineName || "Untitled Pipeline",
      description: pipelineDescription || "",
      executors: nodes.map((node) => {
        // Extract the actual settings from node.data.config
        const actualSettings = node.data.config?.settings || {};
        
        const executor: any = {
          id: node.id,
          name: node.data.config?.name || node.data.label || node.data.executor?.name || "Unnamed",
          type: node.data.executor?.id || "unknown",
          position: {
            x: Math.round(node.position.x),
            y: Math.round(node.position.y),
          },
          ...(node.data.config?.description || node.data.executor?.description
            ? { description: node.data.config?.description || node.data.executor.description }
            : {}),
          ...(Object.keys(actualSettings).length > 0
            ? { settings: actualSettings }
            : {}),
        };

        // Handle sub-pipeline with pipeline reference
        if (node.type === "subpipeline" && (node.data.selectedPipelineId || node.data.config?.selectedPipelineId)) {
          executor.settings = {
            ...(executor.settings || {}),
            pipeline_id: node.data.selectedPipelineId || node.data.config?.selectedPipelineId,
            pipeline: node.data.selectedPipelineName || node.data.config?.selectedPipelineName || "Unknown Pipeline",
          };
        }

        return executor;
      }),
      edges: yamlEdges,
    },
  };

  return yaml.dump(pipelineData, {
    indent: 2,
    lineWidth: 120,
    noRefs: true,
    //flowLevel: 3, // Use flow style for nested arrays (like edge to/from arrays)
  });
}

/*
 * Layered layout for executors without a saved position (pipelines published as YAML only).
 * Executor cards are 220 px wide and about 115 px high (sub-pipeline and for-each cards are wider and
 * taller); connection labels sit halfway between two rows.
 */
// Card sizes by node type (executor cards are fixed at 220 x 117 px; sub-pipeline and for-each cards grow with
// their content, these are typical sizes). Connection labels sit halfway between two rows.
const LAYOUT_NODE_SIZES: Record<string, { width: number; height: number }> = {
  executor: { width: 220, height: 120 },
  subpipeline: { width: 360, height: 280 },
  foreachcontent: { width: 360, height: 260 },
};
const LAYOUT_COLUMN_GAP = 100; // between the cards of a row
// Targets of conditional connections show a label (up to about 192 px) at the middle of each connection, so
// two labelled siblings need twice that between their centres
const LAYOUT_LABELLED_COLUMN_GAP = 180;
const LAYOUT_ROW_GAP = 80; // between rows (executor rows are 200 px apart)
const LAYOUT_ORIGIN_X = 50;

const layoutSize = (node: Node) => LAYOUT_NODE_SIZES[node.type ?? "executor"] ?? LAYOUT_NODE_SIZES.executor;

/** Positions as close as possible to `desired` (least squares) with `gaps[k]` at least between neighbours k and k+1. */
function placeRow(desired: number[], gaps: number[]): number[] {
  const offsets: number[] = [];
  desired.forEach((_, k) => offsets.push(k === 0 ? 0 : offsets[k - 1] + gaps[k - 1]));

  // Pool adjacent violators on the positions without the minimum gaps
  const blocks: Array<{ sum: number; count: number }> = [];
  desired.forEach((value, k) => {
    blocks.push({ sum: value - offsets[k], count: 1 });
    while (blocks.length > 1) {
      const last = blocks[blocks.length - 1];
      const previous = blocks[blocks.length - 2];
      if (previous.sum / previous.count <= last.sum / last.count) break;
      previous.sum += last.sum;
      previous.count += last.count;
      blocks.pop();
    }
  });

  const positions: number[] = [];
  blocks.forEach((block) => {
    for (let i = 0; i < block.count; i++) positions.push(block.sum / block.count + offsets[positions.length]);
  });
  return positions;
}

/**
 * Deterministic layered layout: the row of an executor is its longest path from the start executors (the edges
 * that close a cycle are ignored, executors that cannot be reached go to a last row), the order within a row
 * follows the average position of the parents, and each row is centred on its parents. Returns the top-left
 * position of each node.
 */
function layeredLayout(nodes: Node[], edges: Edge[]): Map<string, { x: number; y: number }> {
  const ids = nodes.map((node) => node.id);
  const sizeOf = new Map(nodes.map((node) => [node.id, layoutSize(node)] as const));
  const index = new Map(ids.map((id, position) => [id, position] as const));
  const childrenOf = new Map<string, string[]>(ids.map((id) => [id, []]));
  const hasParent = new Set<string>();
  const labelledParents = new Map<string, Set<string>>();
  edges.forEach((edge) => {
    const children = childrenOf.get(edge.source);
    if (!children || !index.has(edge.target) || edge.source === edge.target || children.includes(edge.target)) return;
    children.push(edge.target);
    hasParent.add(edge.target);
    if (hasEdgeCondition(edge)) {
      labelledParents.set(edge.target, (labelledParents.get(edge.target) ?? new Set<string>()).add(edge.source));
    }
  });

  const starts = ids.filter((id) => !hasParent.has(id));
  const roots = starts.length > 0 ? starts : ids.slice(0, 1);
  const keptChildren = new Map<string, string[]>(ids.map((id) => [id, []]));
  const keptParents = new Map<string, string[]>(ids.map((id) => [id, []]));
  const state = new Map<string, "open" | "done">();
  const postOrder: string[] = [];
  const visit = (id: string) => {
    state.set(id, "open");
    childrenOf.get(id)!.forEach((child) => {
      if (state.get(child) === "open") return; // closes a cycle
      keptChildren.get(id)!.push(child);
      keptParents.get(child)!.push(id);
      if (!state.has(child)) visit(child);
    });
    state.set(id, "done");
    postOrder.push(id);
  };
  roots.forEach((root) => {
    if (!state.has(root)) visit(root);
  });

  const level = new Map<string, number>(roots.map((id) => [id, 0]));
  [...postOrder].reverse().forEach((id) => {
    const next = (level.get(id) ?? 0) + 1;
    keptChildren.get(id)!.forEach((child) => level.set(child, Math.max(level.get(child) ?? 0, next)));
  });
  const lastLevel = Math.max(0, ...level.values());
  ids.filter((id) => !state.has(id)).forEach((id) => level.set(id, lastLevel + 1));

  const rows: string[][] = [];
  ids.forEach((id) => {
    const rowIndex = level.get(id)!;
    rows[rowIndex] = [...(rows[rowIndex] ?? []), id];
  });

  const shareLabelledParent = (a: string, b: string) =>
    [...(labelledParents.get(a) ?? [])].some((parent) => labelledParents.get(b)?.has(parent));

  // Horizontal positions are card centres, so a parent sits above the middle of its children
  const centreOf = new Map<string, number>();
  rows.forEach((row) => {
    const ordered = row
      .map((id) => {
        const parentCentres = keptParents.get(id)!.map((parent) => centreOf.get(parent)!);
        return {
          id,
          key: parentCentres.length > 0 ? parentCentres.reduce((sum, x) => sum + x, 0) / parentCentres.length : undefined,
        };
      })
      .sort((a, b) => (a.key ?? 0) - (b.key ?? 0) || index.get(a.id)! - index.get(b.id)!);
    const desired = ordered.map(
      (entry, position) => entry.key ?? position * (LAYOUT_NODE_SIZES.executor.width + LAYOUT_COLUMN_GAP)
    );
    const gaps = ordered.slice(1).map((entry, position) => {
      const previous = ordered[position].id;
      const gap = shareLabelledParent(previous, entry.id) ? LAYOUT_LABELLED_COLUMN_GAP : LAYOUT_COLUMN_GAP;
      return (sizeOf.get(previous)!.width + sizeOf.get(entry.id)!.width) / 2 + gap;
    });
    placeRow(desired, gaps).forEach((centre, position) => centreOf.set(ordered[position].id, centre));
  });

  const minLeft = Math.min(...ids.map((id) => centreOf.get(id)! - sizeOf.get(id)!.width / 2));
  const rowTops: number[] = [];
  let top = 0;
  rows.forEach((row, rowIndex) => {
    rowTops[rowIndex] = top;
    top += Math.max(...row.map((id) => sizeOf.get(id)!.height)) + LAYOUT_ROW_GAP;
  });

  return new Map(
    ids.map((id) => [
      id,
      {
        x: Math.round(centreOf.get(id)! - sizeOf.get(id)!.width / 2 - minLeft + LAYOUT_ORIGIN_X),
        y: rowTops[level.get(id)!],
      },
    ])
  );
}

/**
 * Convert YAML string back to ReactFlow nodes and edges
 */
export function yamlToNodes(
  yamlString: string,
  executorTypes: ExecutorWithUI[]
): {
  nodes: Node[];
  edges: Edge[];
  pipelineName: string;
  pipelineDescription: string;
} {
  try {
    const data = yaml.load(yamlString) as PipelineYamlFormat;

    if (!data.pipeline) {
      throw new Error("Invalid pipeline YAML: missing 'pipeline' key");
    }

    const { pipeline } = data;
    const executorDefs = pipeline.executors || [];

    // Convert executors to nodes
    const nodes: Node[] = executorDefs.map((executor, executorIndex) => {
      // Find the executor type from the catalog
      const executorType = executorTypes.find((et) => et.id === executor.type);

      // Separate pipeline_id from regular settings for sub-pipelines
      const { pipeline_id, pipeline, ...regularSettings } = executor.settings || {};
      
      const nodeData: any = {
        label: executor.name,
        executor: executorType || {
          id: executor.type,
          name: executor.name,
          category: "unknown",
          color: "bg-gray-500",
          icon: null,
          description: executor.description || "",
        },
        config: {
          name: executor.name,
          description: executor.description || "",
          settings: regularSettings,
        },
      };

      // Handle sub-pipeline with pipeline reference
      if (executorType?.category === "pipeline" && pipeline_id) {
        nodeData.selectedPipelineId = pipeline_id;
        nodeData.config.selectedPipelineId = pipeline_id;
        nodeData.selectedPipelineName = pipeline;
        nodeData.config.selectedPipelineName = pipeline;
      }

      // Determine node type based on category
      const getNodeType = (et: typeof executorType): string => {
        if (et?.category === "pipeline") return "subpipeline";
        if (et?.category === "control_flow" || et?.id === "for_each_content") return "foreachcontent";
        return "executor";
      };

      return {
        id: executor.id,
        type: getNodeType(executorType),
        // Placeholder for executors without a saved position (a single column, kept for execution_sequence
        // pipelines); pipelines with explicit edges get a layered layout below
        position: executor.position || { x: 250, y: executorIndex * 150 },
        data: nodeData,
      };
    });

    // Convert connections to edges
    const edges: Edge[] = [];
    const edgeMap = new Map<string, boolean>(); // Track processed edges
    
    (pipeline.edges || []).forEach((edgeDef, index) => {
      const from = edgeDef.from;
      const to = edgeDef.to;
      const targets = Array.isArray(to) ? to : isTargetObject(to) ? [to] : [];

      // Conditional edge: `to` holds target objects ({ target, condition? }), one canvas edge per target
      if (targets.some(isTargetObject)) {
        if (typeof from !== "string") {
          throw new Error("A conditional edge needs a single source in 'from'");
        }
        // `conditional` (also the default for target objects) = first match, `conditional_parallel` = every match
        const routingMode: EdgeRoutingMode =
          edgeDef.type === "conditional_parallel" || edgeDef.type === "parallel" ? "all" : "first";

        targets.forEach((entry) => {
          const targetId = isTargetObject(entry) ? entry.target : entry;
          if (typeof targetId !== "string" || targetId === "") {
            throw new Error(`An edge from '${from}' has a target without a 'target' id`);
          }
          const rawCondition = isTargetObject(entry) && entry.condition != null ? String(entry.condition).trim() : "";
          const data: EdgeConditionData = { routingMode };
          if (rawCondition.toLowerCase() === DEFAULT_ROUTE_CONDITION) {
            data.isDefault = true;
          } else if (rawCondition) {
            data.condition = rawCondition;
          }

          const edgeKey = `${from}->${targetId}`;
          if (!edgeMap.has(edgeKey)) {
            edges.push(
              setEdgeConditionData(
                {
                  id: `${from}-${targetId}-${edges.length}`,
                  source: from,
                  target: targetId,
                  type: "default",
                  markerEnd: { type: MarkerType.ArrowClosed },
                },
                data
              )
            );
            edgeMap.set(edgeKey, true);
          }
        });
      }
      // Handle parallel edges: from -> [to1, to2, to3]
      else if (typeof from === "string" && Array.isArray(to)) {
        (to as string[]).forEach((target) => {
          const edgeKey = `${from}->${target}`;
          if (!edgeMap.has(edgeKey)) {
            edges.push({
              id: `${from}-${target}-${edges.length}`,
              source: from,
              target: target,
              type: "default",
              animated: true,
              markerEnd: { type: "arrowclosed" as any },
              style: { stroke: "hsl(var(--secondary))", strokeWidth: 2 },
            });
            edgeMap.set(edgeKey, true);
          }
        });
      }
      // Handle join edges: [from1, from2] -> to
      else if (Array.isArray(from) && typeof to === "string") {
        from.forEach((source) => {
          const edgeKey = `${source}->${to}`;
          if (!edgeMap.has(edgeKey)) {
            edges.push({
              id: `${source}-${to}-${edges.length}`,
              source: source,
              target: to,
              type: "default",
              animated: true,
              markerEnd: { type: "arrowclosed" as any },
              style: { stroke: "hsl(var(--secondary))", strokeWidth: 2 },
            });
            edgeMap.set(edgeKey, true);
          }
        });
      }
      // Handle sequential edge: from -> to
      else if (typeof from === "string" && typeof to === "string") {
        const edgeKey = `${from}->${to}`;
        if (!edgeMap.has(edgeKey)) {
          edges.push({
            id: `${from}-${to}-${edges.length}`,
            source: from,
            target: to,
            type: "default",
            animated: true,
            markerEnd: { type: "arrowclosed" as any },
            style: { stroke: "hsl(var(--secondary))", strokeWidth: 2 },
          });
          edgeMap.set(edgeKey, true);
        }
      }
    });

    // No explicit edges: connect consecutive executors of execution_sequence
    if (
      (!pipeline.edges || pipeline.edges.length === 0) &&
      Array.isArray(pipeline.execution_sequence)
    ) {
      const sequence = pipeline.execution_sequence;
      for (let index = 0; index < sequence.length - 1; index++) {
        const from = sequence[index];
        const to = sequence[index + 1];
        if (typeof from !== "string" || typeof to !== "string") continue;

        const edgeKey = `${from}->${to}`;
        if (!edgeMap.has(edgeKey)) {
          edges.push({
            id: `${from}-${to}-${index}`,
            source: from,
            target: to,
            type: "default",
            animated: true,
            markerEnd: { type: MarkerType.ArrowClosed },
            style: { stroke: "hsl(var(--secondary))", strokeWidth: 2 },
          });
          edgeMap.set(edgeKey, true);
        }
      }
    }

    // Executors without a saved position are laid out in rows by their connections. Saved positions are kept;
    // when only some executors have one, the others form their own block below the positioned ones.
    if (executorDefs.length > 0 && (pipeline.edges || []).length > 0) {
      const unpositioned = nodes.filter((_, position) => !executorDefs[position].position);
      if (unpositioned.length > 0) {
        const layout = layeredLayout(unpositioned, edges);
        const positioned = nodes.filter((_, position) => !!executorDefs[position].position);
        const blockX = positioned.length > 0 ? Math.min(...positioned.map((node) => node.position.x)) : LAYOUT_ORIGIN_X;
        const blockY =
          positioned.length > 0
            ? Math.max(...positioned.map((node) => node.position.y + layoutSize(node).height)) + LAYOUT_ROW_GAP
            : 0;
        unpositioned.forEach((node) => {
          const point = layout.get(node.id)!;
          node.position = { x: point.x - LAYOUT_ORIGIN_X + blockX, y: point.y + blockY };
        });
      }
    }

    return {
      nodes,
      edges,
      pipelineName: pipeline.name || "Untitled Pipeline",
      pipelineDescription: pipeline.description || "",
    };
  } catch (error) {
    throw new Error(
      `Failed to parse YAML: ${error instanceof Error ? error.message : "Unknown error"}`
    );
  }
}

/**
 * Validate YAML syntax without converting
 */
export function validateYaml(yamlString: string): {
  isValid: boolean;
  error?: string;
} {
  try {
    yaml.load(yamlString);
    return { isValid: true };
  } catch (error) {
    return {
      isValid: false,
      error: error instanceof Error ? error.message : "Invalid YAML syntax",
    };
  }
}
