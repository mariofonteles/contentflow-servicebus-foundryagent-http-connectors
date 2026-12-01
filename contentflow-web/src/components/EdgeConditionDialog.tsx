import { FormEvent, useState } from "react";
import { Edge } from "reactflow";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Alert } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { RadioGroup, RadioGroupItem } from "@/components/ui/radio-group";
import {
  EdgeConditionData,
  EdgeConditionUpdate,
  EdgeRoutingMode,
  applyEdgeCondition,
  findConditionalEdgeIssues,
  getConditionalRoutingEdges,
  getSourceRoutingMode,
  hasEdgeCondition,
  isInConditionalRouting,
} from "@/lib/pipelineYamlConverter";

interface EdgeConditionDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  /** The connection being edited; `null` while the dialog is closed. */
  edge: Edge | null;
  /** Every connection of the canvas (used to check the other connections of the same source). */
  edges: Edge[];
  getNodeName: (nodeId: string) => string;
  onSave: (edgeId: string, update: EdgeConditionUpdate) => void;
}

interface EdgeConditionFormProps extends Omit<EdgeConditionDialogProps, "open" | "edge"> {
  edge: Edge;
}

const EdgeConditionForm = ({ edge, edges, getNodeName, onOpenChange, onSave }: EdgeConditionFormProps) => {
  const data = (edge.data ?? {}) as EdgeConditionData;
  const outgoing = edges.filter((candidate) => candidate.source === edge.source);
  // Only the connections that take part in the conditional routing of the source share its mode and default
  const routing = getConditionalRoutingEdges(edges, edge.source);
  const isInRouting = isInConditionalRouting(edge);
  const sourceHasRouting = routing.some(hasEdgeCondition);
  const otherDefault = routing.find(
    (candidate) => candidate.id !== edge.id && (candidate.data as EdgeConditionData | undefined)?.isDefault
  );

  const [condition, setCondition] = useState(data.condition ?? "");
  const [isDefault, setIsDefault] = useState(!!data.isDefault);
  const [routingMode, setRoutingMode] = useState<EdgeRoutingMode>(data.routingMode ?? getSourceRoutingMode(routing));

  const update: EdgeConditionUpdate = {
    condition: isDefault ? undefined : condition.trim() || undefined,
    isDefault,
    routingMode,
  };
  // Check the result of the edit as a whole, so a change that leaves any routed connection invalid is blocked
  const issues = findConditionalEdgeIssues(
    applyEdgeCondition(edges, edge.id, update).filter((candidate) => candidate.source === edge.source),
    getNodeName
  );
  const routingSize = isInRouting ? routing.length : routing.length + 1;
  const ordinaryCount = outgoing.length - routingSize;

  const handleSubmit = (event: FormEvent) => {
    event.preventDefault();
    if (issues.length > 0) return;
    onSave(edge.id, update);
  };

  return (
    <form onSubmit={handleSubmit}>
      <DialogHeader>
        <DialogTitle>Connection condition</DialogTitle>
        <DialogDescription>
          {getNodeName(edge.source)} → {getNodeName(edge.target)}
        </DialogDescription>
      </DialogHeader>

      <div className="grid gap-4 py-4">
        {!isInRouting && sourceHasRouting && (
          <p className="text-xs text-muted-foreground rounded-md border border-border p-3">
            This is an ordinary connection: it is not part of the conditional routing of {getNodeName(edge.source)} and
            sends every item. Saving adds it to that routing; Cancel leaves it as it is.
          </p>
        )}

        <div className="grid gap-2">
          <Label htmlFor="edge-condition">Condition</Label>
          <Input
            id="edge-condition"
            value={condition}
            onChange={(e) => setCondition(e.target.value)}
            placeholder="data.category == 'A'"
            disabled={isDefault}
            autoFocus
          />
          <div className="text-xs text-muted-foreground space-y-1">
            <p>
              {routingMode === "all"
                ? "Leave empty to send every item through this connection."
                : "Required in First match mode, unless this is the default route."}
            </p>
            <p>
              Fields: <code>data.*</code>, <code>id.*</code>, <code>summary_data.*</code>. Operators: <code>==</code>,{" "}
              <code>!=</code>, <code>&gt;</code>, <code>&gt;=</code>, <code>&lt;</code>, <code>&lt;=</code>,{" "}
              <code>contains</code>, <code>not_contains</code>, <code>in [..]</code>, <code>not_in [..]</code>,{" "}
              <code>starts_with</code>, <code>ends_with</code>, <code>regex_match</code>, <code>is_empty</code>,{" "}
              <code>is_not_empty</code>; combine with <code>and</code> / <code>or</code>.
            </p>
            <p>
              Examples: <code>data.type in ['a', 'b']</code> · <code>data.score &gt;= 0.8 and data.language == 'en'</code>
            </p>
          </div>
        </div>

        <div className="flex items-start gap-3">
          <Checkbox
            id="edge-default"
            checked={isDefault}
            onCheckedChange={(checked) => setIsDefault(checked === true)}
            disabled={!!otherDefault && !isDefault}
            className="mt-0.5"
          />
          <div className="grid gap-1">
            <Label htmlFor="edge-default">Default route</Label>
            <p className="text-xs text-muted-foreground">
              Receives the items that match none of the conditions of this step's other conditional connections. Only
              one connection per step can be the default.
              {otherDefault && !isDefault && (
                <> “{getNodeName(otherDefault.target)}” is already the default: clear it there first.</>
              )}
            </p>
          </div>
        </div>

        <div className="grid gap-2">
          <Label>Routing of {getNodeName(edge.source)}</Label>
          <RadioGroup
            value={routingMode}
            onValueChange={(value) => setRoutingMode(value as EdgeRoutingMode)}
            className="gap-3"
          >
            <div className="flex items-start gap-3">
              <RadioGroupItem value="first" id="edge-mode-first" className="mt-0.5" />
              <div className="grid gap-1">
                <Label htmlFor="edge-mode-first">First match</Label>
                <p className="text-xs text-muted-foreground">
                  Each item goes to the first connection whose condition is true (in YAML order), or to the default.
                  Every connection in the routing needs a condition or must be the default.
                </p>
              </div>
            </div>
            <div className="flex items-start gap-3">
              <RadioGroupItem value="all" id="edge-mode-all" className="mt-0.5" />
              <div className="grid gap-1">
                <Label htmlFor="edge-mode-all">Every match</Label>
                <p className="text-xs text-muted-foreground">
                  Each item goes to every connection whose condition is true. A connection without a condition
                  receives every item; the default receives the items that matched nothing.
                </p>
              </div>
            </div>
          </RadioGroup>
          <p className="text-xs text-muted-foreground">
            The routing applies to the {routingSize} connection{routingSize === 1 ? "" : "s"} of this step in the
            conditional routing.
            {ordinaryCount > 0 &&
              ` The other ${ordinaryCount} connection${ordinaryCount === 1 ? " is" : "s are"} ordinary and send every item.`}
          </p>
        </div>

        {issues.length > 0 && (
          <Alert variant="destructive" className="py-3">
            <ul className="list-disc pl-4 text-sm space-y-1">
              {issues.map((issue) => (
                <li key={issue}>{issue}</li>
              ))}
            </ul>
            {routingMode === "first" && (
              <p className="text-xs mt-2">Choose “Every match” to leave a connection without a condition.</p>
            )}
          </Alert>
        )}
      </div>

      <DialogFooter>
        {isInRouting && (
          <Button
            type="button"
            variant="ghost"
            className="sm:mr-auto"
            title="Make this an ordinary connection that sends every item"
            onClick={() => onSave(edge.id, { routingMode, removeFromRouting: true })}
          >
            Remove from conditional routing
          </Button>
        )}
        <Button type="button" variant="outline" onClick={() => onOpenChange(false)}>
          Cancel
        </Button>
        <Button type="submit" disabled={issues.length > 0}>
          Save
        </Button>
      </DialogFooter>
    </form>
  );
};

export const EdgeConditionDialog = ({ open, onOpenChange, edge, edges, getNodeName, onSave }: EdgeConditionDialogProps) => (
  <Dialog open={open && edge !== null} onOpenChange={onOpenChange}>
    <DialogContent className="sm:max-w-[560px] max-h-[90vh] overflow-y-auto">
      {/* The form mounts each time the dialog opens, so its fields start from the connection's current values */}
      {edge && (
        <EdgeConditionForm
          key={edge.id}
          edge={edge}
          edges={edges}
          getNodeName={getNodeName}
          onOpenChange={onOpenChange}
          onSave={onSave}
        />
      )}
    </DialogContent>
  </Dialog>
);
