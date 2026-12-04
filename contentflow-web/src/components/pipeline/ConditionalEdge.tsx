import { memo } from "react";
import { BezierEdge, EdgeProps } from "reactflow";
import { DEFAULT_ROUTE_CONDITION, EdgeConditionData } from "@/lib/pipelineYamlConverter";

/**
 * A connection with a routing condition: the default connection, plus the full condition (or `default`) as
 * the hover text of its line and its label, whose text is truncated. The condition is read from the saved
 * edge data, so nothing but plain data is stored on the edge.
 */
export const ConditionalEdge = memo((props: EdgeProps<EdgeConditionData>) => {
  const condition = props.data?.isDefault ? DEFAULT_ROUTE_CONDITION : props.data?.condition;

  return (
    <>
      {condition && <title>{condition}</title>}
      <BezierEdge {...props} />
    </>
  );
});
