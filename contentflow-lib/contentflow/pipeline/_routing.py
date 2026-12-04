"""
Internal routing step for conditional edges.

A conditional edge lists targets with a condition::

    - from: classify
      to:
        - target: path_a
          condition: "data.category == 'A'"
        - target: other
          condition: default
      type: conditional            # first match; ``conditional_parallel`` sends to every match

The pipeline factory implements it with a ``ConditionalRouter`` between the source and the
targets. For each incoming message the router evaluates the condition of every target against
every content item (same condition language and evaluation context as the per-step
``condition`` setting: ``content.model_dump()``) and sends each target, with a targeted
message, the items routed to it. A target that gets no items still receives an empty
``NotRoutedBatch``: executors pass it on without processing it, and a join after the
branches (fan-in) needs a message from every branch before it fires.

The router is not part of the pipeline definition. Its id starts with ``ROUTER_ID_PREFIX``,
which user executor ids cannot use, and ``PipelineExecutor`` leaves its events out.
"""

import logging
from dataclasses import dataclass
from typing import Dict, List, Optional, Sequence, Union

from agent_framework import Executor, WorkflowContext, handler

from contentflow.utils.secure_condition_evaluator import ConditionGroup, SecureConditionEvaluator

from ..executors.base import NotRoutedBatch
from ..models import Content

logger = logging.getLogger("contentflow.lib.pipeline.routing")

ROUTER_ID_PREFIX = "__route__"


def router_id_for(source_id: str) -> str:
    """Id of the router that implements the conditional edge leaving ``source_id``."""
    return f"{ROUTER_ID_PREFIX}{source_id}"


def is_router_id(executor_id: Optional[str]) -> bool:
    """Whether an executor id belongs to an internal router."""
    return isinstance(executor_id, str) and executor_id.startswith(ROUTER_ID_PREFIX)


class ConditionalRoutingError(RuntimeError):
    """A routing condition could not be evaluated for a content item."""


@dataclass(frozen=True)
class RouteTarget:
    """
    A target of a conditional edge.

    ``condition`` is the parsed condition; ``None`` means the target gets every item (only
    for ``conditional_parallel`` edges). ``is_default`` marks the target for the items that
    match no conditional target.
    """

    target_id: str
    condition: Optional[ConditionGroup]
    is_default: bool = False


class ConditionalRouter(Executor):
    """
    Routes each content item of a message to the targets whose condition it meets.

    With ``first_match`` an item goes to the first target, in the order written, whose
    condition is true, or else to the default target. Without it, an item goes to every
    target whose condition is true (and to every target without a condition), and to the
    default target when no conditional target matched. An item that is routed nowhere is
    dropped at this edge.
    """

    def __init__(self, source_id: str, targets: Sequence[RouteTarget], first_match: bool):
        super().__init__(id=router_id_for(source_id))
        self._source_id = source_id
        self._targets: List[RouteTarget] = list(targets)
        self._first_match = first_match
        self._default: Optional[RouteTarget] = next((t for t in self._targets if t.is_default), None)
        self._candidates: List[RouteTarget] = [t for t in self._targets if not t.is_default]
        self._needs_data = any(t.condition is not None for t in self._candidates)
        self._evaluator = SecureConditionEvaluator()

    @handler
    async def route_items(
        self,
        input: Union[Content, List[Content]],
        ctx: WorkflowContext[List[Content]],
    ) -> None:
        """Send every target its routed items, or a ``NotRoutedBatch`` when it has none."""
        routed: Dict[str, List[Content]] = {t.target_id: [] for t in self._targets}

        if not isinstance(input, NotRoutedBatch):
            items = [input] if isinstance(input, Content) else list(input)
            for item in items:
                selected = self._select_targets(item)
                if not selected:
                    logger.debug(
                        f"{self.id}: item {self._item_id(item)} matched no target and the edge has no default; "
                        "it does not continue past this edge."
                    )
                for target_id in selected:
                    routed[target_id].append(item)

        for target in self._targets:
            batch = routed[target.target_id]
            await ctx.send_message(batch if batch else NotRoutedBatch(), target_id=target.target_id)

    def _select_targets(self, item: Content) -> List[str]:
        data = item.model_dump() if self._needs_data else {}
        selected: List[str] = []
        conditional_match = False

        for target in self._candidates:
            if target.condition is None:
                selected.append(target.target_id)
                continue
            if self._matches(target, item, data):
                selected.append(target.target_id)
                conditional_match = True
                if self._first_match:
                    break

        if not conditional_match and self._default is not None:
            selected.append(self._default.target_id)
        return selected

    def _matches(self, target: RouteTarget, item: Content, data: dict) -> bool:
        failure: Optional[str] = None
        try:
            return self._evaluator.evaluate(target.condition, data)
        except Exception as e:  # noqa: BLE001 - reported below, without the original exception
            failure = type(e.__context__ or e).__name__
        # Raised outside the except block: the message and the original error can hold item data
        logger.error(
            f"{self.id}: condition of target '{target.target_id}' could not be evaluated "
            f"for item {self._item_id(item)} ({failure})"
        )
        raise ConditionalRoutingError(
            f"Conditional edge from '{self._source_id}' to '{target.target_id}': "
            f"the condition could not be evaluated for an item ({failure})"
        )

    @staticmethod
    def _item_id(item: Content) -> Optional[str]:
        return item.id.canonical_id if item.id else None
