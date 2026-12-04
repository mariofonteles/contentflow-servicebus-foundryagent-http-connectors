"""
Sub-pipeline step.

The pipeline factory wraps a ``subpipeline`` step in a ``SubPipelineExecutor``: an Agent Framework
``WorkflowExecutor`` that runs the inner pipeline for the input it receives. Unlike the executors of
the catalog it is not a ``BaseExecutor``, so on its own it would run the inner pipeline for the empty
``NotRoutedBatch`` that a conditional edge sends to a branch nothing was routed to. This subclass
passes the batch on instead (see ``_routing.py``), so a join after the branches still receives a
message from every branch.
"""

from typing import Any

from agent_framework import WorkflowContext, WorkflowExecutor, handler

from ..executors.base import NotRoutedBatch


class SubPipelineExecutor(WorkflowExecutor):
    """A ``WorkflowExecutor`` that passes a ``NotRoutedBatch`` on without running the inner pipeline."""

    # Same name as the handler it replaces, so the executor still has a single handler for any input
    @handler
    async def process_workflow(self, input_data: object, ctx: WorkflowContext[Any]) -> None:
        if isinstance(input_data, NotRoutedBatch):
            # With ``allow_direct_output`` the outputs of the inner pipeline are yielded, not sent
            # to the next steps, so there is nothing to pass on either
            if not self.allow_direct_output:
                await ctx.send_message(NotRoutedBatch())
            return

        await super().process_workflow(input_data, ctx)
