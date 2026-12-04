"""
Conditional Routing Example (runs offline)

Conditions on the connections between executors route each content item to the branch it
belongs to. This example runs the two pipelines of ``conditional_config.yaml`` on a small set
of support tickets, with catalog executors only (no Azure services needed):

- ``first_match_routing``: ``type: conditional``, each ticket goes to the first target whose
  condition it meets, or to the default target.
- ``every_match_routing``: ``type: conditional_parallel``, each ticket goes to every target
  whose condition it meets, followed by a join.

Run it from this folder with the library environment::

    python conditional_example.py
"""

import asyncio
import logging
import sys
from pathlib import Path
from typing import List

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from contentflow.models import Content, ContentIdentifier
from contentflow.pipeline import PipelineExecutor, PipelineResult

CONFIG_PATH = Path(__file__).parent / "conditional_config.yaml"


def create_tickets() -> List[Content]:
    """Support tickets with the fields the routing conditions look at."""
    tickets = [
        ("T-100", "billing", "high", "Invoice charged twice"),
        ("T-101", "billing", "low", "Update the invoice address"),
        ("T-102", "technical", "high", "Service outage in one region"),
        ("T-103", "technical", "low", "Dashboard loads slowly"),
        ("T-104", "account", "low", "Reset my password"),
        ("T-105", "account", "high", "Account locked, cannot sign in"),
    ]
    return [
        Content(
            id=ContentIdentifier(canonical_id=ticket_id, unique_id=ticket_id),
            data={"category": category, "priority": priority, "subject": subject},
        )
        for ticket_id, category, priority, subject in tickets
    ]


async def route_tickets(pipeline_name: str, tickets: List[Content]) -> PipelineResult:
    """Run a pipeline of the sample configuration on the tickets."""
    async with PipelineExecutor.from_config_file(
        config_path=CONFIG_PATH,
        pipeline_name=pipeline_name,
    ) as executor:
        return await executor.execute(tickets)


def handled_by(ticket: Content) -> List[str]:
    """The branch steps that processed a ticket (each one marks data.handled_by.<step id>)."""
    return sorted(ticket.data.get("handled_by", {}))


def print_routing(title: str, result: PipelineResult) -> None:
    print(f"\n{title}")
    print("-" * len(title))
    print(f"  status: {result.status.value}")
    if result.error:
        print(f"  error: {result.error}")
        return

    for ticket in sorted(result.content, key=lambda t: t.id.canonical_id):
        print(
            f"  {ticket.id.canonical_id}  {ticket.data['category']:<9} {ticket.data['priority']:<5} "
            f"-> {', '.join(handled_by(ticket)) or '(not routed)'}"
        )

    join_runs = sum(
        1 for e in result.events if e.event_type == "executor_invoked" and e.executor_id == "collect"
    )
    print(f"  the join ('collect') ran {join_runs} time(s) and merged {len(result.content)} ticket(s)")


async def main() -> None:
    print("=" * 70)
    print("Conditional Routing Example")
    print("=" * 70)

    first_match = await route_tickets("first_match_routing", create_tickets())
    print_routing("First match (type: conditional), with a default target", first_match)

    every_match = await route_tickets("every_match_routing", create_tickets())
    print_routing(
        "Every match (type: conditional_parallel), an unconditional target and a default",
        every_match,
    )

    print("\n" + "=" * 70)
    print("Done!")
    print("=" * 70)


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING)
    asyncio.run(main())
