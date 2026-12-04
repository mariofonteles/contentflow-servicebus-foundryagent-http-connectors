"""
Idempotent intake: each input key is processed once per pipeline.

Message-driven inputs deliver at least once: a producer retries, a message comes back after a lost lock,
or the same event is sent again as a new message. When an input executor returns a key for an item
(``InputExecutor.idempotency_key``), the source worker claims the key before it queues the processing task:

- a new key, or one whose earlier claim was released or whose lease expired, is claimed for the execution;
- a key that is completed, or claimed by a run still in progress, makes the item a duplicate: it is settled
  with its batch and starts no execution.

The processing worker completes the claims when the run completes (the key is then remembered for the
retention period) and releases them when the run fails, so the same event can be sent again.

Claims are documents in the Cosmos DB container ``COSMOS_DB_CONTAINER_IDEMPOTENCY`` (time to live enabled),
one per pipeline and key. The document id is a SHA-256 hash of both, so key values are never stored.
"""

import hashlib
import logging
from datetime import datetime, timedelta, timezone
from typing import Iterable, List, Optional

from azure.core import MatchConditions
from azure.cosmos.exceptions import (
    CosmosAccessConditionFailedError,
    CosmosResourceExistsError,
    CosmosResourceNotFoundError,
)

logger = logging.getLogger("contentflow.worker.idempotency")

STATUS_IN_PROGRESS = "in_progress"
STATUS_COMPLETED = "completed"
DEFAULT_RETENTION_SECONDS = 7 * 24 * 3600


class IdempotencyStoreError(RuntimeError):
    """The claim store cannot be used (for example its container does not exist)."""


def record_id(pipeline_id: str, key: str) -> str:
    """Document id of a key's claim: a hash, so the key value is not stored."""
    return hashlib.sha256(f"{pipeline_id}\n{key}".encode("utf-8")).hexdigest()


def _iso(moment: datetime) -> str:
    return moment.isoformat()


class IdempotencyStore:
    """Claims, completes and releases input keys in a Cosmos DB container (partition key /id)."""

    def __init__(self, container, container_name: str, owner: str):
        self.container = container
        self.container_name = container_name
        self.owner = owner

    @classmethod
    def from_settings(cls, cosmos_client, settings, owner: str) -> "IdempotencyStore":
        database = cosmos_client.get_database_client(settings.COSMOS_DB_NAME)
        name = settings.COSMOS_DB_CONTAINER_IDEMPOTENCY
        return cls(database.get_container_client(name), name, owner)

    def claim(
        self,
        pipeline_id: str,
        key: str,
        execution_id: str,
        lease_seconds: int,
        now: Optional[datetime] = None,
    ) -> Optional[str]:
        """
        Claim a key for an execution. Returns the claim's record id, or None when the key is a duplicate
        (completed, or claimed by a run whose lease has not expired). Raises IdempotencyStoreError when the
        store cannot be used; other Cosmos DB errors propagate.
        """
        now = now or datetime.now(timezone.utc)
        rid = record_id(pipeline_id, key)
        claim = {
            "id": rid,
            "pipeline_id": pipeline_id,
            "status": STATUS_IN_PROGRESS,
            "execution_id": execution_id,
            "claimed_by": self.owner,
            "claimed_at": _iso(now),
            "lease_expires_at": _iso(now + timedelta(seconds=lease_seconds)),
            "ttl": lease_seconds,
        }

        for _ in range(3):
            try:
                self.container.create_item(body=claim)
                return rid
            except CosmosResourceExistsError:
                pass
            except CosmosResourceNotFoundError:
                raise IdempotencyStoreError(
                    f"Cosmos DB container '{self.container_name}' was not found: provision the infrastructure "
                    f"(for example azd provision) to create it"
                ) from None

            try:
                existing = self.container.read_item(item=rid, partition_key=rid)
            except CosmosResourceNotFoundError:
                continue  # the claim was released or expired in between: try to create it again

            if existing.get("status") == STATUS_COMPLETED:
                return None
            if not self._lease_expired(existing, now):
                return None

            # The run that claimed the key never finished: take the claim over, unless another worker did first
            try:
                self.container.replace_item(
                    item=rid,
                    body=claim,
                    etag=existing.get("_etag"),
                    match_condition=MatchConditions.IfNotModified,
                )
                logger.warning(
                    f"{self.owner}: took over an expired claim of execution {existing.get('execution_id')} "
                    f"for pipeline {pipeline_id}"
                )
                return rid
            except CosmosAccessConditionFailedError:
                return None
            except CosmosResourceNotFoundError:
                continue

        return None

    def complete(self, record_ids: Iterable[str], execution_id: str, retention_seconds: int) -> None:
        """Mark the keys completed (remembered for retention_seconds). Errors are logged, never raised."""
        now = datetime.now(timezone.utc)
        for rid in record_ids or []:
            try:
                existing = self._read(rid)
                self.container.upsert_item(body={
                    "id": rid,
                    "pipeline_id": (existing or {}).get("pipeline_id"),
                    "status": STATUS_COMPLETED,
                    "execution_id": execution_id,
                    "claimed_by": (existing or {}).get("claimed_by"),
                    "claimed_at": (existing or {}).get("claimed_at"),
                    "completed_at": _iso(now),
                    "ttl": retention_seconds,
                })
            except Exception as e:
                logger.error(f"{self.owner}: could not complete idempotency claim {rid}: {type(e).__name__}")

    def release(self, record_ids: Iterable[str], execution_id: str) -> None:
        """Delete the execution's in-progress claims so the keys can be processed again. Errors are logged."""
        for rid in record_ids or []:
            try:
                existing = self._read(rid)
                if (
                    existing is None
                    or existing.get("status") != STATUS_IN_PROGRESS
                    or existing.get("execution_id") != execution_id
                ):
                    continue
                self.container.delete_item(
                    item=rid,
                    partition_key=rid,
                    etag=existing.get("_etag"),
                    match_condition=MatchConditions.IfNotModified,
                )
            except (CosmosResourceNotFoundError, CosmosAccessConditionFailedError):
                continue
            except Exception as e:
                logger.error(f"{self.owner}: could not release idempotency claim {rid}: {type(e).__name__}")

    def _read(self, rid: str) -> Optional[dict]:
        try:
            return self.container.read_item(item=rid, partition_key=rid)
        except CosmosResourceNotFoundError:
            return None

    @staticmethod
    def _lease_expired(record: dict, now: datetime) -> bool:
        try:
            return datetime.fromisoformat(record["lease_expires_at"]) <= now
        except (KeyError, TypeError, ValueError):
            return True


def keyed_items(executor, items: List) -> List[tuple]:
    """Pairs of (item, key) for a batch; the key is None for inputs that do not return one."""
    key_of = getattr(executor, "idempotency_key", None)
    return [(item, key_of(item) if callable(key_of) else None) for item in items]
