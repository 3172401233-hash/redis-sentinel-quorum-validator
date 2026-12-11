"""Core domain objects for the Redis Sentinel simulation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .bounded import BoundedMap, BoundedQueue
from .errors import EpochFencingError, OffsetGuardError


DEFAULT_LIMITS: dict[str, dict[str, int]] = {
    "sentinel_state": {"max_entries": 512, "max_bytes": 262_144},
    "offset_records": {"max_entries": 256, "max_bytes": 131_072},
    "client_mappings": {"max_entries": 256, "max_bytes": 262_144},
    "pending_requests": {"max_entries": 128, "max_bytes": 65_536},
    "tracking_sessions": {"max_entries": 256, "max_bytes": 262_144},
    "tracking_keys": {"max_entries": 4_096, "max_bytes": 262_144},
    "idempotency_records": {"max_entries": 2_048, "max_bytes": 524_288},
    "replication_log": {"max_depth": 4_096, "max_bytes": 1_048_576},
}

FAILOVER_DEADLINE_MS = 3_000
CLIENT_REBIND_DEADLINE_MS = 5_000


@dataclass(frozen=True)
class Violation:
    code: str
    message: str
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": self.details}


@dataclass
class FailoverDecision:
    decision_id: str
    cluster_id: str
    epoch: int
    old_master_id: str
    new_master_id: str
    leader_sentinel_id: str
    voter_ids: list[str]
    quorum: int
    created_at_ms: int
    odown_at_ms: int
    committed_at_ms: int | None = None
    promoted_at_ms: int | None = None
    published_at_ms: int | None = None
    status: str = "PREPARED"
    local_epochs: list[int] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "decision_id": self.decision_id,
            "cluster_id": self.cluster_id,
            "epoch": self.epoch,
            "old_master_id": self.old_master_id,
            "new_master_id": self.new_master_id,
            "leader_sentinel_id": self.leader_sentinel_id,
            "voter_ids": list(self.voter_ids),
            "quorum": self.quorum,
            "created_at_ms": self.created_at_ms,
            "odown_at_ms": self.odown_at_ms,
            "committed_at_ms": self.committed_at_ms,
            "promoted_at_ms": self.promoted_at_ms,
            "published_at_ms": self.published_at_ms,
            "status": self.status,
            "local_epochs": list(self.local_epochs),
        }


class EpochAuthority:
    """Single monotonic failover epoch and idempotent promotion authority."""

    def __init__(self, cluster_id: str, *, initial_epoch: int = 1) -> None:
        self.cluster_id = cluster_id
        self.committed_epoch = initial_epoch
        self.current_decision: FailoverDecision | None = None
        self.decisions = BoundedMap(
            f"{cluster_id}:failover_decisions", max_entries=64, max_bytes=131_072
        )
        self.rejected_epochs: list[dict[str, Any]] = []
        self.duplicate_promotions = 0

    def allocate_epoch(self, local_epochs: list[int], now_ms: int) -> int:
        highest_local = max(local_epochs or [self.committed_epoch])
        return max(self.committed_epoch, highest_local) + 1

    def commit(self, decision: FailoverDecision) -> FailoverDecision:
        if self.current_decision is not None and decision.epoch < self.committed_epoch:
            raise EpochFencingError(
                "STALE_FAILOVER_EPOCH",
                f"refusing epoch {decision.epoch} after committed {self.committed_epoch}",
                details={"cluster_id": self.cluster_id},
            )
        decision.committed_at_ms = decision.committed_at_ms or decision.created_at_ms
        decision.status = "COMMITTED"
        self.committed_epoch = decision.epoch
        self.current_decision = decision
        self.decisions.put(str(decision.epoch), decision.to_dict())
        return decision

    def is_current(self, epoch: int) -> bool:
        return epoch == self.committed_epoch

    def reject_stale_epoch(self, epoch: int, *, source: str, now_ms: int) -> dict[str, Any]:
        record = {
            "at_ms": now_ms,
            "cluster_id": self.cluster_id,
            "source": source,
            "requested_epoch": epoch,
            "current_epoch": self.committed_epoch,
        }
        self.rejected_epochs.append(record)
        return record

    def duplicate_promotion(self, *, requested_epoch: int, source: str, now_ms: int) -> dict[str, Any]:
        self.duplicate_promotions += 1
        decision = self.current_decision
        return {
            "at_ms": now_ms,
            "accepted": True,
            "duplicate": True,
            "source": source,
            "requested_epoch": requested_epoch,
            "current_epoch": self.committed_epoch,
            "decision_id": decision.decision_id if decision else None,
            "new_master_id": decision.new_master_id if decision else None,
            "promotion_count_already": None,
        }


class RedisNode:
    """A simulated Redis master/replica with epoch fencing and offset lineage."""

    def __init__(
        self,
        node_id: str,
        address: str,
        *,
        cluster_id: str,
        role: str = "master",
        epoch: int = 1,
        offset: int = 0,
        priority: int = 100,
        run_id: str | None = None,
        limits: dict[str, dict[str, int]] | None = None,
    ) -> None:
        limits = limits or DEFAULT_LIMITS
        self.node_id = node_id
        self.address = address
        self.cluster_id = cluster_id
        self.role = role
        self.initial_role = role
        self.epoch = epoch
        self.offset = offset
        self.applied_offset = offset
        self.priority = priority
        self.run_id = run_id or f"run-{node_id}"
        self.healthy = True
        self.network_partitioned = False
        self.writable = role == "master"
        self.fenced = False
        self.was_old_master = role == "master"
        self.promotion_count = 0
        self.fence_epoch: int | None = None
        self.fenced_at_ms: int | None = None
        self.promoted_at_ms: int | None = None
        self.offset_resets = 0
        self.rejected_writes = 0
        log_limit = limits["replication_log"]
        log_max_depth = int(log_limit.get("max_depth", log_limit.get("max_entries", 4_096)))
        idem_limit = limits["idempotency_records"]
        self.replication_log = BoundedQueue(
            f"{cluster_id}:{node_id}:replication_log",
            max_depth=log_max_depth,
            max_bytes=log_limit["max_bytes"],
        )
        self.idempotency = BoundedMap(
            f"{cluster_id}:{node_id}:idempotency",
            max_entries=idem_limit["max_entries"],
            max_bytes=idem_limit["max_bytes"],
        )
        self.containers: list[Any] = [self.replication_log, self.idempotency]

    @property
    def effective_role(self) -> str:
        if self.role == "master" and self.fenced:
            return "fenced_old_master"
        return self.role

    def advance_offset(self, new_offset: int) -> None:
        if new_offset < self.offset:
            raise OffsetGuardError(
                "REPLICATION_OFFSET_REGRESSION",
                f"{self.node_id} offset moved {self.offset} -> {new_offset}",
                details={"node_id": self.node_id, "old": self.offset, "new": new_offset},
            )
        self.offset = new_offset
        self.applied_offset = max(self.applied_offset, new_offset)

    def reset_offset_unsafe(self, new_offset: int, *, reason: str) -> None:
        """Used only by the intentionally unsafe naive control."""
        self.offset_resets += 1
        self.offset = new_offset
        self.applied_offset = min(self.applied_offset, new_offset)
        self.reset_reason = reason  # type: ignore[attr-defined]

    def fence(self, epoch: int, now_ms: int) -> dict[str, Any]:
        if epoch < self.epoch:
            raise EpochFencingError(
                "STALE_FENCE_EPOCH",
                f"{self.node_id} refuses fence epoch {epoch} < {self.epoch}",
            )
        self.epoch = epoch
        self.fenced = True
        self.writable = False
        self.fence_epoch = epoch
        self.fenced_at_ms = now_ms
        return {
            "node_id": self.node_id,
            "at_ms": now_ms,
            "epoch": epoch,
            "writable": False,
            "offset": self.offset,
        }

    def promote(self, epoch: int, now_ms: int) -> dict[str, Any]:
        if self.promotion_count > 0 and self.epoch == epoch:
            return {
                "node_id": self.node_id,
                "at_ms": now_ms,
                "epoch": epoch,
                "duplicate": True,
                "promotion_count": self.promotion_count,
            }
        self.role = "master"
        self.epoch = epoch
        self.writable = True
        self.fenced = False
        self.promotion_count += 1
        self.promoted_at_ms = now_ms
        return {
            "node_id": self.node_id,
            "at_ms": now_ms,
            "epoch": epoch,
            "duplicate": False,
            "promotion_count": self.promotion_count,
            "offset": self.offset,
        }

    def become_replica(self, epoch: int, now_ms: int, master_id: str) -> dict[str, Any]:
        self.role = "replica"
        self.epoch = epoch
        self.writable = False
        self.fenced = False
        self.fence_epoch = epoch
        self.master_id = master_id  # type: ignore[attr-defined]
        return {"node_id": self.node_id, "at_ms": now_ms, "epoch": epoch, "master_id": master_id}

    def can_accept_write(self, request_epoch: int | None = None) -> tuple[bool, str]:
        if not self.healthy:
            return False, "NODE_UNHEALTHY"
        if self.network_partitioned:
            return False, "NETWORK_PARTITIONED"
        if self.role != "master":
            return False, "NOT_MASTER"
        if self.fenced or not self.writable:
            return False, "OLD_MASTER_FENCED"
        if request_epoch is not None and request_epoch != self.epoch:
            return False, "STALE_FAILOVER_EPOCH"
        return True, "OK"

    def mapping(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "address": self.address,
            "role": self.effective_role,
            "epoch": self.epoch,
            "offset": self.offset,
            "writable": self.writable,
            "fenced": self.fenced,
            "promotion_count": self.promotion_count,
            "offset_resets": self.offset_resets,
        }


class SentinelNode:
    """A Sentinel replica of the control plane with local state caps."""

    def __init__(
        self,
        sentinel_id: str,
        address: str,
        cluster_id: str,
        *,
        config_epoch: int,
        quorum: int = 2,
        limits: dict[str, dict[str, int]] | None = None,
    ) -> None:
        limits = limits or DEFAULT_LIMITS
        self.sentinel_id = sentinel_id
        self.address = address
        self.cluster_id = cluster_id
        self.local_config_epoch = config_epoch
        self.quorum = quorum
        self.sdown = BoundedMap(
            f"{cluster_id}:{sentinel_id}:sdown",
            max_entries=limits["sentinel_state"]["max_entries"],
            max_bytes=limits["sentinel_state"]["max_bytes"],
        )
        self.odown_votes = BoundedMap(
            f"{cluster_id}:{sentinel_id}:odown_votes",
            max_entries=limits["sentinel_state"]["max_entries"],
            max_bytes=limits["sentinel_state"]["max_bytes"],
        )
        self.configs = BoundedMap(
            f"{cluster_id}:{sentinel_id}:configs", max_entries=64, max_bytes=131_072
        )
        self.answers = BoundedQueue(
            f"{cluster_id}:{sentinel_id}:answers", max_depth=1_024, max_bytes=262_144
        )
        self.expired_restores_rejected = 0
        self.stale_restores_accepted = 0
        self.last_config: dict[str, Any] | None = None
        self.containers: list[Any] = [self.sdown, self.odown_votes, self.configs, self.answers]

    def restore_sdown(self, record: dict[str, Any], now_ms: int) -> dict[str, Any] | None:
        if now_ms >= int(record["expires_at_ms"]):
            self.expired_restores_rejected += 1
            return None
        self.stale_restores_accepted += 1
        self.sdown.put(record["node_id"], record)
        return record

    def put_sdown(self, record: dict[str, Any]) -> dict[str, Any]:
        self.sdown.put(record["node_id"], record)
        return record

    def vote_odown(self, vote: dict[str, Any]) -> dict[str, Any]:
        self.odown_votes.put(f"{vote['node_id']}:{self.sentinel_id}", vote)
        return vote

    def publish_config(self, config: dict[str, Any]) -> dict[str, Any]:
        if self.last_config and int(config["epoch"]) < int(self.last_config["epoch"]):
            raise EpochFencingError(
                "STALE_SENTINEL_CONFIG",
                f"{self.sentinel_id} refuses config epoch {config['epoch']} < "
                f"{self.last_config['epoch']}",
            )
        self.last_config = dict(config)
        self.local_config_epoch = int(config["epoch"])
        self.configs.put(str(config["epoch"]), config)
        return self.last_config

    def answer_master(self, client_id: str, now_ms: int) -> dict[str, Any]:
        if self.last_config is None:
            view = {
                "status": "UNKNOWN",
                "sentinel_id": self.sentinel_id,
                "client_id": client_id,
                "answered_at_ms": now_ms,
                "master_id": None,
                "address": None,
                "epoch": None,
                "decision_id": None,
            }
        else:
            config = self.last_config
            view = {
                "status": "OK",
                "sentinel_id": self.sentinel_id,
                "client_id": client_id,
                "answered_at_ms": now_ms,
                "cluster_id": self.cluster_id,
                "master_id": config["master_id"],
                "address": config["master_address"],
                "epoch": config["epoch"],
                "decision_id": config["decision_id"],
                "quorum": config["quorum"],
                "published_at_ms": config["published_at_ms"],
            }
        self.answers.push(view)
        return view


@dataclass
class ClientSession:
    client_id: str
    address: str
    current_master_id: str
    current_address: str
    epoch: int
    bound_at_ms: int
    generation: int = 1
    rebind_count: int = 0
    tracking_client_id: str | None = None
    tracking_offset: int = 0
    last_rebind_reason: str = "initial"

    def rebind(
        self,
        master: RedisNode,
        epoch: int,
        now_ms: int,
        *,
        reason: str = "sentinel-switch-master",
    ) -> dict[str, Any]:
        self.current_master_id = master.node_id
        self.current_address = master.address
        self.epoch = epoch
        self.bound_at_ms = now_ms
        self.generation += 1
        self.rebind_count += 1
        self.last_rebind_reason = reason
        return self.to_mapping()

    def to_mapping(self) -> dict[str, Any]:
        return {
            "client_id": self.client_id,
            "address": self.address,
            "current_master_id": self.current_master_id,
            "current_address": self.current_address,
            "epoch": self.epoch,
            "bound_at_ms": self.bound_at_ms,
            "generation": self.generation,
            "rebind_count": self.rebind_count,
            "tracking_client_id": self.tracking_client_id,
            "tracking_offset": self.tracking_offset,
            "last_rebind_reason": self.last_rebind_reason,
        }


class TrackingRegistry:
    """Bounded client-tracking sessions and key-version invalidation state."""

    def __init__(self, cluster_id: str, limits: dict[str, dict[str, int]] | None = None) -> None:
        limits = limits or DEFAULT_LIMITS
        self.cluster_id = cluster_id
        self.sessions = BoundedMap(
            f"{cluster_id}:tracking_sessions",
            max_entries=limits["tracking_sessions"]["max_entries"],
            max_bytes=limits["tracking_sessions"]["max_bytes"],
        )
        self.key_versions = BoundedMap(
            f"{cluster_id}:tracking_key_versions",
            max_entries=limits["tracking_keys"]["max_entries"],
            max_bytes=limits["tracking_keys"]["max_bytes"],
        )
        self.invalidations = BoundedQueue(
            f"{cluster_id}:tracking_invalidations", max_depth=4_096, max_bytes=524_288
        )
        self.containers: list[Any] = [self.sessions, self.key_versions, self.invalidations]

    def register(
        self,
        client: ClientSession,
        *,
        tracking_client_id: str,
        offset: int,
        now_ms: int,
    ) -> dict[str, Any]:
        client.tracking_client_id = tracking_client_id
        client.tracking_offset = offset
        session = {
            "client_id": client.client_id,
            "tracking_client_id": tracking_client_id,
            "epoch": client.epoch,
            "master_id": client.current_master_id,
            "offset": offset,
            "registered_at_ms": now_ms,
            "reset_count": 0,
            "active": True,
        }
        self.sessions.put(client.client_id, session)
        return session

    def reset_epoch(
        self,
        client: ClientSession,
        master: RedisNode,
        epoch: int,
        offset: int,
        now_ms: int,
    ) -> dict[str, Any]:
        self.key_versions.pop_prefix(f"{client.client_id}:")
        old = self.sessions.get(client.client_id) or {}
        reset_count = int(old.get("reset_count", 0)) + 1
        client.epoch = epoch
        client.tracking_offset = offset
        session = {
            "client_id": client.client_id,
            "tracking_client_id": client.tracking_client_id or f"track-{client.client_id}",
            "epoch": epoch,
            "master_id": master.node_id,
            "offset": offset,
            "registered_at_ms": now_ms,
            "reset_count": reset_count,
            "active": True,
        }
        self.sessions.put(client.client_id, session)
        self.invalidations.push(
            {"at_ms": now_ms, "client_id": client.client_id, "type": "TRACKING_RESET", "epoch": epoch}
        )
        return session

    def invalidate_key(self, key: str, version: int, offset: int, epoch: int, now_ms: int) -> int:
        affected = 0
        for client_id, session in list(self.sessions.items()):
            if not session.get("active", True):
                continue
            key_name = f"{client_id}:{key}"
            self.key_versions.put(
                key_name,
                {
                    "client_id": client_id,
                    "key": key,
                    "version": version,
                    "offset": offset,
                    "epoch": epoch,
                    "invalidated_at_ms": now_ms,
                },
            )
            session["offset"] = max(int(session.get("offset", 0)), offset)
            session["epoch"] = epoch
            self.sessions.put(client_id, session)
            affected += 1
        self.invalidations.push(
            {
                "at_ms": now_ms,
                "key": key,
                "version": version,
                "offset": offset,
                "epoch": epoch,
                "affected_clients": affected,
            }
        )
        return affected


class PendingRequestTable:
    """Hard-capped table of requests waiting for a master result."""

    def __init__(self, cluster_id: str, limits: dict[str, dict[str, int]] | None = None) -> None:
        limits = limits or DEFAULT_LIMITS
        self.table = BoundedMap(
            f"{cluster_id}:pending_requests",
            max_entries=limits["pending_requests"]["max_entries"],
            max_bytes=limits["pending_requests"]["max_bytes"],
        )
        self.containers: list[Any] = [self.table]

    def add(self, request_id: str, ticket: dict[str, Any]) -> dict[str, Any]:
        return self.table.put(request_id, ticket)

    def resolve(self, request_id: str) -> dict[str, Any] | None:
        return self.table.pop(request_id)
