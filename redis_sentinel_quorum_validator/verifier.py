"""Independent invariant monitor for the safe Sentinel system."""

from __future__ import annotations

from typing import Any

from .model import Violation


class InvariantMonitor:
    """Recomputes the required safety and SLO invariants from live state."""

    def __init__(self, system: Any) -> None:
        self.system = system
        self.violations: list[Violation] = []

    def add(self, code: str, message: str, **details: Any) -> None:
        self.violations.append(Violation(code, message, details))

    def verify(self) -> list[Violation]:
        self.violations = []
        self._check_epoch_authority()
        self._check_sentinel_conclusion()
        self._check_topology_and_offsets()
        self._check_confirmed_writes_and_retries()
        self._check_clients_and_tracking()
        self._check_timing()
        self._check_memory_caps()
        self._check_unaffected_billing()
        return list(self.violations)

    def _check_epoch_authority(self) -> None:
        authority = self.system.authority
        decision = authority.current_decision
        if decision is None:
            self.add("MISSING_FAILOVER_DECISION", "no committed failover decision")
            return
        if decision.epoch != 6:
            self.add(
                "UNEXPECTED_FAILOVER_EPOCH",
                f"canonical decision epoch is {decision.epoch}, expected 6",
                actual=decision.epoch,
                expected=6,
            )
        if len(authority.decisions) != 1:
            self.add(
                "MULTIPLE_COMMITTED_DECISIONS",
                "authority contains more than one committed failover decision",
                count=len(authority.decisions),
            )
        if self.system.nodes[self.system.new_master_id].promotion_count != 1:
            self.add(
                "REPLICA_PROMOTED_MORE_THAN_ONCE",
                "new master promotion count is not exactly one",
                count=self.system.nodes[self.system.new_master_id].promotion_count,
            )
        duplicate = self.system.critical.get("duplicate_promotion", {})
        if not duplicate.get("duplicate") or duplicate.get("new_master_promotion_count") != 1:
            self.add(
                "DUPLICATE_PROMOTION_NOT_IDEMPOTENT",
                "stale duplicate promotion was not collapsed to the existing decision",
                duplicate=duplicate,
            )

    def _check_sentinel_conclusion(self) -> None:
        expected: tuple[Any, ...] | None = None
        for sentinel in self.system.sentinels.values():
            config = sentinel.last_config
            if config is None:
                self.add("SENTINEL_WITHOUT_CONFIG", f"{sentinel.sentinel_id} has no config")
                continue
            signature = (
                config["epoch"],
                config["master_id"],
                config["master_address"],
                config["decision_id"],
            )
            if expected is None:
                expected = signature
            elif signature != expected:
                self.add(
                    "DIVERGENT_SENTINEL_CONFIG",
                    "Sentinels published different epoch/master conclusions",
                    sentinel=sentinel.sentinel_id,
                    signature=signature,
                    expected=expected,
                )
            if config["epoch"] != self.system.authority.committed_epoch:
                self.add(
                    "SENTINEL_EPOCH_MISMATCH",
                    f"{sentinel.sentinel_id} config epoch {config['epoch']}",
                )
        answers = self.system.critical.get("sentinel_answers_after_publish", {})
        answer_signatures = {
            sid: (view.get("status"), view.get("epoch"), view.get("master_id"), view.get("address"))
            for sid, view in answers.items()
        }
        unique_answers = {signature for signature in answer_signatures.values()}
        if len(unique_answers) != 1 or any(
            signature[0] != "OK" or signature[2] != self.system.new_master_id
            for signature in unique_answers
        ):
            self.add("SENTINEL_ANSWER_DIVERGENCE", "Sentinel master answers are not unique",
                     answers=answer_signatures)
        expired = self.system.critical.get("expired_sdown_restore", {})
        if expired.get("restored") is not False or expired.get("rejected_count", 0) < 1:
            self.add(
                "EXPIRED_SDOWN_RESTORED",
                "expired subjective-down state was accepted instead of rejected",
                expired=expired,
            )

    def _check_topology_and_offsets(self) -> None:
        nodes = self.system.nodes
        writable_masters = [
            node.node_id for node in nodes.values() if node.role == "master" and node.writable
        ]
        if writable_masters != [self.system.new_master_id]:
            self.add(
                "NOT_EXACTLY_ONE_WRITABLE_MASTER",
                "order cluster must have exactly one writable master",
                writable_masters=writable_masters,
            )
        decision_epoch = self.system.authority.committed_epoch
        for node in nodes.values():
            if node.epoch != decision_epoch:
                self.add(
                    "NODE_EPOCH_VIEW_MISMATCH",
                    f"{node.node_id} current epoch {node.epoch} != {decision_epoch}",
                    node_id=node.node_id,
                )
            if node.offset_resets != 0:
                self.add(
                    "REPLICATION_OFFSET_RESET",
                    f"{node.node_id} reset replication offset {node.offset_resets} times",
                )
        old_master = nodes[self.system.old_master_id]
        new_master = nodes[self.system.new_master_id]
        lag_replica = nodes[self.system.lag_replica_id]
        if old_master.fenced or old_master.writable or old_master.role != "replica":
            self.add(
                "OLD_MASTER_STILL_AUTHORITATIVE",
                "old master must be fenced and rejoined as a read-only replica",
                mapping=old_master.mapping(),
            )
        if old_master.offset != new_master.offset:
            self.add("OLD_MASTER_OFFSET_DIVERGENCE", "old master offset did not catch up",
                     old=old_master.offset, new=new_master.offset)
        if lag_replica.offset != new_master.offset:
            self.add("LAGGING_REPLICA_OFFSET_DIVERGENCE", "lagging replica did not catch up",
                     replica=lag_replica.offset, master=new_master.offset)
        log_offsets = [record.get("offset", 0) for record in new_master.replication_log]
        if log_offsets != list(range(1_001, new_master.offset + 1)):
            self.add(
                "NEW_MASTER_OFFSET_LINEAGE_GAP",
                "new master replication log offsets are not contiguous from 1001",
                offsets=log_offsets,
                head=new_master.offset,
            )
        old_retry = self.system.critical.get("old_master_retry", {})
        if old_retry.get("ok") is not False or old_retry.get("status") not in {
            "OLD_MASTER_FENCED",
            "STALE_FAILOVER_EPOCH",
        }:
            self.add("OLD_MASTER_RETRY_NOT_FENCED", "retry to recovered old master was not rejected",
                     result=old_retry)

    def _check_confirmed_writes_and_retries(self) -> None:
        confirmed = self.system.confirmed_writes
        if len(confirmed) != 1:
            self.add("CONFIRMED_WRITE_COUNT", "canonical scenario has one confirmed write",
                     count=len(confirmed))
            return
        write = confirmed[0]
        request_id = write["request_id"]
        new_master = self.system.nodes[self.system.new_master_id]
        current_record = new_master.idempotency.get(request_id)
        if current_record is None:
            self.add("CONFIRMED_WRITE_LOST", "confirmed request missing from new master ledger",
                     request_id=request_id)
            return
        if int(current_record.get("offset", 0)) != int(write["offset"]):
            self.add(
                "CONFIRMED_WRITE_OFFSET_MISMATCH",
                "reconciled confirmed write changed offset",
                original=write.get("offset"),
                current=current_record.get("offset"),
            )
        if current_record.get("value") != write.get("value"):
            self.add("CONFIRMED_WRITE_VALUE_MISMATCH", "reconciled value differs")
        new_retry = self.system.critical.get("new_master_retry", {})
        if new_retry.get("status") != "DEDUPED" or new_retry.get("offset") != write["offset"]:
            self.add("NEW_MASTER_RETRY_NOT_IDEMPOTENT",
                     "retry to new master must return the same confirmed result",
                     result=new_retry)
        authoritative_commits = [
            attempt for attempt in self.system.request_attempts
            if attempt.get("request_id") == request_id and attempt.get("allowed")
            and attempt.get("target_id") == self.system.new_master_id
            and attempt.get("attempt") == "client-retry-to-new-master"
        ]
        if len(authoritative_commits) != 1:
            self.add("RETRY_MULTIPLE_AUTHORITATIVE_ATTEMPTS",
                     "new-master retry was evaluated more than once", count=len(authoritative_commits))
        final_read = self.system.critical.get("final_read", {})
        if final_read.get("value") != write["value"] or final_read.get("offset") != new_master.offset:
            self.add("FINAL_READ_INCONSISTENT", "final read does not return converged value/offset",
                     read=final_read, expected_value=write["value"])

    def _check_clients_and_tracking(self) -> None:
        clients = self.system.clients
        directory = self.system.client_directory
        if len(clients) != 32 or len(directory) != 32:
            self.add("CLIENT_MAP_SIZE", "client mapping registry must contain all canonical clients",
                     clients=len(clients), directory=len(directory))
        new_id = self.system.new_master_id
        epoch = self.system.authority.committed_epoch
        for client_id, client in clients.items():
            if client.current_master_id != new_id or client.epoch != epoch:
                self.add(
                    "CLIENT_VIEW_NOT_CONVERGED",
                    f"client {client_id} maps to {client.current_master_id}@e{client.epoch}",
                    client_id=client_id,
                )
            if client.rebind_count < 1:
                self.add("CLIENT_NEVER_REBOUND", f"client {client_id} did not rebind")
            session = self.system.tracking.sessions.get(client_id)
            if not session or session.get("epoch") != epoch or session.get("master_id") != new_id:
                self.add(
                    "CLIENT_TRACKING_EPOCH_MISMATCH",
                    f"tracking session for {client_id} is not bound to the unique new epoch",
                    session=session,
                )
            elif int(session.get("offset", -1)) != self.system.nodes[new_id].offset:
                self.add(
                    "TRACKING_OFFSET_INCONSISTENT",
                    f"tracking watermark for {client_id} does not match master offset",
                    tracking_offset=session.get("offset"),
                    master_offset=self.system.nodes[new_id].offset,
                )
        if self.system.client_rebind_max_ms is None or self.system.client_rebind_max_ms > 5_000:
            self.add("CLIENT_REBIND_DEADLINE", "some client rebound after 5000 ms",
                     max_ms=self.system.client_rebind_max_ms)
        if len(self.system.pending.table) != 0:
            self.add("PENDING_REQUESTS_NOT_DRAINED", "canonical pending table should be empty at end",
                     count=len(self.system.pending.table))

    def _check_timing(self) -> None:
        recovery = self.system.recovery_time_ms
        if recovery is None or recovery > 3_000:
            self.add("FAILOVER_DEADLINE", "failover exceeds 3000 ms", actual=recovery)
        if self.system.client_rebind_max_ms is None or self.system.client_rebind_max_ms > 5_000:
            self.add("CLIENT_REBIND_DEADLINE", "client rebind exceeds 5000 ms",
                     actual=self.system.client_rebind_max_ms)

    def _check_memory_caps(self) -> None:
        for snapshot in self.system.memory_snapshot().values():
            name = snapshot["name"]
            if snapshot["max_entries"] is not None and snapshot["peak_entries"] > snapshot["max_entries"]:
                self.add("MEMORY_ENTRY_CAP_EXCEEDED", f"{name} entry cap exceeded", snapshot=snapshot)
            if snapshot["max_bytes"] is not None and snapshot["peak_bytes"] > snapshot["max_bytes"]:
                self.add("MEMORY_BYTE_CAP_EXCEEDED", f"{name} byte cap exceeded", snapshot=snapshot)
            if snapshot.get("rejections", 0) != 0:
                self.add("CANONICAL_CAPACITY_REJECTION", f"{name} rejected canonical traffic",
                         snapshot=snapshot)

    def _check_unaffected_billing(self) -> None:
        billing = self.system.billing
        result = self.system.billing_result
        if not result:
            self.add("BILLING_NOT_RUN", "unaffected cluster workload did not run")
            return
        if result.get("failures") != 0 or result.get("requests") != 180:
            self.add("BILLING_TRAFFIC_FAILED", "unaffected billing cluster had failures", result=result)
        if result.get("epoch") != 1 or billing.master.epoch != 1 or billing.replica.epoch != 1:
            self.add("BILLING_EPOCH_CHANGED", "unaffected cluster incorrectly entered failover")
        if billing.master.offset != billing.replica.offset or billing.master.offset != 545:
            self.add("BILLING_OFFSET_DIVERGENCE", "billing replication offsets diverged",
                     master=billing.master.offset, replica=billing.replica.offset)
        writable = [node.node_id for node in [billing.master, billing.replica]
                    if node.role == "master" and node.writable]
        if writable != ["billing-master-d"]:
            self.add("BILLING_WRITER_COUNT", "billing cluster must retain one writer", writable=writable)
        for sentinel in billing.sentinels:
            config = sentinel.last_config or {}
            if config.get("master_id") != "billing-master-d" or config.get("epoch") != 1:
                self.add("BILLING_SENTINEL_CONFIG", "billing Sentinel config changed",
                         sentinel=sentinel.sentinel_id, config=config)
