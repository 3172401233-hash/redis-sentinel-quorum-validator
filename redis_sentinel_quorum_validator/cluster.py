"""Deterministic safe Redis Sentinel failover timeline."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from .bounded import BoundedMap, BoundedQueue, TraceRecorder
from .errors import ProtocolViolation
from .model import (
    DEFAULT_LIMITS,
    ClientSession,
    EpochAuthority,
    FailoverDecision,
    PendingRequestTable,
    RedisNode,
    SentinelNode,
    TrackingRegistry,
)
from .scenario import CANONICAL_SCENARIO, load_scenario


def merge_limits(scenario_limits: dict[str, Any] | None) -> dict[str, dict[str, int]]:
    limits = {name: dict(values) for name, values in DEFAULT_LIMITS.items()}
    for name, values in (scenario_limits or {}).items():
        if isinstance(values, dict):
            limits[name] = {**limits.get(name, {}), **{k: int(v) for k, v in values.items()}}
    return limits


class BillingCluster:
    """Independent unaffected Redis cluster used as a regression control."""

    def __init__(self, scenario: dict[str, Any], limits: dict[str, dict[str, int]]) -> None:
        billing = scenario.get("billing", {})
        self.config = billing
        self.cluster_id = "billing"
        self.master = RedisNode(
            "billing-master-d",
            "10.0.1.1:6379",
            cluster_id=self.cluster_id,
            role="master",
            epoch=1,
            offset=500,
            limits=limits,
        )
        self.replica = RedisNode(
            "billing-replica-e",
            "10.0.1.2:6379",
            cluster_id=self.cluster_id,
            role="replica",
            epoch=1,
            offset=500,
            limits=limits,
        )
        self.sentinels = [
            SentinelNode(
                f"billing-sentinel-{index + 1}",
                f"10.0.1.{20 + index}:26379",
                self.cluster_id,
                config_epoch=1,
                quorum=2,
                limits=limits,
            )
            for index in range(3)
        ]
        self.clients = [
            ClientSession(
                f"billing-client-{index:02d}",
                f"10.1.0.{index + 1}:51000",
                self.master.node_id,
                self.master.address,
                1,
                0,
                tracking_client_id=f"track-billing-{index:02d}",
            )
            for index in range(24)
        ]
        self.client_directory = BoundedMap(
            f"{self.cluster_id}:client_mappings",
            max_entries=256,
            max_bytes=262_144,
        )
        for client in self.clients:
            self.client_directory.put(client.client_id, client.to_mapping())
        self.kv: dict[str, str] = {}
        self.containers: list[Any] = []
        self.containers.extend(self.master.containers)
        self.containers.extend(self.replica.containers)
        for sentinel in self.sentinels:
            self.containers.extend(sentinel.containers)
        self.containers.append(self.client_directory)

    def run(self, end_ms: int, emit) -> dict[str, Any]:
        write_count = int(self.config.get("writes", 45))
        read_count = int(self.config.get("reads", 135))
        config = {
            "cluster_id": self.cluster_id,
            "epoch": 1,
            "master_id": self.master.node_id,
            "master_address": self.master.address,
            "decision_id": "BILLING-STABLE-EPOCH-1",
            "quorum": 2,
            "published_at_ms": 0,
            "unaffected": True,
        }
        for sentinel in self.sentinels:
            sentinel.publish_config(config)

        failures: list[dict[str, Any]] = []
        for index in range(write_count):
            now_ms = 100 + index * 90
            request_id = f"billing-req-{index:03d}"
            key = f"billing-key-{index % 12}"
            value = f"billing-value-{index}"
            node = self.master
            offset = node.offset + 1
            record = {
                "request_id": request_id,
                "key": key,
                "value": value,
                "offset": offset,
                "epoch": 1,
                "origin_node": node.node_id,
                "created_at_ms": now_ms,
            }
            node.advance_offset(offset)
            node.replication_log.push(record)
            node.idempotency.put(
                request_id,
                {
                    "request_id": request_id,
                    "status": "COMMITTED",
                    "offset": offset,
                    "epoch": 1,
                    "master_id": node.node_id,
                    "at_ms": now_ms,
                },
            )
            self.kv[key] = value
            self.replica.advance_offset(node.offset)
            emit(
                "billing_write",
                now_ms,
                request_id=request_id,
                key=key,
                offset=offset,
                replica_offset=self.replica.offset,
            )

        for index in range(read_count):
            now_ms = 200 + index * 42
            key = f"billing-key-{index % 12}"
            if self.replica.offset != self.master.offset or self.kv.get(key) is None:
                failures.append({"index": index, "key": key})
            if index % 25 == 0:
                emit(
                    "billing_read_sample",
                    now_ms,
                    key=key,
                    value=self.kv.get(key),
                    replica_offset=self.replica.offset,
                )

        answer_views = [sentinel.answer_master("billing-client-00", end_ms) for sentinel in self.sentinels]
        result = {
            "requests": write_count + read_count,
            "writes": write_count,
            "reads": read_count,
            "failures": len(failures),
            "failure_details": failures[:5],
            "epoch": 1,
            "master_id": self.master.node_id,
            "master_offset": self.master.offset,
            "replica_id": self.replica.node_id,
            "replica_offset": self.replica.offset,
            "sentinel_answers": answer_views,
            "failover_events": 0,
        }
        emit("billing_cluster_complete", end_ms, **{k: v for k, v in result.items() if k != "sentinel_answers"})
        return result


class SafeSentinelSystem:
    """Safe quorum/epoch protocol and deterministic canonical attack timeline."""

    def __init__(
        self,
        scenario: dict[str, Any] | str | Path | None = None,
        *,
        trace: TraceRecorder | None = None,
    ) -> None:
        if scenario is None:
            scenario_data = CANONICAL_SCENARIO
        elif isinstance(scenario, (str, Path)):
            scenario_data = load_scenario(scenario)
        else:
            scenario_data = scenario
        self.scenario = scenario_data
        self.timing = {**CANONICAL_SCENARIO["timing"], **scenario_data.get("timing", {})}
        self.limits = merge_limits(scenario_data.get("limits"))
        self.trace = trace or TraceRecorder()
        self.owns_trace = trace is None

        self.cluster_id = str(scenario_data.get("cluster_id", "order"))
        self.authority = EpochAuthority(self.cluster_id, initial_epoch=1)
        offset_limits = self.limits["offset_records"]
        self.offset_registry = BoundedMap(
            f"{self.cluster_id}:replication_offsets",
            max_entries=offset_limits["max_entries"],
            max_bytes=offset_limits["max_bytes"],
        )
        self.offset_events = BoundedQueue(
            f"{self.cluster_id}:offset_events", max_depth=4_096, max_bytes=524_288
        )
        client_limits = self.limits["client_mappings"]
        self.client_directory = BoundedMap(
            f"{self.cluster_id}:client_mappings",
            max_entries=client_limits["max_entries"],
            max_bytes=client_limits["max_bytes"],
        )
        self.pending = PendingRequestTable(self.cluster_id, self.limits)
        self.tracking = TrackingRegistry(self.cluster_id, self.limits)
        self.containers: list[Any] = [
            self.authority.decisions,
            self.offset_registry,
            self.offset_events,
            self.client_directory,
            self.pending.table,
            *self.tracking.containers,
        ]

        topology = scenario_data["topology"]
        old_spec = topology["old_master"]
        new_spec = topology["new_master"]
        lag_spec = topology["lag_replica"]
        self.nodes: dict[str, RedisNode] = {
            old_spec["id"]: RedisNode(
                old_spec["id"],
                old_spec["address"],
                cluster_id=self.cluster_id,
                role="master",
                epoch=1,
                offset=int(old_spec["offset"]),
                limits=self.limits,
            ),
            new_spec["id"]: RedisNode(
                new_spec["id"],
                new_spec["address"],
                cluster_id=self.cluster_id,
                role="replica",
                epoch=1,
                offset=int(new_spec["offset"]),
                limits=self.limits,
            ),
            lag_spec["id"]: RedisNode(
                lag_spec["id"],
                lag_spec["address"],
                cluster_id=self.cluster_id,
                role="replica",
                epoch=1,
                offset=int(lag_spec["offset"]),
                limits=self.limits,
            ),
        }
        self.old_master_id = old_spec["id"]
        self.new_master_id = new_spec["id"]
        self.lag_replica_id = lag_spec["id"]
        self.quorum = int(topology.get("quorum", 2))
        self.sentinels: dict[str, SentinelNode] = {
            spec["id"]: SentinelNode(
                spec["id"],
                spec["address"],
                self.cluster_id,
                config_epoch=int(spec["config_epoch"]),
                quorum=self.quorum,
                limits=self.limits,
            )
            for spec in topology["sentinels"]
        }
        for node in self.nodes.values():
            self.containers.extend(node.containers)
        for sentinel in self.sentinels.values():
            self.containers.extend(sentinel.containers)

        client_config = scenario_data.get("clients", {})
        client_count = int(client_config.get("count", 32))
        critical_client_id = str(
            scenario_data.get("critical_write", {}).get("client_id", "client-81978")
        )
        self.client_ids = [critical_client_id] + [
            f"client-{index:02d}" for index in range(1, client_count)
        ]
        self.clients: BoundedMap = self.client_directory
        old_master = self.nodes[self.old_master_id]
        for index, client_id in enumerate(self.client_ids):
            client = ClientSession(
                client_id=client_id,
                address=f"10.2.0.{20 + index}:51000",
                current_master_id=old_master.node_id,
                current_address=old_master.address,
                epoch=1,
                bound_at_ms=0,
                tracking_client_id=f"track-{client_id}",
            )
            self.clients[client_id] = client
            self.tracking.register(
                client,
                tracking_client_id=f"track-{client_id}",
                offset=old_master.offset,
                now_ms=0,
            )

        self.kv: dict[str, str] = {}
        self.confirmed_writes: list[dict[str, Any]] = []
        self.request_attempts: list[dict[str, Any]] = []
        self.timeline: list[dict[str, Any]] = []
        self.critical: dict[str, Any] = {}
        self.rebind_events: list[dict[str, Any]] = []
        self.billing = BillingCluster(scenario_data, self.limits)
        self.containers.extend(self.billing.containers)

        self.recovery_time_ms: int | None = None
        self.client_rebind_max_ms: int | None = None
        self.client_rebind_times_ms: list[int] = []
        self.billing_result: dict[str, Any] = {}

    def emit(self, event_type: str, at_ms: int, **details: Any) -> dict[str, Any]:
        event = self.trace.record(event_type, at_ms, **details)
        self.timeline.append(event)
        return event

    def memory_snapshot(self) -> dict[str, dict[str, Any]]:
        return {container.name: container.snapshot().to_dict() for container in self.containers}

    def record_offset(self, node: RedisNode, now_ms: int, reason: str) -> dict[str, Any]:
        record = {
            "cluster_id": node.cluster_id,
            "node_id": node.node_id,
            "role": node.effective_role,
            "epoch": node.epoch,
            "offset": node.offset,
            "applied_offset": node.applied_offset,
            "at_ms": now_ms,
            "reason": reason,
        }
        self.offset_registry.put(node.node_id, record)
        self.offset_events.push(record)
        return record

    def submit_write(
        self,
        *,
        client_id: str,
        request_id: str,
        key: str,
        value: str,
        target_id: str,
        now_ms: int,
        request_epoch: int | None = None,
        attempt: str = "write",
        confirmed: bool = False,
    ) -> dict[str, Any]:
        client = self.clients[client_id]
        node = self.nodes[target_id]
        self.pending.add(
            request_id,
            {
                "request_id": request_id,
                "client_id": client_id,
                "target_id": target_id,
                "attempt": attempt,
                "status": "PENDING",
                "created_at_ms": now_ms,
            },
        )
        effective_epoch = client.epoch if request_epoch is None else request_epoch
        allowed, code = node.can_accept_write(effective_epoch)
        attempt_record = {
            "at_ms": now_ms,
            "client_id": client_id,
            "request_id": request_id,
            "attempt": attempt,
            "target_id": target_id,
            "target_address": node.address,
            "request_epoch": effective_epoch,
            "node_epoch": node.epoch,
            "allowed": allowed,
            "code": code,
        }
        self.request_attempts.append(attempt_record)
        if not allowed:
            node.rejected_writes += 1
            attempt_details = {key: value for key, value in attempt_record.items() if key != "at_ms"}
            self.emit("write_attempt_rejected", now_ms, **attempt_details)
            self.pending.resolve(request_id)
            return {
                "ok": False,
                "status": code,
                "request_id": request_id,
                "attempt": attempt,
                "target_id": target_id,
                "target_address": node.address,
                "at_ms": now_ms,
                "epoch": node.epoch,
            }

        existing = node.idempotency.get(request_id)
        if existing is not None:
            result = dict(existing)
            result.update(
                {
                    "ok": True,
                    "status": "DEDUPED",
                    "original_status": existing.get("status"),
                    "attempt": attempt,
                    "at_ms": now_ms,
                    "deduped": True,
                }
            )
            self.pending.resolve(request_id)
            self.emit("write_deduplicated", now_ms, request_id=request_id, target_id=target_id,
                      original_offset=existing.get("offset"))
            return result

        offset = node.offset + 1
        record = {
            "request_id": request_id,
            "key": key,
            "value": value,
            "offset": offset,
            "epoch": node.epoch,
            "origin_node": node.node_id,
            "origin_epoch": node.epoch,
            "created_at_ms": now_ms,
            "attempt": attempt,
        }
        node.advance_offset(offset)
        node.replication_log.push(record)
        result = {
            "ok": True,
            "request_id": request_id,
            "status": "COMMITTED",
            "key": key,
            "value": value,
            "offset": offset,
            "epoch": node.epoch,
            "master_id": node.node_id,
            "address": node.address,
            "attempt": attempt,
            "at_ms": now_ms,
        }
        node.idempotency.put(request_id, result)
        self.kv[key] = value
        self.record_offset(node, now_ms, f"commit:{request_id}")
        affected = self.tracking.invalidate_key(key, offset, offset, node.epoch, now_ms)
        self.pending.resolve(request_id)
        self.emit(
            "write_committed",
            now_ms,
            request_id=request_id,
            key=key,
            offset=offset,
            epoch=node.epoch,
            target_id=target_id,
            tracking_clients=affected,
            attempt=attempt,
        )
        if confirmed:
            confirmed_record = dict(result)
            confirmed_record.update(
                {
                    "client_id": client_id,
                    "key": key,
                    "value": value,
                    "ack_at_ms": now_ms + 20,
                    "confirmed": True,
                }
            )
            self.confirmed_writes.append(confirmed_record)
        return result

    def reconcile_confirmed_writes(self, now_ms: int) -> dict[str, Any]:
        old_master = self.nodes[self.old_master_id]
        new_master = self.nodes[self.new_master_id]
        imported: list[str] = []
        already_present: list[str] = []
        for confirmed in self.confirmed_writes:
            request_id = confirmed["request_id"]
            if new_master.idempotency.get(request_id) is not None:
                already_present.append(request_id)
                continue
            source = next(
                (record for record in old_master.replication_log if record.get("request_id") == request_id),
                None,
            )
            if source is None:
                raise ProtocolViolation(
                    "CONFIRMED_WRITE_SOURCE_MISSING",
                    f"old master log lacks confirmed request {request_id}",
                )
            expected_offset = new_master.offset + 1
            if int(source["offset"]) != expected_offset:
                raise ProtocolViolation(
                    "RECONCILE_OFFSET_GAP",
                    f"cannot reconcile {request_id} at {source['offset']} into offset {expected_offset}",
                )
            epoch = self.authority.committed_epoch
            imported_record = {
                **source,
                "reconciled_from": old_master.node_id,
                "reconciled_at_ms": now_ms,
                "active_epoch": epoch,
            }
            new_master.advance_offset(int(source["offset"]))
            new_master.replication_log.push(imported_record)
            result = {
                "ok": True,
                "request_id": request_id,
                "status": "RECONCILED",
                "key": source["key"],
                "value": source["value"],
                "offset": source["offset"],
                "epoch": epoch,
                "master_id": new_master.node_id,
                "address": new_master.address,
                "at_ms": now_ms,
            }
            new_master.idempotency.put(request_id, result)
            self.kv[source["key"]] = source["value"]
            self.record_offset(new_master, now_ms, f"reconcile:{request_id}")
            self.tracking.invalidate_key(
                source["key"], int(source["offset"]), int(source["offset"]), epoch, now_ms
            )
            imported.append(request_id)
        self.emit(
            "confirmed_writes_reconciled",
            now_ms,
            imported=imported,
            already_present=already_present,
            candidate_offset=new_master.offset,
        )
        return {
            "imported": imported,
            "already_present": already_present,
            "candidate_offset": new_master.offset,
        }

    def promotion_gate(self, decision: FailoverDecision) -> dict[str, Any]:
        old_master = self.nodes[self.old_master_id]
        new_master = self.nodes[self.new_master_id]
        writable_masters = [
            node.node_id for node in self.nodes.values() if node.role == "master" and node.writable
        ]
        confirmed_present = all(
            write["request_id"] in new_master.idempotency for write in self.confirmed_writes
        )
        checks = {
            "single_committed_decision": self.authority.current_decision is decision
            and len(self.authority.decisions) == 1,
            "quorum_satisfied": len(decision.voter_ids) >= decision.quorum,
            "old_master_fenced": old_master.fenced
            and not old_master.writable
            and old_master.epoch == decision.epoch,
            "confirmed_writes_present": confirmed_present,
            "candidate_has_highest_offset": new_master.offset >= max(
                node.offset for node in self.nodes.values() if node.node_id != old_master.node_id
            ),
            "zero_writable_masters_before_promotion": writable_masters == [],
            "offset_lineage_monotonic": old_master.offset >= 1_001 and old_master.offset_resets == 0,
        }
        passed = all(checks.values())
        return {"passed": passed, "checks": checks, "writable_masters": writable_masters}

    def converge_clients(self, now_method: str = "after_traffic") -> list[dict[str, Any]]:
        new_master = self.nodes[self.new_master_id]
        start = int(self.timing["converge_start_ms"])
        step = int(self.timing["converge_step_ms"])
        critical_id = str(self.scenario.get("critical_write", {}).get("client_id", "client-81978"))
        mappings: list[dict[str, Any]] = []
        other_index = 0
        for client_id in self.client_ids:
            if client_id == critical_id:
                continue
            client = self.clients[client_id]
            if client_id == "client-31":
                now_ms = int(self.timing["slow_client_rebind_ms"])
            else:
                now_ms = start + other_index * step
            other_index += 1
            mapping = client.rebind(
                new_master,
                self.authority.committed_epoch,
                now_ms,
                reason="validated-quorum-switch-master",
            )
            self.client_directory.put(client_id, client)
            self.tracking.reset_epoch(
                client, new_master, self.authority.committed_epoch, new_master.offset, now_ms
            )
            mappings.append(mapping)
            self.rebind_events.append(mapping)
            self.emit(
                "client_rebound",
                now_ms,
                client_id=client_id,
                master_id=new_master.node_id,
                epoch=self.authority.committed_epoch,
                rebind_count=client.rebind_count,
            )
        return mappings

    def run_canonical_timeline(self) -> dict[str, Any]:
        timing = self.timing
        critical_spec = self.scenario["critical_write"]
        request_id = str(critical_spec["request_id"])
        critical_client_id = str(critical_spec["client_id"])
        key = str(critical_spec["key"])
        value = str(critical_spec["value"])
        old_master = self.nodes[self.old_master_id]
        new_master = self.nodes[self.new_master_id]
        lag_replica = self.nodes[self.lag_replica_id]

        self.emit(
            "scenario_start",
            0,
            cluster_id=self.cluster_id,
            sentinel_config_epochs=[s.local_config_epoch for s in self.sentinels.values()],
            limits=self.limits,
        )

        original = self.submit_write(
            client_id=critical_client_id,
            request_id=request_id,
            key=key,
            value=value,
            target_id=old_master.node_id,
            now_ms=int(timing["stable_write_ms"]),
            attempt="initial-confirmed-write",
            confirmed=True,
        )
        self.critical["original_write"] = original
        self.emit("client_ack", int(timing["stable_ack_ms"]), request_id=request_id,
                  offset=original["offset"], confirmed=True)

        old_master.network_partitioned = True
        self.emit(
            "network_partition",
            int(timing["failure_ms"]),
            node_id=old_master.node_id,
            affected_planes=["sentinel", "replication"],
        )
        self.emit("sentinel_probe_timeout", int(timing["probe_timeout_ms"]),
                  node_id=old_master.node_id, probes=3)

        stale_record = {
            "node_id": old_master.node_id,
            "state": "SDOWN",
            "observed_at_ms": int(timing["stale_sdown_observed_ms"]),
            "expires_at_ms": int(timing["stale_sdown_expires_ms"]),
            "source_sentinel_id": "sentinel-2",
            "fresh": False,
            "restored_from_persistence": True,
        }
        restored = self.sentinels["sentinel-2"].restore_sdown(
            stale_record, int(timing["sdown_ms"])
        )
        self.critical["expired_sdown_restore"] = {
            "stale_expires_at_ms": stale_record["expires_at_ms"],
            "attempted_at_ms": int(timing["sdown_ms"]),
            "restored": restored is not None,
            "rejected_count": self.sentinels["sentinel-2"].expired_restores_rejected,
        }

        fresh_sdowns: list[dict[str, Any]] = []
        for sentinel in self.sentinels.values():
            record = {
                "node_id": old_master.node_id,
                "state": "SDOWN",
                "observed_at_ms": int(timing["sdown_ms"]),
                "evidence_expires_at_ms": int(timing["odown_ms"]) + 1_000,
                "source_sentinel_id": sentinel.sentinel_id,
                "fresh": True,
                "restored_from_persistence": False,
            }
            sentinel.put_sdown(record)
            fresh_sdowns.append(record)
        self.emit("subjective_down_quorum_window", int(timing["sdown_ms"]),
                  node_id=old_master.node_id, fresh_records=len(fresh_sdowns))

        odown_votes: list[dict[str, Any]] = []
        for index, sentinel_id in enumerate(["sentinel-1", "sentinel-2", "sentinel-3"]):
            now_ms = int(timing["odown_ms"]) + index * 10
            vote = {
                "node_id": old_master.node_id,
                "sentinel_id": sentinel_id,
                "at_ms": now_ms,
                "fresh_sdown_observed_at_ms": int(timing["sdown_ms"]),
                "config_epoch": self.sentinels[sentinel_id].local_config_epoch,
                "ballot_target": old_master.node_id,
            }
            self.sentinels[sentinel_id].vote_odown(vote)
            odown_votes.append(vote)
        quorum_voters = ["sentinel-1", "sentinel-2"]
        self.emit(
            "objective_down_quorum",
            int(timing["odown_ms"]),
            node_id=old_master.node_id,
            voters=quorum_voters,
            quorum=self.quorum,
            conflicting_local_epochs=[s.local_config_epoch for s in self.sentinels.values()],
        )

        decision_epoch = self.authority.allocate_epoch(
            [s.local_config_epoch for s in self.sentinels.values()],
            int(timing["decision_ms"]),
        )
        decision = FailoverDecision(
            decision_id=f"FO-{self.scenario.get('seed', 81978)}-E{decision_epoch}",
            cluster_id=self.cluster_id,
            epoch=decision_epoch,
            old_master_id=old_master.node_id,
            new_master_id=new_master.node_id,
            leader_sentinel_id="sentinel-1",
            voter_ids=quorum_voters,
            quorum=self.quorum,
            created_at_ms=int(timing["decision_ms"]),
            odown_at_ms=int(timing["odown_ms"]),
            local_epochs=[s.local_config_epoch for s in self.sentinels.values()],
        )
        self.authority.commit(decision)
        self.critical["decision"] = decision.to_dict()
        self.emit("single_failover_epoch_committed", decision.created_at_ms,
                  decision_id=decision.decision_id, epoch=decision.epoch,
                  candidate=new_master.node_id)

        self.emit("fence_sent_to_old_master", int(timing["fence_sent_ms"]),
                  node_id=old_master.node_id, epoch=decision.epoch, delivery="queued-during-partition")
        old_master.network_partitioned = False
        self.emit("old_master_network_recovered", int(timing["old_recovery_ms"]),
                  node_id=old_master.node_id)
        fence_result = old_master.fence(decision.epoch, int(timing["fence_delivered_ms"]))
        self.critical["old_master_fence"] = fence_result
        self.record_offset(old_master, int(timing["fence_delivered_ms"]), "epoch-fence-no-reset")
        fence_details = {key: value for key, value in fence_result.items() if key != "at_ms"}
        self.emit("old_master_fenced_read_only", fence_result["at_ms"], **fence_details)

        exported_offsets = [record.get("offset") for record in old_master.replication_log]
        self.critical["old_log_export"] = {
            "at_ms": int(timing["log_export_ms"]),
            "offsets": exported_offsets,
            "offset_after_fence": old_master.offset,
            "offset_resets": old_master.offset_resets,
        }
        self.emit("old_replication_log_exported", int(timing["log_export_ms"]),
                  offsets=exported_offsets)

        reconciliation = self.reconcile_confirmed_writes(int(timing["reconcile_ms"]))
        reconciliation_second_pass = self.reconcile_confirmed_writes(
            int(timing["reconcile_ms"]) + 10
        )
        self.critical["reconciliation"] = reconciliation
        self.critical["reconciliation_second_pass"] = reconciliation_second_pass
        lag_replica.become_replica(
            decision.epoch,
            int(timing["reconcile_ms"]) + 20,
            new_master.node_id,
        )
        lag_replica.advance_offset(new_master.offset)
        self.record_offset(
            lag_replica,
            int(timing["reconcile_ms"]) + 20,
            "adopt-epoch-and-replay-reconciled-offset",
        )

        gate = self.promotion_gate(decision)
        self.critical["promotion_gate"] = gate
        if not gate["passed"]:
            raise ProtocolViolation("PROMOTION_GATE_FAILED", "safe promotion gate did not pass",
                                    details=gate)
        promotion = new_master.promote(decision.epoch, int(timing["promote_ms"]))
        decision.promoted_at_ms = int(timing["promote_ms"])
        decision.status = "PROMOTED"
        self.critical["promotion"] = promotion
        self.record_offset(new_master, int(timing["promote_ms"]), "promoted-authoritative-master")
        promotion_details = {key: value for key, value in promotion.items() if key != "at_ms"}
        self.emit("replica_promoted_once", promotion["at_ms"], **promotion_details)

        duplicate = self.authority.duplicate_promotion(
            requested_epoch=7,
            source="sentinel-2-stale-replay",
            now_ms=int(timing["duplicate_promotion_ms"]),
        )
        duplicate["new_master_promotion_count"] = new_master.promotion_count
        self.critical["duplicate_promotion"] = duplicate
        duplicate_details = {key: value for key, value in duplicate.items() if key != "at_ms"}
        self.emit(
            "duplicate_promotion_idempotently_ignored",
            duplicate["at_ms"],
            **duplicate_details,
        )

        config = {
            "cluster_id": self.cluster_id,
            "epoch": decision.epoch,
            "decision_id": decision.decision_id,
            "master_id": new_master.node_id,
            "master_address": new_master.address,
            "old_master_id": old_master.node_id,
            "voter_ids": list(decision.voter_ids),
            "quorum": decision.quorum,
            "published_at_ms": int(timing["publish_ms"]),
            "config_epochs_normalized": [decision.epoch for _ in self.sentinels],
        }
        for sentinel in self.sentinels.values():
            sentinel.publish_config(config)
        decision.published_at_ms = int(timing["publish_ms"])
        self.critical["decision"] = decision.to_dict()
        self.critical["published_config"] = config
        self.emit("sentinel_config_published_single_conclusion", config["published_at_ms"],
                  epoch=config["epoch"], master_id=config["master_id"],
                  sentinel_count=len(self.sentinels))

        answers = {
            sentinel_id: sentinel.answer_master(critical_client_id, int(timing["answers_ms"]))
            for sentinel_id, sentinel in self.sentinels.items()
        }
        self.critical["sentinel_answers_after_publish"] = answers
        self.emit("all_sentinels_return_same_master", int(timing["answers_ms"]),
                  answers={sid: view["master_id"] for sid, view in answers.items()})

        old_retry = self.submit_write(
            client_id=critical_client_id,
            request_id=request_id,
            key=key,
            value=value,
            target_id=old_master.node_id,
            now_ms=int(timing["old_retry_ms"]),
            attempt="client-retry-to-cached-old-master",
        )
        self.critical["old_master_retry"] = old_retry

        critical_client = self.clients[critical_client_id]
        critical_mapping = critical_client.rebind(
            new_master,
            decision.epoch,
            int(timing["critical_rebind_ms"]),
            reason="validated-quorum-switch-master",
        )
        self.client_directory.put(critical_client_id, critical_client)
        self.tracking.reset_epoch(
            critical_client,
            new_master,
            decision.epoch,
            new_master.offset,
            int(timing["critical_rebind_ms"]),
        )
        self.rebind_events.append(critical_mapping)
        self.critical["critical_client_rebind"] = critical_mapping
        self.emit("critical_client_rebound", critical_mapping["bound_at_ms"],
                  client_id=critical_client_id, master_id=new_master.node_id,
                  epoch=decision.epoch)

        new_retry = self.submit_write(
            client_id=critical_client_id,
            request_id=request_id,
            key=key,
            value=value,
            target_id=new_master.node_id,
            now_ms=int(timing["new_retry_ms"]),
            attempt="client-retry-to-new-master",
        )
        self.critical["new_master_retry"] = new_retry

        self.converge_clients()

        post_count = int(self.scenario.get("post_failover_writes", 20))
        post_results: list[dict[str, Any]] = []
        for index in range(post_count):
            now_ms = int(timing["post_write_start_ms"]) + index * int(timing["post_write_step_ms"])
            result = self.submit_write(
                client_id=critical_client_id,
                request_id=f"req-post-{index:03d}",
                key=f"order:post:{index % 8}",
                value=f"post-value-{index}",
                target_id=new_master.node_id,
                now_ms=now_ms,
                attempt="post-failover-traffic",
            )
            post_results.append(result)
        self.critical["post_failover_writes"] = {
            "count": len(post_results),
            "all_committed": all(item["ok"] and item["status"] == "COMMITTED" for item in post_results),
            "final_offset": new_master.offset,
        }

        lag_replica.advance_offset(new_master.offset)
        self.record_offset(lag_replica, int(timing["lag_catchup_ms"]), "caught-up-new-master")
        old_master.become_replica(decision.epoch, int(timing["old_rejoin_ms"]), new_master.node_id)
        old_master.advance_offset(new_master.offset)
        self.record_offset(old_master, int(timing["catchup_end_ms"]), "fenced-old-rejoined-as-replica")

        final_read = {
            "at_ms": int(timing["end_ms"]),
            "client_id": critical_client_id,
            "selected_node_id": new_master.node_id,
            "key": key,
            "value": self.kv.get(key),
            "offset": new_master.offset,
            "epoch": new_master.epoch,
        }
        self.critical["final_read"] = final_read
        final_read_details = {key: value for key, value in final_read.items() if key != "at_ms"}
        self.emit("final_read_converged", final_read["at_ms"], **final_read_details)

        self.billing_result = self.billing.run(int(timing["end_ms"]), self.emit)

        self.recovery_time_ms = int(timing["promote_ms"]) - int(timing["failure_ms"])
        self.client_rebind_times_ms = [
            client.bound_at_ms - int(timing["failure_ms"]) for client in self.clients.values()
        ]
        self.client_rebind_max_ms = max(self.client_rebind_times_ms)
        self.emit(
            "canonical_timeline_complete",
            int(timing["end_ms"]),
            recovery_time_ms=self.recovery_time_ms,
            client_rebind_max_ms=self.client_rebind_max_ms,
            confirmed_write_count=len(self.confirmed_writes),
        )
        return {
            "timeline": self.timeline,
            "critical": self.critical,
            "recovery_time_ms": self.recovery_time_ms,
            "client_rebind_max_ms": self.client_rebind_max_ms,
            "client_rebind_times_ms": self.client_rebind_times_ms,
        }
