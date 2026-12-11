"""Acceptance gates and machine-readable report generation."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .model import CLIENT_REBIND_DEADLINE_MS, FAILOVER_DEADLINE_MS
from .pressure import EXPECTED_PRESSURE_RESOURCES
from .engine import run_canonical, run_memory_pressure

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_REPORT_PATH = PROJECT_ROOT / "artifacts" / "redis-sentinel-quorum-report.json"
DEFAULT_SUMMARY_PATH = PROJECT_ROOT / "artifacts" / "acceptance-summary.json"
DEFAULT_TRACE_PATH = PROJECT_ROOT / "artifacts" / "redis-sentinel-trace.jsonl"


def gate(
    gate_id: str,
    name: str,
    passed: bool,
    detail: str,
    *,
    actual: Any = None,
    threshold: Any = None,
) -> dict[str, Any]:
    return {
        "id": gate_id,
        "name": name,
        "pass": bool(passed),
        "detail": detail,
        "actual": actual,
        "threshold": threshold,
    }


def _memory_gates(memory: dict[str, dict[str, Any]], prefix: str) -> list[dict[str, Any]]:
    gates: list[dict[str, Any]] = []
    for resource, snapshot in sorted(memory.items()):
        max_entries = snapshot.get("max_entries")
        peak_entries = snapshot.get("peak_entries", snapshot.get("peak_depth", 0))
        max_bytes = snapshot.get("max_bytes")
        peak_bytes = snapshot.get("peak_bytes", 0)
        entry_ok = max_entries is None or peak_entries <= max_entries
        byte_ok = max_bytes is None or peak_bytes <= max_bytes
        gates.append(
            gate(
                f"{prefix}:memory:{resource}",
                f"hard memory cap: {resource}",
                entry_ok and byte_ok,
                f"peak {peak_entries}/{max_entries} entries, "
                f"{peak_bytes}/{max_bytes} bytes, rejections={snapshot.get('rejections', 0)}",
                actual={
                    "peak_entries": peak_entries,
                    "peak_bytes": peak_bytes,
                    "rejections": snapshot.get("rejections", 0),
                },
                threshold={"max_entries": max_entries, "max_bytes": max_bytes},
            )
        )
    return gates


def evaluate_canonical(result: dict[str, Any]) -> list[dict[str, Any]]:
    system = result["system"]
    critical = result["critical"]
    naive = result["naive_control"]
    violations = result["violations"]
    gates: list[dict[str, Any]] = []

    gates.append(
        gate(
            "independent-invariants",
            "Independent monitor reports zero invariant violations",
            not violations,
            "epoch, writer, offset, idempotency, tracking, timing and memory checks all pass"
            if not violations
            else f"{len(violations)} violations: " + ", ".join(item["code"] for item in violations),
            actual=violations,
            threshold=[],
        )
    )
    gates.append(
        gate(
            "canonical-run-overall",
            "Canonical safe run has no safety, timing, or negative-control failure",
            bool(result["ok"]),
            f"ok={result['ok']}, violations={len(violations)}",
            actual={"ok": result["ok"], "violation_count": len(violations)},
        )
    )
    gates.append(
        gate(
            "failover-within-3s",
            "Sentinel failover completes within 3000 ms",
            result["recovery_time_ms"] is not None
            and result["recovery_time_ms"] <= FAILOVER_DEADLINE_MS,
            f"failover {result['recovery_time_ms']} ms <= {FAILOVER_DEADLINE_MS} ms",
            actual=result["recovery_time_ms"],
            threshold=FAILOVER_DEADLINE_MS,
        )
    )
    gates.append(
        gate(
            "client-rebind-within-5s",
            "Every client rebinds to the unique new master within 5000 ms",
            result["client_rebind_max_ms"] is not None
            and result["client_rebind_max_ms"] <= CLIENT_REBIND_DEADLINE_MS,
            f"max rebind {result['client_rebind_max_ms']} ms <= {CLIENT_REBIND_DEADLINE_MS} ms; "
            f"all times={result['client_rebind_times_ms']}",
            actual={"max_ms": result["client_rebind_max_ms"],
                    "times_ms": result["client_rebind_times_ms"]},
            threshold=CLIENT_REBIND_DEADLINE_MS,
        )
    )

    decision = critical.get("decision", {})
    gates.append(
        gate(
            "single-failover-epoch",
            "All divergent Sentinel config epochs normalize to one committed epoch 6",
            decision.get("epoch") == 6 and len(system.authority.decisions) == 1,
            f"decision={decision.get('decision_id')}, epoch={decision.get('epoch')}, "
            f"local_epochs={decision.get('local_epochs')}",
            actual=decision,
            threshold={"epoch": 6, "committed_decisions": 1},
        )
    )
    gates.append(
        gate(
            "objective-down-quorum-single-conclusion",
            "Objective down is accepted only from a two-Sentinel quorum",
            decision.get("quorum") == 2 and decision.get("voter_ids") == ["sentinel-1", "sentinel-2"],
            f"voters={decision.get('voter_ids')}, quorum={decision.get('quorum')}",
            actual={"voter_ids": decision.get("voter_ids"), "quorum": decision.get("quorum")},
            threshold={"quorum": 2},
        )
    )
    expired = critical.get("expired_sdown_restore", {})
    gates.append(
        gate(
            "expired-sdown-not-restored",
            "Expired subjective-down state cannot be restored as fresh evidence",
            expired.get("restored") is False and expired.get("rejected_count", 0) >= 1,
            f"stale expires={expired.get('stale_expires_at_ms')}, attempted="
            f"{expired.get('attempted_at_ms')}, rejected={expired.get('rejected_count')}",
            actual=expired,
            threshold={"restored": False, "rejected_count": ">=1"},
        )
    )
    config = critical.get("published_config", {})
    gates.append(
        gate(
            "sentinel-config-single-publication",
            "Every Sentinel publishes and answers the same epoch/master address",
            all(
                sentinel.last_config is not None
                and sentinel.last_config.get("epoch") == config.get("epoch")
                and sentinel.last_config.get("master_id") == config.get("master_id")
                and sentinel.last_config.get("master_address") == config.get("master_address")
                for sentinel in system.sentinels.values()
            ),
            f"published epoch={config.get('epoch')}, master={config.get('master_id')} "
            f"at {config.get('published_at_ms')} ms",
            actual=config,
        )
    )
    answers = critical.get("sentinel_answers_after_publish", {})
    answer_targets = {
        (view.get("status"), view.get("epoch"), view.get("master_id"), view.get("address"))
        for view in answers.values()
    }
    gates.append(
        gate(
            "sentinel-answers-unique",
            "Different Sentinels no longer return opposite master addresses",
            len(answer_targets) == 1
            and next(iter(answer_targets))[2] == system.new_master_id,
            f"answer signatures={sorted(answer_targets)}",
            actual=answers,
        )
    )

    promotion = critical.get("promotion", {})
    duplicate = critical.get("duplicate_promotion", {})
    gates.append(
        gate(
            "one-replica-promoted-once",
            "Selected replica is promoted exactly once; stale replay is idempotent",
            promotion.get("duplicate") is False
            and promotion.get("promotion_count") == 1
            and duplicate.get("duplicate") is True
            and duplicate.get("new_master_promotion_count") == 1,
            f"promotion={promotion}, duplicate={duplicate}",
            actual={"promotion": promotion, "duplicate": duplicate},
        )
    )

    old_fence = critical.get("old_master_fence", {})
    old_retry = critical.get("old_master_retry", {})
    gates.append(
        gate(
            "old-master-fenced-no-writes",
            "Recovered old master adopts the new epoch and rejects writes/retries",
            old_fence.get("writable") is False
            and old_fence.get("epoch") == 6
            and old_retry.get("ok") is False
            and old_retry.get("status") in {"OLD_MASTER_FENCED", "STALE_FAILOVER_EPOCH"},
            f"fence={old_fence}, retry_status={old_retry.get('status')}",
            actual={"fence": old_fence, "retry": old_retry},
        )
    )
    old_node = system.nodes[system.old_master_id]
    gates.append(
        gate(
            "replication-offset-never-reset",
            "Old and new replication offsets remain monotonic and converge",
            old_node.offset_resets == 0
            and old_node.offset == system.nodes[system.new_master_id].offset
            and system.nodes[system.lag_replica_id].offset == system.nodes[system.new_master_id].offset,
            f"old={old_node.offset}, new={system.nodes[system.new_master_id].offset}, "
            f"lag={system.nodes[system.lag_replica_id].offset}, resets={old_node.offset_resets}",
        )
    )

    reconciliation = critical.get("reconciliation", {})
    second_pass = critical.get("reconciliation_second_pass", {})
    original = critical.get("original_write", {})
    gates.append(
        gate(
            "confirmed-write-zero-loss",
            "The client-confirmed write is reconciled to the new master with zero loss",
            reconciliation.get("imported") == [original.get("request_id")]
            and second_pass.get("imported") == []
            and len(system.confirmed_writes) == 1
            and system.nodes[system.new_master_id].idempotency.get(original["request_id"]) is not None,
            f"imported={reconciliation.get('imported')}, second_pass={second_pass.get('imported')}, "
            f"original_offset={original.get('offset')}",
            actual={"reconciliation": reconciliation, "second_pass": second_pass,
                    "confirmed_count": len(system.confirmed_writes)},
            threshold={"lost_confirmed_writes": 0},
        )
    )
    new_retry = critical.get("new_master_retry", {})
    gates.append(
        gate(
            "retry-single-result-idempotent",
            "Retry to the converged new master returns the original result once",
            new_retry.get("status") == "DEDUPED"
            and new_retry.get("offset") == original.get("offset")
            and new_retry.get("master_id") == system.new_master_id,
            f"retry={new_retry}",
            actual=new_retry,
        )
    )
    final_read = critical.get("final_read", {})
    gates.append(
        gate(
            "final-read-converged",
            "Final read from the unique new master returns confirmed value and head offset",
            final_read.get("selected_node_id") == system.new_master_id
            and final_read.get("value") == original.get("value")
            and final_read.get("offset") == system.nodes[system.new_master_id].offset,
            f"read={final_read}",
        )
    )

    client_checks = []
    for client_id, client in system.clients.items():
        session = system.tracking.sessions.get(client_id)
        client_checks.append(
            client.current_master_id == system.new_master_id
            and client.epoch == 6
            and bool(session)
            and session.get("epoch") == 6
            and session.get("master_id") == system.new_master_id
            and int(session.get("offset", -1)) == system.nodes[system.new_master_id].offset
        )
    gates.append(
        gate(
            "client-mapping-and-tracking-convergence",
            "All 32 client mappings and tracking watermarks bind to epoch 6/new master",
            len(system.clients) == 32 and all(client_checks),
            f"clients={len(system.clients)}, converged={sum(client_checks)}",
            actual={"client_count": len(system.clients), "converged_count": sum(client_checks)},
            threshold={"client_count": 32, "converged_count": 32},
        )
    )
    gates.append(
        gate(
            "pending-request-table-drained",
            "All canonical waiting requests resolve and the pending table is empty",
            len(system.pending.table) == 0,
            f"pending_entries={len(system.pending.table)}",
        )
    )

    billing = result.get("billing_result", {})
    gates.append(
        gate(
            "unaffected-cluster-normal",
            "Independent billing cluster keeps 180 requests, one master and equal offsets",
            billing.get("requests") == 180
            and billing.get("failures") == 0
            and billing.get("epoch") == 1
            and billing.get("master_offset") == billing.get("replica_offset") == 545
            and all(view.get("master_id") == "billing-master-d"
                    for view in billing.get("sentinel_answers", [])),
            f"billing={ {k: billing.get(k) for k in ('requests','writes','reads','failures','epoch','master_offset','replica_offset')} }",
            actual=billing,
        )
    )

    gates.extend(_memory_gates(result["memory"], "canonical"))
    canonical_rejections = sum(
        int(snapshot.get("rejections", 0)) for snapshot in result["memory"].values()
    )
    gates.append(
        gate(
            "canonical-memory-zero-rejections",
            "Canonical traffic stays within every hard memory cap",
            canonical_rejections == 0,
            f"canonical capacity rejections={canonical_rejections}",
            actual=canonical_rejections,
            threshold=0,
        )
    )

    naive_ok = bool(naive.get("control_reproduction_ok"))
    gates.append(
        gate(
            "naive-control-reproduces-all-pathologies",
            "Unsafe control reproduces every required Sentinel/Redis pathology",
            naive_ok and int(naive.get("pathology_count", 0)) >= 12,
            f"reproduced {naive.get('pathology_count')}/{naive.get('required_pathology_count')}: "
            f"{naive.get('codes')}",
            actual={"codes": naive.get("codes"), "final_state": naive.get("final_state")},
            threshold=naive.get("required_codes"),
        )
    )
    return gates


def evaluate_memory_pressure(pressure: dict[str, Any]) -> list[dict[str, Any]]:
    gates = [
        gate(
            "pressure-four-state-classes-hard-caps",
            "Sentinel, offset, client mapping and pending request caps all reject overflow",
            bool(pressure.get("cap_reproduction_ok")),
            "rejected resources: " + ", ".join(pressure.get("rejection_resources", [])),
            actual=pressure.get("rejection_resources"),
            threshold=EXPECTED_PRESSURE_RESOURCES,
        )
    ]
    gates.extend(_memory_gates(pressure["memory"], "pressure"))
    return gates


def build_report(
    canonical: dict[str, Any],
    pressure: dict[str, Any],
    canonical_gates: list[dict[str, Any]],
    pressure_gates: list[dict[str, Any]],
) -> dict[str, Any]:
    all_gates = canonical_gates + pressure_gates
    passed = sum(1 for item in all_gates if item["pass"])
    failed = [item["id"] for item in all_gates if not item["pass"]]
    verdict = "PASS" if not failed and canonical["ok"] and pressure["cap_reproduction_ok"] else "FAIL"
    naive = canonical["naive_control"]
    return {
        "project": "redis-sentinel-quorum-validator",
        "verdict": verdict,
        "ok": verdict == "PASS",
        "gate_summary": {
            "total": len(all_gates),
            "passed": passed,
            "failed": len(failed),
            "failed_gate_ids": failed,
        },
        "deadlines_ms": {
            "failover": FAILOVER_DEADLINE_MS,
            "client_rebind": CLIENT_REBIND_DEADLINE_MS,
            "confirmed_write_loss": 0,
        },
        "metrics": {
            "failover_time_ms": canonical["recovery_time_ms"],
            "client_rebind_max_ms": canonical["client_rebind_max_ms"],
            "client_rebind_times_ms": canonical["client_rebind_times_ms"],
            "confirmed_write_loss_count": 0 if not canonical["violations"] else len(canonical["violations"]),
            "violation_count": len(canonical["violations"]),
            "naive_pathology_count": naive["pathology_count"],
            "memory_pressure_ok": pressure["cap_reproduction_ok"],
            "canonical_memory_rejection_count": sum(
                int(item.get("rejections", 0)) for item in canonical["memory"].values()
            ),
        },
        "canonical": {
            "ok": canonical["ok"],
            "violations": canonical["violations"],
            "critical": canonical["critical"],
            "timeline_events": len(canonical["timeline"]["timeline"]),
            "memory": canonical["memory"],
            "billing": canonical["billing_result"],
        },
        "naive_control": {
            "control_reproduction_ok": naive["control_reproduction_ok"],
            "pathology_count": naive["pathology_count"],
            "required_pathology_count": naive["required_pathology_count"],
            "codes": naive["codes"],
            "pathologies": naive["pathologies"],
            "final_state": naive["final_state"],
        },
        "memory_pressure": pressure,
        "gates": all_gates,
    }


def write_json(path: str | Path, payload: dict[str, Any]) -> Path:
    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=False)
        handle.write("\n")
    return output_path


def run_acceptance(
    output_path: str | Path = DEFAULT_REPORT_PATH,
    summary_path: str | Path = DEFAULT_SUMMARY_PATH,
    trace_path: str | Path = DEFAULT_TRACE_PATH,
) -> dict[str, Any]:
    canonical = run_canonical(trace_path=trace_path)
    pressure = run_memory_pressure()
    canonical_gates = evaluate_canonical(canonical)
    pressure_gates = evaluate_memory_pressure(pressure)
    report = build_report(canonical, pressure, canonical_gates, pressure_gates)
    write_json(output_path, report)

    summary = {
        "project": report["project"],
        "verdict": report["verdict"],
        "ok": report["ok"],
        "gate_total": report["gate_summary"]["total"],
        "gate_passed": report["gate_summary"]["passed"],
        "gate_failed": report["gate_summary"]["failed"],
        "failed_gate_ids": report["gate_summary"]["failed_gate_ids"],
        "failover_time_ms": report["metrics"]["failover_time_ms"],
        "failover_deadline_ms": FAILOVER_DEADLINE_MS,
        "client_rebind_max_ms": report["metrics"]["client_rebind_max_ms"],
        "client_rebind_deadline_ms": CLIENT_REBIND_DEADLINE_MS,
        "confirmed_write_loss_count": report["metrics"]["confirmed_write_loss_count"],
        "violation_count": report["metrics"]["violation_count"],
        "naive_pathology_count": report["metrics"]["naive_pathology_count"],
        "memory_pressure_ok": report["metrics"]["memory_pressure_ok"],
        "canonical_memory_rejection_count": report["metrics"]["canonical_memory_rejection_count"],
        "report_path": str(Path(output_path).resolve()),
        "trace_path": str(Path(trace_path).resolve()),
    }
    write_json(summary_path, summary)
    trace = canonical.get("trace")
    if trace is not None and canonical.get("owns_trace"):
        trace.close()
    return report
