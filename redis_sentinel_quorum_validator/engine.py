"""Scenario execution and deterministic acceptance engine."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from .bounded import TraceRecorder
from .cluster import SafeSentinelSystem
from .model import CLIENT_REBIND_DEADLINE_MS, FAILOVER_DEADLINE_MS
from .naive import run_naive_control
from .pressure import run_memory_pressure
from .scenario import DEFAULT_SCENARIO_PATH, load_scenario
from .verifier import InvariantMonitor


def resolve_scenario(scenario: dict[str, Any] | str | Path | None) -> dict[str, Any]:
    if scenario is None:
        return load_scenario(DEFAULT_SCENARIO_PATH)
    if isinstance(scenario, (str, Path)):
        return load_scenario(scenario)
    return dict(scenario)


def run_canonical(
    scenario: dict[str, Any] | str | Path | None = None,
    *,
    trace: TraceRecorder | None = None,
    trace_path: str | Path | None = None,
) -> dict[str, Any]:
    scenario_data = resolve_scenario(scenario)
    owns_trace = trace is None
    if trace is None:
        trace = TraceRecorder(str(trace_path) if trace_path is not None else None)

    system = SafeSentinelSystem(scenario_data, trace=trace)
    timeline_result = system.run_canonical_timeline()
    violations = InvariantMonitor(system).verify()
    naive_control = run_naive_control()
    memory = system.memory_snapshot()

    recovery_time_ms = system.recovery_time_ms
    client_rebind_max_ms = system.client_rebind_max_ms
    slo = scenario_data.get("slo", {})
    failover_deadline = int(slo.get("failover_deadline_ms", FAILOVER_DEADLINE_MS))
    rebind_deadline = int(slo.get("client_rebind_deadline_ms", CLIENT_REBIND_DEADLINE_MS))

    safety_ok = not violations
    timing_ok = (
        recovery_time_ms is not None and recovery_time_ms <= failover_deadline
        and client_rebind_max_ms is not None and client_rebind_max_ms <= rebind_deadline
    )
    overall_ok = safety_ok and timing_ok and bool(naive_control["control_reproduction_ok"])

    return {
        "ok": overall_ok,
        "scenario": scenario_data,
        "system": system,
        "timeline": timeline_result,
        "violations": [violation.to_dict() for violation in violations],
        "memory": memory,
        "naive_control": naive_control,
        "recovery_time_ms": recovery_time_ms,
        "client_rebind_max_ms": client_rebind_max_ms,
        "client_rebind_times_ms": system.client_rebind_times_ms,
        "billing_result": system.billing_result,
        "critical": system.critical,
        "trace": trace,
        "owns_trace": owns_trace,
    }


__all__ = ["run_canonical", "run_memory_pressure", "resolve_scenario"]
