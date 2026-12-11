"""Command-line interface for the Redis Sentinel quorum validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

from .acceptance import (
    DEFAULT_REPORT_PATH,
    DEFAULT_SUMMARY_PATH,
    DEFAULT_TRACE_PATH,
    run_acceptance,
)
from .engine import run_canonical
from .naive import run_naive_control
from .pressure import run_memory_pressure


def _print_acceptance_summary(report: dict) -> None:
    summary = report["gate_summary"]
    metrics = report["metrics"]
    print(f"Verdict: {report['verdict']}")
    print(f"Gates: {summary['passed']}/{summary['total']} passed")
    if summary["failed_gate_ids"]:
        print(f"Failed gates: {summary['failed_gate_ids']}")
    print(
        f"Failover: {metrics['failover_time_ms']} ms "
        f"(deadline 3000 ms); client rebind max {metrics['client_rebind_max_ms']} ms "
        f"(deadline 5000 ms)"
    )
    print(f"Confirmed writes lost: {metrics['confirmed_write_loss_count']}")
    print(f"Violations: {metrics['violation_count']}; naive pathologies: "
          f"{metrics['naive_pathology_count']}")
    print(f"Memory pressure: {metrics['memory_pressure_ok']}")
    print(f"Report: {DEFAULT_REPORT_PATH}")


def _command_acceptance(args: argparse.Namespace) -> int:
    report = run_acceptance(
        output_path=args.output,
        summary_path=args.summary,
        trace_path=args.trace,
    )
    _print_acceptance_summary(report)
    return 0 if report["ok"] else 1


def _command_run(args: argparse.Namespace) -> int:
    result = run_canonical(scenario=args.scenario, trace_path=args.trace)
    payload = {
        "ok": result["ok"],
        "failover_time_ms": result["recovery_time_ms"],
        "client_rebind_max_ms": result["client_rebind_max_ms"],
        "confirmed_write_loss_count": 0 if not result["violations"] else len(result["violations"]),
        "violations": result["violations"],
        "critical": {
            "decision": result["critical"].get("decision"),
            "expired_sdown_restore": result["critical"].get("expired_sdown_restore"),
            "published_config": result["critical"].get("published_config"),
            "sentinel_answers_after_publish": result["critical"].get(
                "sentinel_answers_after_publish"
            ),
            "old_master_retry": result["critical"].get("old_master_retry"),
            "new_master_retry": result["critical"].get("new_master_retry"),
            "reconciliation": result["critical"].get("reconciliation"),
            "duplicate_promotion": result["critical"].get("duplicate_promotion"),
            "final_read": result["critical"].get("final_read"),
        },
        "billing": result["billing_result"],
        "naive_control": {
            "control_reproduction_ok": result["naive_control"]["control_reproduction_ok"],
            "pathology_count": result["naive_control"]["pathology_count"],
            "codes": result["naive_control"]["codes"],
        },
    }
    if args.report:
        output = Path(args.report)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    trace = result.get("trace")
    if trace is not None and result.get("owns_trace"):
        trace.close()
    return 0 if result["ok"] and not result["violations"] else 1


def _command_pressure(args: argparse.Namespace) -> int:
    pressure = run_memory_pressure()
    payload = {
        "cap_reproduction_ok": pressure["cap_reproduction_ok"],
        "expected_rejection_resources": pressure["expected_rejection_resources"],
        "rejection_resources": pressure["rejection_resources"],
        "cases": pressure["cases"],
        "memory": pressure["memory"],
    }
    if args.output:
        output = Path(args.output)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(
        {
            "cap_reproduction_ok": payload["cap_reproduction_ok"],
            "rejection_resources": payload["rejection_resources"],
        },
        ensure_ascii=False,
        indent=2,
    ))
    return 0 if pressure["cap_reproduction_ok"] else 1


def _command_naive(args: argparse.Namespace) -> int:
    control = run_naive_control()
    print(json.dumps(control, ensure_ascii=False, indent=2))
    return 0 if control["control_reproduction_ok"] else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="redis-sentinel-quorum-validator",
        description="Deterministic Redis Sentinel failover epoch and quorum validator",
    )
    subparsers = parser.add_subparsers(dest="command")

    acceptance = subparsers.add_parser("acceptance", help="Run all gates and write artifacts")
    acceptance.add_argument("--output", default=str(DEFAULT_REPORT_PATH))
    acceptance.add_argument("--summary", default=str(DEFAULT_SUMMARY_PATH))
    acceptance.add_argument("--trace", default=str(DEFAULT_TRACE_PATH))
    acceptance.set_defaults(func=_command_acceptance)

    run = subparsers.add_parser("run", help="Run the canonical safe scenario")
    run.add_argument("--scenario", default=None)
    run.add_argument("--report", default=None)
    run.add_argument("--trace", default=None)
    run.set_defaults(func=_command_run)

    pressure = subparsers.add_parser("pressure", help="Run bounded-memory pressure cases")
    pressure.add_argument("--output", default=None)
    pressure.set_defaults(func=_command_pressure)

    naive = subparsers.add_parser("naive", help="Run the unsafe negative-control timeline")
    naive.set_defaults(func=_command_naive)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not getattr(args, "func", None):
        args = parser.parse_args(["acceptance"] + list(sys.argv[1:]))
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
