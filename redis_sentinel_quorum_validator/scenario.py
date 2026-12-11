"""Scenario loading and deterministic canonical parameters."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .model import DEFAULT_LIMITS

PACKAGE_ROOT = Path(__file__).resolve().parent
PROJECT_ROOT = PACKAGE_ROOT.parent
DEFAULT_SCENARIO_PATH = PROJECT_ROOT / "scenarios" / "canonical_redis_sentinel.json"
MEMORY_PRESSURE_SCENARIO_PATH = PROJECT_ROOT / "scenarios" / "memory_pressure.json"


CANONICAL_SCENARIO: dict[str, Any] = {
    "project": "redis-sentinel-quorum-validator",
    "cluster_id": "order",
    "seed": 81978,
    "limits": DEFAULT_LIMITS,
    "slo": {
        "failover_deadline_ms": 3_000,
        "client_rebind_deadline_ms": 5_000,
        "confirmed_write_loss_limit": 0,
    },
    "timing": {
        "stable_write_ms": 900,
        "stable_ack_ms": 920,
        "stale_sdown_observed_ms": 400,
        "stale_sdown_expires_ms": 800,
        "failure_ms": 1_000,
        "probe_timeout_ms": 1_020,
        "sdown_ms": 1_520,
        "odown_ms": 1_600,
        "decision_ms": 1_700,
        "fence_sent_ms": 1_700,
        "old_recovery_ms": 1_900,
        "fence_delivered_ms": 1_920,
        "log_export_ms": 2_000,
        "reconcile_ms": 2_200,
        "promote_ms": 2_600,
        "duplicate_promotion_ms": 2_800,
        "publish_ms": 2_700,
        "answers_ms": 2_900,
        "old_retry_ms": 3_100,
        "critical_rebind_ms": 3_400,
        "new_retry_ms": 3_500,
        "converge_start_ms": 3_600,
        "converge_step_ms": 60,
        "post_write_start_ms": 4_000,
        "post_write_step_ms": 40,
        "lag_catchup_ms": 5_200,
        "old_rejoin_ms": 5_400,
        "slow_client_rebind_ms": 5_800,
        "catchup_end_ms": 5_900,
        "end_ms": 6_000,
    },
    "topology": {
        "old_master": {"id": "old-master-a", "address": "10.0.0.1:6379", "offset": 1_000},
        "new_master": {"id": "replica-new-b", "address": "10.0.0.2:6379", "offset": 1_000},
        "lag_replica": {"id": "replica-lag-c", "address": "10.0.0.3:6379", "offset": 998},
        "sentinels": [
            {"id": "sentinel-1", "address": "10.0.0.11:26379", "config_epoch": 3},
            {"id": "sentinel-2", "address": "10.0.0.12:26379", "config_epoch": 4},
            {"id": "sentinel-3", "address": "10.0.0.13:26379", "config_epoch": 5},
        ],
        "quorum": 2,
    },
    "critical_write": {
        "request_id": "req-redis-81978",
        "client_id": "client-81978",
        "key": "order:81978",
        "value": '{"order_id":"81978","status":"confirmed","amount":81978}',
        "original_offset": 1_001,
    },
    "clients": {"count": 32, "critical_client_id": "client-81978"},
    "post_failover_writes": 20,
    "billing": {"requests": 180, "writes": 45, "reads": 135, "seed": 80332},
}


def load_scenario(path: str | Path | None = None) -> dict[str, Any]:
    scenario_path = Path(path) if path is not None else DEFAULT_SCENARIO_PATH
    with scenario_path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"scenario must be a JSON object: {scenario_path}")
    return data
