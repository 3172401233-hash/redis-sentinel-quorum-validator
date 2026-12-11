"""Intentionally unsafe Sentinel behavior used as a negative control."""

from __future__ import annotations

from typing import Any


REQUIRED_PATHOLOGY_CODES = [
    "DIVERGENT_CONFIG_EPOCHS",
    "EXPIRED_SDOWN_STATE_RESTORED",
    "ODOWN_QUORUM_NOT_ENFORCED",
    "SAME_REPLICA_PROMOTED_TWICE",
    "DIVERGENT_SENTINEL_MASTER_ANSWERS",
    "OLD_MASTER_WRITES_AFTER_RECOVERY",
    "OLD_MASTER_OFFSET_RESET",
    "RETRY_COMMITTED_ON_OLD_AND_NEW",
    "DIFFERENT_MASTER_RESULTS_FOR_SAME_REQUEST",
    "CLIENT_TRACKING_EPOCH_MISMATCH",
    "CONFIRMED_WRITE_MISSING_FROM_NEW_MASTER",
    "NO_SINGLE_CONFIG_PUBLICATION",
]


def run_naive_control() -> dict[str, Any]:
    """Replay the failure sequence without epoch quorum, fencing, or idempotency."""

    pathologies: list[dict[str, Any]] = []

    def record(code: str, title: str, evidence: dict[str, Any]) -> None:
        pathologies.append({"code": code, "title": title, "evidence": evidence})

    request_id = "req-redis-81978"
    key = "order:81978"
    value = '{"order_id":"81978","status":"confirmed","amount":81978}'
    state: dict[str, Any] = {
        "cluster_id": "order",
        "old_master": {
            "id": "old-master-a",
            "address": "10.0.0.1:6379",
            "role": "master",
            "epoch": 1,
            "offset": 1_000,
            "writable": True,
            "fenced": False,
            "log": {},
            "idempotency": {},
            "offset_resets": 0,
        },
        "new_master": {
            "id": "replica-new-b",
            "address": "10.0.0.2:6379",
            "role": "replica",
            "epoch": 1,
            "offset": 1_000,
            "writable": False,
            "promotion_count": 0,
            "log": {},
            "idempotency": {},
        },
        "lag_replica": {
            "id": "replica-lag-c",
            "address": "10.0.0.3:6379",
            "offset": 998,
        },
        "sentinels": {
            "sentinel-1": {"address": "10.0.0.11:26379", "config_epoch": 3, "published": None},
            "sentinel-2": {"address": "10.0.0.12:26379", "config_epoch": 4, "published": None},
            "sentinel-3": {"address": "10.0.0.13:26379", "config_epoch": 5, "published": None},
        },
        "client": {
            "id": "client-81978",
            "current_master_id": "old-master-a",
            "epoch": 1,
            "tracking": {"epoch": 1, "master_id": "old-master-a", "offset": 1_000},
            "results": [],
        },
        "confirmed_writes": [],
        "attempts": [],
    }
    old = state["old_master"]
    new = state["new_master"]
    client = state["client"]

    # t=900: the client receives a confirmed write on the old master.  The
    # delayed replication stream has not applied offset 1001 to the candidate.
    old["offset"] = 1_001
    old["log"][1_001] = {"request_id": request_id, "key": key, "value": value}
    old["idempotency"][request_id] = {
        "request_id": request_id,
        "status": "COMMITTED",
        "offset": 1_001,
        "epoch": 1,
        "master_id": old["id"],
    }
    client["tracking"].update({"offset": 1_001})
    state["confirmed_writes"].append(
        {"request_id": request_id, "offset": 1_001, "value": value, "ack_at_ms": 920}
    )
    state["attempts"].append(
        {"at_ms": 900, "request_id": request_id, "target": old["id"], "result": "COMMITTED",
         "offset": 1_001}
    )

    # t=1000: old master is partitioned from Sentinel/replication planes.
    state["partition_at_ms"] = 1_000

    # t=1100: sentinel-2 restores a persisted SDOWN record that expired at 800.
    stale_sdown = {
        "node_id": old["id"],
        "observed_at_ms": 400,
        "expires_at_ms": 800,
        "restored_at_ms": 1_100,
        "accepted": True,
    }
    state["restored_expired_sdown"] = stale_sdown
    record(
        "EXPIRED_SDOWN_STATE_RESTORED",
        "An expired subjective-down record is restored and reused",
        stale_sdown,
    )

    # Divergent persisted configuration epochs are trusted locally.
    record(
        "DIVERGENT_CONFIG_EPOCHS",
        "Sentinels enter failover with different local config epochs",
        {"config_epochs": {sid: s["config_epoch"] for sid, s in state["sentinels"].items()}},
    )

    # t=1200: one Sentinel treats SDOWN as ODOWN and starts promotion without quorum.
    state["odown"] = {
        "at_ms": 1_200,
        "voters": ["sentinel-1"],
        "quorum_required": 2,
        "enforced": False,
    }
    record(
        "ODOWN_QUORUM_NOT_ENFORCED",
        "A single Sentinel converts subjective down into objective down",
        state["odown"],
    )

    # t=1500: first promotion of replica-new-b, without reconciling confirmed offset 1001.
    new["role"] = "master"
    new["writable"] = True
    new["epoch"] = 2
    new["promotion_count"] = 1
    state["sentinels"]["sentinel-1"]["published"] = {
        "epoch": 2, "master_id": new["id"], "address": new["address"], "at_ms": 1_500
    }
    state["first_promotion"] = {"at_ms": 1_500, "replica": new["id"], "epoch": 2,
                                "candidate_offset": new["offset"]}

    # t=1400/1600: old network recovers; no epoch fence makes it read-only.
    old["network_recovered_at_ms"] = 1_400
    retry_old = {
        "at_ms": 1_600,
        "request_id": request_id,
        "target_id": old["id"],
        "target_address": old["address"],
        "attempt": "retry-to-cached-old-master",
        "committed": True,
    }
    old["offset"] = 1_002
    old["log"][1_002] = {"request_id": request_id, "key": key, "value": value, "retry": True}
    retry_old["result"] = {"status": "COMMITTED", "offset": 1_002, "epoch": old["epoch"]}
    state["attempts"].append(retry_old)
    client["results"].append(retry_old["result"])
    record(
        "OLD_MASTER_WRITES_AFTER_RECOVERY",
        "Recovered old master still accepts and appends the retried write",
        retry_old,
    )

    # t=1700: two Sentinels answer opposite master addresses.
    answers = {
        "sentinel-1": {"at_ms": 1_700, "status": "OK", "master_id": new["id"],
                        "address": new["address"], "epoch": 2},
        "sentinel-2": {"at_ms": 1_710, "status": "OK", "master_id": old["id"],
                        "address": old["address"], "epoch": 4},
        "sentinel-3": {"at_ms": 1_720, "status": "STALE", "master_id": old["id"],
                        "address": old["address"], "epoch": 5},
    }
    state["sentinel_answers"] = answers
    record(
        "DIVERGENT_SENTINEL_MASTER_ANSWERS",
        "Different Sentinels return opposite master addresses",
        answers,
    )

    # t=1900: a second stale decision promotes the same replica again.
    new["promotion_count"] = 2
    new["epoch"] = 4
    state["sentinels"]["sentinel-2"]["published"] = {
        "epoch": 4, "master_id": new["id"], "address": new["address"], "at_ms": 1_900
    }
    state["second_promotion"] = {"at_ms": 1_900, "replica": new["id"], "epoch": 4,
                                  "promotion_count": new["promotion_count"]}
    record(
        "SAME_REPLICA_PROMOTED_TWICE",
        "The same replica receives two incompatible promotion generations",
        state["second_promotion"],
    )
    record(
        "NO_SINGLE_CONFIG_PUBLICATION",
        "No quorum authority publishes one config accepted by every Sentinel",
        {sid: sentinel["published"] for sid, sentinel in state["sentinels"].items()},
    )

    # t=2000: client retry reaches new master and is appended again because the
    # request id is not replicated as an idempotency key across the split.
    retry_new = {
        "at_ms": 2_000,
        "request_id": request_id,
        "target_id": new["id"],
        "target_address": new["address"],
        "attempt": "retry-via-sentinel-1-to-new-master",
        "committed": True,
    }
    new["offset"] = 1_001
    new["log"][1_001] = {"request_id": request_id, "key": key, "value": value, "retry": True}
    retry_new["result"] = {"status": "COMMITTED", "offset": 1_001, "epoch": 4,
                           "master_id": new["id"]}
    state["attempts"].append(retry_new)
    client["results"].append(retry_new["result"])
    record(
        "RETRY_COMMITTED_ON_OLD_AND_NEW",
        "The same retry request is committed independently on both masters",
        {"old_retry": retry_old["result"], "new_retry": retry_new["result"]},
    )
    record(
        "DIFFERENT_MASTER_RESULTS_FOR_SAME_REQUEST",
        "Client receives different offset/epoch results for one logical request",
        {"results": client["results"]},
    )

    # t=2100: stale config replay resets the old replication offset.
    old["offset"] = 900
    old["offset_resets"] = 1
    state["offset_reset"] = {"at_ms": 2_100, "node_id": old["id"], "from": 1_002, "to": 900}
    record(
        "OLD_MASTER_OFFSET_RESET",
        "Old master replication offset is reset backwards",
        state["offset_reset"],
    )

    # t=2200: client tracking still names old epoch/offset while new tracking
    # belongs to the second promotion generation.
    state["new_tracking"] = {"epoch": 4, "master_id": new["id"], "offset": 1_001}
    record(
        "CLIENT_TRACKING_EPOCH_MISMATCH",
        "Replication offsets and client tracking generations disagree",
        {"client_tracking": client["tracking"], "new_master_tracking": state["new_tracking"]},
    )

    # The original confirmed write was never reconciled into new-b.
    confirmed_on_new = any(
        item.get("request_id") == request_id for item in new["idempotency"].values()
    )
    if not confirmed_on_new:
        record(
            "CONFIRMED_WRITE_MISSING_FROM_NEW_MASTER",
            "A client-confirmed write exists only on the split old master",
            {"request_id": request_id, "old_offset": 1_001, "new_offset": new["offset"]},
        )

    codes = [item["code"] for item in pathologies]
    control_ok = all(code in codes for code in REQUIRED_PATHOLOGY_CODES)
    final_state = {
        "writable_masters": [
            node["id"] for node in (old, new) if node.get("writable") and node.get("role") == "master"
        ],
        "old_master": {k: v for k, v in old.items() if k != "log"},
        "new_master": {k: v for k, v in new.items() if k != "log"},
        "sentinel_answers": answers,
        "client_mapping": {
            "client_id": client["id"],
            "current_master_id": client["current_master_id"],
            "epoch": client["epoch"],
            "tracking": client["tracking"],
            "results": client["results"],
        },
        "confirmed_write_present_on_new": confirmed_on_new,
        "split_brain": len([node for node in (old, new) if node.get("writable")]) == 2,
    }
    return {
        "control_reproduction_ok": control_ok,
        "pathology_count": len(pathologies),
        "required_pathology_count": len(REQUIRED_PATHOLOGY_CODES),
        "required_codes": list(REQUIRED_PATHOLOGY_CODES),
        "codes": codes,
        "pathologies": pathologies,
        "final_state": final_state,
    }
