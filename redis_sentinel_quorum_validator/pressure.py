"""Deterministic hard-cap pressure cases for the four required state classes."""

from __future__ import annotations

from typing import Any, Callable

from .bounded import BoundedMap
from .errors import CapacityExceeded


EXPECTED_PRESSURE_RESOURCES = [
    "sentinel_state",
    "replication_offsets",
    "client_mappings",
    "pending_requests",
    "sentinel_state_bytes",
    "replication_offsets_bytes",
    "client_mappings_bytes",
    "pending_requests_bytes",
]


def _run_case(name: str, container: BoundedMap, fill: Callable[[], None]) -> dict[str, Any]:
    raised: str | None = None
    error: str | None = None
    try:
        fill()
    except CapacityExceeded as exc:
        raised = "CapacityExceeded"
        error = str(exc)
    except Exception as exc:  # noqa: BLE001 - pressure records any overflow failure
        raised = type(exc).__name__
        error = str(exc)
    snapshot = container.snapshot().to_dict()
    return {
        "name": name,
        "raised": raised,
        "error": error,
        "rejections": container.rejections,
        "snapshot": snapshot,
    }


def run_memory_pressure() -> dict[str, Any]:
    cases: list[dict[str, Any]] = []
    memory: dict[str, dict[str, Any]] = {}
    rejection_resources: list[str] = []

    count_specs = [
        (
            "sentinel_state",
            BoundedMap("pressure:sentinel_state", max_entries=2, max_bytes=65_536),
            lambda registry: [
                registry.put(
                    f"sdown-{index}",
                    {
                        "node_id": "old-master-a",
                        "sentinel_id": f"sentinel-{index}",
                        "state": "SDOWN",
                        "observed_at_ms": 1_000 + index,
                        "fresh": True,
                    },
                )
                for index in range(3)
            ],
        ),
        (
            "replication_offsets",
            BoundedMap("pressure:replication_offsets", max_entries=2, max_bytes=65_536),
            lambda registry: [
                registry.put(
                    f"node-{index}",
                    {"node_id": f"node-{index}", "epoch": 6, "offset": 1_000 + index,
                     "applied_offset": 1_000 + index},
                )
                for index in range(3)
            ],
        ),
        (
            "client_mappings",
            BoundedMap("pressure:client_mappings", max_entries=3, max_bytes=65_536),
            lambda registry: [
                registry.put(
                    f"client-{index:02d}",
                    {"client_id": f"client-{index:02d}", "current_master_id": "new-master-b",
                     "epoch": 6, "bound_at_ms": 3_000 + index},
                )
                for index in range(4)
            ],
        ),
        (
            "pending_requests",
            BoundedMap("pressure:pending_requests", max_entries=2, max_bytes=65_536),
            lambda registry: [
                registry.put(
                    f"request-{index:03d}",
                    {"request_id": f"request-{index:03d}", "client_id": "client-81978",
                     "target_id": "new-master-b", "status": "PENDING",
                     "created_at_ms": 3_100 + index},
                )
                for index in range(3)
            ],
        ),
    ]

    for resource, container, fill in count_specs:
        case = _run_case(resource, container, lambda fill=fill, container=container: fill(container))
        cases.append(case)
        memory[f"pressure:{resource}"] = container.snapshot().to_dict()
        if container.rejections:
            rejection_resources.append(resource)

    byte_specs = [
        (
            "sentinel_state_bytes",
            BoundedMap("pressure:sentinel_state_bytes", max_entries=10, max_bytes=96),
            "sentinel-record-" + "x" * 220,
        ),
        (
            "replication_offsets_bytes",
            BoundedMap("pressure:replication_offsets_bytes", max_entries=10, max_bytes=96),
            "offset-history-" + "y" * 220,
        ),
        (
            "client_mappings_bytes",
            BoundedMap("pressure:client_mappings_bytes", max_entries=10, max_bytes=96),
            "client-mapping-" + "z" * 220,
        ),
        (
            "pending_requests_bytes",
            BoundedMap("pressure:pending_requests_bytes", max_entries=10, max_bytes=96),
            "pending-ticket-" + "q" * 220,
        ),
    ]

    for resource, container, payload in byte_specs:
        def fill(registry=container, payload=payload) -> None:
            registry.put("oversized-record", {"payload": payload})

        case = _run_case(resource, container, fill)
        cases.append(case)
        memory[f"pressure:{resource}"] = container.snapshot().to_dict()
        if container.rejections:
            rejection_resources.append(resource)

    cap_reproduction_ok = set(EXPECTED_PRESSURE_RESOURCES).issubset(set(rejection_resources))
    return {
        "cap_reproduction_ok": cap_reproduction_ok,
        "expected_rejection_resources": EXPECTED_PRESSURE_RESOURCES,
        "rejection_resources": rejection_resources,
        "cases": cases,
        "memory": memory,
    }
