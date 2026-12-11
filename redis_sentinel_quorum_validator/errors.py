"""Domain errors for the Redis Sentinel quorum validator."""

from __future__ import annotations


class SentinelValidatorError(Exception):
    """Base class for validator errors."""


class CapacityExceeded(SentinelValidatorError):
    """A bounded state container rejected another item."""

    def __init__(
        self,
        resource: str,
        *,
        limit_entries: int | None = None,
        limit_bytes: int | None = None,
        current_entries: int | None = None,
        current_bytes: int | None = None,
        requested_bytes: int | None = None,
    ) -> None:
        self.resource = resource
        self.limit_entries = limit_entries
        self.limit_bytes = limit_bytes
        self.current_entries = current_entries
        self.current_bytes = current_bytes
        self.requested_bytes = requested_bytes
        details = [resource]
        if limit_entries is not None and current_entries is not None:
            details.append(f"entries {current_entries}/{limit_entries}")
        if limit_bytes is not None and current_bytes is not None:
            details.append(f"bytes {current_bytes}/{limit_bytes}")
        if requested_bytes is not None:
            details.append(f"requested {requested_bytes} bytes")
        super().__init__("; ".join(details))


class ProtocolViolation(SentinelValidatorError):
    """A safety invariant was violated by a simulated protocol."""

    def __init__(self, code: str, message: str, *, details: dict | None = None) -> None:
        self.code = code
        self.details = details or {}
        super().__init__(f"{code}: {message}")


class EpochFencingError(ProtocolViolation):
    """A node, client, or Sentinel used a stale failover epoch."""


class OffsetGuardError(ProtocolViolation):
    """A replication offset was reset or moved backwards."""


class QuorumError(ProtocolViolation):
    """Objective-down or configuration publication lacked one quorum conclusion."""


class ScenarioError(SentinelValidatorError):
    """The scenario file or API input is invalid."""
