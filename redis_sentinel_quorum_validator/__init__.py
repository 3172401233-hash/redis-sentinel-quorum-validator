"""Redis Sentinel quorum failover validator.

A deterministic, standard-library simulation of Sentinel objective-down
quorum, single failover epoch, replica fencing, idempotent client retry,
replication offset and client-tracking convergence, plus bounded memory.
"""

from .acceptance import run_acceptance
from .engine import run_canonical, run_memory_pressure
from .naive import run_naive_control
from .cluster import SafeSentinelSystem

__all__ = [
    "SafeSentinelSystem",
    "run_acceptance",
    "run_canonical",
    "run_memory_pressure",
    "run_naive_control",
]

__version__ = "1.0.0"
