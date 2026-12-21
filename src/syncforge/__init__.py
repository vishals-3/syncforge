"""syncforge — CRDT document sync with causal delta anti-entropy."""

from .clock import HybridLogicalClock, vv_frontier, vv_leq, vv_merge
from .doc import Replica

__all__ = [
    "Replica",
    "HybridLogicalClock",
    "vv_frontier",
    "vv_leq",
    "vv_merge",
]
__version__ = "0.1.0"
