"""Hybrid logical clocks and version vectors.

A hybrid logical clock (HLC) gives every event a timestamp that tracks
wall-clock time when clocks agree, but never goes backwards and always
respects causality when they do not: if event A happens-before event B,
then hlc(A) < hlc(B), even under arbitrary clock skew. That is the
property last-writer-wins registers need to be safe to merge.
"""

from __future__ import annotations

import time
from typing import Callable


def _wall_ms() -> int:
    return int(time.time() * 1000)


class HybridLogicalClock:
    """Monotonic timestamps: (physical_ms, logical_counter, replica_id).

    The replica id is the final tie-breaker so two replicas that tick at
    the same physical/logical instant still order deterministically and
    identically on every node.
    """

    def __init__(self, replica_id: str, now_ms: Callable[[], int] | None = None):
        self.replica_id = replica_id
        self._now_ms = now_ms or _wall_ms
        self.physical = 0
        self.logical = 0

    def tick(self) -> tuple[int, int, str]:
        """Timestamp for a new local event."""
        now = self._now_ms()
        if now > self.physical:
            self.physical, self.logical = now, 0
        else:
            # Wall clock stalled or ran backwards: logical time carries us.
            self.logical += 1
        return self.now()

    def update(self, remote: tuple[int, int, str]) -> tuple[int, int, str]:
        """Merge a received timestamp; the next local tick exceeds both."""
        now = self._now_ms()
        r_phys, r_log, _ = remote
        if now > self.physical and now > r_phys:
            self.physical, self.logical = now, 0
        elif r_phys > self.physical:
            self.physical, self.logical = r_phys, r_log + 1
        elif r_phys == self.physical:
            self.logical = max(self.logical, r_log) + 1
        else:
            self.logical += 1
        return self.now()

    def now(self) -> tuple[int, int, str]:
        return (self.physical, self.logical, self.replica_id)

    def restore(self, physical: int, logical: int) -> None:
        self.physical, self.logical = physical, logical


# --- version vectors -------------------------------------------------------
# A version vector maps replica_id -> highest contiguous sequence number
# applied from that replica. Because every op carries the sender's vector
# as its causal dependencies, "contiguous" is enforced by causal delivery:
# op (r, n) is only applied once (r, n-1) and everything it saw are in.


def vv_leq(a: dict[str, int], b: dict[str, int]) -> bool:
    """True if every event in ``a`` is also in ``b`` (a happens-before b)."""
    return all(b.get(r, 0) >= n for r, n in a.items())


def vv_merge(a: dict[str, int], b: dict[str, int]) -> dict[str, int]:
    out = dict(a)
    for r, n in b.items():
        if n > out.get(r, 0):
            out[r] = n
    return out


def vv_frontier(vectors: list[dict[str, int]]) -> dict[str, int]:
    """Causal-stability frontier: element-wise minimum across replicas.

    An op at or below the frontier has been seen by *every* replica in
    the list, so tombstones for it can be garbage-collected safely.
    """
    if not vectors:
        return {}
    replicas: set[str] = set()
    for v in vectors:
        replicas.update(v)
    return {r: min(v.get(r, 0) for v in vectors) for r in replicas}


def dot_leq(dot: tuple[str, int], vector: dict[str, int]) -> bool:
    replica, seq = dot
    return vector.get(replica, 0) >= seq
