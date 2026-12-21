"""syncforge: a CRDT document with causal, delta-based anti-entropy sync.

One ``Replica`` is one node's copy of a shared document containing:

- multi-value registers (concurrent writes are kept, not silently lost)
- last-writer-wins registers ordered by hybrid logical clock
- a PN-counter (increments/decrements from any replica commute)
- an add-wins observed-remove set (OR-set)
- an RGA sequence (collaborative text: concurrent inserts interleave
  deterministically, deletes are tombstones)

Every mutation becomes an *op* stamped with a dot ``(replica, seq)`` and
the version vector it causally depends on. Ops may arrive in any order,
duplicated, or delayed: causal delivery buffers an op until everything
it depends on has landed, duplicates are dropped by dot, and the merge
rules above are commutative/idempotent, so any two replicas that have
applied the same set of ops hold identical visible state (strong eventual
consistency). Replicas reconcile with delta anti-entropy — exchange
version vectors, ship only the ops the peer is missing — and fall back
to state-based merge if the op log was pruned past the peer.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any, Callable, Iterable, Optional

from .clock import HybridLogicalClock, dot_leq, vv_frontier, vv_leq, vv_merge

Dot = tuple[str, int]


def _dot_key(dot: Dot) -> str:
    return f"{dot[0]}:{dot[1]}"


def _parse_dot(key: str) -> Dot:
    replica, seq = key.rsplit(":", 1)
    return (replica, int(seq))


class Replica:
    def __init__(self, replica_id: str, now_ms: Callable[[], int] | None = None):
        if not replica_id or ":" in replica_id:
            raise ValueError("replica_id must be non-empty and contain no ':'")
        self.replica_id = replica_id
        self.clock = HybridLogicalClock(replica_id, now_ms)
        self.vector: dict[str, int] = {}
        self._log: dict[Dot, dict[str, Any]] = {}
        self._buffer: dict[Dot, dict[str, Any]] = {}
        # dot -> buffered op dots waiting on it (causal wakeup index;
        # rescanning the whole buffer per applied op is O(n^2) under
        # shuffled delivery, which the bench demonstrates painfully)
        self._blocked_by: dict[Dot, set[Dot]] = {}
        self._pruned_before: dict[str, int] = {}
        # multi-value registers: field -> list of {value, dot, deps}
        self._mv: dict[str, list[dict[str, Any]]] = {}
        # LWW registers: field -> {value, hlc}
        self._lww: dict[str, dict[str, Any]] = {}
        # PN-counter: per-replica positive / negative totals
        self._pn_p: dict[str, int] = {}
        self._pn_n: dict[str, int] = {}
        # OR-set: element -> set of add-tags; tag -> dot of the remove
        self._or_adds: dict[str, set[Dot]] = {}
        self._or_removes: dict[Dot, Dot] = {}
        # RGA: node key -> {id, parent, char, deleted, delete_dot}
        self._rga: dict[str, dict[str, Any]] = {}
        self._visible_cache: list[dict[str, Any]] | None = None

    # -- local mutations ----------------------------------------------------
    # Each returns the op dict so the caller can broadcast it (or not:
    # sync_with() ships missing ops straight from the log).

    def _emit(self, kind: str, **payload: Any) -> dict[str, Any]:
        seq = self.vector.get(self.replica_id, 0) + 1
        op = {
            "id": [self.replica_id, seq],
            "deps": dict(self.vector),
            "hlc": list(self.clock.tick()),
            "kind": kind,
            **payload,
        }
        self._apply(op)
        return op

    def set_field(self, field: str, value: Any) -> dict[str, Any]:
        """Multi-value register write; concurrent writes both survive."""
        return self._emit("mv_set", field=field, value=value)

    def lww_set(self, field: str, value: Any) -> dict[str, Any]:
        """Last-writer-wins write, ordered by hybrid logical clock."""
        return self._emit("lww_set", field=field, value=value)

    def increment(self, delta: int = 1) -> dict[str, Any]:
        if delta == 0:
            raise ValueError("delta must be non-zero")
        return self._emit("counter", delta=delta)

    def add_to_set(self, element: str) -> dict[str, Any]:
        return self._emit("or_add", element=element)

    def remove_from_set(self, element: str) -> dict[str, Any]:
        # Observed-remove: only the add-tags this replica has seen die.
        # A concurrent add elsewhere carries a fresh tag and survives
        # (add-wins), which is the semantics users expect from a set
        # edited offline on two devices.
        observed = sorted(_dot_key(t) for t in self._or_adds.get(element, ()))
        return self._emit("or_remove", element=element, tags=observed)

    def insert_text(self, index: int, text: str) -> list[dict[str, Any]]:
        """Insert ``text`` at visible ``index``; one RGA node per char."""
        visible = self._visible_nodes()
        if not 0 <= index <= len(visible):
            raise IndexError(f"insert index {index} out of range")
        parent: Optional[Dot] = visible[index - 1]["id"] if index else None
        ops = []
        for ch in text:
            op = self._emit(
                "rga_insert",
                parent=list(parent) if parent else None,
                char=ch,
                # Lamport-style timestamp for sibling ordering: a plain
                # per-replica seq cannot order concurrent inserts from
                # replicas with different op counts (a fresh replica's
                # first insert would sort behind old siblings it was
                # typed in front of). Sum of the causal deps + 1 is
                # greater than every node this insert had seen.
                ts=sum(self.vector.values()) + 1,
            )
            parent = (op["id"][0], op["id"][1])
            ops.append(op)
        return ops

    def delete_text(self, index: int, count: int = 1) -> list[dict[str, Any]]:
        visible = self._visible_nodes()
        if index < 0 or index + count > len(visible):
            raise IndexError("delete range out of bounds")
        return [
            self._emit("rga_delete", target=list(node["id"]))
            for node in visible[index : index + count]
        ]

    # -- receiving ------------------------------------------------------------

    def receive(self, op: dict[str, Any]) -> str:
        """Apply a remote op. Returns 'applied', 'buffered', or 'duplicate'."""
        dot: Dot = (op["id"][0], op["id"][1])
        if dot_leq(dot, self.vector) or dot in self._buffer:
            return "duplicate" if dot_leq(dot, self.vector) else "buffered"
        if not vv_leq(op["deps"], self.vector):
            self._buffer[dot] = op
            self._register_blockers(op)
            return "buffered"
        self._apply(op)
        return "applied"

    def _register_blockers(self, op: dict[str, Any]) -> None:
        dot: Dot = (op["id"][0], op["id"][1])
        for replica, seq in op["deps"].items():
            if seq > self.vector.get(replica, 0):
                self._blocked_by.setdefault((replica, seq), set()).add(dot)

    def receive_all(self, ops: Iterable[dict[str, Any]]) -> dict[str, int]:
        counts = {"applied": 0, "buffered": 0, "duplicate": 0}
        for op in ops:
            counts[self.receive(op)] += 1
        return counts

    def _drain_buffer(self) -> None:
        # Used after state merge, where the vector jumped without ops
        # landing one by one: rebuild the wakeup index, apply whatever
        # is now ready (each _apply cascades to its own waiters).
        self._blocked_by.clear()
        for dot, op in list(self._buffer.items()):
            if dot_leq(dot, self.vector):
                del self._buffer[dot]
            elif vv_leq(op["deps"], self.vector):
                del self._buffer[dot]
                self._apply(op)
            else:
                self._register_blockers(op)

    @property
    def buffered_count(self) -> int:
        return len(self._buffer)

    def _apply(self, op: dict[str, Any]) -> None:
        # Iterative cascade: applying an op wakes buffered ops that were
        # waiting on its dot; those wake theirs, and so on.
        worklist = [op]
        while worklist:
            current = worklist.pop()
            self._apply_effect(current)
            dot: Dot = (current["id"][0], current["id"][1])
            for waiter in self._blocked_by.pop(dot, ()):
                buffered = self._buffer.get(waiter)
                if buffered is None:
                    continue
                if vv_leq(buffered["deps"], self.vector):
                    del self._buffer[waiter]
                    worklist.append(buffered)
                else:
                    self._register_blockers(buffered)

    def _apply_effect(self, op: dict[str, Any]) -> None:
        dot: Dot = (op["id"][0], op["id"][1])
        self.clock.update(tuple(op["hlc"]))  # type: ignore[arg-type]
        kind = op["kind"]
        if kind == "mv_set":
            entries = self._mv.setdefault(op["field"], [])
            # Entries this write causally saw are superseded; concurrent
            # entries stay, so the conflict is visible instead of lost.
            entries[:] = [e for e in entries if not dot_leq(e["dot"], op["deps"])]
            entries.append(
                {"value": op["value"], "dot": dot, "deps": dict(op["deps"])}
            )
        elif kind == "lww_set":
            current = self._lww.get(op["field"])
            if current is None or tuple(op["hlc"]) > tuple(current["hlc"]):
                self._lww[op["field"]] = {
                    "value": op["value"],
                    "hlc": list(op["hlc"]),
                }
        elif kind == "counter":
            book = self._pn_p if op["delta"] > 0 else self._pn_n
            book[dot[0]] = book.get(dot[0], 0) + abs(op["delta"])
        elif kind == "or_add":
            self._or_adds.setdefault(op["element"], set()).add(dot)
        elif kind == "or_remove":
            for tag in op["tags"]:
                self._or_removes[_parse_dot(tag)] = dot
        elif kind == "rga_insert":
            self._visible_cache = None
            self._rga[_dot_key(dot)] = {
                "id": dot,
                "parent": tuple(op["parent"]) if op["parent"] else None,
                "char": op["char"],
                "ts": op.get("ts", dot[1]),
                "deleted": False,
                "delete_dot": None,
            }
        elif kind == "rga_delete":
            self._visible_cache = None
            node = self._rga[_dot_key(tuple(op["target"]))]
            node["deleted"] = True
            node["delete_dot"] = dot
        else:  # pragma: no cover - defensive
            raise ValueError(f"unknown op kind {kind!r}")
        self.vector[dot[0]] = dot[1]
        self._log[dot] = op

    # -- visible state --------------------------------------------------------

    def field_values(self, field: str) -> list[Any]:
        """All live values of a multi-value register (>1 means conflict)."""
        entries = sorted(self._mv.get(field, []), key=lambda e: e["dot"])
        return [e["value"] for e in entries]

    def field(self, field: str) -> Any:
        values = self.field_values(field)
        return values[0] if len(values) == 1 else None

    def lww_field(self, field: str) -> Any:
        entry = self._lww.get(field)
        return entry["value"] if entry else None

    @property
    def counter(self) -> int:
        return sum(self._pn_p.values()) - sum(self._pn_n.values())

    @property
    def members(self) -> set[str]:
        return {
            element
            for element, tags in self._or_adds.items()
            if any(tag not in self._or_removes for tag in tags)
        }

    def _visible_nodes(self) -> list[dict[str, Any]]:
        if self._visible_cache is not None:
            return list(self._visible_cache)
        # RGA traversal: depth-first from the root, children of each node
        # ordered by descending dot. A node inserted later at the same
        # position has the larger dot, so it lands before older siblings
        # — matching "insert at index" locally — and every replica sorts
        # identically, so concurrent inserts converge.
        children: dict[Optional[str], list[dict[str, Any]]] = {}
        for node in self._rga.values():
            parent_key = _dot_key(node["parent"]) if node["parent"] else None
            children.setdefault(parent_key, []).append(node)
        for siblings in children.values():
            siblings.sort(
                key=lambda n: (n.get("ts", n["id"][1]), n["id"][0], n["id"][1]),
                reverse=True,
            )
        ordered: list[dict[str, Any]] = []
        # Iterative DFS (append-only text forms parent chains as deep as
        # the document, which would blow the recursion limit).
        stack = list(reversed(children.get(None, [])))
        while stack:
            node = stack.pop()
            if not node["deleted"]:
                ordered.append(node)
            stack.extend(reversed(children.get(_dot_key(node["id"]), [])))
        self._visible_cache = ordered
        return list(ordered)

    @property
    def text(self) -> str:
        return "".join(node["char"] for node in self._visible_nodes())

    def visible_state(self) -> dict[str, Any]:
        """Canonical snapshot of everything a user can see (for tests/diffs)."""
        return {
            "mv": {f: self.field_values(f) for f in sorted(self._mv)},
            "lww": {f: self.lww_field(f) for f in sorted(self._lww)},
            "counter": self.counter,
            "members": sorted(self.members),
            "text": self.text,
            "vector": dict(sorted(self.vector.items())),
        }

    # -- anti-entropy sync ------------------------------------------------------

    def digest(self, buckets: int = 16) -> dict[int, str]:
        """Merkle-style bucket hashes over op dots.

        Two replicas compare digests to find *which* slice of history
        diverged before exchanging vectors; equal digests (with equal
        vectors) mean identical logs without shipping them.
        """
        per_bucket: dict[int, list[str]] = {i: [] for i in range(buckets)}
        for dot in self._log:
            bucket = int(hashlib.sha256(_dot_key(dot).encode()).hexdigest(), 16)
            per_bucket[bucket % buckets].append(_dot_key(dot))
        return {
            i: hashlib.sha256("\n".join(sorted(keys)).encode()).hexdigest()[:16]
            for i, keys in per_bucket.items()
        }

    def missing_ops(self, peer_vector: dict[str, int]) -> list[dict[str, Any]]:
        """Ops this replica has that a peer at ``peer_vector`` lacks.

        Raises if the log was pruned past the peer — the caller must
        fall back to state merge / snapshot transfer instead of delta.
        """
        for replica, pruned_to in self._pruned_before.items():
            if peer_vector.get(replica, 0) < pruned_to:
                raise ValueError(
                    f"log pruned past peer for {replica!r}; use state merge"
                )
        ops = [
            op
            for dot, op in self._log.items()
            if not dot_leq(dot, peer_vector)
        ]
        # Causal order (by dependency depth, then dot) so the peer can
        # apply most ops immediately instead of buffering them.
        ops.sort(key=lambda o: (sum(o["deps"].values()), o["id"][0], o["id"][1]))
        return ops

    def sync_with(self, peer: "Replica") -> dict[str, Any]:
        """Bidirectional delta anti-entropy with ``peer``.

        Ships only missing ops in each direction. If either log was
        pruned past the other replica, falls back to state-based merge
        both ways (still convergent, just more bytes).
        """
        try:
            to_peer = self.missing_ops(peer.vector)
            to_self = peer.missing_ops(self.vector)
        except ValueError:
            self.merge(peer)
            peer.merge(self)
            return {"ops_sent": 0, "ops_received": 0, "bytes": 0, "snapshot": True}
        peer.receive_all(to_peer)
        self.receive_all(to_self)
        size = sum(len(json.dumps(o)) for o in to_peer + to_self)
        return {
            "ops_sent": len(to_peer),
            "ops_received": len(to_self),
            "bytes": size,
            "snapshot": False,
        }

    def merge(self, other: "Replica") -> None:
        """State-based merge: union every CRDT structure with ``other``.

        Equivalent to receiving all of other's ops, without needing
        them — this is the join operation of the underlying lattice.
        """
        for field, entries in other._mv.items():
            mine = self._mv.setdefault(field, [])
            known = {e["dot"] for e in mine}
            for entry in entries:
                if entry["dot"] not in known:
                    mine.append(
                        {
                            "value": entry["value"],
                            "dot": entry["dot"],
                            "deps": dict(entry["deps"]),
                        }
                    )
            # Drop entries another live entry causally superseded.
            mine[:] = [
                e
                for e in mine
                if not any(
                    o is not e and dot_leq(e["dot"], o["deps"]) for o in mine
                )
            ]
        for field, entry in other._lww.items():
            current = self._lww.get(field)
            if current is None or tuple(entry["hlc"]) > tuple(current["hlc"]):
                self._lww[field] = {"value": entry["value"], "hlc": list(entry["hlc"])}
        for book_name in ("_pn_p", "_pn_n"):
            mine_book = getattr(self, book_name)
            for replica, total in getattr(other, book_name).items():
                mine_book[replica] = max(mine_book.get(replica, 0), total)
        for element, tags in other._or_adds.items():
            self._or_adds.setdefault(element, set()).update(tags)
        self._or_removes.update(other._or_removes)
        for key, node in other._rga.items():
            existing = self._rga.get(key)
            if existing is None:
                self._rga[key] = dict(node)
            elif node["deleted"] and not existing["deleted"]:
                existing["deleted"] = True
                existing["delete_dot"] = node["delete_dot"]
        self._visible_cache = None
        self._log.update(other._log)
        self.vector = vv_merge(self.vector, other.vector)
        self.clock.update(other.clock.now())
        self._drain_buffer()

    # -- garbage collection -----------------------------------------------------

    def collect_garbage(self, known_vectors: list[dict[str, int]]) -> dict[str, int]:
        """Prune tombstones every known replica has already seen.

        ``known_vectors`` must cover *all* replicas that will ever sync
        (including this one); pruning past a lagging replica would let
        its stale state resurrect deleted data on merge. Only ops at or
        below the causal-stability frontier are touched, and visible
        state is unchanged.
        """
        frontier = vv_frontier([self.vector, *known_vectors])
        pruned_tags = 0
        for element in list(self._or_adds):
            dead = [
                tag
                for tag in self._or_adds[element]
                if tag in self._or_removes
                and dot_leq(tag, frontier)
                and dot_leq(self._or_removes[tag], frontier)
            ]
            for tag in dead:
                self._or_adds[element].discard(tag)
                del self._or_removes[tag]
                pruned_tags += 1
            if not self._or_adds[element]:
                del self._or_adds[element]
        pruned_nodes = 0
        changed = True
        while changed:  # removing a leaf can expose its parent as a leaf
            changed = False
            parents = {
                _dot_key(n["parent"]) for n in self._rga.values() if n["parent"]
            }
            for key, node in list(self._rga.items()):
                if (
                    node["deleted"]
                    and key not in parents
                    and dot_leq(node["id"], frontier)
                    and node["delete_dot"] is not None
                    and dot_leq(node["delete_dot"], frontier)
                ):
                    del self._rga[key]
                    pruned_nodes += 1
                    changed = True
        self._visible_cache = None
        pruned_ops = 0
        for dot in list(self._log):
            if dot_leq(dot, frontier):
                del self._log[dot]
                pruned_ops += 1
        self._pruned_before = vv_merge(self._pruned_before, frontier)
        return {"or_tags": pruned_tags, "rga_nodes": pruned_nodes, "ops": pruned_ops}

    # -- snapshot / restore -------------------------------------------------------

    def export_state(self) -> str:
        """JSON snapshot of full CRDT state (not the op log)."""
        return json.dumps(
            {
                "replica_id": self.replica_id,
                "vector": self.vector,
                "pruned_before": self._pruned_before,
                "clock": [self.clock.physical, self.clock.logical],
                "mv": {
                    f: [
                        {"value": e["value"], "dot": list(e["dot"]), "deps": e["deps"]}
                        for e in entries
                    ]
                    for f, entries in self._mv.items()
                },
                "lww": self._lww,
                "pn_p": self._pn_p,
                "pn_n": self._pn_n,
                "or_adds": {
                    el: sorted(_dot_key(t) for t in tags)
                    for el, tags in self._or_adds.items()
                },
                "or_removes": {
                    _dot_key(tag): list(dot) for tag, dot in self._or_removes.items()
                },
                "rga": [
                    {
                        "id": list(n["id"]),
                        "parent": list(n["parent"]) if n["parent"] else None,
                        "char": n["char"],
                        "ts": n.get("ts", n["id"][1]),
                        "deleted": n["deleted"],
                        "delete_dot": list(n["delete_dot"])
                        if n["delete_dot"]
                        else None,
                    }
                    for n in self._rga.values()
                ],
            },
            sort_keys=True,
        )

    @classmethod
    def import_state(
        cls, snapshot: str, now_ms: Callable[[], int] | None = None
    ) -> "Replica":
        data = json.loads(snapshot)
        replica = cls(data["replica_id"], now_ms)
        replica.vector = {r: int(n) for r, n in data["vector"].items()}
        replica._pruned_before = {
            r: int(n) for r, n in data["pruned_before"].items()
        }
        # A restored replica has state but no log: delta sync *from* it
        # to a peer behind its vector must fall back to state merge.
        replica._pruned_before = vv_merge(replica._pruned_before, replica.vector)
        replica.clock.restore(data["clock"][0], data["clock"][1])
        replica._mv = {
            f: [
                {
                    "value": e["value"],
                    "dot": tuple(e["dot"]),
                    "deps": e["deps"],
                }
                for e in entries
            ]
            for f, entries in data["mv"].items()
        }
        replica._lww = data["lww"]
        replica._pn_p = data["pn_p"]
        replica._pn_n = data["pn_n"]
        replica._or_adds = {
            el: {_parse_dot(t) for t in tags} for el, tags in data["or_adds"].items()
        }
        replica._or_removes = {
            _parse_dot(tag): tuple(dot) for tag, dot in data["or_removes"].items()
        }
        replica._rga = {
            _dot_key(tuple(n["id"])): {
                "id": tuple(n["id"]),
                "parent": tuple(n["parent"]) if n["parent"] else None,
                "char": n["char"],
                "ts": n.get("ts", n["id"][1]),
                "deleted": n["deleted"],
                "delete_dot": tuple(n["delete_dot"]) if n["delete_dot"] else None,
            }
            for n in data["rga"]
        }
        return replica
