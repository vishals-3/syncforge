# syncforge

[![CI](https://github.com/vishals-3/syncforge/actions/workflows/ci.yml/badge.svg)](https://github.com/vishals-3/syncforge/actions/workflows/ci.yml)

A CRDT document-sync core in dependency-free Python 3.11+: the
convergence engine underneath offline-first / collaborative apps
(Linear, Figma, Apple Notes-style sync), built from scratch —
multi-value and last-writer-wins registers, a PN-counter, an add-wins
observed-remove set, RGA collaborative text, hybrid logical clocks,
causal delivery with buffering, delta anti-entropy, and
causal-stability tombstone garbage collection.

No third-party packages. Replicas edit fully offline, in any order,
and converge to identical state once they exchange ops — no central
server, no locks, no lost updates.

## Why CRDTs?

- **Offline is the normal case.** Two devices edit the same document on
  planes; on reconnect both keep their changes. Concurrent writes to a
  multi-value register are *both* kept and surfaced as a conflict
  instead of one silently overwriting the other.
- **Order doesn't matter.** Ops carry causal dependencies (a version
  vector). Delivery can shuffle, duplicate, or delay them; causal
  delivery buffers an op until its dependencies land, duplicates drop
  by dot, and every merge rule commutes — same op set, same state, on
  every replica (strong eventual consistency). The test suite proves
  it with shuffled+duplicated random workloads and exhaustive delivery
  permutations.
- **Sync ships deltas, not documents.** Replicas exchange version
  vectors and send only missing ops. If the op log was pruned past a
  lagging peer, sync falls back to state-based merge automatically.

## Quickstart

```python
from syncforge import Replica

phone, laptop = Replica("phone"), Replica("laptop")

phone.set_field("title", "Trip plan")
phone.insert_text(0, "Pack bags")
phone.sync_with(laptop)

# Both go offline and edit concurrently:
phone.set_field("title", "Trip plan v2")     # concurrent with...
laptop.set_field("title", "Summer trip")     # ...this write
laptop.add_to_set("passport")
phone.increment(3)

phone.sync_with(laptop)
phone.field_values("title")   # ['Trip plan v2', 'Summer trip'] — conflict kept
phone.members                 # {'passport'}
phone.counter                 # 3
assert phone.visible_state() == laptop.visible_state()
```

## What's inside

| Piece | Semantics |
|---|---|
| Multi-value register | Concurrent writes coexist; a write that saw them resolves |
| LWW register | Ordered by hybrid logical clock — safe under clock skew |
| PN-counter | Per-replica increment/decrement totals, merged by max |
| OR-set | Add-wins: a remove only kills add-tags it had observed |
| RGA text | Per-char nodes, deterministic sibling order, tombstone deletes |
| Causal delivery | Ops buffer until dependencies arrive; duplicates dropped |
| Anti-entropy | Version-vector delta sync + Merkle bucket digests |
| GC | Tombstones/log prune only below the causal-stability frontier |
| Snapshots | Full state export/import as JSON |

## Run it

```bash
python3 -m unittest discover -s tests -v
python3 bench/bench.py 5000
```

## Measured

Local bench, `python3 bench/bench.py 5000` (3 replicas × 5,000 ops
across all five CRDT types, then shuffled + duplicated delivery of
every op to every replica):

- 15,000 ops generated at ~5,200 ops/s (generation is dominated by
  per-character text inserts re-traversing the document — see limits).
- Worst-case delivery converges in 0.41s (~221,000 deliveries/s),
  asserted identical visible state + empty causal buffers everywhere.
  The causal buffer is indexed by blocking dot; a naive rescan-per-op
  buffer did not finish this bench in 45s.
- Delta sync after a 10-op divergence: 1,254 bytes vs 351,543 bytes
  of full state (~280x saving).

## Honest limits

- Single-process, in-memory: no network transport, persistence is
  snapshot export/import only, op log lives in RAM until GC.
- RGA is per-character with a node per keystroke and no run-length
  compression (production systems like Automerge/Yjs compress runs and
  use columnar encoding); sibling ordering is Lamport-timestamp based,
  not the full RGA id scheme.
- Text traversal is O(document) per read; no balanced tree / rope.
- GC requires knowing every replica's vector — a replica that was
  forgotten and rejoins after pruning must resync from snapshot
  (handled), and its pre-prune concurrent edits to deleted data can
  resurrect under state merge, which is why the frontier rule matters.
- No access control, encryption, or Byzantine tolerance: replicas are
  trusted and ids are assumed unique.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the convergence argument
and design trade-offs. MIT licensed.
