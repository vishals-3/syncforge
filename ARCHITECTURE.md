# syncforge architecture

## Model

A document is a bundle of CRDTs (MV/LWW registers, PN-counter, OR-set,
RGA sequence) replicated on N nodes. There is no leader and no
coordination on the write path: a local mutation applies immediately
and produces an **op**:

```
{ id: (replica, seq), deps: version-vector, hlc: hybrid-logical-time,
  kind, payload... }
```

`deps` is the sender's version vector *before* the op, so it names
exactly the causal history the writer had seen. `hlc` is a hybrid
logical clock timestamp: wall-clock when clocks agree, logical counter
when they don't, replica id as final tie-breaker. HLC gives
happens-before ⇒ timestamp order under arbitrary skew, which is what
makes LWW merge safe (plain wall-clock LWW loses writes from a device
whose clock is behind).

## Why it converges

Three ingredients, each load-bearing:

1. **Causal delivery.** An op applies only when `deps <= local vector`;
   otherwise it buffers, indexed by the dots it is waiting on, and
   cascades when they land. This guarantees an op's context exists
   locally (e.g. an RGA insert's parent, an OR-remove's observed tags,
   an MV write's superseded entries) and that per-replica sequence
   numbers apply contiguously, so the version vector is an exact
   summary of applied history.
2. **Idempotence.** Dots are unique; `seq <= vector[replica]` means
   already applied, so duplicated delivery is a no-op.
3. **Commutative effects.** Every kind's state transition commutes with
   concurrent ops: MV entries supersede only entries in their causal
   past, LWW keeps the HLC-max, PN-counter adds per-replica totals,
   OR-set unions add-tags and remove-tags, RGA unions nodes and orders
   siblings by (Lamport ts, replica, seq) deterministically.

Same op set ⇒ same state, regardless of order. The state-based
`merge()` is the lattice join of the same structures and is tested to
equal op delivery.

### RGA sibling ordering

Children of a node sort by descending `(ts, replica, seq)` where
`ts = sum(deps) + 1` (a Lamport timestamp). A per-replica sequence
number alone is wrong: a fresh replica's first insert between two old
characters has seq 1 and would sort behind the character it was typed
in front of. The Lamport ts exceeds every node the insert had seen,
so "insert at index" holds locally and concurrent inserts at the same
spot order identically everywhere. Traversal is iterative DFS —
append-only text forms parent chains as deep as the document.

## Sync (anti-entropy)

`sync_with(peer)` exchanges version vectors implicitly: each side
computes `missing_ops(peer_vector)` from its log and ships only those,
in causal order so the receiver buffers as little as possible.
`digest()` provides Merkle-style bucket hashes over op dots to locate
divergence before exchanging anything.

The op log cannot grow forever, so `collect_garbage(known_vectors)`
prunes tombstones and log entries at or below the **causal-stability
frontier** (element-wise minimum of all known vectors): every replica
has seen them, so no future merge can need them. Pruning is
conservative — a single lagging vector pins the frontier. If a peer
turns out to be behind the pruned frontier anyway (it wasn't in
`known_vectors`), `missing_ops` refuses and `sync_with` falls back to
state-based merge both ways: still convergent, just more bytes.
Restored snapshots behave the same way (state without a log).

GC specifics: OR-set add/remove tag pairs prune together; RGA
tombstones prune only when they are leaves (a deleted node with
children is structural — descendants hang off it), repeatedly, so
deleting a suffix collapses. Visible state never changes under GC;
a test asserts byte-identical `visible_state()` before/after.

## Trade-offs / limits

- **Op-based with state fallback**, rather than pure state-based
  (CvRDT) shipping whole structures, or pure op-based (CmRDT) with no
  recovery path. Deltas are small; the join is the safety net.
- **MV register conflicts are surfaced, not auto-resolved.** Picking a
  winner is an application decision; LWW is offered for fields where
  it isn't.
- **No run-length/columnar compression** of RGA (Automerge/Yjs do
  this), no rope for text reads, whole-document structures in RAM.
- **Trusted replicas, unique ids assumed.** No signing, encryption,
  or access control; a malicious replica can forge dots.
- **GC needs a membership list.** `known_vectors` must cover every
  replica that will ever sync; forgotten replicas resync via snapshot
  merge, with the resurrection caveat in the README.

## Bench

`bench/bench.py N`: 3 replicas generate N ops each across all five
CRDT types, then every op is delivered to every replica shuffled and
duplicated (worst-case anti-entropy), convergence asserted, then a
10-op delta sync is byte-compared against full-state export.
Measured numbers are recorded in the push-info file at build time.
