"""syncforge bench: convergence cost and delta-sync savings.

Usage: python3 bench/bench.py [ops_per_replica]
"""

import random
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from syncforge import Replica  # noqa: E402


def main() -> None:
    per_replica = int(sys.argv[1]) if len(sys.argv) > 1 else 5000
    rng = random.Random(7)
    replicas = [Replica(name) for name in ("a", "b", "c")]

    start = time.perf_counter()
    all_ops = []
    for replica in replicas:
        for i in range(per_replica):
            choice = i % 5
            if choice == 0:
                all_ops.append(replica.set_field(f"field-{i % 50}", i))
            elif choice == 1:
                all_ops.append(replica.increment(1))
            elif choice == 2:
                all_ops.append(replica.add_to_set(f"tag-{i % 200}"))
            elif choice == 3:
                all_ops.append(replica.lww_set(f"meta-{i % 50}", i))
            else:
                all_ops.extend(
                    replica.insert_text(len(replica.text), rng.choice("abcd"))
                )
    gen_s = time.perf_counter() - start

    # Worst case delivery: every op to every replica, shuffled, duplicated.
    start = time.perf_counter()
    for replica in replicas:
        delivery = all_ops * 2
        rng.shuffle(delivery)
        replica.receive_all(delivery)
    converge_s = time.perf_counter() - start
    states = [r.visible_state() for r in replicas]
    assert states[0] == states[1] == states[2], "replicas diverged!"
    assert all(r.buffered_count == 0 for r in replicas)

    # Delta sync after a small divergence vs shipping full state.
    for _ in range(10):
        replicas[0].increment()
    stats = replicas[0].sync_with(replicas[1])
    full_state = len(replicas[0].export_state())

    total = len(all_ops)
    print(f"ops generated:        {total:,} ({gen_s:.2f}s, {total / gen_s:,.0f} ops/s)")
    print(
        f"shuffled+dup delivery: {converge_s:.2f}s for 3 replicas "
        f"({3 * total * 2 / converge_s:,.0f} deliveries/s)"
    )
    print(f"converged:            text={len(replicas[0].text):,} chars, "
          f"counter={replicas[0].counter:,}, members={len(replicas[0].members)}")
    print(f"delta sync (10 ops):  {stats['bytes']:,} bytes vs "
          f"{full_state:,} bytes full state "
          f"({full_state / max(stats['bytes'], 1):.1f}x saving)")


if __name__ == "__main__":
    main()
