"""Command line: `shardlab compare`, `shardlab demo`, `shardlab resume`."""

from __future__ import annotations

import argparse
import random
import statistics
import threading
import time
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field

from .cluster import Cluster
from .migrate import rebalance, resume
from .placement import HashRing, Modulo, Range, SlotMap, Strategy, even_slots, plan_moves
from .store import Store


def compare(keys: int) -> None:
    """Grow from 4 to 5 shards under each strategy and measure what it costs."""
    names = [f"user-{i:08d}" for i in range(keys)]

    def split(shards: int) -> Range:
        return Range([names[keys * i // shards] for i in range(1, shards)])

    slots = even_slots(4)
    grown = slots | {slot: target for slot, _, target in plan_moves(slots, range(5))}
    # Signups after the split points were chosen: every one sorts after the last split.
    arrivals = [f"user-{i:08d}" for i in range(keys, keys + keys // 10)]

    candidates: list[tuple[str, Strategy, Strategy]] = [
        ("hash modulo N", Modulo(4), Modulo(5)),
        ("range, re-split evenly", split(4), split(5)),
        ("hash ring, 1 vnode", HashRing(4, 1), HashRing(5, 1)),
        ("hash ring, 128 vnodes", HashRing(4), HashRing(5)),
        ("1024 slots + map", SlotMap(slots), SlotMap(grown)),
    ]
    print(f"{keys:,} keys, growing from 4 to 5 shards. The least possible movement is 20%.\n")
    print(
        f"{'strategy':<24}{'keys moved':>12}{'fullest shard':>16}{'new keys on one shard':>24}"
    )
    for name, before, after in candidates:
        moved = sum(before.shard_for(k) != after.shard_for(k) for k in names) / keys
        fullest = max(Counter(map(after.shard_for, names)).values()) / (keys / 5)
        hottest = max(Counter(map(after.shard_for, arrivals)).values()) / len(arrivals)
        print(f"{name:<24}{moved:>12.1%}{fullest:>13.2f}x avg{hottest:>21.1%}")


@dataclass
class Traffic:
    """What the application was told, kept outside the database so we can check it later."""

    acknowledged: dict[int, tuple[str, int]] = field(default_factory=dict)
    latencies: list[float] = field(default_factory=list)
    errors: list[Exception] = field(default_factory=list)


def _worker(
    store: Store, users: Sequence[str], pace: float, stop: threading.Event, seen: Traffic
) -> None:
    rng = random.Random()
    while not stop.is_set():
        user, amount = rng.choice(users), rng.randint(100, 50_000)
        started = time.perf_counter()
        try:
            order = store.place_order(user, amount)
            seen.latencies.append(time.perf_counter() - started)
            seen.acknowledged[order.order_id] = (user, amount)
        except Exception as error:  # noqa: BLE001 - the demo reports every failure
            seen.errors.append(error)
        stop.wait(pace)


def demo(cluster: Cluster, users: int, workers: int) -> bool:
    if len(cluster.shards) < 5:
        raise SystemExit("The demo needs at least 5 shards.")
    print("Resetting: slots spread over shards 0-3, shard 4 empty.")
    cluster.reset(active_shards=4)
    store = Store(cluster)
    names = [f"user-{i:06d}" for i in range(users)]
    for name in names:
        store.create_user(name, name.title())
    _print_shards(cluster)

    stop = threading.Event()
    traffic = [Traffic() for _ in range(workers)]
    threads = [
        threading.Thread(target=_worker, args=(store, names, 0.005, stop, seen), daemon=True)
        for seen in traffic
    ]
    for thread in threads:
        thread.start()
    print(f"\n{workers} workers are placing orders.")
    time.sleep(3)
    marks = [len(seen.latencies) for seen in traffic]

    print("Adding shard 4 while they keep writing...")
    started = time.perf_counter()
    moved = rebalance(cluster, range(5), on_moved=_progress)
    took = time.perf_counter() - started
    ends = [len(seen.latencies) for seen in traffic]
    time.sleep(1)
    stop.set()
    for thread in threads:
        thread.join()

    before = [t for seen, m in zip(traffic, marks, strict=True) for t in seen.latencies[:m]]
    during = [
        t for seen, m, e in zip(traffic, marks, ends, strict=True) for t in seen.latencies[m:e]
    ]
    print(f"Moved {moved} of 1024 slots in {took:.1f}s.\n")
    _print_latency("write latency before", before)
    _print_latency("write latency during", during)
    print(f"stale routes corrected by a shard: {cluster.stale_routes}\n")
    _print_shards(cluster)
    return _verify(cluster, store, traffic)


def _verify(cluster: Cluster, store: Store, traffic: Sequence[Traffic]) -> bool:
    """Compare every order the workers were promised with what the shards now hold."""
    expected = {oid: order for seen in traffic for oid, order in seen.acknowledged.items()}
    errors = [error for seen in traffic for error in seen.errors]
    # No ownership filter here, on purpose: leftover copies on the old shard must show up.
    held = Counter[int]()
    wrong = 0
    for shard in cluster.scatter("SELECT order_id, user_id, amount_cents FROM orders"):
        for order_id, user, amount in shard:
            held[order_id] += 1
            wrong += expected.get(order_id) != (user, amount)
    missing = len(expected.keys() - held.keys())
    duplicated = sum(copies > 1 for copies in held.values())
    totals_match = store.revenue().total_cents == sum(amount for _, amount in expected.values())

    print(f"\norders acknowledged: {len(expected):,}")
    print(f"missing: {missing}   duplicated: {duplicated}   wrong: {wrong}")
    print(f"failed writes: {len(errors)}")
    print(f"cross-shard revenue matches: {'yes' if totals_match else 'NO'}")
    if errors:
        print(f"first error: {errors[0]!r}")
    return not (missing or duplicated or wrong or errors) and totals_match


def _progress(done: int, total: int) -> None:
    if done % 50 == 0 or done == total:
        print(f"  {done}/{total} slots moved")


def _print_latency(label: str, seconds: Sequence[float]) -> None:
    cuts = statistics.quantiles(seconds, n=100)
    print(
        f"{label}: p50 {cuts[49] * 1000:.1f} ms   p99 {cuts[98] * 1000:.1f} ms"
        f"   max {max(seconds) * 1000:.1f} ms   ({len(seconds):,} writes)"
    )


def _print_shards(cluster: Cluster) -> None:
    counts = cluster.scatter(
        "SELECT (SELECT count(*) FROM slot_ownership), (SELECT count(*) FROM users),"
        " (SELECT count(*) FROM orders)"
    )
    print(f"{'shard':>5}{'slots':>8}{'users':>8}{'orders':>9}")
    for shard, ((slots, users, orders),) in enumerate(counts):
        print(f"{shard:>5}{slots:>8,}{users:>8,}{orders:>9,}")


def main() -> None:
    parser = argparse.ArgumentParser(prog="shardlab", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    cmp = commands.add_parser("compare", help="compare placement strategies (no database)")
    cmp.add_argument("--keys", type=int, default=100_000)
    run = commands.add_parser("demo", help="add a shard under live writes. Erases lab data")
    run.add_argument("--users", type=int, default=2000)
    run.add_argument("--workers", type=int, default=8)
    commands.add_parser("resume", help="finish slot moves interrupted by a crash")
    args = parser.parse_args()

    if args.command == "compare":
        compare(args.keys)
        return
    cluster = Cluster.from_env()
    try:
        actions: dict[str, Callable[[], bool]] = {
            "demo": lambda: demo(cluster, args.users, args.workers),
            "resume": lambda: print(f"Finished {resume(cluster)} interrupted moves.") is None,
        }
        ok = actions[args.command]()
    finally:
        cluster.close()
    raise SystemExit(0 if ok else 1)
