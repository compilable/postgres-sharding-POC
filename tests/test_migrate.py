import itertools
import random
import threading

import pytest

from shardlab.cluster import SERVING, Cluster
from shardlab.migrate import move_slot, rebalance, resume
from shardlab.placement import slot_for
from shardlab.store import Store

STEPS = ["start", "copy", "catch up", "cut over", "activate", "publish", "clean up"]


class Crash(Exception):
    pass


def snapshot(cluster):
    """Every row on every shard, copies included."""
    return sorted(
        row
        for rows in cluster.scatter("SELECT order_id, user_id, amount_cents FROM orders")
        for row in rows
    )


def test_every_kind_of_change_during_the_copy_is_carried_over(cluster, store):
    store.create_user("ann", "Ann")
    keep, cancel = store.place_order("ann", 100), store.place_order("ann", 200)
    late = []

    def on_step(step):
        if step == "copy":
            late.append(store.place_order("ann", 300))
            store.cancel_order(cancel.order_id)
            store.cluster.write(
                slot_for("ann"), lambda c: c.execute("UPDATE users SET name = 'Anna'")
            )

    move_slot(cluster, slot_for("ann"), 2, on_step)

    assert cluster.reload_map()[slot_for("ann")] == 2
    assert store.orders_for_user("ann") == [late[0], keep]
    with cluster.shards[2].connection() as conn:
        assert conn.execute("SELECT name FROM users").fetchall() == [("Anna",)]
    assert len(snapshot(cluster)) == 2


@pytest.mark.parametrize("step", STEPS)
def test_a_crash_after_any_step_can_be_resumed(cluster, store, step):
    store.create_user("bob", "Bob")
    orders = [store.place_order("bob", n) for n in (1, 2, 3)]
    slot = slot_for("bob")

    def crash(now):
        if now == step:
            raise Crash

    with pytest.raises(Crash):
        move_slot(cluster, slot, 2, crash)

    if step in ("start", "copy", "catch up"):
        orders.append(store.place_order("bob", 4))  # The source is still serving.
    assert resume(cluster) == 1
    assert resume(cluster) == 0
    assert cluster.reload_map()[slot] == 2
    orders.append(store.place_order("bob", 5))
    assert store.orders_for_user("bob") == orders[::-1]
    assert snapshot(cluster) == [(o.order_id, o.user_id, o.amount_cents) for o in orders]


def test_a_router_with_an_old_map_is_corrected(cluster, store):
    store.create_user("cy", "Cy")
    old_router = Cluster(
        cluster.catalog.conninfo, [pool.conninfo for pool in cluster.shards], pool_size=2
    )
    try:
        old_router.reload_map()
        move_slot(cluster, slot_for("cy"), 2)
        order = Store(old_router).place_order("cy", 100)
        assert old_router.stale_routes == 1
        assert store.get_order(order.order_id) == order
    finally:
        old_router.close()


def test_draining_a_shard_empties_it(cluster, store):
    for i in range(30):
        store.create_user(f"u{i}", "U")
        store.place_order(f"u{i}", 100)
    rebalance(cluster, [0, 2])
    assert set(cluster.reload_map().values()) == {0, 2}
    with cluster.shards[1].connection() as conn:
        for table in ("users", "orders", "slot_ownership", "slot_changes"):
            assert conn.execute(f"SELECT count(*) FROM {table}").fetchone() == (0,)
    assert store.revenue().orders == 30


def test_moving_slots_under_load_loses_nothing(cluster, store):
    """Writers sign up, order and cancel, and a reader takes totals, while slots move."""
    # A few slots, all of them moving repeatedly, so writes and cutovers really collide.
    busy = range(24)
    stop = threading.Event()
    errors: list[Exception] = []
    live: list[dict[int, tuple[str, int]]] = [{} for _ in range(4)]

    def write(worker: int) -> None:
        rng = random.Random(worker)
        names = (f"w{worker}-{n}" for n in itertools.count())
        signups = (name for name in names if slot_for(name) in busy)
        while not stop.is_set():
            try:
                # Signing up and ordering at once is what catches a copy that reads the two
                # tables at different moments.
                user = next(signups)
                store.create_user(user, "W")
                order = store.place_order(user, rng.randint(1, 999))
                live[worker][order.order_id] = (order.user_id, order.amount_cents)
                if rng.random() < 0.2:
                    victim = rng.choice(list(live[worker]))
                    assert store.cancel_order(victim)
                    del live[worker][victim]
            except Exception as error:
                errors.append(error)

    # These orders never change, so any wobble in their total is a wrong cross-shard read.
    names = (f"fixed{n}" for n in itertools.count())
    for name in itertools.islice((n for n in names if slot_for(n) in busy), 100):
        store.create_user(name, "F")
        store.place_order(name, 1000)
    fixed = snapshot(cluster)
    counts: set[int] = set()

    def read() -> None:
        while not stop.is_set():
            try:
                per_shard = cluster.scatter(
                    "SELECT count(*) FROM orders JOIN slot_ownership USING (slot)"
                    f" WHERE {SERVING} AND user_id LIKE %s",
                    ["fixed%"],
                )
                counts.add(sum(rows[0][0] for rows in per_shard))
            except Exception as error:
                errors.append(error)

    threads = [threading.Thread(target=write, args=(w,)) for w in range(4)]
    threads.append(threading.Thread(target=read))
    for t in threads:
        t.start()
    try:
        for target in (2, 0):
            for slot in busy:
                move_slot(cluster, slot, target)
    finally:
        stop.set()
        for t in threads:
            t.join()

    assert errors == []
    assert counts == {100}
    expected = [(oid, *order) for seen in live for oid, order in seen.items()] + fixed
    assert snapshot(cluster) == sorted(expected)
    assert cluster.stale_routes > 0, "the test never exercised a stale route"
