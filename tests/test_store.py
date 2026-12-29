import threading

import pytest

from shardlab import cluster as cluster_module
from shardlab.cluster import SlotUnavailable
from shardlab.placement import slot_for
from shardlab.store import slot_of_order

USERS = [f"user-{i}" for i in range(40)]


def fill(store, per_user=5):
    for user in USERS:
        store.create_user(user, user)
    return [store.place_order(u, 100 + 7 * i) for i in range(per_user) for u in USERS]


def test_a_user_and_their_orders_share_a_shard(cluster, store):
    fill(store)
    shards = cluster.scatter(
        "SELECT user_id, (SELECT count(*) FROM orders o"
        " WHERE o.user_id = u.user_id) FROM users u"
    )
    assert all(shards[:2]), "both active shards should hold some users"
    assert sorted(user for rows in shards for user, _ in rows) == sorted(USERS)
    assert {count for rows in shards for _, count in rows} == {5}


def test_order_id_alone_finds_the_order(store):
    for order in fill(store, per_user=2):
        assert slot_of_order(order.order_id) == slot_for(order.user_id)
        assert store.get_order(order.order_id) == order


def test_order_ids_are_unique_under_concurrency(store):
    store.create_user("busy", "Busy")
    ids: list[int] = []
    threads = [
        threading.Thread(
            target=lambda: ids.extend(store.place_order("busy", 1).order_id for _ in range(100))
        )
        for _ in range(6)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(set(ids)) == 600


def test_cross_shard_queries_match_a_single_list(store):
    orders = fill(store)
    newest = sorted(orders, key=lambda o: o.order_id, reverse=True)
    assert store.recent_orders(17) == newest[:17]
    revenue = store.revenue()
    assert revenue.orders == len(orders)
    assert revenue.average_cents == pytest.approx(
        sum(o.amount_cents for o in orders) / len(orders)
    )
    assert (
        store.orders_for_user(USERS[3], 3) == [o for o in newest if o.user_id == USERS[3]][:3]
    )


def test_a_slot_nobody_serves_is_an_error_not_an_empty_answer(cluster, store, monkeypatch):
    fill(store, per_user=1)
    monkeypatch.setattr(cluster_module, "RETRY_FOR_SECONDS", 0.2)
    slot = slot_for(USERS[0])
    with cluster.shards[cluster.shard_of(slot)].connection() as conn:
        conn.execute("UPDATE slot_ownership SET state = 'moved' WHERE slot = %s", [slot])
    with pytest.raises(SlotUnavailable):
        store.orders_for_user(USERS[0])
    with pytest.raises(SlotUnavailable):
        store.revenue()
