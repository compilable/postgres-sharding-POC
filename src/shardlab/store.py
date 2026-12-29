"""The application's view: users and orders, with no shard numbers in sight."""

from __future__ import annotations

import heapq
from dataclasses import dataclass
from itertools import islice

from .cluster import SERVING, Cluster
from .placement import slot_for


@dataclass(frozen=True)
class Order:
    order_id: int
    user_id: str
    amount_cents: int


@dataclass(frozen=True)
class Revenue:
    orders: int
    total_cents: int

    @property
    def average_cents(self) -> float:
        return self.total_cents / self.orders if self.orders else 0.0


def slot_of_order(order_id: int) -> int:
    """Read the slot out of the id. See next_order_id() in schema.py for the layout."""
    return (order_id >> 12) & 1023


class Store:
    def __init__(self, cluster: Cluster) -> None:
        self.cluster = cluster

    # -- one shard -------------------------------------------------------------------

    def create_user(self, user_id: str, name: str) -> None:
        slot = slot_for(user_id)
        self.cluster.write(
            slot,
            lambda conn: conn.execute(
                "INSERT INTO users VALUES (%s, %s, %s)", [user_id, slot, name]
            ),
        )

    def place_order(self, user_id: str, amount_cents: int) -> Order:
        slot = slot_for(user_id)
        row = self.cluster.write(
            slot,
            lambda conn: conn.execute(
                "INSERT INTO orders (order_id, slot, user_id, amount_cents)"
                " VALUES (next_order_id(%s), %s, %s, %s) RETURNING order_id",
                [slot, slot, user_id, amount_cents],
            ).fetchone(),
        )
        assert row is not None
        return Order(row[0], user_id, amount_cents)

    def cancel_order(self, order_id: int) -> bool:
        return self.cluster.write(
            slot_of_order(order_id),
            lambda conn: (
                conn.execute("DELETE FROM orders WHERE order_id = %s", [order_id]).rowcount == 1
            ),
        )

    def get_order(self, order_id: int) -> Order | None:
        """No user_id needed: the order id itself says which slot to ask."""
        row = self.cluster.read(
            slot_of_order(order_id),
            lambda conn: conn.execute(
                "SELECT order_id, user_id, amount_cents FROM orders WHERE order_id = %s",
                [order_id],
            ).fetchone(),
        )
        return Order(*row) if row else None

    def orders_for_user(self, user_id: str, limit: int = 20) -> list[Order]:
        rows = self.cluster.read(
            slot_for(user_id),
            lambda conn: conn.execute(
                "SELECT order_id, user_id, amount_cents FROM orders"
                " WHERE user_id = %s ORDER BY order_id DESC LIMIT %s",
                [user_id, limit],
            ).fetchall(),
        )
        return [Order(*row) for row in rows]

    # -- every shard -----------------------------------------------------------------

    def recent_orders(self, limit: int = 20) -> list[Order]:
        """Each shard returns its own newest `limit`; the overall newest must be among them."""
        per_shard = self.cluster.scatter(
            "SELECT order_id, user_id, amount_cents"
            " FROM orders JOIN slot_ownership USING (slot)"
            f" WHERE {SERVING} ORDER BY order_id DESC LIMIT %s",
            [limit],
        )
        merged = heapq.merge(*per_shard, key=lambda row: row[0], reverse=True)
        return [Order(*row) for row in islice(merged, limit)]

    def revenue(self) -> Revenue:
        """Add up counts and sums. Averaging the shards' averages would be wrong."""
        per_shard = self.cluster.scatter(
            "SELECT count(*), coalesce(sum(amount_cents), 0)::bigint"
            f" FROM orders JOIN slot_ownership USING (slot) WHERE {SERVING}"
        )
        return Revenue(sum(r[0][0] for r in per_shard), sum(r[0][1] for r in per_shard))
