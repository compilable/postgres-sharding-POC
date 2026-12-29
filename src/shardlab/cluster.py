"""Connections, the cached slot map, and the two ways to reach data: one shard or all."""

from __future__ import annotations

import os
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from typing import Any

import psycopg
from psycopg.rows import TupleRow
from psycopg_pool import ConnectionPool

from .placement import SLOTS, even_slots
from .schema import CATALOG, SHARD

Conn = psycopg.Connection[TupleRow]

SERVING = "state IN ('active', 'migrating')"
RETRY_FOR_SECONDS = 5.0


class SlotNotOwned(Exception):
    """The shard no longer serves this slot, so the cached map is out of date."""


class SlotUnavailable(Exception):
    """No shard served the slot before the retry deadline."""


class Cluster:
    def __init__(self, catalog_dsn: str, shard_dsns: Sequence[str], pool_size: int = 8) -> None:
        def pool(dsn: str) -> ConnectionPool[Conn]:
            return ConnectionPool(dsn, min_size=1, max_size=pool_size, timeout=5, open=True)

        self.catalog = pool(catalog_dsn)
        self.shards = [pool(dsn) for dsn in shard_dsns]
        self._fan_out = ThreadPoolExecutor(max_workers=pool_size * len(shard_dsns))
        self._map: Mapping[int, int] = {}
        self.stale_routes = 0  # How often a shard turned us away. Shown by the demo.

    @classmethod
    def from_env(cls) -> Cluster:
        """Defaults match docker-compose.yml. SHARDLAB_SHARDS is a comma-separated list."""
        url = "postgresql://shardlab:shardlab@localhost:{}/shardlab"
        shards = os.environ.get("SHARDLAB_SHARDS")
        return cls(
            os.environ.get("SHARDLAB_CATALOG", url.format(5500)),
            shards.split(",") if shards else [url.format(p) for p in range(5501, 5506)],
        )

    def close(self) -> None:
        self._fan_out.shutdown()
        for pool in (self.catalog, *self.shards):
            pool.close()

    def reset(self, active_shards: int) -> None:
        """Drop everything and spread the slots over the first `active_shards` shards."""
        owners = even_slots(active_shards)
        for shard, pool in enumerate(self.shards):
            with pool.connection() as conn:
                conn.execute(SHARD)
                conn.execute(
                    "INSERT INTO slot_ownership SELECT unnest(%s::int[]), 'active'",
                    [[slot for slot, owner in owners.items() if owner == shard]],
                )
        with self.catalog.connection() as conn:
            conn.execute(CATALOG)
            conn.cursor().executemany("INSERT INTO slot_map VALUES (%s, %s)", owners.items())
        self.reload_map()

    # -- routing ---------------------------------------------------------------------

    def reload_map(self) -> Mapping[int, int]:
        with self.catalog.connection() as conn:
            self._map = dict(conn.execute("SELECT slot, shard FROM slot_map").fetchall())
        return self._map

    def shard_of(self, slot: int) -> int:
        return (self._map or self.reload_map())[slot]

    def write[T](self, slot: int, work: Callable[[Conn], T]) -> T:
        """Run `work` in a transaction on the slot's shard.

        FOR SHARE holds the slot in place until we commit: a migration's cutover needs
        an exclusive lock on the same row, so it waits for us, or we wait for it and then
        see that the slot has moved.
        """

        def attempt(conn: Conn) -> T:
            _require_slot(conn, slot, "FOR SHARE")
            return work(conn)

        return self._routed(slot, attempt)

    def read[T](self, slot: int, work: Callable[[Conn], T]) -> T:
        """Run `work` on one snapshot, so the ownership check and the data always agree."""

        def attempt(conn: Conn) -> T:
            _snapshot(conn)
            _require_slot(conn, slot)
            return work(conn)

        return self._routed(slot, attempt)

    def _routed[T](self, slot: int, attempt: Callable[[Conn], T]) -> T:
        for _ in _retries(f"slot {slot}"):
            try:
                with self.shards[self.shard_of(slot)].connection() as conn:
                    return attempt(conn)
            except SlotNotOwned:
                # Raised before `work` ran, so retrying cannot apply a write twice.
                self.stale_routes += 1
                self.reload_map()
        raise AssertionError("unreachable")

    # -- all shards ------------------------------------------------------------------

    def scatter(self, sql: str, params: Sequence[Any] = ()) -> list[list[TupleRow]]:
        """Run `sql` on every shard in parallel and return each shard's rows.

        Each shard answers from its own snapshot, taken at a slightly different moment. If a
        slot changes hands in between, it could be counted twice or not at all. So every
        shard also reports the slots it served, and we retry unless each slot appears once.
        """

        def ask(pool: ConnectionPool[Conn]) -> tuple[list[int], list[TupleRow]]:
            with pool.connection() as conn:
                _snapshot(conn)
                slots = conn.execute(f"SELECT slot FROM slot_ownership WHERE {SERVING}")
                return [slot for (slot,) in slots], conn.execute(sql, params).fetchall()

        for _ in _retries("every slot"):
            answers = list(self._fan_out.map(ask, self.shards))
            if sorted(slot for slots, _ in answers for slot in slots) == list(range(SLOTS)):
                return [rows for _, rows in answers]
        raise AssertionError("unreachable")

    @contextmanager
    def migration_lock(self) -> Iterator[Conn]:
        """Allow one migrator at a time. Postgres frees the lock if the process dies."""
        with self.catalog.connection() as conn:
            conn.autocommit = True
            conn.execute("SELECT pg_advisory_lock(727274)")
            try:
                yield conn
            finally:
                conn.execute("SELECT pg_advisory_unlock(727274)")
                conn.autocommit = False


def _snapshot(conn: Conn) -> None:
    conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")


def _require_slot(conn: Conn, slot: int, lock: str = "") -> None:
    row = conn.execute(
        f"SELECT 1 FROM slot_ownership WHERE slot = %s AND {SERVING} {lock}", [slot]
    ).fetchone()
    if row is None:
        raise SlotNotOwned(slot)


def _retries(what: str) -> Iterator[None]:
    """Yield until the caller succeeds, backing off, then give up at the deadline."""
    deadline = time.monotonic() + RETRY_FOR_SECONDS
    delay = 0.001
    while time.monotonic() < deadline:
        yield
        time.sleep(delay)
        delay = min(delay * 2, 0.1)
    raise SlotUnavailable(f"{what} was not served within {RETRY_FOR_SECONDS:g}s")
