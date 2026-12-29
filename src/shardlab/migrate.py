"""Move a slot from one shard to another while the application keeps writing to it.

    1. start     target: importing. source: migrating, so it logs every change.
    2. copy      stream the slot's rows to the target. Writes continue on the source.
    3. catch up  replay logged changes until few are left.
    4. cut over  lock the slot on the source, replay the last changes, mark it moved.
    5. activate  target starts serving.
    6. publish   the catalog points at the target.
    7. clean up  delete the source's copy.

There is no transaction across the two databases, so the order is what keeps this safe.
Between 4 and 5 nobody owns the slot. A crash there makes one slot unavailable until
`resume` runs, which is recoverable. The opposite order would leave two owners accepting
different writes, which is not.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence

from .cluster import Cluster, Conn
from .placement import plan_moves

Step = Callable[[str], None]

# Parents before children, so the foreign key holds during copy and replay.
TABLES = {
    "users": ("user_id", ("user_id", "slot", "name")),
    "orders": ("order_id", ("order_id", "slot", "user_id", "amount_cents", "created_at")),
}
BATCH = 1000
SMALL_ENOUGH = 50


def rebalance(
    cluster: Cluster,
    shards: Sequence[int],
    on_step: Step = lambda _: None,
    on_moved: Callable[[int, int], None] = lambda _done, _total: None,
) -> int:
    """Spread slots evenly over `shards`, moving as few as possible. Returns slots moved."""
    with cluster.migration_lock() as catalog:
        _finish_interrupted(cluster, catalog, on_step)
        moves = plan_moves(cluster.reload_map(), shards)
        for done, (slot, source, target) in enumerate(moves, 1):
            _move(cluster, catalog, slot, source, target, on_step)
            on_moved(done, len(moves))
    return len(moves)


def move_slot(cluster: Cluster, slot: int, target: int, on_step: Step = lambda _: None) -> None:
    with cluster.migration_lock() as catalog:
        _finish_interrupted(cluster, catalog, on_step)
        source = cluster.reload_map()[slot]
        if source != target:
            _move(cluster, catalog, slot, source, target, on_step)


def resume(cluster: Cluster) -> int:
    """Finish whatever a crashed migrator left behind. Returns the number of slots."""
    with cluster.migration_lock() as catalog:
        return _finish_interrupted(cluster, catalog, lambda _: None)


def _finish_interrupted(cluster: Cluster, catalog: Conn, on_step: Step) -> int:
    pending = catalog.execute("SELECT slot, source, target FROM migrations").fetchall()
    for slot, source, target in pending:
        _run(cluster, catalog, slot, source, target, on_step)
    return len(pending)


def _move(
    cluster: Cluster, catalog: Conn, slot: int, source: int, target: int, on_step: Step
) -> None:
    catalog.execute("INSERT INTO migrations VALUES (%s, %s, %s)", [slot, source, target])
    _run(cluster, catalog, slot, source, target, on_step)


def _run(
    cluster: Cluster, catalog: Conn, slot: int, source: int, target: int, on_step: Step
) -> None:
    """Safe to run again from the top after a crash at any point."""
    with cluster.shards[source].connection() as src, cluster.shards[target].connection() as dst:
        if _state(src, slot) in ("active", "migrating"):
            # The source still owns the slot, so any copy on the target is disposable.
            _start(src, dst, slot)
            on_step("start")
            _copy(src, dst, slot)
            on_step("copy")
            while _replay(src, dst, slot) > SMALL_ENOUGH:
                pass
            on_step("catch up")
            _cut_over(src, dst, slot)
            on_step("cut over")

        _set_state(dst, slot, "active")
        dst.commit()
        on_step("activate")
        catalog.execute("UPDATE slot_map SET shard = %s WHERE slot = %s", [target, slot])
        on_step("publish")
        _erase(src, slot)
        src.commit()
        on_step("clean up")
        catalog.execute("DELETE FROM migrations WHERE slot = %s", [slot])


def _start(src: Conn, dst: Conn, slot: int) -> None:
    _erase(dst, slot)
    _set_state(dst, slot, "importing")
    dst.commit()
    # This UPDATE waits for writers holding FOR SHARE. Once it commits, every earlier write
    # is visible to the copy and every later write is logged, so none can slip between.
    src.execute("DELETE FROM slot_changes WHERE slot = %s", [slot])
    _set_state(src, slot, "migrating")
    src.commit()


def _copy(src: Conn, dst: Conn, slot: int) -> None:
    _one_snapshot(src)
    for table, (_, columns) in TABLES.items():
        with src.cursor(name="copy") as rows:
            rows.execute(f"SELECT {', '.join(columns)} FROM {table} WHERE slot = %s", [slot])
            while batch := rows.fetchmany(BATCH):
                _upsert(dst, table, batch)
        dst.commit()
    src.commit()


def _replay(src: Conn, dst: Conn, slot: int) -> int:
    """Apply logged changes to the target and return how many there were.

    The log holds keys, not values. We copy each key's current row, so replaying a change
    twice is harmless. The target commits first: if we crash before the source commits,
    the log entries are still there and are simply replayed again.
    """
    _one_snapshot(src)
    changes = _apply_changes(src, dst, slot)
    dst.commit()
    src.commit()
    return changes


def _apply_changes(src: Conn, dst: Conn, slot: int) -> int:
    logged = src.execute(
        "DELETE FROM slot_changes WHERE slot = %s RETURNING tbl, key", [slot]
    ).fetchall()
    gone: dict[str, list[str]] = {}
    for table, (key, columns) in TABLES.items():
        keys = {k for t, k in logged if t == table}
        rows = src.execute(
            f"SELECT {', '.join(columns)} FROM {table}"
            f" WHERE slot = %s AND {key}::text = ANY(%s)",
            [slot, list(keys)],
        ).fetchall()
        _upsert(dst, table, rows)
        gone[table] = list(keys - {str(row[0]) for row in rows})
    for table in reversed(TABLES):  # Children first when deleting.
        dst.execute(
            f"DELETE FROM {table} WHERE {TABLES[table][0]}::text = ANY(%s)", [gone[table]]
        )
    return len(logged)


def _cut_over(src: Conn, dst: Conn, slot: int) -> None:
    """The only step that blocks writers, and only writers to this one slot.

    This must run at READ COMMITTED. A snapshot taken before we got the lock would miss the
    writes we just waited for.
    """
    _set_state(src, slot, "moved")  # Takes the row lock; held until src.commit().
    _apply_changes(src, dst, slot)
    dst.commit()  # The target has everything, but is still 'importing'.
    src.commit()  # The source stops serving.


def _one_snapshot(conn: Conn) -> None:
    """Read users and orders as of one moment.

    Otherwise a user who signs up and orders between the two SELECTs shows up as an order
    without a user, and the target's foreign key rejects it.
    """
    conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")


def _upsert(conn: Conn, table: str, rows: Sequence[Sequence[object]]) -> None:
    if not rows:
        return
    key, columns = TABLES[table]
    values = ", ".join(["%s"] * len(columns))
    conn.cursor().executemany(
        f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({values})"
        f" ON CONFLICT ({key}) DO UPDATE SET "
        + ", ".join(f"{c} = excluded.{c}" for c in columns if c != key),
        rows,
    )


def _erase(conn: Conn, slot: int) -> None:
    for table in (*reversed(TABLES), "slot_changes", "slot_ownership"):
        conn.execute(f"DELETE FROM {table} WHERE slot = %s", [slot])


def _state(conn: Conn, slot: int) -> str | None:
    row = conn.execute("SELECT state FROM slot_ownership WHERE slot = %s", [slot]).fetchone()
    conn.commit()
    return row[0] if row else None


def _set_state(conn: Conn, slot: int, state: str) -> None:
    conn.execute(
        "INSERT INTO slot_ownership VALUES (%s, %s)"
        " ON CONFLICT (slot) DO UPDATE SET state = excluded.state",
        [slot, state],
    )
