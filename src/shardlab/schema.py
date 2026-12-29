"""Tables for the catalog and for each shard."""

CATALOG = """
DROP TABLE IF EXISTS slot_map, migrations;

-- Which shard owns each slot. Routers cache this and reload it when a shard rejects them.
CREATE TABLE slot_map (slot int PRIMARY KEY, shard int NOT NULL);

-- Moves in progress. A row left behind by a crash tells `resume` what to finish.
CREATE TABLE migrations (slot int PRIMARY KEY, source int NOT NULL, target int NOT NULL);
"""

SHARD = """
DROP TABLE IF EXISTS orders, users, slot_ownership, slot_changes;
DROP SEQUENCE IF EXISTS order_seq;

-- The shard's own record of what it may serve. This, not the router's cache, is the authority.
--   active     serving reads and writes
--   migrating  serving, and logging every change so it can be replayed on the target
--   importing  receiving a copy, not serving yet
--   moved      handed over, no longer serving
CREATE TABLE slot_ownership (
    slot  int PRIMARY KEY,
    state text NOT NULL CHECK (state IN ('active', 'migrating', 'importing', 'moved'))
);

CREATE TABLE users (
    user_id text PRIMARY KEY,
    slot    int  NOT NULL,
    name    text NOT NULL
);
CREATE INDEX ON users (slot);

-- Sharded by user_id like users, so a user and their orders are always on one shard.
-- That is what makes this foreign key, and single-shard transactions, possible.
CREATE TABLE orders (
    order_id     bigint PRIMARY KEY,
    slot         int    NOT NULL,
    user_id      text   NOT NULL REFERENCES users,
    amount_cents bigint NOT NULL CHECK (amount_cents > 0),
    created_at   timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX ON orders (slot);
CREATE INDEX ON orders (user_id, order_id DESC);

-- 41 bits of milliseconds since 2026-01-01, 10 bits of slot, 12 bits of sequence.
-- Sortable by time, unique without coordination, and routable from the id alone.
CREATE SEQUENCE order_seq;
CREATE OR REPLACE FUNCTION next_order_id(slot int) RETURNS bigint LANGUAGE sql VOLATILE AS $$
    SELECT ((floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint - 1767225600000) << 22)
         | (slot::bigint << 12)
         | (nextval('order_seq') & 4095)
$$;

CREATE TABLE slot_changes (
    id  bigserial PRIMARY KEY,
    slot int  NOT NULL,
    tbl  text NOT NULL,
    key  text NOT NULL
);
CREATE INDEX ON slot_changes (slot);

CREATE OR REPLACE FUNCTION log_slot_change() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    r record := CASE WHEN TG_OP = 'DELETE' THEN OLD ELSE NEW END;
BEGIN
    INSERT INTO slot_changes (slot, tbl, key)
    SELECT r.slot, TG_TABLE_NAME, to_jsonb(r) ->> TG_ARGV[0]
    WHERE EXISTS (SELECT 1 FROM slot_ownership WHERE slot = r.slot AND state = 'migrating');
    RETURN NULL;
END $$;

CREATE TRIGGER log_change AFTER INSERT OR UPDATE OR DELETE ON users
    FOR EACH ROW EXECUTE FUNCTION log_slot_change('user_id');
CREATE TRIGGER log_change AFTER INSERT OR UPDATE OR DELETE ON orders
    FOR EACH ROW EXECUTE FUNCTION log_slot_change('order_id');
"""
