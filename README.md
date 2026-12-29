# postgres-sharding-lab

A small sharding layer for Postgres, built to learn the database table sharding.


That is `shardlab demo` growing from four shards to five under load, then comparing every
order the workers were promised with what the shards hold. It ran on the six Postgres 16
containers from `docker-compose.yml` on one 4-core machine, so read it as evidence of correctness and of a small pause per slot.

## Run it:

Needs Docker and [uv](https://docs.astral.sh/uv/).

```sh
docker compose up -d --wait
uv run shardlab demo       # add a shard under live writes, then check every order
uv run shardlab compare    # placement strategies side by side, no database needed
```

Tests need any Postgres role that can create databases:

```sh
SHARDLAB_TEST_ADMIN_DSN=postgresql://shardlab:shardlab@localhost:5500/postgres uv run pytest
```

## How it works

```mermaid
flowchart LR
    App[Store API] --> Router
    Router -. "cached slot map" .-> Catalog[(catalog)]
    Router -- "one user" --> S1[(shard 1)]
    Router -- "all users: ask every shard, merge" --> S0[(shard 0)] & S1 & S2[(shard 2)]
    Migrator -- "copy, replay, cut over" --> S0 & S2
    Migrator --> Catalog
```

- **Placement.** `hash(user_id) % 1024` gives a slot, and a stored map gives the slot's shard.
  The hash never changes. Growing the cluster edits the map.
- **Shard key.** Everything is sharded by `user_id`, so a user and their orders share a shard.
  Foreign keys, joins and transactions within one user stay ordinary Postgres.
- **Order ids carry their slot**, so `get_order(id)` goes to one shard without a lookup table.
- **Shards enforce ownership.** Each shard records which slots it may serve. A router with an
  old map gets turned away, reloads the map and retries. The cache can be stale; it can't
  cause a wrong write.

### Moving a slot

| Step | Source shard | Target shard | If the migrator dies here |
|---|---|---|---|
| Start | serving, logging changes | receiving | source still serves; restart the copy |
| Copy | serving, logging changes | receiving | same |
| Catch up | serving, logging changes | receiving | same |
| **Cut over** | locks the slot, sends last changes, stops | receiving | **slot is unavailable until `shardlab resume`** |
| Activate | stopped | serving | target serves, but routers can't find it until `resume` |
| Publish | stopped | serving | both fine; old rows left to delete |
| Clean up | empty | serving | done |

Two databases can't commit together here, so the order of steps carries the safety. After a
crash a slot can briefly have no owner. It can never have two.

## Decisions and trade-offs

**A slot map over a hash ring.** Growing from four to five shards, 100,000 keys:

| Strategy | Keys moved | Fullest shard | New sequential keys on one shard |
|---|---:|---:|---:|
| `hash % N` | 80.0% | 1.01x average | 20.9% |
| Range, re-split evenly | 50.0% | 1.00x | **100%** |
| Hash ring, 1 virtual node | 49.3% | 2.46x | 49.8% |
| Hash ring, 128 virtual nodes | 20.2% | 1.13x | 23.0% |
| **1024 slots and a map** | **20.0%** | **1.01x** | **20.3%** |

A ring needs no stored map, which suits caches. A database benefits from the map: you can move
one busy slot on purpose, and you can see where everything is. The cost is a catalog to
operate, and a ceiling of 1024 shards.

**Change capture with triggers over logical replication.** Triggers make the mechanism visible
and work per slot. They also add a write to every change while a slot is moving. At high volume,
logical replication would be the better choice.

**Failing over guessing.** If any slot has no owner, a cross-shard query raises an error. It
does not return a total that is quietly too low.

## What the tests prove

- A crash after each of the seven steps is resumed with nothing lost or duplicated.
- Signups, orders and cancellations keep running while the same slots move back and forth.
- A cross-shard count read continuously during those moves never wavers.

I also removed each safety mechanism in turn to check that the load test notices. It failed
every time:

| Removed | What broke |
|---|---|
| Writers' `FOR SHARE` lock on the slot | a signup was lost in the move, so the order after it failed |
| Single snapshot for the copy | an order was copied without its user |
| Replay of the last changes at cutover | recent signups were missing on the target |
| `READ COMMITTED` at cutover (used `REPEATABLE READ`) | signups it had just waited for were not carried over |
| Slot coverage check on cross-shard reads | a fixed count of 100 came back as low as 92 |

## Limits

- No replicas or failover. In production each shard would be a primary with standbys.
- No transactions across users on different shards.
- One very active user still lands on one shard. Moving slots can isolate them, not split them.
- `FOR SHARE` writes to the slot's row on every write, so a very hot slot will contend on it.
- Slots move one at a time.
- Cross-shard reads are complete, but each shard's snapshot is taken at a slightly different time.

## Read more

- [Learning guide](docs/learning-guide.md): the concepts, a reading order for the code,
  interview questions and exercises.
- [Sharding Postgres at Notion](https://www.notion.com/blog/sharding-postgres-at-notion): the same
  slot idea in production, with 480 logical shards on 32 databases.
- [Aurora PostgreSQL Limitless Database](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/limitless-architecture.html):
  the managed version, with routers, shard keys and collocated tables.
