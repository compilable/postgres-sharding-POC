"""Integration tests use one Postgres server with one database per shard.

Set SHARDLAB_TEST_ADMIN_DSN to a role that may create databases. Databases named
shardlab_test_* are dropped and recreated.
"""

import os
from collections.abc import Iterator

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

from shardlab.cluster import Cluster
from shardlab.store import Store

SHARDS = 3


@pytest.fixture(scope="session")
def _cluster() -> Iterator[Cluster]:
    admin = os.environ.get("SHARDLAB_TEST_ADMIN_DSN")
    if not admin:
        pytest.skip("SHARDLAB_TEST_ADMIN_DSN is not set")
    names = ["shardlab_test_catalog", *(f"shardlab_test_{i}" for i in range(SHARDS))]
    with psycopg.connect(admin, autocommit=True) as conn:
        for name in names:
            conn.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
            conn.execute(f"CREATE DATABASE {name}")
    catalog, *shards = [make_conninfo(admin, dbname=name) for name in names]
    cluster = Cluster(catalog, shards)
    yield cluster
    cluster.close()


@pytest.fixture
def cluster(_cluster: Cluster) -> Cluster:
    """Slots on shards 0 and 1. Shard 2 is empty and ready to be added."""
    _cluster.reset(active_shards=2)
    _cluster.stale_routes = 0
    return _cluster


@pytest.fixture
def store(cluster: Cluster) -> Store:
    return Store(cluster)
