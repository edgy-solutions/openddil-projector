"""asset_registry_sync against a tier whose asset_registry has no sync_rev
column yet.

Two pins. The stack migration that adds the column carries it (checked when
the sibling stack checkout is present). And a write that hits the missing
column is logged, counted and skipped, not raised: the consumer loop then
goes on and commits the offset, so the record is dropped, not retried.
"""
from __future__ import annotations

import asyncio
from pathlib import Path

import asyncpg
import pytest

import main
from config import Mapping
from handlers import get_handler
from metrics import POSTGRES_ERRORS, UPSERTS
from persistence import PostgresPool

# Same sibling-checkout lookup as test_effector_launch.py.
MIGRATIONS = Path(__file__).resolve().parents[3] / "openddil-stack" / "schema" / "migrations"


def test_stack_migration_adds_the_sync_rev_column():
    found = sorted(MIGRATIONS.glob("20261215000000_*.sql"))
    if not found:
        pytest.skip("stack migration 20261215000000 is not in a sibling checkout")
    sql = found[0].read_text(encoding="utf-8")
    assert '"asset_registry"' in sql
    assert 'ADD COLUMN IF NOT EXISTS "sync_rev"' in sql


class _Msg:
    def __init__(self, value):
        self._value = value

    def value(self):
        return self._value

    def key(self):
        return b"A1"


class _Conn:
    def __init__(self, error):
        self.error = error
        self.sql = []

    async def execute(self, sql, *args):
        self.sql.append(sql)
        raise self.error


class _Acquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *exc):
        return False


class _AsyncpgPool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return _Acquire(self.conn)


def _worker(error):
    pool = PostgresPool.__new__(PostgresPool)
    conn = _Conn(error)
    pool._pool = _AsyncpgPool(conn)
    worker = main.ConsumerWorker.__new__(main.ConsumerWorker)
    worker.mapping = Mapping(
        topic="registry-sync", handler="asset_registry_sync",
        table="asset_registry", consumer_group="g", decode_as="json",
        mode="upsert", tombstones=True)
    worker._pool = pool
    worker._handler = get_handler("asset_registry_sync")
    worker._decode = lambda raw: raw
    return worker, conn


def _count(counter, **labels):
    return counter.labels(**labels)._value.get()


RECORD = {
    "v": 1, "asset_id": "A1", "edge_id": "edge-1", "region_id": "r1",
    "assignment_source": "static", "assigned_at": "2026-12-01T10:00:00Z",
    "assigned_by": "ops", "observed_edge_id": "edge-2", "divergent": True,
    "platform_variant": "v2", "rev": 1764583200000,
}


def test_an_undefined_column_is_skipped_counted_and_not_an_upsert(caplog):
    worker, conn = _worker(asyncpg.UndefinedColumnError('column "sync_rev" does not exist'))
    errors = _count(POSTGRES_ERRORS, operation="write:asset_registry")
    upserts = _count(UPSERTS, table="asset_registry")

    with caplog.at_level("ERROR", logger="projector"):
        asyncio.run(worker._persist(_Msg(dict(RECORD))))   # returns, no raise

    assert len(conn.sql) == 1 and "sync_rev" in conn.sql[0]
    assert _count(POSTGRES_ERRORS, operation="write:asset_registry") == errors + 1
    assert _count(UPSERTS, table="asset_registry") == upserts
    assert any("postgres write skipped for asset_registry" in r.getMessage()
               for r in caplog.records)


def test_a_tombstone_in_the_same_gap_is_skipped_the_same_way():
    # A delete does not name sync_rev, but the same error is skipped
    # (and a tombstone is not republished, unlike an upsert).
    worker, conn = _worker(asyncpg.UndefinedColumnError("x"))
    errors = _count(POSTGRES_ERRORS, operation="write:asset_registry")
    asyncio.run(worker._persist(_Msg(None)))
    assert _count(POSTGRES_ERRORS, operation="write:asset_registry") == errors + 1
