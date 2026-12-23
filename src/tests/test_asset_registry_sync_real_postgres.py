"""The registry-sync guard and delete against a REAL Postgres (ADR-0032 (c)).

The string tests pin the SQL text; only a server shows that the guarded
ON CONFLICT .. WHERE and the DELETE behave: a newer rev applies, an older one
leaves the row alone, an equal one rewrites, a replay leaves one row, and the
columns a sync never writes (labels, last_observed_at) survive an upsert.

The throwaway table has the columns this handler touches plus the ones it
must not (label_key, label, label_declared_under, last_observed_at) and the
nullable sync_rev the stack migration adds.

DSN: PROJECTOR_TEST_PG_DSN. Unset locally -> skipped. Unset under CI -> FAILED.
"""
from __future__ import annotations

import os
import uuid

import pytest

from handlers.asset_registry_sync import handle
from persistence.postgres import PostgresPool

DSN = os.environ.get("PROJECTOR_TEST_PG_DSN")


def _require_dsn() -> str:
    if DSN:
        return DSN
    if os.environ.get("CI"):
        pytest.fail("PROJECTOR_TEST_PG_DSN is unset under CI; the registry-sync "
                    "guard would go unchecked")
    pytest.skip("PROJECTOR_TEST_PG_DSN unset; real-Postgres registry-sync test not run")


@pytest.fixture
async def pool_and_table():
    pool = PostgresPool(_require_dsn())
    await pool.connect()
    table = f"registry_sync_test_{uuid.uuid4().hex[:12]}"
    async with pool._pool.acquire() as conn:
        await conn.execute(
            f'CREATE TABLE "{table}" ('
            'asset_id text PRIMARY KEY, edge_id text NOT NULL, '
            'region_id text NOT NULL, assignment_source text NOT NULL, '
            'assigned_at timestamptz NOT NULL DEFAULT now(), '
            'assigned_by text NULL, last_observed_at timestamptz NULL, '
            'observed_edge_id text NULL, divergent boolean NOT NULL DEFAULT false, '
            "platform_variant text NOT NULL DEFAULT '', "
            'label_key text NULL, label jsonb NULL, '
            'label_declared_under text NULL, sync_rev bigint NULL)'
        )
    try:
        yield pool, table
    finally:
        async with pool._pool.acquire() as conn:
            await conn.execute(f'DROP TABLE IF EXISTS "{table}"')
        await pool.close()


def _rec(rev, **over):
    rec = {
        "v": 1, "asset_id": "A1", "edge_id": "edge-1", "region_id": "r1",
        "assignment_source": "static", "assigned_at": "2026-12-01T10:00:00Z",
        "assigned_by": "ops", "observed_edge_id": None, "divergent": False,
        "platform_variant": "v1", "rev": rev,
    }
    rec.update(over)
    return rec


async def _sync(pool, table, record, key="A1"):
    write = handle(key, record)
    assert write is not None
    write.table = table
    await pool.execute(write)


async def _rows(pool, table):
    async with pool._pool.acquire() as conn:
        return await conn.fetch(f'SELECT * FROM "{table}" ORDER BY asset_id')


async def test_newer_rev_applies(pool_and_table):
    pool, table = pool_and_table
    await _sync(pool, table, _rec(10))
    await _sync(pool, table, _rec(20, edge_id="edge-2"))
    (row,) = await _rows(pool, table)
    assert (row["edge_id"], row["sync_rev"]) == ("edge-2", 20)


async def test_older_rev_leaves_the_row_unchanged(pool_and_table):
    pool, table = pool_and_table
    await _sync(pool, table, _rec(20, edge_id="edge-2"))
    await _sync(pool, table, _rec(10, edge_id="edge-1"))
    (row,) = await _rows(pool, table)
    assert (row["edge_id"], row["sync_rev"]) == ("edge-2", 20)


async def test_equal_rev_rewrites(pool_and_table):
    pool, table = pool_and_table
    await _sync(pool, table, _rec(10, assigned_by="a"))
    await _sync(pool, table, _rec(10, assigned_by="b"))
    (row,) = await _rows(pool, table)
    assert (row["assigned_by"], row["sync_rev"]) == ("b", 10)


async def test_a_row_with_no_stored_rev_is_taken_over(pool_and_table):
    pool, table = pool_and_table
    async with pool._pool.acquire() as conn:
        await conn.execute(
            f'INSERT INTO "{table}" (asset_id, edge_id, region_id, '
            "assignment_source) VALUES ('A1', 'old', 'r0', 'static')")
    await _sync(pool, table, _rec(5))
    (row,) = await _rows(pool, table)
    assert (row["edge_id"], row["sync_rev"]) == ("edge-1", 5)


async def test_replaying_a_record_twice_leaves_one_row(pool_and_table):
    pool, table = pool_and_table
    await _sync(pool, table, _rec(10))
    await _sync(pool, table, _rec(10))
    assert len(await _rows(pool, table)) == 1


async def test_delete_removes_the_row(pool_and_table):
    pool, table = pool_and_table
    await _sync(pool, table, _rec(10))
    await _sync(pool, table, None)
    assert await _rows(pool, table) == []
    await _sync(pool, table, None)  # deleting a missing key is a no-op


async def test_label_columns_and_observation_time_survive_a_sync(pool_and_table):
    pool, table = pool_and_table
    await _sync(pool, table, _rec(10))
    async with pool._pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{table}" SET label_key = \'k\', label = \'{{"n": "X"}}\', '
            "label_declared_under = 'u', last_observed_at = now() "
            "WHERE asset_id = 'A1'")
    before = (await _rows(pool, table))[0]
    await _sync(pool, table, _rec(20, edge_id="edge-2"))
    (after,) = await _rows(pool, table)
    assert after["edge_id"] == "edge-2"
    for col in ("label_key", "label", "label_declared_under", "last_observed_at"):
        assert after[col] is not None
        assert after[col] == before[col]
