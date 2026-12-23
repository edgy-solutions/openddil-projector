"""What a changed serial does to the correlation table, against REAL Postgres.

The table has serial as primary key and a UNIQUE index on asset_id
(idx_asset_correlation_asset_id). The handler writes an amend as an append
ON CONFLICT (serial) DO NOTHING and anything else as an upsert on serial.

DSN: PROJECTOR_TEST_PG_DSN. Unset locally -> skipped. Unset under CI -> FAILED.
"""
from __future__ import annotations

import os
import uuid

import asyncpg
import pytest

from handlers import asset_correlation, asset_declaration
from persistence.postgres import PostgresPool, PostgresWriteError

DSN = os.environ.get("PROJECTOR_TEST_PG_DSN")


def _require_dsn() -> str:
    if DSN:
        return DSN
    if os.environ.get("CI"):
        pytest.fail("PROJECTOR_TEST_PG_DSN is unset under CI; the serial-change cases would go unchecked")
    pytest.skip("PROJECTOR_TEST_PG_DSN unset; real-Postgres serial change test not run")


@pytest.fixture
async def pool(monkeypatch):
    dsn = _require_dsn()
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)
    schema = f"sc_test_{uuid.uuid4().hex[:12]}"
    admin = await asyncpg.connect(dsn)
    await admin.execute(f'CREATE SCHEMA "{schema}"')
    sep = "&" if "?" in dsn else "?"
    p = PostgresPool(f"{dsn}{sep}search_path={schema}")
    await p.connect()
    async with p._pool.acquire() as conn:
        await conn.execute(
            "CREATE TABLE asset_correlation (serial text PRIMARY KEY, asset_id text NOT NULL, "
            "edge_id text NOT NULL, region_id text, originator_nation text NOT NULL, "
            "releasable_to text[] NOT NULL, declared_by text NOT NULL, "
            "declared_at timestamptz NOT NULL, source text NOT NULL, updated_at timestamptz NOT NULL)")
        await conn.execute("CREATE UNIQUE INDEX idx_asset_correlation_asset_id ON asset_correlation (asset_id)")
    try:
        yield p
    finally:
        await p.close()
        await admin.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await admin.close()


def _rec(serial, hour=1, amend=False):
    rec = {"asset_id": "asset-A", "serial": serial, "unit": "unit-a", "originator_nation": "ATL",
           "releasable_to": ["BDR"], "baseline_id": "bl-1", "declared_by": "operator-1",
           "declared_at": f"2026-12-01T0{hour}:00:00Z", "source": "declare",
           "edge_id": "edge-01", "region_id": "region-1", "owning_tier": "edge"}
    if amend:
        rec.update(source="amend-dims", reason="r", dims={"holder": ["H1"]},
                   declared_under="example:policy-2")
    return rec


async def _apply(pool, rec):
    await pool.execute(asset_correlation.handle(rec["asset_id"], rec))


async def _serials(pool):
    async with pool._pool.acquire() as conn:
        return [r["serial"] for r in await conn.fetch("SELECT serial FROM asset_correlation ORDER BY serial")]


async def test_known_gap_amend_with_a_new_serial_for_the_same_asset(pool):
    # KNOWN GAP: an amend carrying a new serial for an asset already
    # correlated is an append; it hits the UNIQUE index on asset_id (not the
    # serial conflict the DO NOTHING covers), so the write raises a non-retryable
    # write error (unique violation) and the stored row keeps the old serial. What the code
    # should do is not decided.
    await _apply(pool, _rec("S1"))
    with pytest.raises(PostgresWriteError) as exc:
        await _apply(pool, _rec("S2", hour=2, amend=True))
    assert isinstance(exc.value.__cause__, asyncpg.UniqueViolationError)
    assert exc.value.__cause__.constraint_name == "idx_asset_correlation_asset_id"
    assert await _serials(pool) == ["S1"]


async def test_known_gap_declare_with_a_new_serial_for_the_same_asset(pool):
    # KNOWN GAP: a plain declare with a new serial for an asset already
    # correlated is an upsert on serial; the new serial is no conflict there,
    # so the insert hits the UNIQUE index on asset_id and raises a non-retryable write
    # error (unique violation); the stored row keeps the old serial. What the code should do
    # is not decided.
    await _apply(pool, _rec("S1"))
    with pytest.raises(PostgresWriteError) as exc:
        await _apply(pool, _rec("S2", hour=2))
    assert isinstance(exc.value.__cause__, asyncpg.UniqueViolationError)
    assert exc.value.__cause__.constraint_name == "idx_asset_correlation_asset_id"
    assert await _serials(pool) == ["S1"]


async def test_an_amend_with_the_same_serial_is_no_error_and_leaves_the_row(pool):
    await _apply(pool, _rec("S1"))
    async with pool._pool.acquire() as conn:
        before = await conn.fetchrow("SELECT * FROM asset_correlation")
    await _apply(pool, _rec("S1", hour=2, amend=True))
    async with pool._pool.acquire() as conn:
        after = await conn.fetchrow("SELECT * FROM asset_correlation")
    assert dict(before) == dict(after)
