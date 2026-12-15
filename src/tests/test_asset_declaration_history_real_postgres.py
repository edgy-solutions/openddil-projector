"""The archiving upsert against a REAL Postgres.

test_asset_declaration_amend.py covers the SQL text and the bound values; only
a server can show that the one statement copies the old row, not the new one,
and that its placeholders type-check in both of their uses.

Tables are created in a throwaway schema; the columns are those of the stack
migrations 20261015120000_asset_arrivals.sql, 20261202000000 and 20261204000000.

DSN: PROJECTOR_TEST_PG_DSN. Unset locally -> skipped. Unset under CI -> FAILED.
"""
from __future__ import annotations

import json
import os
import uuid

import asyncpg
import pytest

from handlers import asset_correlation, asset_declaration
from persistence.postgres import PostgresPool

DSN = os.environ.get("PROJECTOR_TEST_PG_DSN")
COLUMNS = (
    "asset_id text NOT NULL, serial text, unit text NOT NULL, originator_nation text NOT NULL, "
    "releasable_to text[] NOT NULL DEFAULT '{}', baseline_id text, declared_by text NOT NULL, "
    "declared_at timestamptz NOT NULL, source text NOT NULL, edge_id text NOT NULL, region_id text, "
    "owning_tier text NOT NULL, dims jsonb, declared_under text, amend_reason text")


def _require_dsn() -> str:
    if DSN:
        return DSN
    if os.environ.get("CI"):
        pytest.fail("PROJECTOR_TEST_PG_DSN is unset under CI; the archive statement would go unchecked")
    pytest.skip("PROJECTOR_TEST_PG_DSN unset; real-Postgres declaration history test not run")


@pytest.fixture
async def pool(monkeypatch):
    dsn = _require_dsn()
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)
    schema = f"dh_test_{uuid.uuid4().hex[:12]}"
    admin = await asyncpg.connect(dsn)
    await admin.execute(f'CREATE SCHEMA "{schema}"')
    sep = "&" if "?" in dsn else "?"
    p = PostgresPool(f"{dsn}{sep}search_path={schema}")
    await p.connect()
    async with p._pool.acquire() as conn:
        await conn.execute(f"CREATE TABLE asset_declaration ({COLUMNS}, "
                           "updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (asset_id))")
        await conn.execute(f"CREATE TABLE asset_declaration_history ({COLUMNS}, "
                           "replaced_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (asset_id, declared_at))")
        await conn.execute(
            "CREATE TABLE asset_correlation (serial text PRIMARY KEY, asset_id text NOT NULL UNIQUE, "
            "edge_id text NOT NULL, region_id text, originator_nation text NOT NULL, releasable_to text[] NOT NULL, "
            "declared_by text NOT NULL, declared_at timestamptz NOT NULL, source text NOT NULL, "
            "updated_at timestamptz NOT NULL)")
    try:
        yield p
    finally:
        await p.close()
        await admin.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await admin.close()


def _rec(hour, dims=None, reason=None):
    rec = {"asset_id": "asset-1", "serial": "SN-1", "unit": "unit-a", "originator_nation": "ATL",
           "releasable_to": ["BDR"], "baseline_id": "bl-1", "declared_by": "operator-1",
           "declared_at": f"2026-12-01T0{hour}:00:00Z", "source": "amend-dims" if reason else "declare",
           "edge_id": "edge-01", "region_id": "region-1", "owning_tier": "edge"}
    if dims is not None:
        rec.update(dims=dims, declared_under="example:policy-2")
    if reason:
        rec["reason"] = reason
    return rec


async def _apply(pool, handler, rec):
    await pool.execute(handler.handle(rec["asset_id"], rec))


async def _rows(pool, table):
    async with pool._pool.acquire() as conn:
        rows = await conn.fetch(f"SELECT * FROM {table} ORDER BY declared_at")
    out = []
    for r in rows:
        dims = r["dims"]
        out.append((r["declared_at"].hour, json.loads(dims) if isinstance(dims, str) else dims,
                    r["source"], r["amend_reason"]))
    return out


async def test_a_replaced_record_is_archived_as_it_stood_and_a_replay_adds_nothing(pool):
    records = [_rec(1), _rec(2, {"holder": ["H1"]}, "r2"), _rec(3, {"holder": ["H1", "H2"]}, "r3")]
    await _apply(pool, asset_declaration, records[0])
    assert await _rows(pool, "asset_declaration_history") == []
    for rec in records[1:]:
        await _apply(pool, asset_declaration, rec)
    history = [(1, None, "declare", None), (2, {"holder": ["H1"]}, "amend-dims", "r2")]
    current = [(3, {"holder": ["H1", "H2"]}, "amend-dims", "r3")]
    assert await _rows(pool, "asset_declaration_history") == history
    assert await _rows(pool, "asset_declaration") == current
    for rec in records:
        await _apply(pool, asset_declaration, rec)
    assert await _rows(pool, "asset_declaration_history") == history
    assert await _rows(pool, "asset_declaration") == current


async def test_an_amend_leaves_a_correlation_alone_and_restores_a_missing_one(pool):
    async def source():
        async with pool._pool.acquire() as conn:
            return await conn.fetch("SELECT source, declared_by FROM asset_correlation")
    amend = {**_rec(2, {"holder": ["H1"]}, "r2"), "declared_by": "operator-2"}
    await _apply(pool, asset_correlation, _rec(1))
    await _apply(pool, asset_correlation, amend)
    assert [tuple(r) for r in await source()] == [("declare", "operator-1")]
    async with pool._pool.acquire() as conn:
        await conn.execute("DELETE FROM asset_correlation")
    await _apply(pool, asset_correlation, amend)
    assert [tuple(r) for r in await source()] == [("amend-dims", "operator-2")]
