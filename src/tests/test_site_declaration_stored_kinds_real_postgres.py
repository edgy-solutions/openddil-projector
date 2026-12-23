"""Site declarations stored through the stack's own table, real Postgres.

test_site_declaration.py builds the table from a hand copy of the migration's
checks. Here the table is created from the migration file itself, so every
kind and scope the handler accepts is stored under the store's real checks,
and `scope.records` is shown to go in as given: duplicates kept, order kept.

Stack migration: found the way test_effector_launch.py finds it, in a sibling
checkout `openddil-stack/schema/migrations` next to this repository. Where the
file is missing the tests skip.

DSN: PROJECTOR_TEST_PG_DSN. Unset locally -> skipped. Unset under CI -> FAILED.
"""
from __future__ import annotations

import os
import uuid
from pathlib import Path

import asyncpg
import pytest

from handlers import site_declaration
from persistence.postgres import PostgresPool
from tests.test_site_declaration import HOLDER, _labels, _rec

DSN = os.environ.get("PROJECTOR_TEST_PG_DSN")
MIGRATION = (Path(__file__).resolve().parents[3] / "openddil-stack" / "schema"
             / "migrations" / "20261205000000_site_declaration.sql")


@pytest.fixture
async def pool():
    if not DSN:
        if os.environ.get("CI"):
            pytest.fail("PROJECTOR_TEST_PG_DSN is unset under CI; the table's checks would go unchecked")
        pytest.skip("PROJECTOR_TEST_PG_DSN unset; real-Postgres site declaration test not run")
    if not MIGRATION.is_file():
        pytest.skip(f"stack migration not found at {MIGRATION}")
    ddl = MIGRATION.read_text(encoding="utf-8").replace('"public".', "")
    schema = f"sk_test_{uuid.uuid4().hex[:12]}"
    admin = await asyncpg.connect(DSN)
    await admin.execute(f'CREATE SCHEMA "{schema}"')
    p = PostgresPool(f"{DSN}{'&' if '?' in DSN else '?'}search_path={schema}")
    await p.connect()
    try:
        async with p._pool.acquire() as conn:
            await conn.execute(ddl)
        yield p
    finally:
        await p.close()
        await admin.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await admin.close()


async def _put(pool, rec) -> str:
    w = site_declaration.handle(rec["declaration_id"], rec)
    assert w is not None
    return await pool.execute(w)


async def _fetch(pool, declaration_id):
    async with pool._pool.acquire() as conn:
        return await conn.fetchrow(
            "SELECT * FROM site_declaration WHERE declaration_id = $1", declaration_id)


async def _count(pool) -> int:
    async with pool._pool.acquire() as conn:
        return await conn.fetchval("SELECT count(*) FROM site_declaration")


@pytest.mark.parametrize("scope_kind", site_declaration.SCOPE_KINDS)
@pytest.mark.parametrize("kind", ["site", "rule"])
async def test_every_labelled_kind_and_scope_kind_is_stored(pool, kind, scope_kind):
    rec = _rec(kind, declaration_id="d1",
               scope={"kind": scope_kind, "id": "scope-1", "records": ["entity", "spares"]})
    await _put(pool, rec)
    row = await _fetch(pool, "d1")
    assert (row["kind"], row["scope_kind"], row["scope_id"]) == (kind, scope_kind, "scope-1")
    assert row["records"] == ["entity", "spares"]
    assert row["originator_nation"] == "ATL" and row["releasable_to"] == []
    assert (row["match"] is not None) == (kind == "rule")
    assert row["asset_id"] is None


async def test_an_exemption_is_stored_with_no_scope_and_no_labels(pool):
    await _put(pool, _rec("exemption", declaration_id="x1"))
    row = await _fetch(pool, "x1")
    assert row["asset_id"] == "asset-1"
    assert all(row[c] is None for c in (
        "scope_kind", "scope_id", "records", "match", "originator_nation",
        "releasable_to", "dims", "declared_under"))


@pytest.mark.parametrize("record", site_declaration.RECORDS)
async def test_every_record_name_is_stored(pool, record):
    rec = _rec(declaration_id="d1", scope={"kind": "edge", "id": "e", "records": [record]})
    await _put(pool, rec)
    assert (await _fetch(pool, "d1"))["records"] == [record]


async def test_a_site_with_dims_is_stored_with_its_policy(pool):
    await _put(pool, _rec(declaration_id="d1", labels=_labels(dims=HOLDER),
                          declared_under="p:2"))
    row = await _fetch(pool, "d1")
    assert row["declared_under"] == "p:2"
    assert "H1" in row["dims"]


async def test_records_with_duplicates_are_stored_as_given(pool):
    # The handler does not dedupe and the store's check (a subset test) admits
    # repeats, so the duplicates are kept.
    rec = _rec(declaration_id="d1", scope={
        "kind": "edge", "id": "e", "records": ["entity", "entity", "spares", "entity"]})
    await _put(pool, rec)
    assert (await _fetch(pool, "d1"))["records"] == ["entity", "entity", "spares", "entity"]


async def test_records_unsorted_are_stored_in_the_order_given(pool):
    rec = _rec(declaration_id="d1", scope={
        "kind": "edge", "id": "e", "records": ["spares", "logistics", "entity"]})
    await _put(pool, rec)
    assert (await _fetch(pool, "d1"))["records"] == ["spares", "logistics", "entity"]


async def test_the_same_records_in_another_order_replace_the_row(pool):
    one = _rec(declaration_id="d1", scope={
        "kind": "edge", "id": "e", "records": ["entity", "spares"]})
    two = _rec(declaration_id="d1", scope={
        "kind": "edge", "id": "e", "records": ["spares", "entity"]})
    await _put(pool, one)
    await _put(pool, two)
    assert await _count(pool) == 1
    assert (await _fetch(pool, "d1"))["records"] == ["spares", "entity"]
