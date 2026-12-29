"""Record-labelled inventory rows against a REAL Postgres.

The labelled upsert is one statement (a CTE reading telemetry_latest_state,
upserting into inventory_items only when the record carries a nation). The
string tests in test_persistence.py pin its text; only a server shows that
the parameters bind and that the outcomes come back as counted. This drives
the real `PostgresPool.execute`.

Tables are created in a throwaway schema (the pool's SQL names them bare, so
the DSN carries `search_path`).

DSN: PROJECTOR_TEST_PG_DSN. Unset locally -> skipped. Unset under CI -> FAILED.
"""
from __future__ import annotations

import json
import os
import uuid

import asyncpg
import pytest

from handlers import get_handler
from persistence.postgres import PostgresPool

DSN = os.environ.get("PROJECTOR_TEST_PG_DSN")


@pytest.fixture(autouse=True)
def _switch_on(monkeypatch):
    monkeypatch.setattr(
        "handlers.asset_element_inventory.PROJECTOR_INVENTORY_LABEL_FROM_RECORD",
        True)


def _require_dsn() -> str:
    if DSN:
        return DSN
    if os.environ.get("CI"):
        pytest.fail("PROJECTOR_TEST_PG_DSN is unset under CI; the inventory labels would go unchecked")
    pytest.skip("PROJECTOR_TEST_PG_DSN unset; real-Postgres inventory label test not run")


@pytest.fixture
async def pool():
    dsn = _require_dsn()
    schema = f"inv_test_{uuid.uuid4().hex[:12]}"
    admin = await asyncpg.connect(dsn)
    await admin.execute(f'CREATE SCHEMA "{schema}"')
    sep = "&" if "?" in dsn else "?"
    p = PostgresPool(f"{dsn}{sep}search_path={schema}")
    await p.connect()
    async with p._pool.acquire() as conn:
        await conn.execute(
            'CREATE TABLE "telemetry_latest_state" ('
            'asset_id text PRIMARY KEY, originator_nation text NULL, '
            'releasable_to text[] NULL, label_key text NULL, label jsonb NULL)'
        )
        await conn.execute(
            'CREATE TABLE "inventory_items" ('
            'id text PRIMARY KEY, name text NOT NULL, asset_id text NOT NULL, '
            'layer_name text NOT NULL, available_count integer NOT NULL, '
            'allocated_count integer NOT NULL, updated_at timestamptz NOT NULL, '
            'originator_nation text NULL, releasable_to text[] NULL, '
            'label_key text NULL, label jsonb NULL)'
        )
    try:
        yield p
    finally:
        await p.close()
        await admin.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await admin.close()


def _write(available=5, asset="asset-a", **extra):
    return get_handler("asset_element_inventory")(asset, {
        "asset_id": asset, "layer_name": "L1", "available_count": available,
        "allocated_count": 1, "total_count": available + 1,
        "originator_nation": "BDR", "releasable_to": ["ZZZ"], **extra})


async def _record(pool, asset, nation, releasable, label_key=None, label=None):
    async with pool._pool.acquire() as conn:
        await conn.execute(
            'INSERT INTO "telemetry_latest_state" VALUES ($1, $2, $3, $4, $5::jsonb)',
            asset, nation, releasable, label_key,
            None if label is None else json.dumps(label))


async def _set_record(pool, asset, nation, releasable):
    async with pool._pool.acquire() as conn:
        await conn.execute(
            'UPDATE "telemetry_latest_state" SET originator_nation = $2, '
            'releasable_to = $3 WHERE asset_id = $1', asset, nation, releasable)


async def _rows(pool):
    async with pool._pool.acquire() as conn:
        return [dict(r) for r in await conn.fetch(
            'SELECT id, available_count, originator_nation, releasable_to, '
            'label_key, label, updated_at FROM "inventory_items"')]


def _append(monkeypatch, on):
    monkeypatch.setattr("persistence.postgres.PROJECTOR_LABEL_APPEND", on)


@pytest.mark.parametrize("append", [False, True])
async def test_no_record_stores_a_hidden_row(pool, monkeypatch, append):
    _append(monkeypatch, append)
    assert await pool.execute(_write(5)) == "no_label_record"
    rows = await _rows(pool)
    assert len(rows) == 1
    assert rows[0]["available_count"] == 5
    assert rows[0]["originator_nation"] is None
    assert rows[0]["releasable_to"] == []
    assert rows[0]["label"] is None
    assert rows[0]["label_key"] == (
        "refused:no_label_record" if append else None)


@pytest.mark.parametrize("append", [False, True])
async def test_unlabelled_record_stores_a_hidden_row(pool, monkeypatch, append):
    _append(monkeypatch, append)
    await _record(pool, "asset-a", None, None)
    assert await pool.execute(_write()) == "label_record_unlabelled"
    await _record(pool, "asset-b", "", ["BDR"])
    assert await pool.execute(_write(asset="asset-b")) == "label_record_unlabelled"
    rows = await _rows(pool)
    assert len(rows) == 2
    for r in rows:
        assert r["originator_nation"] is None
        assert r["releasable_to"] == []
        assert r["label"] is None
        assert r["label_key"] == (
            "refused:label_record_unlabelled" if append else None)


async def test_two_held_envelopes_keep_the_second_ones_counts(pool):
    assert await pool.execute(_write(5)) == "no_label_record"
    assert await pool.execute(_write(8)) == "no_label_record"
    rows = await _rows(pool)
    assert len(rows) == 1
    assert rows[0]["available_count"] == 8
    assert rows[0]["originator_nation"] is None


@pytest.mark.parametrize("append", [False, True])
async def test_sweep_releases_a_held_row_without_a_new_envelope(
        pool, monkeypatch, append):
    _append(monkeypatch, append)
    await pool.execute(_write(5))
    held = (await _rows(pool))[0]
    body = {"originator_nation": "ATL", "marking": "x"}
    await _record(pool, "asset-a", "ATL", ["BDR"], "k-1", body)
    assert await pool.release_held_inventory() == 1
    rows = await _rows(pool)
    assert len(rows) == 1
    assert rows[0]["available_count"] == 5
    assert rows[0]["updated_at"] == held["updated_at"]
    assert rows[0]["originator_nation"] == "ATL"
    assert rows[0]["releasable_to"] == ["BDR"]
    if append:
        assert rows[0]["label_key"] == "k-1"
        assert json.loads(rows[0]["label"]) == body
    assert await pool.release_held_inventory() == 0


async def test_sweep_leaves_a_held_row_whose_record_still_has_no_nation(pool):
    await pool.execute(_write(5))
    await _record(pool, "asset-a", None, None)
    assert await pool.release_held_inventory() == 0
    assert (await _rows(pool))[0]["originator_nation"] is None


@pytest.mark.parametrize("append", [False, True])
async def test_a_new_envelope_releases_a_held_row(pool, monkeypatch, append):
    _append(monkeypatch, append)
    await pool.execute(_write(5))
    await _record(pool, "asset-a", "ATL", ["BDR"], "k-1", {"m": 1})
    assert await pool.execute(_write(9)) == "inserted"
    rows = await _rows(pool)
    assert len(rows) == 1
    assert rows[0]["available_count"] == 9
    assert rows[0]["originator_nation"] == "ATL"
    if append:
        assert rows[0]["label_key"] == "k-1"


@pytest.mark.parametrize("append", [False, True])
async def test_a_labelled_row_survives_a_record_that_loses_its_nation(
        pool, monkeypatch, append):
    _append(monkeypatch, append)
    await _record(pool, "asset-a", "ATL", ["BDR"], "k-1", {"m": 1})
    await pool.execute(_write(5))
    before = await _rows(pool)
    await _set_record(pool, "asset-a", None, None)
    assert await pool.execute(_write(9)) == "label_record_unlabelled"
    assert await _rows(pool) == before
    assert before[0]["available_count"] == 5
    assert before[0]["originator_nation"] == "ATL"


async def test_sweep_leaves_labelled_rows_and_other_refused_keys(
        pool, monkeypatch):
    _append(monkeypatch, True)
    await _record(pool, "asset-a", "ATL", ["BDR"], "k-1", {"m": 1})
    await pool.execute(_write(5))
    await _record(pool, "asset-b", "ATL", ["BDR"], "k-2", {"m": 2})
    async with pool._pool.acquire() as conn:
        await conn.execute(
            'INSERT INTO "inventory_items" (id, name, asset_id, layer_name, '
            "available_count, allocated_count, updated_at, label_key) "
            "VALUES ('asset-b:L1', 'L1', 'asset-b', 'L1', 3, 1, now(), "
            "'refused:other')")
    before = await _rows(pool)
    assert await pool.release_held_inventory() == 0
    assert await _rows(pool) == before


async def test_labelled_record_labels_the_row_and_a_second_envelope_updates_it(pool):
    await _record(pool, "asset-a", "ATL", ["BDR", "CND"])
    assert await pool.execute(_write(5)) == "inserted"
    rows = await _rows(pool)
    assert len(rows) == 1
    # The record's labels, not the envelope's.
    assert rows[0]["originator_nation"] == "ATL"
    assert rows[0]["releasable_to"] == ["BDR", "CND"]
    assert await pool.execute(_write(7)) == "inserted"
    rows = await _rows(pool)
    assert len(rows) == 1
    assert rows[0]["available_count"] == 7


async def test_a_changed_record_labels_the_next_write(pool):
    await _record(pool, "asset-a", "ATL", ["BDR"])
    await pool.execute(_write(5))
    await _set_record(pool, "asset-a", "CND", None)
    assert await pool.execute(_write(6)) == "inserted"
    rows = await _rows(pool)
    assert len(rows) == 1
    assert rows[0]["originator_nation"] == "CND"
    assert rows[0]["releasable_to"] == []
    assert rows[0]["available_count"] == 6


async def test_a_held_write_leaves_the_stored_row_as_it_was(pool):
    await _record(pool, "asset-a", "ATL", ["BDR"])
    await pool.execute(_write(5))
    before = await _rows(pool)
    await _set_record(pool, "asset-a", None, None)
    assert await pool.execute(_write(9)) == "label_record_unlabelled"
    assert await _rows(pool) == before


async def test_switch_on_the_row_takes_the_records_label_and_key(pool, monkeypatch):
    monkeypatch.setattr("persistence.postgres.PROJECTOR_LABEL_APPEND", True)
    body = {"originator_nation": "ATL", "marking": "x"}
    await _record(pool, "asset-a", "ATL", ["BDR"], "k-1", body)
    assert await pool.execute(_write(label_key="envelope-key")) == "inserted"
    rows = await _rows(pool)
    assert len(rows) == 1
    assert rows[0]["label_key"] == "k-1"
    assert json.loads(rows[0]["label"]) == body


async def test_a_held_row_then_a_labelled_row_for_one_asset(pool):
    # The retry-by-resend story: the first envelope finds no record and is
    # held, stored as a hidden row (no nation, releasable to nobody); the
    # record arrives; the next envelope for the same asset releases that one
    # row, with the record's label and its own counts.
    assert await pool.execute(_write(5)) == "no_label_record"
    held = await _rows(pool)
    assert [(r["available_count"], r["originator_nation"], r["releasable_to"])
            for r in held] == [(5, None, [])]
    await _record(pool, "asset-a", "ATL", ["BDR"])
    assert await pool.execute(_write(7)) == "inserted"
    rows = await _rows(pool)
    assert len(rows) == 1
    assert rows[0]["available_count"] == 7
    assert rows[0]["originator_nation"] == "ATL"
    assert rows[0]["releasable_to"] == ["BDR"]


async def test_held_on_an_unlabelled_record_then_labelled_for_one_asset(pool):
    await _record(pool, "asset-a", None, None)
    assert await pool.execute(_write(5)) == "label_record_unlabelled"
    assert await pool.execute(_write(6)) == "label_record_unlabelled"
    assert [(r["available_count"], r["originator_nation"], r["releasable_to"])
            for r in await _rows(pool)] == [(6, None, [])]
    await _set_record(pool, "asset-a", "ATL", ["BDR"])
    assert await pool.execute(_write(8)) == "inserted"
    rows = await _rows(pool)
    assert [(r["available_count"], r["originator_nation"]) for r in rows] == [(8, "ATL")]


async def test_a_held_row_does_not_hold_another_asset(pool):
    await _record(pool, "asset-b", "ATL", None)
    assert await pool.execute(_write(5, asset="asset-a")) == "no_label_record"
    assert await pool.execute(_write(6, asset="asset-b")) == "inserted"
    rows = await _rows(pool)
    # asset-a's held row is stored hidden; asset-b's is written and visible.
    assert sorted((r["available_count"], r["originator_nation"]) for r in rows) == [
        (5, None), (6, "ATL")]
    assert [r["available_count"] for r in rows if r["originator_nation"]] == [6]


async def test_a_stored_row_is_held_then_refreshed_when_the_record_is_labelled_again(pool):
    await _record(pool, "asset-a", "ATL", ["BDR"])
    await pool.execute(_write(5))
    await _set_record(pool, "asset-a", None, None)
    assert await pool.execute(_write(9)) == "label_record_unlabelled"
    assert [r["available_count"] for r in await _rows(pool)] == [5]
    await _set_record(pool, "asset-a", "CND", ["BDR"])
    assert await pool.execute(_write(11)) == "inserted"
    rows = await _rows(pool)
    assert [(r["available_count"], r["originator_nation"]) for r in rows] == [(11, "CND")]
