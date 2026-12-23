"""The asset_cm_state as_of guard against a REAL Postgres.

The string tests pin the SQL text; only a server shows that the guarded
ON CONFLICT .. WHERE orders by the record's as_of: a newer record survives a
late older one, an equal as_of rewrites, a NULL stored as_of is taken over by
a dated record, and a record with no as_of never replaces a dated row.

The throwaway table has the columns the handler's row writes.

DSN: PROJECTOR_TEST_PG_DSN. Unset locally -> skipped. Unset under CI -> FAILED.
"""
from __future__ import annotations

import base64
import dataclasses
import json
import os
import uuid

import pytest

import main
from config import Mapping
from handlers import get_handler
from metrics import STALE_WRITE_DROPPED, UPSERTS
from persistence.postgres import PostgresPool

DSN = os.environ.get("PROJECTOR_TEST_PG_DSN")

NS = 1_000_000_000
T1, T2, T3 = 1_780_000_000 * NS, 1_780_000_100 * NS, 1_780_000_200 * NS

_JSONB = ("installed", "mod_status", "discrepancies", "manual_discrepancies",
          "label")
_TIMESTAMPTZ = ("as_of", "updated_at", "last_observed_at")


def _require_dsn() -> str:
    if DSN:
        return DSN
    if os.environ.get("CI"):
        pytest.fail("PROJECTOR_TEST_PG_DSN is unset under CI; the cm_state "
                    "guard would go unchecked")
    pytest.skip("PROJECTOR_TEST_PG_DSN unset; real-Postgres cm_state guard "
                "test not run")


def _label(**body):
    raw = json.dumps(body, sort_keys=True).encode()
    return {"key": "k1", "body": base64.b64encode(raw).decode()}


def _rec(as_of_ns=T1, **over):
    rec = {"asset_id": "A1", "edge_id": "edge-1", "region_id": "r1",
           "baseline_id": "B1", "lifecycle": 2, "overall_status": 1,
           "as_of_ns": as_of_ns}
    if as_of_ns is None:
        del rec["as_of_ns"]
    rec.update(over)
    return rec


def _write(record, table):
    write = get_handler("cm_state")("A1", record)
    assert write is not None
    return dataclasses.replace(write, table=table)


def _columns_ddl() -> str:
    # Built from the keys the handler writes for a fully labelled record.
    row = get_handler("cm_state")("A1", _rec(
        originator_nation="BDR", releasable_to=["ATL"],
        label=_label(n="X"))).row
    cols = []
    for name in row:
        if name == "asset_id":
            cols.append("asset_id text PRIMARY KEY")
        elif name in _TIMESTAMPTZ:
            cols.append(f"{name} timestamptz NULL")
        elif name in _JSONB:
            cols.append(f"{name} jsonb NULL")
        elif name == "releasable_to":
            cols.append("releasable_to text[] NULL")
        else:
            cols.append(f"{name} text NULL")
    return ", ".join(cols)


@pytest.fixture
async def pool_and_table():
    pool = PostgresPool(_require_dsn())
    await pool.connect()
    table = f"cm_state_guard_test_{uuid.uuid4().hex[:12]}"
    async with pool._pool.acquire() as conn:
        await conn.execute(f'CREATE TABLE "{table}" ({_columns_ddl()})')
    try:
        yield pool, table
    finally:
        async with pool._pool.acquire() as conn:
            await conn.execute(f'DROP TABLE IF EXISTS "{table}"')
        await pool.close()


async def _put(pool, table, record):
    await pool.execute(_write(record, table))


async def _row(pool, table):
    async with pool._pool.acquire() as conn:
        rows = await conn.fetch(f'SELECT * FROM "{table}"')
    assert len(rows) == 1
    return rows[0]


def _ns(row):
    return int(row["as_of"].timestamp() * NS)


async def test_older_record_after_a_newer_one_is_ignored(pool_and_table):
    pool, table = pool_and_table
    await _put(pool, table, _rec(T2, overall_status=4))
    await _put(pool, table, _rec(T1, overall_status=1))
    row = await _row(pool, table)
    assert _ns(row) == T2
    assert row["overall_status"] == "CONFIG_STATUS_NOT_MISSION_CAPABLE"


async def test_newer_record_after_an_older_one_applies(pool_and_table):
    pool, table = pool_and_table
    await _put(pool, table, _rec(T1, overall_status=1))
    await _put(pool, table, _rec(T2, overall_status=4))
    row = await _row(pool, table)
    assert _ns(row) == T2
    assert row["overall_status"] == "CONFIG_STATUS_NOT_MISSION_CAPABLE"


async def test_equal_as_of_rewrites(pool_and_table):
    pool, table = pool_and_table
    await _put(pool, table, _rec(T1, baseline_id="B1"))
    await _put(pool, table, _rec(T1, baseline_id="B2"))
    row = await _row(pool, table)
    assert (_ns(row), row["baseline_id"]) == (T1, "B2")


async def test_dated_record_replaces_a_null_as_of(pool_and_table):
    pool, table = pool_and_table
    await _put(pool, table, _rec(None, baseline_id="B1"))
    assert (await _row(pool, table))["as_of"] is None
    await _put(pool, table, _rec(T1, baseline_id="B2"))
    row = await _row(pool, table)
    assert (_ns(row), row["baseline_id"]) == (T1, "B2")


async def test_record_with_no_as_of_leaves_a_dated_row(pool_and_table):
    pool, table = pool_and_table
    await _put(pool, table, _rec(T1, baseline_id="B1"))
    await _put(pool, table, _rec(None, baseline_id="B2"))
    row = await _row(pool, table)
    assert (_ns(row), row["baseline_id"]) == (T1, "B1")


async def test_newer_labels_survive_an_older_record(pool_and_table):
    pool, table = pool_and_table
    await _put(pool, table, _rec(
        T2, originator_nation="BDR", releasable_to=["ATL"],
        label=_label(n="NEW")))
    await _put(pool, table, _rec(
        T1, originator_nation="ATL", releasable_to=["BDR"],
        label=_label(n="OLD")))
    row = await _row(pool, table)
    assert row["originator_nation"] == "BDR"
    assert list(row["releasable_to"]) == ["ATL"]
    assert json.loads(row["label"]) == {"n": "NEW"}


# -- the drop is counted through the real _persist path ----------------------

def _stale(table):
    return STALE_WRITE_DROPPED.labels(table=table)._value.get()


def _upserts(table):
    return UPSERTS.labels(table=table)._value.get()


def _worker(pool, table):
    handler = get_handler("cm_state")
    worker = main.ConsumerWorker.__new__(main.ConsumerWorker)
    worker.mapping = Mapping(
        topic="t", handler="cm_state", table=table, consumer_group="g",
        decode_as="json", mode="upsert")
    worker._pool = pool
    worker._handler = lambda key, decoded: dataclasses.replace(
        handler(key, decoded), table=table)
    worker._decode = lambda raw: raw
    return worker


class _Msg:
    def __init__(self, value):
        self._value = value

    def value(self):
        return self._value

    def key(self):
        return b"A1"


async def _persist(pool, table, record):
    await _worker(pool, table)._persist(_Msg(record))


async def test_older_record_is_counted_and_row_keeps_newer_values(pool_and_table):
    pool, table = pool_and_table
    await _persist(pool, table, _rec(T2, overall_status=4))
    before = _stale(table)
    await _persist(pool, table, _rec(T1, overall_status=1))
    assert _stale(table) == before + 1
    row = await _row(pool, table)
    assert _ns(row) == T2
    assert row["overall_status"] == "CONFIG_STATUS_NOT_MISSION_CAPABLE"


async def test_record_with_no_as_of_against_a_dated_row_is_counted(pool_and_table):
    pool, table = pool_and_table
    await _persist(pool, table, _rec(T1))
    before = _stale(table)
    await _persist(pool, table, _rec(None, baseline_id="B2"))
    assert _stale(table) == before + 1


async def test_equal_as_of_is_an_upsert_and_not_counted(pool_and_table):
    pool, table = pool_and_table
    await _persist(pool, table, _rec(T1))
    stale, ups = _stale(table), _upserts(table)
    await _persist(pool, table, _rec(T1, baseline_id="B2"))
    assert _stale(table) == stale
    assert _upserts(table) == ups + 1


async def test_execute_returns_one_for_written_and_zero_for_dropped(pool_and_table):
    pool, table = pool_and_table
    assert await pool.execute(_write(_rec(T2), table)) == 1
    assert await pool.execute(_write(_rec(T3), table)) == 1
    assert await pool.execute(_write(_rec(T1), table)) == 0
