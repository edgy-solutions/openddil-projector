"""`emitting` and `launcher_raised` against a REAL Postgres (ADR-0052 section 4).

The handler keeps the last observed value by leaving a column out of the
row, and that only works if the upsert really touches no column it was not
given. The row-shape tests in test_handlers.py cannot see that, so this
module runs the handler's own Write through `PostgresPool.execute` against
a throwaway table that holds the four columns.

DSN: PROJECTOR_TEST_PG_DSN. Unset locally: skipped. Unset under CI: FAILED,
because a skip there would read as green while checking nothing.
"""
from __future__ import annotations

import dataclasses
import os
import uuid
from datetime import datetime, timezone

import pytest

from handlers import get_handler
from persistence.postgres import PostgresPool

DSN = os.environ.get("PROJECTOR_TEST_PG_DSN")

_COLUMNS = ("asset_id", "emitting", "emitting_at", "launcher_raised",
            "launcher_raised_at", "updated_at")


def _require_dsn() -> str:
    if DSN:
        return DSN
    if os.environ.get("CI"):
        pytest.fail("PROJECTOR_TEST_PG_DSN is unset under CI; the observed "
                    "states would go unchecked")
    pytest.skip("PROJECTOR_TEST_PG_DSN unset; real-Postgres observed-state "
                "test not run")


@pytest.fixture
async def pool_and_table():
    pool = PostgresPool(_require_dsn())
    await pool.connect()
    table = f"observed_test_{uuid.uuid4().hex[:12]}"
    async with pool._pool.acquire() as conn:
        await conn.execute(
            f'CREATE TABLE "{table}" ('
            "asset_id text PRIMARY KEY, "
            "emitting boolean NULL, "
            "emitting_at timestamptz NULL, "
            "launcher_raised boolean NULL, "
            "launcher_raised_at timestamptz NULL, "
            "updated_at timestamptz NOT NULL)"
        )
    try:
        yield pool, table
    finally:
        async with pool._pool.acquire() as conn:
            await conn.execute(f'DROP TABLE IF EXISTS "{table}"')
        await pool.close()


async def _record(pool, table, op_state, sample_time):
    """Run one record through the handler and store what it asks for, cut
    down to the throwaway table's columns. The cut drops keys only: it
    never adds one the handler left out."""
    decoded = {
        "asset": {"asset_id": "A1"},
        "kinematics": {"position": {"wgs84": {
            "lat": {"value": 51.17, "unit": "deg"},
            "lon": {"value": 4.21, "unit": "deg"},
        }}},
        "operational_state": op_state,
        "provenance": {"edge_id": "edge-01", "region_id": "region-01",
                       "sample_time": sample_time},
    }
    write = get_handler("telemetry_latest")("A1", decoded)
    row = {k: v for k, v in write.row.items() if k in _COLUMNS}
    await pool.execute(dataclasses.replace(
        write, table=table, row=row, jsonb_columns=set(), revive=None))


async def _state(pool, table):
    async with pool._pool.acquire() as conn:
        r = await conn.fetchrow(
            f'SELECT emitting, emitting_at, launcher_raised, '
            f'launcher_raised_at FROM "{table}" WHERE asset_id = $1', "A1")
    return tuple(r)


def _at(hour):
    return datetime(2026, 12, 24, hour, 0, 0, tzinfo=timezone.utc)


async def test_a_record_without_a_state_leaves_the_stored_value_alone(pool_and_table):
    pool, table = pool_and_table
    # A first record that carries neither state: both stay NULL, not false.
    await _record(pool, table, {}, "2026-12-24T01:00:00Z")
    assert await _state(pool, table) == (None, None, None, None)
    # emitting observed true.
    await _record(pool, table, {"emitting": True}, "2026-12-24T02:00:00Z")
    assert await _state(pool, table) == (True, _at(2), None, None)
    # A later record without it keeps the value and its time.
    await _record(pool, table, {}, "2026-12-24T03:00:00Z")
    assert await _state(pool, table) == (True, _at(2), None, None)
    # The other state arriving does not touch this one.
    await _record(pool, table, {"launcher_raised": False}, "2026-12-24T04:00:00Z")
    assert await _state(pool, table) == (True, _at(2), False, _at(4))
    # An observed false replaces the true, with its own time.
    await _record(pool, table, {"emitting": False}, "2026-12-24T05:00:00Z")
    assert await _state(pool, table) == (False, _at(5), False, _at(4))
    # A value that is no boolean changes nothing.
    await _record(pool, table, {"emitting": "true", "launcher_raised": 1},
                  "2026-12-24T06:00:00Z")
    assert await _state(pool, table) == (False, _at(5), False, _at(4))
