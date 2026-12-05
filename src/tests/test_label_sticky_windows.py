"""Ruled 4 December: the projector keeps a window's label body unless the
nation changes (cm-service's rule: a body is cleared only when the nation
changes). Element windows and asset windows upsert one row; a window that
carries no body must not strip the stored one. The bodies below are invented.
"""
from __future__ import annotations

import base64
import dataclasses
import json
import logging
import os
import uuid

import asyncpg
import pytest

import persistence.postgres as pg
from handlers import telemetry_windows
from persistence.postgres import PostgresPool, Revive, Write

POLICY = "urn:oid:1.3.6.1.4.1.32473.1"
KEY = "lk2:" + "ab" * 32
BODY = {"policy": POLICY, "v": 1,
        "dims": {"nation": {"author": "ATL", "release": []},
                 "data_rights_holder": ["H1"]}}
_CANON = json.dumps(BODY, sort_keys=True, separators=(",", ":"))
LABEL = {"policy": POLICY, "v": 1, "key": KEY,
         "body": base64.b64encode(_CANON.encode()).decode()}
BODY2 = {**BODY, "dims": {"nation": {"author": "BDR", "release": []},
                          "data_rights_holder": ["H1"]}}
_CANON2 = json.dumps(BODY2, sort_keys=True, separators=(",", ":"))
KEY2 = "lk2:" + "cd" * 32
LABEL2 = {"policy": POLICY, "v": 1, "key": KEY2,
          "body": base64.b64encode(_CANON2.encode()).decode()}

CASE = ('"label_key" = CASE WHEN "asset_telemetry_windows"."originator_nation" '
        'IS DISTINCT FROM EXCLUDED."originator_nation" THEN NULL '
        'ELSE "asset_telemetry_windows"."label_key" END, '
        '"label" = CASE WHEN "asset_telemetry_windows"."originator_nation" '
        'IS DISTINCT FROM EXCLUDED."originator_nation" THEN NULL '
        'ELSE "asset_telemetry_windows"."label" END')

TODAYS_SQL = (
    'INSERT INTO "asset_telemetry_windows" ("asset_id", "edge_id", "region_id", '
    '"platform_variant", "fluid_trends", "consumable_trends", '
    '"component_wear_trends", "window_duration_seconds", "sample_count", '
    '"element_rollup", "computed_at", "updated_at", "originator_nation", '
    '"releasable_to") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, '
    '$13, $14) ON CONFLICT ("asset_id") DO UPDATE SET '
    '"edge_id" = EXCLUDED."edge_id", "region_id" = EXCLUDED."region_id", '
    '"platform_variant" = EXCLUDED."platform_variant", '
    '"fluid_trends" = EXCLUDED."fluid_trends", '
    '"consumable_trends" = EXCLUDED."consumable_trends", '
    '"component_wear_trends" = EXCLUDED."component_wear_trends", '
    '"window_duration_seconds" = EXCLUDED."window_duration_seconds", '
    '"sample_count" = EXCLUDED."sample_count", '
    '"element_rollup" = EXCLUDED."element_rollup", '
    '"computed_at" = EXCLUDED."computed_at", '
    '"updated_at" = EXCLUDED."updated_at", '
    '"originator_nation" = EXCLUDED."originator_nation", '
    '"releasable_to" = EXCLUDED."releasable_to"')


def _window(**prov) -> dict:
    return {"asset_id": "asset-t-0001", "window": {"sample_count": 3},
            "provenance": {"edge_id": "edge-a", "region_id": "region-a", **prov}}


def _write(nation="ATL", label=None, **over) -> Write:
    prov = {}
    if nation:
        prov.update(originator_nation=nation, releasable_to=[])
    if label is not None:
        prov["label"] = label
    w = telemetry_windows.handle("asset-t-0001", _window(**prov))
    return dataclasses.replace(w, **over) if over else w


def _plain(w: Write) -> Write:
    return dataclasses.replace(w, sticky_label=False)


def _binds(w: Write) -> list:
    vals = PostgresPool._bind_values(w)
    # updated_at is a clock read; compare the rest.
    return [v for v in vals if not hasattr(v, "isoformat")]


@pytest.fixture
def on(monkeypatch):
    monkeypatch.setattr(pg, "PROJECTOR_LABEL_STICKY", True)


@pytest.fixture
def off(monkeypatch):
    monkeypatch.setattr(pg, "PROJECTOR_LABEL_STICKY", False)


def test_the_handler_sets_sticky_label():
    assert _write().sticky_label is True


def test_switch_off_sql_is_todays(off):
    w = _write()
    assert PostgresPool.build_sql(w) == PostgresPool.build_sql(_plain(w))
    assert PostgresPool.build_sql(w) == TODAYS_SQL


def test_switch_on_nation_and_no_body_adds_the_case(on):
    w = _write()
    sql = PostgresPool.build_sql(w)
    assert sql.endswith(", " + CASE)
    assert sql.startswith(TODAYS_SQL)
    assert _binds(w) == _binds(_plain(w))


def test_switch_on_row_with_a_body_is_plain(on):
    w = _write(label=LABEL)
    assert w.row["label_key"] == KEY
    sql = PostgresPool.build_sql(w)
    assert "CASE" not in sql
    assert '"label_key" = EXCLUDED."label_key"' in sql
    assert '"label" = EXCLUDED."label"' in sql
    assert sql == PostgresPool.build_sql(_plain(w))


def test_switch_on_refused_key_is_plain(on):
    refused = {"policy": POLICY, "v": 1, "key": "refused:value_out_of_vocabulary"}
    w = _write(label=refused)
    assert w.row["label_key"].startswith("refused:") and w.row["label"] is None
    sql = PostgresPool.build_sql(w)
    assert "CASE" not in sql
    assert sql == PostgresPool.build_sql(_plain(w))


def test_switch_on_no_nation_is_plain(on):
    w = _write(nation=None)
    assert "originator_nation" not in w.row
    assert "CASE" not in PostgresPool.build_sql(w)
    assert PostgresPool.build_sql(w) == PostgresPool.build_sql(_plain(w))


@pytest.mark.parametrize("mode", ["append", "update"])
@pytest.mark.parametrize("state", [True, False])
def test_sticky_label_outside_upsert_raises(monkeypatch, mode, state):
    monkeypatch.setattr(pg, "PROJECTOR_LABEL_STICKY", state)
    w = Write(table="t", mode=mode, key_columns=["id"],
              row={"id": "x", "originator_nation": "ATL"}, sticky_label=True)
    with pytest.raises(ValueError):
        PostgresPool.build_sql(w)


def test_revive_and_sticky_together(on):
    w = Write(table="t", mode="upsert", key_columns=["id"],
              row={"id": "x", "seen_at": "s", "originator_nation": "ATL"},
              revive=Revive(column="status", from_values=("gone",),
                            to_value="live", at_column="revived_at",
                            at_from="seen_at"),
              sticky_label=True)
    sql = PostgresPool.build_sql(w)
    assert '"revived_at" = CASE' in sql
    assert '"label_key" = CASE WHEN "t"."originator_nation" IS DISTINCT FROM' in sql
    assert sql.index('"revived_at" = CASE') < sql.index('"label_key" = CASE')
    assert PostgresPool._bind_values(w) == PostgresPool._bind_values(
        dataclasses.replace(w, sticky_label=False))


def test_nothing_logged_carries_the_label(caplog, on):
    caplog.set_level(logging.DEBUG)
    for lab in (LABEL, None):
        PostgresPool.build_sql(_write(label=lab))
        PostgresPool._bind_values(_write(label=lab))
    text = caplog.text
    for secret in (LABEL["body"], KEY, "ab" * 32, "H1"):
        assert secret not in text


# -- real Postgres (skipped without PROJECTOR_TEST_PG_DSN) --------------------

DSN = os.environ.get("PROJECTOR_TEST_PG_DSN")

_DDL = (
    'CREATE TABLE "asset_telemetry_windows" (asset_id text PRIMARY KEY, '
    'edge_id text NULL, region_id text NULL, platform_variant text NULL, '
    'fluid_trends jsonb NULL, consumable_trends jsonb NULL, '
    'component_wear_trends jsonb NULL, window_duration_seconds double precision NULL, '
    'sample_count integer NULL, element_rollup jsonb NULL, '
    'computed_at timestamptz NULL, updated_at timestamptz NULL, '
    'originator_nation text NULL, releasable_to text[] NULL, '
    'label_key text NULL, label jsonb NULL)')


async def test_sticky_label_real_postgres(monkeypatch):
    if not DSN:
        if os.environ.get("CI"):
            pytest.fail("PROJECTOR_TEST_PG_DSN is unset under CI")
        pytest.skip("PROJECTOR_TEST_PG_DSN unset; real-Postgres case not run")
    monkeypatch.setattr(pg, "PROJECTOR_LABEL_STICKY", True)
    schema = f"sticky_test_{uuid.uuid4().hex[:12]}"
    admin = await asyncpg.connect(DSN)
    await admin.execute(f'CREATE SCHEMA "{schema}"')
    sep = "&" if "?" in DSN else "?"
    p = PostgresPool(f"{DSN}{sep}search_path={schema}")
    await p.connect()

    async def stored():
        async with p._pool.acquire() as conn:
            r = await conn.fetchrow(
                'SELECT originator_nation, label_key, label '
                'FROM "asset_telemetry_windows"')
        return (r["originator_nation"], r["label_key"],
                json.loads(r["label"]) if r["label"] is not None else None)

    try:
        async with p._pool.acquire() as conn:
            await conn.execute(_DDL)
        await p.execute(_write("ATL", LABEL))
        assert await stored() == ("ATL", KEY, BODY)
        await p.execute(_write("ATL"))
        assert await stored() == ("ATL", KEY, BODY)
        await p.execute(_write("BDR"))
        assert await stored() == ("BDR", None, None)
        await p.execute(_write("BDR", LABEL2))
        assert await stored() == ("BDR", KEY2, BODY2)
        await p.execute(_write(None))
        assert await stored() == ("BDR", KEY2, BODY2)
    finally:
        await p.close()
        await admin.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await admin.close()
