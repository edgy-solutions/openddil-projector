"""C-3: the projector writes the label body cm-service now carries.

failure-episodes, asset-cm-state, CM tactical-events (via data) and
failure-episodes-withheld; the labelled append behind PROJECTOR_LABEL_APPEND.
The body below is invented.
"""
from __future__ import annotations

import base64
import json
import logging
import os
import uuid

import asyncpg
import pytest

import handlers.failure_episodes as fe
import persistence.postgres as pg
from handlers import get_handler
from handlers.failure_episodes import body_sha256, handle
from handlers.failure_episodes_withheld import handle as handle_withheld
from persistence.postgres import PostgresPool, Write
from tests.test_failure_episodes import FakePool, golden

BODY = {"policy": "urn:oid:1.3.6.1.4.1.32473.1", "v": 1,
        "dims": {"nation": {"author": "ATL", "release": []},
                 "data_rights_holder": ["H1"]}}
KEY = "lk2:" + "ab12cd34" * 8
POLICY = "urn:oid:1.3.6.1.4.1.32473.1"


def _member(body=BODY, key=KEY) -> dict:
    canon = json.dumps(body, sort_keys=True, separators=(",", ":"))
    return {"policy": POLICY, "v": 1, "key": key,
            "body": base64.b64encode(canon.encode()).decode()}


def _labelled_record(**member_over) -> dict:
    r = golden()
    r["label"] = {**_member(), **member_over}
    return r


async def _row(record: dict, pool: FakePool | None = None) -> dict:
    p = pool or FakePool()
    await handle("k", record, p)
    assert len(p.rows) == 1, list(p.withheld.values())
    return next(iter(p.rows.values()))


def _no_compile(*a, **k):
    raise AssertionError("compile_lk1 must not be reached")


# -- failure_episodes ---------------------------------------------------------

async def test_labelled_record_writes_carried_key_and_body_without_compiling(monkeypatch):
    monkeypatch.setattr(fe, "compile_lk1", _no_compile)
    p = FakePool()
    p.policy = "urn:oid:1.3.6.1.4.1.32473.2"
    row = await _row(_labelled_record(), p)
    assert row["label_key"] == KEY
    assert row["label"] == BODY
    assert p.policy_reads == 0


async def test_unlabelled_record_is_todays_row():
    row = await _row(golden())
    assert row["label_key"] is None and row["label"] is None


async def test_refused_key_is_written_with_no_body():
    row = await _row(_labelled_record(key="refused:x"))
    assert row["label_key"] == "refused:x" and row["label"] is None


async def test_undecodable_body_writes_the_sentinel():
    row = await _row(_labelled_record(body="!!not base64!!"))
    assert row["label_key"] == KEY
    assert row["label"] == {"undecodable": "base64"}


async def test_body_hash_covers_the_label():
    assert body_sha256(_labelled_record()) != body_sha256(golden())


async def test_late_label_on_a_stored_episode_is_a_conflict():
    p = FakePool()
    await handle("k", golden(), p)
    await handle("k", _labelled_record(), p)
    assert len(p.rows) == 1
    assert next(iter(p.rows.values()))["label_key"] is None


@pytest.mark.parametrize("field,reason", [
    ("originator_nation", "unlabelled"),
    ("releasable_to", "missing_releasable_to")])
async def test_labelled_record_missing_nation_pair_still_refuses(field, reason):
    r = _labelled_record()
    del r[field]
    p = FakePool()
    await handle("k", r, p)
    assert p.rows == {}
    assert [w["reason"] for w in p.withheld.values()] == [reason]


# -- failure_episodes_withheld ------------------------------------------------

async def test_withheld_keeps_a_label_inside_labels():
    p = FakePool()
    g = {"stage": "emit", "reason": "unlabelled", "asset_id": "a1",
         "discrepancy_id": "d1", "detected_at_ns": 1_700_000_000_000_000_000,
         "labels": {"originator_nation": "ATL", "releasable_to": [],
                    "label": _member()},
         "tier": {"edge_id": "e", "region_id": "r"}}
    await handle_withheld("a1", g, p)
    w = next(iter(p.withheld.values()))
    assert w["body"]["labels"]["label"] == _member()


# -- cm_state -----------------------------------------------------------------

def _cm_payload(**extra) -> dict:
    return {"asset_id": "asset-t-1", "edge_id": "edge-a", "region_id": "region-a",
            "originator_nation": "ATL", "releasable_to": [], "lifecycle": 2,
            "overall_status": 4, "as_of_ns": 1778738710276935936, **extra}


def test_cm_state_carries_the_top_level_label():
    row = get_handler("cm_state")("asset-t-1", _cm_payload(label=_member())).row
    assert row["label_key"] == KEY
    assert row["label"] == BODY


def test_cm_state_without_label_has_neither_column():
    row = get_handler("cm_state")("asset-t-1", _cm_payload()).row
    assert "label_key" not in row and "label" not in row


# -- CM tactical-events carry via data ----------------------------------------

def test_cm_tactical_event_carries_the_label_in_data():
    w = get_handler("tactical_events")("asset-t-1", {
        "id": "ce-1", "source": "/openddil/cm-service",
        "type": "openddil.cm.discrepancy", "subject": "asset-t-1",
        "time": "2026-11-07T03:00:00Z",
        "data": {"edge_id": "e", "region_id": "r", "originator_nation": "ATL",
                 "releasable_to": [], "label": _member()}})
    assert w is not None
    assert w.row["label_key"] == KEY and w.row["label"] == BODY


# -- the labelled append ------------------------------------------------------

# Copied from the unchanged code (test_persistence.py pins the same text).
TODAYS_SQL = (
    "WITH lab AS (SELECT originator_nation, releasable_to "
    'FROM "telemetry_latest_state" WHERE "asset_id" = $5), '
    'ins AS (INSERT INTO "tactical_events" ("id", "type", "subject", "data", '
    '"originator_nation", "releasable_to") '
    "SELECT $1, $2, $3, $4, lab.originator_nation, "
    "COALESCE(lab.releasable_to, '{}'::text[]) FROM lab "
    "WHERE COALESCE(lab.originator_nation, '') <> '' "
    'ON CONFLICT ("id") DO NOTHING RETURNING 1) '
    "SELECT (SELECT count(*) FROM lab) AS lab_rows, "
    "(SELECT count(*) FROM lab "
    "WHERE COALESCE(originator_nation, '') <> '') AS labelled_rows, "
    "(SELECT count(*) FROM ins) AS inserted_rows"
)


def _band_write(**over):
    kw = dict(
        table="tactical_events", mode="append", key_columns=["id"],
        row={"id": "ce-b1", "type": "openddil.element.band",
             "subject": "asset-a", "data": {"band": "amber"}},
        jsonb_columns={"data"}, labels_from_record="asset-a")
    kw.update(over)
    return Write(**kw)


def test_label_append_gate_off_sql_equals_todays_literal(monkeypatch):
    monkeypatch.setattr(pg, "PROJECTOR_LABEL_APPEND", False)
    assert PostgresPool.build_sql(_band_write()) == TODAYS_SQL


def test_label_append_gate_defaults_off():
    assert os.getenv("PROJECTOR_LABEL_APPEND", "") != "1" or pg.PROJECTOR_LABEL_APPEND


def test_label_append_gate_on_selects_and_inserts_the_label(monkeypatch):
    monkeypatch.setattr(pg, "PROJECTOR_LABEL_APPEND", True)
    sql = PostgresPool.build_sql(_band_write())
    assert "SELECT originator_nation, releasable_to, label_key, label " \
        'FROM "telemetry_latest_state"' in sql
    assert '"originator_nation", "releasable_to", "label_key", "label")' in sql
    assert "lab.label_key, lab.label FROM lab" in sql
    assert "WHERE COALESCE(lab.originator_nation, '') <> ''" in sql
    assert "lab_rows" in sql and "labelled_rows" in sql and "inserted_rows" in sql
    assert PostgresPool._bind_values(_band_write())[-1] == "asset-a"


@pytest.mark.parametrize("col", ["label_key", "label"])
def test_label_column_in_a_labelled_append_row_raises_when_gate_on(monkeypatch, col):
    row = {"id": "ce-b1", "subject": "asset-a", col: "x"}
    monkeypatch.setattr(pg, "PROJECTOR_LABEL_APPEND", True)
    with pytest.raises(ValueError):
        PostgresPool.build_sql(_band_write(row=row))
    monkeypatch.setattr(pg, "PROJECTOR_LABEL_APPEND", False)
    PostgresPool.build_sql(_band_write(row=row))


# -- nothing logged carries the label -----------------------------------------

async def test_nothing_logged_carries_the_label(caplog, monkeypatch):
    caplog.set_level(logging.DEBUG)
    monkeypatch.setattr(fe, "compile_lk1", _no_compile)
    await _row(_labelled_record())
    await _row(_labelled_record(body="!!bad!!"))
    await _row(_labelled_record(key="refused:x"))
    get_handler("cm_state")("asset-t-1", _cm_payload(label=_member()))
    text = caplog.text
    for secret in (_member()["body"], KEY, "ab12cd34", "H1"):
        assert secret not in text


# -- real Postgres (skipped without PROJECTOR_TEST_PG_DSN) --------------------

DSN = os.environ.get("PROJECTOR_TEST_PG_DSN")


async def test_labelled_append_copies_the_label_real_postgres(monkeypatch):
    if not DSN:
        if os.environ.get("CI"):
            pytest.fail("PROJECTOR_TEST_PG_DSN is unset under CI")
        pytest.skip("PROJECTOR_TEST_PG_DSN unset; real-Postgres case not run")
    monkeypatch.setattr(pg, "PROJECTOR_LABEL_APPEND", True)
    schema = f"carry_test_{uuid.uuid4().hex[:12]}"
    admin = await asyncpg.connect(DSN)
    await admin.execute(f'CREATE SCHEMA "{schema}"')
    sep = "&" if "?" in DSN else "?"
    p = PostgresPool(f"{DSN}{sep}search_path={schema}")
    await p.connect()
    try:
        async with p._pool.acquire() as conn:
            await conn.execute(
                'CREATE TABLE "telemetry_latest_state" (asset_id text PRIMARY KEY, '
                'originator_nation text NULL, releasable_to text[] NULL, '
                'label_key text NULL, label jsonb NULL)')
            await conn.execute(
                'CREATE TABLE "tactical_events" (id text PRIMARY KEY, '
                'edge_id text NOT NULL, region_id text NOT NULL, source text NOT NULL, '
                'type text NOT NULL, subject text NOT NULL, severity text NULL, '
                'time timestamptz NOT NULL, data jsonb NOT NULL, '
                'ingested_at timestamptz NOT NULL DEFAULT now(), '
                'originator_nation text NULL, releasable_to text[] NULL, '
                'label_key text NULL, label jsonb NULL)')
            await conn.execute(
                'INSERT INTO "telemetry_latest_state" VALUES ($1, $2, $3, $4, $5)',
                "asset-a", "ATL", [], KEY, json.dumps(BODY))
        w = get_handler("tactical_events")("asset-a", {
            "id": "ce-b1", "source": "/openddil/faust-edge",
            "type": "openddil.element.band", "subject": "asset-a",
            "time": "2026-11-07T03:00:00Z",
            "data": {"edge_id": "edge-a", "region_id": "region-a",
                     "originator_nation": "BDR", "band": "amber"}})
        assert await p.execute(w) == "inserted"
        async with p._pool.acquire() as conn:
            r = await conn.fetchrow(
                'SELECT label_key, label FROM "tactical_events"')
        assert r["label_key"] == KEY and json.loads(r["label"]) == BODY
    finally:
        await p.close()
        await admin.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await admin.close()
