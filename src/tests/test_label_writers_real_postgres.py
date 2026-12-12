"""Label body on element rows and munition_track rows, against a REAL Postgres.

Element rows copy the asset's label (telemetry_latest_state); track rows copy
their launch row's label, are withheld with 'refused:launch_absent' while no
launch row exists, and are released when it arrives (the effector_launch
handler's join, the next track write, or the sweep's heal).

Schema: throwaway tables created here, the column lists these writers use,
with the `label_key` and `label` columns of stack migration
20261121000000_label_key_compat_columns.sql. The stack's `label_key_stamp`
trigger (20261202000000_label_body_verify.sql) is NOT installed, so these
tests assert on what the projector writes. In a store with the trigger, a
row written with label NULL and label_key NULL is keyed from its nation
columns; that behaviour is checked only end to end.

DSN: PROJECTOR_TEST_PG_DSN. Unset locally -> skipped. Unset under CI -> FAILED.
"""
from __future__ import annotations

import base64
import json
import os
import uuid
from datetime import datetime, timedelta, timezone

import asyncpg
import pytest

from handlers import effector_launch
from persistence import Write
from persistence.postgres import ELEMENT_STATE_COLUMNS, PostgresPool

DSN = os.environ.get("PROJECTOR_TEST_PG_DSN")
T0 = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
MUN = "dis:1:1:7001"
LAUNCHER = "dis:1:58:2001"
BODY = {"dims": {"nation": "ATL"}}
KEY = "lk1:test-key"
ABSENT = "refused:launch_absent"


def _require_dsn() -> str:
    if DSN:
        return DSN
    if os.environ.get("CI"):
        pytest.fail("PROJECTOR_TEST_PG_DSN is unset under CI; the label writers "
                    "would go unchecked")
    pytest.skip("PROJECTOR_TEST_PG_DSN unset; real-Postgres label writer tests not run")


@pytest.fixture
async def pool():
    dsn = _require_dsn()
    schema = f"lw_test_{uuid.uuid4().hex[:12]}"
    admin = await asyncpg.connect(dsn)
    await admin.execute(f'CREATE SCHEMA "{schema}"')
    sep = "&" if "?" in dsn else "?"
    p = PostgresPool(f"{dsn}{sep}search_path={schema}")
    await p.connect()
    lab = "label_key text NULL, label jsonb NULL"
    async with p._pool.acquire() as conn:
        await conn.execute(
            'CREATE TABLE "telemetry_latest_state" (asset_id text PRIMARY KEY, '
            f'originator_nation text NULL, releasable_to text[] NULL, {lab})')
        await conn.execute(
            'CREATE TABLE "asset_element_telemetry" (asset_id text PRIMARY KEY, '
            'platform_variant text NULL, profile_name text NULL, '
            'operational jsonb NULL, observed_at timestamptz NULL, '
            'updated_at timestamptz NULL, originator_nation text NULL, '
            f'releasable_to text[] NULL, {lab})')
        await conn.execute(
            'CREATE TABLE "asset_element_state" (asset_id text NOT NULL, '
            'element_path text NOT NULL, parent_path text NULL, depth int NULL, '
            'layer_name text NULL, health double precision NULL, '
            'health_band text NULL, temp_c double precision NULL, '
            'load_pct double precision NULL, tx_active boolean NULL, '
            'rx_active boolean NULL, moved_by text NULL, value_changes int NULL, '
            'subtree_changes int NULL, subtree_changes_window int NULL, '
            'observed_at timestamptz NULL, updated_at timestamptz NULL, '
            'originator_nation text NULL, releasable_to text[] NULL, '
            f'provenance jsonb NULL, {lab}, PRIMARY KEY (asset_id, element_path))')
        await conn.execute(
            'CREATE TABLE "effector_launch" (event_urn text PRIMARY KEY, '
            'launcher_asset_id text NOT NULL, munition_asset_id text NULL, '
            'munition_type text NOT NULL, quantity int NOT NULL, '
            'target_asset_id text NULL, launched_at timestamptz NOT NULL, '
            'terminal_state text NULL, detonation_result int NULL, '
            'terminated_at timestamptz NULL, late_terminal boolean NOT NULL DEFAULT false, '
            'edge_id text NULL, region_id text NULL, originator_nation text NULL, '
            'releasable_to text[] NULL, updated_at timestamptz NOT NULL DEFAULT now(), '
            f'{lab})')
        await conn.execute(
            'CREATE TABLE "munition_track" ('
            'munition_asset_id text PRIMARY KEY, launcher_asset_id text NULL, '
            'event_urn text NULL, munition_type text NOT NULL, '
            'ecef_x double precision NOT NULL, ecef_y double precision NOT NULL, '
            'ecef_z double precision NOT NULL, first_seen_at timestamptz NOT NULL, '
            'last_sample_at timestamptz NOT NULL, last_heard_at timestamptz NOT NULL, '
            'terminal_state text NULL, detonation_result int NULL, '
            'terminated_at timestamptz NULL, late_terminal boolean NOT NULL DEFAULT false, '
            'edge_id text NULL, region_id text NULL, originator_nation text NULL, '
            'releasable_to text[] NULL, updated_at timestamptz NOT NULL DEFAULT now(), '
            f'trail_ecef double precision[] NULL, {lab})')
    try:
        yield p
    finally:
        await p.close()
        await admin.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await admin.close()


# -- element rows (Change A) --------------------------------------------------

async def _asset(pool, asset_id="A1", *, nation="ATL", label=None, key=None):
    async with pool._pool.acquire() as conn:
        await conn.execute(
            'INSERT INTO "telemetry_latest_state" (asset_id, originator_nation, '
            'releasable_to, label, label_key) VALUES ($1, $2, $3, $4::jsonb, $5) '
            'ON CONFLICT (asset_id) DO UPDATE SET originator_nation = $2, '
            'releasable_to = $3, label = $4::jsonb, label_key = $5',
            asset_id, nation, ["BDR"],
            None if label is None else json.dumps(label), key)


def _element_row(asset_id, path, labels):
    row = {c: None for c in ELEMENT_STATE_COLUMNS}
    row.update(asset_id=asset_id, element_path=path, depth=0, layer_name="UNIT",
               observed_at=T0, updated_at=T0, provenance={"edge_id": "e"},
               originator_nation=labels.get("originator_nation"),
               releasable_to=labels.get("releasable_to"),
               label=labels.get("label"), label_key=labels.get("label_key"))
    return row


async def _elements(pool, asset_id="A1"):
    async with pool._pool.acquire() as conn:
        recs = await conn.fetch(
            'SELECT element_path, originator_nation, label, label_key '
            'FROM "asset_element_state" WHERE asset_id = $1 ORDER BY element_path',
            asset_id)
    return [(r["element_path"], r["originator_nation"],
             None if r["label"] is None else json.loads(r["label"]),
             r["label_key"]) for r in recs]


async def _stale_rows(pool, *, label, key):
    """Two element rows stamped under an older label, as before a restamp."""
    old = {"originator_nation": "OLD", "releasable_to": [], "label": label,
           "label_key": key}
    await pool.write_element_state(
        None, [_element_row("A1", "U", old), _element_row("A1", "U/A", old)])


async def test_restamp_copies_the_asset_label_body(pool):
    await _stale_rows(pool, label=None, key=None)
    await _asset(pool, label=BODY, key=KEY)
    labels = await pool.fetch_asset_labels("A1")
    assert labels["label"] == BODY and labels["label_key"] == KEY
    await pool.write_element_state(
        Write(table="asset_element_telemetry", mode="upsert",
              key_columns=["asset_id"],
              row={"asset_id": "A1", "updated_at": T0, **labels},
              jsonb_columns={"label"}),
        [_element_row("A1", "U/A/T", labels)], restamp_labels=labels)
    assert await _elements(pool) == [
        ("U", "ATL", BODY, KEY), ("U/A", "ATL", BODY, KEY),
        ("U/A/T", "ATL", BODY, KEY)]
    async with pool._pool.acquire() as conn:
        t = await conn.fetchrow(
            'SELECT label, label_key FROM "asset_element_telemetry"')
    assert json.loads(t["label"]) == BODY and t["label_key"] == KEY


async def test_restamp_with_no_body_writes_null_label_and_null_key(pool):
    await _stale_rows(pool, label=BODY, key=KEY)
    await _asset(pool, label=None, key=None)
    labels = await pool.fetch_asset_labels("A1")
    assert labels["label"] is None and labels["label_key"] is None
    await pool.write_element_state(
        None, [_element_row("A1", "U/A/T", labels)], restamp_labels=labels)
    assert await _elements(pool) == [("U", "ATL", None, None),
                                     ("U/A", "ATL", None, None),
                                     ("U/A/T", "ATL", None, None)]


async def test_restamp_of_a_refused_asset_carries_the_refused_key(pool):
    await _stale_rows(pool, label=BODY, key=KEY)
    await _asset(pool, label=None, key="refused:label_body_absent")
    labels = await pool.fetch_asset_labels("A1")
    await pool.write_element_state(
        None, [_element_row("A1", "U/A/T", labels)], restamp_labels=labels)
    assert await _elements(pool) == [
        ("U", "ATL", None, "refused:label_body_absent"),
        ("U/A", "ATL", None, "refused:label_body_absent"),
        ("U/A/T", "ATL", None, "refused:label_body_absent")]


async def test_unlabelled_asset_record_still_reads_as_empty(pool):
    await _asset(pool, nation="")
    assert await pool.fetch_asset_labels("A1") == {}
    assert await pool.fetch_asset_labels("nobody") is None


# -- track rows (Changes B and C) ---------------------------------------------

async def _sample(pool, t=T0, urn=MUN):
    return await pool.upsert_munition_track(
        munition_asset_id=urn, munition_type="2.9.225.2.1.1.0",
        ecef=(1.0, 2.0, 3.0), sample_time=t, edge_id="edge-01",
        region_id="region-01", now=t)


async def _launch_row(pool, *, urn=MUN, event="dis-event:1:58:1", label=None,
                      key=None):
    """The launch row only; no join is called."""
    async with pool._pool.acquire() as conn:
        await conn.execute(
            'INSERT INTO "effector_launch" (event_urn, launcher_asset_id, '
            'munition_asset_id, munition_type, quantity, launched_at, edge_id, '
            'region_id, originator_nation, releasable_to, label, label_key) '
            'VALUES ($1, $2, $3, $4, 1, $5, $6, $7, $8, $9, $10::jsonb, $11)',
            event, LAUNCHER, urn, "2.9.225.2.1.1.0", T0 - timedelta(seconds=1),
            "edge-fire", "region-fire", "ATL", ["BDR"],
            None if label is None else json.dumps(label), key)


async def _track(pool, urn=MUN):
    async with pool._pool.acquire() as conn:
        r = dict(await conn.fetchrow(
            'SELECT * FROM "munition_track" WHERE munition_asset_id = $1', urn))
    r["label"] = None if r["label"] is None else json.loads(r["label"])
    return r


def _fire(*, label=None, key=None, urn=MUN, event="dis-event:1:58:1"):
    prov = {"edge_id": "edge-fire", "region_id": "region-fire",
            "originator_nation": "ATL", "releasable_to": ["BDR"]}
    if key is not None:
        prov["label"] = {"key": key}
        if label is not None:
            prov["label"]["body"] = base64.b64encode(
                json.dumps(label).encode()).decode()
    return {"event_urn": event, "launcher_urn": LAUNCHER, "munition_urn": urn,
            "munition_type": {"kind": 2, "domain": 9, "country": 225,
                              "category": 2, "subcategory": 1, "specific": 1,
                              "extra": 0},
            "quantity": 1, "provenance": prov,
            "ingest_timestamp": T0.isoformat()}


async def _admit_launcher(pool):
    await _asset(pool, asset_id=LAUNCHER, label=BODY, key=KEY)


async def test_track_after_its_launch_row_takes_its_label(pool):
    await _launch_row(pool, label=BODY, key=KEY)
    assert await _sample(pool) == ("inserted", True)
    r = await _track(pool)
    assert r["label"] == BODY and r["label_key"] == KEY


async def test_track_before_its_launch_row_is_withheld(pool):
    assert await _sample(pool) == ("inserted", False)
    r = await _track(pool)
    assert r["label"] is None and r["label_key"] == ABSENT
    assert r["launcher_asset_id"] is None and r["originator_nation"] is None


async def test_late_launch_through_the_handler_releases_the_track(pool):
    await _admit_launcher(pool)
    await _sample(pool)
    assert (await _track(pool))["label_key"] == ABSENT
    await effector_launch._handle_fire(_fire(label=BODY, key=KEY), pool)
    r = await _track(pool)
    assert r["label"] == BODY and r["label_key"] == KEY
    assert r["launcher_asset_id"] == LAUNCHER


async def test_late_launch_through_the_sweep_releases_the_track(pool):
    await _sample(pool)
    await _launch_row(pool, label=BODY, key=KEY)
    assert (await _track(pool))["label_key"] == ABSENT
    assert await pool.heal_munition_track_launchers(now=T0) == 1
    r = await _track(pool)
    assert r["label"] == BODY and r["label_key"] == KEY


async def test_next_track_write_releases_a_withheld_track(pool):
    await _sample(pool)
    await _launch_row(pool, label=BODY, key=KEY)
    assert await _sample(pool, T0 + timedelta(seconds=1)) == ("updated", True)
    r = await _track(pool)
    assert r["label"] == BODY and r["label_key"] == KEY


async def test_a_second_write_before_the_launch_row_stays_withheld(pool):
    await _sample(pool)
    assert await _sample(pool, T0 + timedelta(seconds=1)) == ("updated", False)
    assert await _sample(pool, T0 - timedelta(seconds=5)) == ("stale", False)
    assert await pool.heal_munition_track_launchers(now=T0) == 0
    r = await _track(pool)
    assert r["label"] is None and r["label_key"] == ABSENT


async def test_launch_row_with_no_body_releases_to_null_label_and_key(pool):
    await _sample(pool)
    await _launch_row(pool, label=None, key=None)
    assert await pool.heal_munition_track_launchers(now=T0) == 1
    r = await _track(pool)
    # NULL/NULL is what the projector writes; the store's trigger then keys
    # the row from the nation columns copied beside it.
    assert r["label"] is None and r["label_key"] is None
    assert r["originator_nation"] == "ATL" and r["releasable_to"] == ["BDR"]


async def test_launch_row_refused_hands_its_own_refused_key_on(pool):
    await _sample(pool)
    await _launch_row(pool, label=None, key="refused:label_body_absent")
    assert await pool.heal_munition_track_launchers(now=T0) == 1
    r = await _track(pool)
    assert r["label"] is None and r["label_key"] == "refused:label_body_absent"


async def test_a_track_refused_for_another_reason_is_not_released(pool):
    await _sample(pool)
    async with pool._pool.acquire() as conn:
        await conn.execute(
            'UPDATE "munition_track" SET label_key = $2 WHERE munition_asset_id = $1',
            MUN, "refused:label_body_absent")
    await _launch_row(pool, label=BODY, key=KEY)
    assert await pool.join_munition_track_launcher(
        munition_asset_id=MUN, launcher_asset_id=LAUNCHER,
        event_urn="dis-event:1:58:1", edge_id="edge-fire",
        region_id="region-fire", originator_nation="ATL",
        releasable_to=["BDR"], now=T0, label=BODY, label_key=KEY) == 1
    r = await _track(pool)
    assert r["label"] is None and r["label_key"] == "refused:label_body_absent"
    # The sweep's heal and the next write leave it as well.
    await _sample(pool, T0 + timedelta(seconds=1))
    r = await _track(pool)
    assert r["label"] is None and r["label_key"] == "refused:label_body_absent"


async def test_a_released_track_is_never_withheld_again(pool):
    await _launch_row(pool, label=BODY, key=KEY)
    await _sample(pool)
    await _sample(pool, T0 + timedelta(seconds=1))
    r = await _track(pool)
    assert r["label"] == BODY and r["label_key"] == KEY


# -- every label switch off: what a viewer reads -------------------------------

def _viewer_predicate(nations):
    """The gateway's nation filter (openddil-demo gateway/pep.py,
    policy_predicate), which is the whole read rule while labels are off."""
    lst = ", ".join(f"'{n}'" for n in nations)
    return (f"(originator_nation IS NOT NULL AND originator_nation IN ({lst}))"
            f" OR (releasable_to IS NOT NULL AND releasable_to && ARRAY[{lst}]::text[])")


async def _viewer_reads(pool, nations):
    async with pool._pool.acquire() as conn:
        rows = await conn.fetch(
            'SELECT * FROM "munition_track" WHERE ' + _viewer_predicate(nations)
            + ' ORDER BY munition_asset_id')
    return [dict(r) for r in rows]


async def test_switches_off_a_viewer_reads_what_it_read_before(pool, monkeypatch):
    """Both projector switches off and no label on any launch row. The rows
    and columns each viewer reads are the ones the parent commit (d57368b)
    wrote for the same writes; the expected values below were taken from a
    run of that commit against a real Postgres. The withheld key sits only on
    rows with no nation pair, which the filter serves to nobody."""
    import persistence.postgres as pg
    monkeypatch.setattr(pg, "PROJECTOR_LABEL_APPEND", False)
    monkeypatch.setattr(pg, "PROJECTOR_LABEL_STICKY", False)
    s1 = timedelta(seconds=1)

    def joined(urn, event, last, updated):
        return {
            "munition_asset_id": urn, "launcher_asset_id": LAUNCHER,
            "event_urn": event, "munition_type": "2.9.225.2.1.1.0",
            "ecef_x": 1.0, "ecef_y": 2.0, "ecef_z": 3.0, "first_seen_at": T0,
            "last_sample_at": last, "last_heard_at": last,
            "terminal_state": None, "detonation_result": None,
            "terminated_at": None, "late_terminal": False,
            "edge_id": "edge-fire", "region_id": "region-fire",
            "originator_nation": "ATL", "releasable_to": ["BDR"],
            "updated_at": updated, "trail_ecef": [1.0, 2.0, 3.0],
            "label_key": None, "label": None,
        }

    async def check(expected):
        for nations in (["ATL"], ["BDR"], ["ATL", "BDR"]):
            assert await _viewer_reads(pool, nations) == expected, nations
        assert await _viewer_reads(pool, ["ZZZ"]) == []

    await _launch_row(pool, urn="M1", event="ev:1")
    await _sample(pool, urn="M1")                     # after its launch row
    for urn in ("M2", "M3", "M4", "M5"):              # before any launch row
        await _sample(pool, urn=urn)
    m1 = joined("M1", "ev:1", T0, T0)
    await check([m1])

    await _launch_row(pool, urn="M3", event="ev:3")   # the handler's join
    await pool.join_munition_track_launcher(
        munition_asset_id="M3", launcher_asset_id=LAUNCHER, event_urn="ev:3",
        edge_id="edge-fire", region_id="region-fire", originator_nation="ATL",
        releasable_to=["BDR"], now=T0 + s1)
    m3 = joined("M3", "ev:3", T0, T0 + s1)
    await check([m1, m3])

    await _launch_row(pool, urn="M4", event="ev:4")   # the sweep
    assert await pool.heal_munition_track_launchers(now=T0 + 2 * s1) == 1
    m4 = joined("M4", "ev:4", T0, T0 + 2 * s1)
    await check([m1, m3, m4])

    await _launch_row(pool, urn="M5", event="ev:5")   # the next track write
    await _sample(pool, T0 + 3 * s1, urn="M5")
    await _sample(pool, T0 + 3 * s1, urn="M2")        # still no launch row
    m5 = joined("M5", "ev:5", T0 + 3 * s1, T0 + 3 * s1)
    await check([m1, m3, m4, m5])
    assert (await _track(pool, "M2"))["originator_nation"] is None
