"""site_declaration handler, its mapping gate, and the table's own checks."""
from __future__ import annotations

import logging
import os
import uuid
from pathlib import Path

import asyncpg
import pytest

from config import load_config
from handlers import get_handler, site_declaration
from handlers.base import refused_rows
from main import build_prune_targets
from persistence.postgres import PostgresPool

CONFIG_YAML = Path(__file__).parent.parent / "config" / "projector_config.yaml"
GATE = "PROJECTOR_SITE_DECLARATIONS"
HOLDER = {"data_rights_holder": ["H1"]}

COLUMNS = {
    "declaration_id", "kind", "scope_kind", "scope_id", "records", "match",
    "asset_id", "originator_nation", "releasable_to", "dims", "declared_under",
    "declared_by", "declared_at", "declared_role", "reason", "status",
    "supersedes", "edge_id", "region_id", "owning_tier", "updated_at",
}


def _rec(kind="site", **over):
    rec = {"declaration_id": "sd:edge:1", "kind": kind, "status": "active",
           "declared_by": "operator-1", "declared_at": "2026-12-01T01:00:00Z",
           "declared_role": "supervisor", "reason": "owner knows", "supersedes": None,
           "edge_id": "edge-01", "region_id": "region-1", "owning_tier": "edge"}
    if kind == "exemption":
        rec["asset_id"] = "asset-1"
    else:
        rec["scope"] = {"kind": "edge", "id": "edge-01", "records": ["entity"]}
        rec["labels"] = {"originator_nation": "ATL", "releasable_to": []}
    if kind == "rule":
        rec["match"] = {"country": {"225": "ATL"}}
    rec.update(over)
    return rec


def _labels(**over):
    return {"originator_nation": "ATL", "releasable_to": [], **over}


def _row(rec):
    w = site_declaration.handle(rec["declaration_id"], rec)
    assert w is not None, refused_rows()
    return w.row


@pytest.mark.parametrize("kind", site_declaration.KINDS)
def test_every_row_holds_every_column(kind):
    w = site_declaration.handle("sd:edge:1", _rec(kind))
    assert set(w.row) == COLUMNS
    assert (w.table, w.mode, w.key_columns) == ("site_declaration", "upsert", ["declaration_id"])
    assert w.jsonb_columns == {"match", "dims"} and w.archive_to is None


def test_dims_and_declared_under_come_from_their_own_places():
    row = _row(_rec(labels=_labels(dims=HOLDER), declared_under="p:2"))
    assert row["dims"] == HOLDER and row["declared_under"] == "p:2"
    row = _row(_rec())
    assert row["dims"] is None and row["declared_under"] is None


def test_a_withdrawal_is_the_same_id_with_its_own_reason():
    row = _row(_rec(status="withdrawn", reason="moved", declared_by="operator-2"))
    assert (row["status"], row["reason"], row["declared_by"]) == ("withdrawn", "moved", "operator-2")
    assert row["originator_nation"] == "ATL"


BAD = [
    ("missing_field", _rec(reason="  ")),
    ("missing_field", _rec(declared_role=None)),
    ("missing_field", _rec(declaration_id="")),
    ("bad_kind", _rec(kind="site") | {"kind": "other"}),
    ("bad_status", _rec(status="deleted")),
    ("bad_declared_at", _rec(declared_at="soon")),
    ("bad_scope", _rec(scope=None)),
    ("bad_scope", _rec(scope={"kind": "region", "id": "r", "records": ["entity"]})),
    ("bad_scope", _rec(scope={"kind": "edge", "id": "", "records": ["entity"]})),
    ("bad_records", _rec(scope={"kind": "edge", "id": "e", "records": []})),
    ("bad_records", _rec(scope={"kind": "edge", "id": "e"})),
    ("bad_records", _rec(scope={"kind": "edge", "id": "e", "records": ["effector"]})),
    ("missing_field", _rec(labels={"releasable_to": []})),
    ("bad_releasable_to", _rec(labels={"originator_nation": "ATL"})),
    ("bad_releasable_to", _rec(labels=_labels(releasable_to="BDR"))),
    ("bad_dims", _rec(labels=_labels(dims={"nation": ["ATL"]}), declared_under="p:2")),
    ("missing_field", _rec(labels=_labels(dims=HOLDER))),
    ("bad_match", _rec("rule", match=None)),
    ("bad_match", _rec("rule", match={})),
    ("not_for_kind", _rec(match={"country": {}})),
    ("not_for_kind", _rec(asset_id="asset-1")),
    ("missing_field", _rec("exemption", asset_id=None)),
    ("not_for_kind", _rec("exemption", labels=_labels())),
    ("not_for_kind", _rec("exemption", declared_under="p:2")),
]


@pytest.mark.parametrize("reason,rec", BAD)
def test_a_bad_record_is_refused_and_counted(reason, rec):
    key = f"site_declaration:{reason}"
    before = refused_rows().get(key, 0)
    assert site_declaration.handle("sd:edge:1", rec) is None
    assert refused_rows().get(key, 0) == before + 1


def test_no_refusal_logs_a_label_value(caplog):
    from handlers import base
    secret = "ZZQ"
    with caplog.at_level(logging.DEBUG):
        for labels in (_labels(originator_nation=secret, releasable_to=secret),
                       _labels(originator_nation=secret, dims={"data_rights_holder": {secret: 1}}),
                       _labels(originator_nation=secret, dims={"data_rights_holder": [secret]})):
            base._refuse_last_warn.clear()
            assert site_declaration.handle("k", _rec(labels=labels)) is None
    assert "REFUSED" in caplog.text and secret not in caplog.text


# -- the mapping -------------------------------------------------------------

@pytest.mark.parametrize("value", [None, "", "0", "true"])
def test_the_mapping_is_not_loaded_without_the_gate(monkeypatch, value):
    monkeypatch.delenv(GATE, raising=False)
    if value is not None:
        monkeypatch.setenv(GATE, value)
    assert "site-declarations" not in load_config(CONFIG_YAML).mapping_by_topic()


def test_the_gate_adds_that_mapping_and_no_other(monkeypatch):
    monkeypatch.delenv(GATE, raising=False)
    off = load_config(CONFIG_YAML).mappings
    monkeypatch.setenv(GATE, "1")
    monkeypatch.setenv("PROJECTOR_ASSET_TTL_HOURS", "1")
    cfg = load_config(CONFIG_YAML)
    added = [m for m in cfg.mappings if m.consumer_group not in {o.consumer_group for o in off}]
    assert len(cfg.mappings) == len(off) + 1 and len(added) == 1
    m = added[0]
    assert (m.topic, m.table, m.mode, m.decode_as) == ("site-declarations", "site_declaration", "upsert", "json")
    assert m.asset_ttl_hours is None and get_handler(m.handler) is site_declaration.handle
    assert "site_declaration" not in {t[0] for t in build_prune_targets(cfg.mappings)}


# -- a real Postgres ---------------------------------------------------------

# The table of the stack migration 20261205000000_site_declaration.sql.
TABLE_SQL = """
CREATE TABLE site_declaration (
  declaration_id text PRIMARY KEY, kind text NOT NULL, scope_kind text, scope_id text,
  records text[], match jsonb, asset_id text, originator_nation text, releasable_to text[],
  dims jsonb, declared_under text, declared_by text NOT NULL, declared_at timestamptz NOT NULL,
  declared_role text NOT NULL, reason text NOT NULL, status text NOT NULL, supersedes text,
  edge_id text NOT NULL, region_id text, owning_tier text NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now(),
  CHECK (kind IN ('site', 'rule', 'exemption')),
  CHECK (status IN ('active', 'withdrawn')),
  CHECK (scope_kind IN ('edge', 'tier', 'logistics-site')),
  CHECK (records <@ ARRAY['entity', 'logistics', 'spares']),
  CHECK (kind <> 'rule' OR match IS NOT NULL),
  CHECK (kind <> 'exemption' OR (asset_id IS NOT NULL AND originator_nation IS NULL)),
  CHECK (kind = 'exemption' OR (scope_kind IS NOT NULL AND originator_nation IS NOT NULL
         AND records IS NOT NULL AND cardinality(records) > 0 AND releasable_to IS NOT NULL)),
  CHECK (dims IS NULL OR (jsonb_typeof(dims) = 'object' AND NOT (dims ? 'nation'))),
  CHECK (kind <> 'exemption' OR (dims IS NULL AND declared_under IS NULL)),
  CHECK (dims IS NULL OR declared_under IS NOT NULL))
"""


@pytest.fixture
async def pool():
    dsn = os.environ.get("PROJECTOR_TEST_PG_DSN")
    if not dsn:
        if os.environ.get("CI"):
            pytest.fail("PROJECTOR_TEST_PG_DSN is unset under CI; the table's checks would go unchecked")
        pytest.skip("PROJECTOR_TEST_PG_DSN unset; real-Postgres site declaration test not run")
    schema = f"sd_test_{uuid.uuid4().hex[:12]}"
    admin = await asyncpg.connect(dsn)
    await admin.execute(f'CREATE SCHEMA "{schema}"')
    p = PostgresPool(f"{dsn}{'&' if '?' in dsn else '?'}search_path={schema}")
    await p.connect()
    try:
        async with p._pool.acquire() as conn:
            await conn.execute(TABLE_SQL)
        yield p
    finally:
        await p.close()
        await admin.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await admin.close()


async def test_every_kind_is_stored_and_a_withdrawal_replaces_its_own_row(pool):
    recs = [_rec(declaration_id="s", labels=_labels(dims=HOLDER), declared_under="p:2"),
            _rec("rule", declaration_id="r"), _rec("exemption", declaration_id="x"),
            _rec(declaration_id="s", labels=_labels(dims=HOLDER), declared_under="p:2",
                 status="withdrawn", declared_at="2026-12-01T02:00:00Z"),
            _rec("rule", declaration_id="r", labels=_labels(releasable_to=["BDR"]))]
    for rec in recs + recs:  # a replay of the topic ends in the same rows
        await pool.execute(site_declaration.handle(rec["declaration_id"], rec))
    async with pool._pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT declaration_id, status, records, releasable_to, match IS NULL AS no_match, "
            "dims->'data_rights_holder'->>0 AS holder FROM site_declaration ORDER BY 1")
    assert [tuple(r) for r in rows] == [
        ("r", "active", ["entity"], ["BDR"], False, None),
        ("s", "withdrawn", ["entity"], [], True, "H1"),
        ("x", "active", None, None, True, None)]


# -- the gate says so when its value is not recognised -----------------------

def _gate_lines(monkeypatch, caplog, value):
    import config
    config._gate_warned.clear()
    monkeypatch.delenv(GATE, raising=False)
    if value is not None:
        monkeypatch.setenv(GATE, value)
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="projector.config"):
        load_config(CONFIG_YAML)
    return [r for r in caplog.records if GATE in r.getMessage()]


def test_gate_set_and_recognised_logs_nothing(monkeypatch, caplog):
    assert _gate_lines(monkeypatch, caplog, "1") == []


@pytest.mark.parametrize("value", [None, ""])
def test_gate_unset_logs_nothing(monkeypatch, caplog, value):
    assert _gate_lines(monkeypatch, caplog, value) == []


@pytest.mark.parametrize("value", ["true", "0", "yes"])
def test_gate_set_and_unrecognised_logs_one_line(monkeypatch, caplog, value):
    import config
    lines = _gate_lines(monkeypatch, caplog, value)
    assert len(lines) == 1 and lines[0].levelno == logging.WARNING
    assert value in lines[0].getMessage() and "'1'" in lines[0].getMessage()
    assert "site-declarations" not in load_config(CONFIG_YAML).mapping_by_topic()
    # A reload with the same value does not repeat the line.
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="projector.config"):
        load_config(CONFIG_YAML)
    assert [r for r in caplog.records if GATE in r.getMessage()] == []
    config._gate_warned.clear()


def test_gate_line_echoes_at_most_forty_characters(monkeypatch, caplog):
    lines = _gate_lines(monkeypatch, caplog, "x" * 100)
    assert len(lines) == 1
    msg = lines[0].getMessage()
    assert "x" * 40 in msg and "x" * 41 not in msg
