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
import logging
import os
import uuid

import asyncpg
import pytest

import main
from config import Mapping
from handlers import asset_correlation, asset_declaration
from metrics import DECLARATION_NOT_NEWER_DROPPED
from persistence.postgres import PostgresPool

DSN = os.environ.get("PROJECTOR_TEST_PG_DSN")
COLUMNS = (
    "asset_id text NOT NULL, serial text, unit text NOT NULL, originator_nation text NOT NULL, "
    "releasable_to text[] NOT NULL DEFAULT '{}', baseline_id text, declared_by text NOT NULL, "
    "declared_at timestamptz NOT NULL, source text NOT NULL, edge_id text NOT NULL, region_id text, "
    "owning_tier text NOT NULL, dims jsonb, declared_under text, amend_reason text, "
    "authority jsonb CHECK (authority IS NULL OR jsonb_typeof(authority) = 'object')")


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


def _rec(hour, dims=None, reason=None, authority=None):
    rec = {"asset_id": "asset-1", "serial": "SN-1", "unit": "unit-a", "originator_nation": "ATL",
           "releasable_to": ["BDR"], "baseline_id": "bl-1", "declared_by": "operator-1",
           "declared_at": f"2026-12-01T0{hour}:00:00Z", "source": "amend-dims" if reason else "declare",
           "edge_id": "edge-01", "region_id": "region-1", "owning_tier": "edge"}
    if dims is not None:
        rec.update(dims=dims, declared_under="example:policy-2")
    if reason:
        rec["reason"] = reason
    if authority is not None:
        rec["authority"] = authority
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


def _amended(hour, reason, holder):
    return _rec(hour, {"holder": [holder]}, reason)


async def _both(pool):
    return (await _rows(pool, "asset_declaration"),
            await _rows(pool, "asset_declaration_history"))


async def test_a_newer_record_then_an_older_one_leaves_the_newer_current(pool):
    await _apply(pool, asset_declaration, _amended(3, "r3", "H3"))
    await _apply(pool, asset_declaration, _amended(2, "r2", "H2"))
    assert await _both(pool) == ([(3, {"holder": ["H3"]}, "amend-dims", "r3")], [])


async def test_an_amend_at_the_current_declared_at_changes_nothing(pool):
    await _apply(pool, asset_declaration, _amended(2, "r2", "H2"))
    await _apply(pool, asset_declaration, _amended(2, "other", "HX"))
    assert await _both(pool) == ([(2, {"holder": ["H2"]}, "amend-dims", "r2")], [])


async def test_an_older_record_then_a_newer_one_archives_the_older(pool):
    await _apply(pool, asset_declaration, _amended(2, "r2", "H2"))
    await _apply(pool, asset_declaration, _amended(3, "r3", "H3"))
    assert await _both(pool) == ([(3, {"holder": ["H3"]}, "amend-dims", "r3")],
                                 [(2, {"holder": ["H2"]}, "amend-dims", "r2")])


async def test_an_exact_replay_changes_nothing(pool):
    rec = _amended(2, "r2", "H2")
    await _apply(pool, asset_declaration, rec)
    before = await _both(pool)
    await _apply(pool, asset_declaration, rec)
    assert await _both(pool) == before == ([(2, {"holder": ["H2"]}, "amend-dims", "r2")], [])


async def test_a_first_insert_with_no_stored_row_inserts(pool):
    assert await _both(pool) == ([], [])
    await _apply(pool, asset_declaration, _rec(1))
    assert await _both(pool) == ([(1, None, "declare", None)], [])


class _Msg:
    def __init__(self, rec):
        self._v = json.dumps(rec).encode()

    def key(self):
        return b"asset-1"

    def value(self):
        return self._v


def _worker(pool):
    w = main.ConsumerWorker.__new__(main.ConsumerWorker)
    w.mapping = Mapping(topic="t", handler="asset_declaration", table="asset_declaration",
                        consumer_group="g", decode_as="json", mode="upsert")
    w._pool = pool
    w._handler = asset_declaration.handle
    w._decode = main.decode_json
    return w


async def _batch(pool, recs):
    w = _worker(pool)
    for msg in w._coalesce([_Msg(r) for r in recs]):
        await w._persist(msg)


async def test_one_batch_newer_then_older_ends_with_the_newer_current(pool):
    await _batch(pool, [_amended(3, "r3", "H3"), _amended(2, "r2", "H2")])
    assert await _both(pool) == ([(3, {"holder": ["H3"]}, "amend-dims", "r3")], [])


async def test_one_batch_older_then_newer_ends_with_the_older_archived(pool):
    await _batch(pool, [_amended(2, "r2", "H2"), _amended(3, "r3", "H3")])
    assert await _both(pool) == ([(3, {"holder": ["H3"]}, "amend-dims", "r3")],
                                 [(2, {"holder": ["H2"]}, "amend-dims", "r2")])


async def _exec(pool, rec):
    return await pool.execute(asset_declaration.handle(rec["asset_id"], rec))


async def test_execute_reports_one_for_a_written_declaration_and_zero_for_a_dropped_one(pool):
    assert await _exec(pool, _amended(2, "r2", "H2")) == 1      # first insert
    assert await _exec(pool, _amended(3, "r3", "H3")) == 1      # older then newer
    assert await _exec(pool, _amended(2, "r2", "H2")) == 0      # newer then older
    assert await _exec(pool, _amended(3, "other", "HX")) == 0   # same-time amend
    assert await _exec(pool, _amended(3, "r3", "H3")) == 0      # exact replay


def _dropped():
    return DECLARATION_NOT_NEWER_DROPPED.labels(table="asset_declaration")._value.get()


async def test_an_older_record_after_a_newer_one_is_counted_once_through_the_consumer(pool):
    await _batch(pool, [_amended(3, "r3", "H3")])
    before = _dropped()
    await _batch(pool, [_amended(2, "r2", "H2")])
    assert _dropped() == before + 1
    assert await _both(pool) == ([(3, {"holder": ["H3"]}, "amend-dims", "r3")], [])


async def test_a_retried_record_is_counted_as_a_drop_and_changes_nothing(pool):
    rec = _amended(2, "r2", "H2")
    await _batch(pool, [rec])
    before_rows, before = await _both(pool), _dropped()
    await _batch(pool, [rec])
    assert _dropped() == before + 1
    assert await _both(pool) == before_rows == ([(2, {"holder": ["H2"]}, "amend-dims", "r2")], [])


async def test_table_exists_is_true_for_a_table_and_false_for_a_missing_one(pool):
    assert await pool.table_exists("asset_declaration_history") is True
    assert await pool.table_exists("no_such_table_here") is False


async def _authorities(pool, table):
    async with pool._pool.acquire() as conn:
        rows = await conn.fetch(f"SELECT authority FROM {table} ORDER BY declared_at")
    return [json.loads(r[0]) if isinstance(r[0], str) else r[0] for r in rows]


async def test_authority_is_stored_cleared_by_a_newer_record_and_archived(pool):
    old = {"level": "holder"}
    await _apply(pool, asset_declaration, _rec(1, authority=old))
    assert await _authorities(pool, "asset_declaration") == [old]
    await _apply(pool, asset_declaration, _rec(2))
    assert await _authorities(pool, "asset_declaration") == [None]
    assert await _authorities(pool, "asset_declaration_history") == [old]


async def test_an_amend_with_another_authority_archives_the_old_one(pool):
    old, new = {"level": "holder"}, {"level": "central", "x": "holder"}
    await _apply(pool, asset_declaration, _rec(1, authority=old))
    await _apply(pool, asset_declaration, _rec(2, {"holder": ["H1"]}, "r2", authority=new))
    assert await _authorities(pool, "asset_declaration") == [new]
    assert await _authorities(pool, "asset_declaration_history") == [old]


async def test_column_exists_true_and_false(pool):
    assert await pool.column_exists("asset_declaration", "authority") is True
    assert await pool.column_exists("asset_declaration_history", "authority") is True
    assert await pool.column_exists("asset_declaration", "no_such_column") is False
    assert await pool.column_exists("no_such_table_here", "authority") is False


# --- the authority column at start and under the guard, against a real server ---

class _Cfg:
    mappings = [Mapping(topic="t", handler="asset_declaration", table="asset_declaration",
                        consumer_group="g", decode_as="json", mode="upsert")]


async def _own_tables(pool, current_authority, history_authority):
    """Replace the fixture's two tables with ones whose authority column is as given
    (None: no such column). The fixture's schema is dropped with them."""
    def cols(authority):
        base = COLUMNS.split(", authority jsonb")[0]
        return base if authority is None else f"{base}, authority {authority}"
    async with pool._pool.acquire() as conn:
        await conn.execute("DROP TABLE asset_declaration; DROP TABLE asset_declaration_history")
        await conn.execute(f"CREATE TABLE asset_declaration ({cols(current_authority)}, "
                           "updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (asset_id))")
        await conn.execute(f"CREATE TABLE asset_declaration_history ({cols(history_authority)}, "
                           "replaced_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (asset_id, declared_at))")


@pytest.mark.parametrize("current,history,refused,found", [
    ("text", "jsonb", "asset_declaration", "text"),
    ("jsonb", "text", "asset_declaration_history", "text"),
    ("text", "text", "asset_declaration", "text")])
async def test_a_non_jsonb_authority_column_exits_naming_the_table_the_type_and_the_gate(
        pool, caplog, current, history, refused, found):
    await _own_tables(pool, current, history)
    with caplog.at_level(logging.ERROR, logger="projector"):
        with pytest.raises(SystemExit) as exc:
            await main.check_declaration_history_table(_Cfg(), pool)
    assert exc.value.code == 1
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert len(errors) == 1
    assert f"table {refused} has column authority of type {found}" in errors[0]
    assert "jsonb" in errors[0]
    assert "PROJECTOR_DECLARATION_DIMS" in errors[0]
    assert "change the column's type to jsonb" in errors[0]
    assert "or unset PROJECTOR_DECLARATION_DIMS" in errors[0]


@pytest.mark.parametrize("current,history,refused", [
    ("json", "jsonb", "asset_declaration"),
    ("jsonb", "json", "asset_declaration_history")])
async def test_a_json_authority_column_exits_naming_the_table_and_the_fix(
        pool, caplog, current, history, refused):
    await _own_tables(pool, current, history)
    with caplog.at_level(logging.ERROR, logger="projector"):
        with pytest.raises(SystemExit) as exc:
            await main.check_declaration_history_table(_Cfg(), pool)
    assert exc.value.code == 1
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert len(errors) == 1
    assert f"table {refused} has column authority of type json " in errors[0]
    assert "change the column's type to jsonb" in errors[0]
    assert "or unset PROJECTOR_DECLARATION_DIMS" in errors[0]


async def test_a_domain_over_jsonb_is_refused_on_purpose(pool, caplog):
    # The refusal is on purpose and stricter than storage needs: a domain over
    # jsonb stores the same values, but the catalog names the domain, the check
    # asks for the built-in type, and the migration never makes a domain.
    # The domain lives in the fixture's own schema, dropped with it.
    async with pool._pool.acquire() as conn:
        await conn.execute("CREATE DOMAIN authority_dom AS jsonb")
    await _own_tables(pool, "authority_dom", "jsonb")
    found = await pool.column_type("asset_declaration", "authority")
    assert found.endswith("authority_dom")
    with caplog.at_level(logging.ERROR, logger="projector"):
        with pytest.raises(SystemExit) as exc:
            await main.check_declaration_history_table(_Cfg(), pool)
    assert exc.value.code == 1
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert len(errors) == 1
    assert f"table asset_declaration has column authority of type {found} " in errors[0]
    assert "change the column's type to jsonb" in errors[0]


async def test_column_type_names_the_type_or_is_none(pool):
    assert await pool.column_type("asset_declaration", "authority") == "jsonb"
    await _own_tables(pool, "text", "jsonb")
    assert await pool.column_type("asset_declaration", "authority") == "text"
    await _own_tables(pool, "json", "jsonb")
    assert await pool.column_type("asset_declaration", "authority") == "json"
    assert await pool.column_type("asset_declaration", "no_such_column") is None
    assert await pool.column_type("no_such_table_here", "authority") is None


async def test_main_exits_on_a_text_authority_column_before_any_consumer(pool, monkeypatch, caplog):
    await _own_tables(pool, "text", "jsonb")
    async with pool._pool.acquire() as conn:
        schema = await conn.fetchval("SELECT current_schema()")
    dsn = f"{DSN}{'&' if '?' in DSN else '?'}search_path={schema}"
    built = []

    class Settings:
        postgres_retry_base_seconds = 1
        postgres_retry_max_seconds = 1

    cfg = _Cfg()
    cfg.edge_assignment = None
    cfg.settings = Settings()

    class FakeWorker:
        def __init__(self, mapping, pool):
            built.append(mapping)
            raise AssertionError("a consumer was built")

    async def fake_load_declared_load(p):
        built.append("load_declared_load")

    monkeypatch.setattr(main, "load_config", lambda: cfg)
    monkeypatch.setattr(main, "configure_edge_assignment", lambda c: None)
    monkeypatch.setattr(main, "start_metrics_server", lambda: 0)
    monkeypatch.setattr(main, "store_dsn_from_env", lambda: dsn)
    monkeypatch.setattr(main, "load_declared_load", fake_load_declared_load)
    monkeypatch.setattr(main, "ConsumerWorker", FakeWorker)
    with caplog.at_level(logging.ERROR, logger="projector"):
        with pytest.raises(SystemExit) as exc:
            await main.main()
    assert exc.value.code == 1
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert len(errors) == 1
    assert "table asset_declaration has column authority of type text" in errors[0]
    assert built == []


@pytest.mark.parametrize("current,history,lacking", [
    ("jsonb", None, "asset_declaration_history"), (None, "jsonb", "asset_declaration")])
async def test_a_mixed_state_exits_naming_the_table_the_column_and_the_gate(pool, caplog, current, history, lacking):
    await _own_tables(pool, current, history)
    with caplog.at_level(logging.ERROR, logger="projector"):
        with pytest.raises(SystemExit) as exc:
            await main.check_declaration_history_table(_Cfg(), pool)
    assert exc.value.code == 1
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert len(errors) == 1
    assert f"table {lacking} has no column authority" in errors[0]
    assert "PROJECTOR_DECLARATION_DIMS" in errors[0]


async def _history_count(pool):
    async with pool._pool.acquire() as conn:
        return await conn.fetchval("SELECT count(*) FROM asset_declaration_history")


async def test_an_older_record_with_authority_after_a_newer_one_without_changes_nothing(pool):
    await _batch(pool, [_rec(2)])
    before = _dropped()
    await _batch(pool, [_rec(1, authority={"level": "holder"})])
    assert _dropped() == before + 1
    assert await _authorities(pool, "asset_declaration") == [None]
    assert await _rows(pool, "asset_declaration") == [(2, None, "declare", None)]
    assert await _history_count(pool) == 0


async def test_a_record_at_the_same_time_with_another_authority_changes_nothing(pool):
    await _batch(pool, [_rec(2)])
    before = _dropped()
    await _batch(pool, [_rec(2, authority={"level": "holder"})])
    assert _dropped() == before + 1
    assert await _authorities(pool, "asset_declaration") == [None]
    assert await _history_count(pool) == 0
