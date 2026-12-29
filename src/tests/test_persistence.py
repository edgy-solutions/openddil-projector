"""Unit tests for the persistence layer — pure SQL building, no live DB."""
from __future__ import annotations

import asyncio
import json
import logging

import pytest

from persistence import Revive, Write
from persistence.postgres import PostgresPool


def test_upsert_sql_has_on_conflict_do_update():
    write = Write(
        table="asset_cm_state",
        mode="upsert",
        key_columns=["asset_id"],
        row={"asset_id": "A1", "lifecycle": "LIFECYCLE_ACTIVE",
             "discrepancies": []},
        jsonb_columns={"discrepancies"},
    )
    sql = PostgresPool.build_sql(write)
    assert 'INSERT INTO "asset_cm_state"' in sql
    assert "ON CONFLICT (\"asset_id\") DO UPDATE SET" in sql
    # key column is NOT in the update set
    assert '"asset_id" = EXCLUDED."asset_id"' not in sql
    # non-key columns ARE
    assert '"lifecycle" = EXCLUDED."lifecycle"' in sql
    assert '"discrepancies" = EXCLUDED."discrepancies"' in sql
    # three columns -> three placeholders
    assert "$1, $2, $3" in sql


def test_append_sql_is_do_nothing():
    write = Write(
        table="tactical_events",
        mode="append",
        key_columns=["id"],
        row={"id": "ce-1", "source": "cm", "type": "x", "subject": "A1",
             "data": {}},
        jsonb_columns={"data"},
    )
    sql = PostgresPool.build_sql(write)
    assert 'INSERT INTO "tactical_events"' in sql
    assert 'ON CONFLICT ("id") DO NOTHING' in sql
    assert "DO UPDATE" not in sql


def test_update_sql_is_plain_update_by_key():
    """mode='update' — a plain UPDATE that can only touch a row that
    already exists (no ON CONFLICT / no INSERT at all), for a claim that
    must never be able to create a row (e.g. a Remove Entity for an unknown
    asset_id; see handlers/telemetry_latest.py)."""
    write = Write(
        table="telemetry_latest_state",
        mode="update",
        key_columns=["asset_id"],
        row={"asset_id": "A1", "operational_status": "removed",
             "operational_status_at": "2026-09-30T00:00:00Z",
             "updated_at": "2026-09-30T00:00:00Z"},
    )
    sql = PostgresPool.build_sql(write)
    assert sql == (
        'UPDATE "telemetry_latest_state" SET '
        '"operational_status" = $2, "operational_status_at" = $3, '
        '"updated_at" = $4 '
        'WHERE "asset_id" = $1'
    )
    assert "INSERT" not in sql
    assert "ON CONFLICT" not in sql


def test_composite_key_conflict_target():
    write = Write(
        table="some_table",
        mode="upsert",
        key_columns=["a", "b"],
        row={"a": 1, "b": 2, "c": 3},
    )
    sql = PostgresPool.build_sql(write)
    assert 'ON CONFLICT ("a", "b") DO UPDATE SET "c" = EXCLUDED."c"' in sql


def test_jsonb_columns_are_json_dumped():
    write = Write(
        table="t",
        mode="upsert",
        key_columns=["id"],
        row={"id": "A1", "blob": [{"k": "v"}], "plain": "text"},
        jsonb_columns={"blob"},
    )
    values = PostgresPool._bind_values(write)
    # blob serialised, plain untouched
    assert values == ["A1", json.dumps([{"k": "v"}]), "text"]


def test_label_dict_is_json_dumped_without_naming_it():
    # releasability_from splats label into rows whose handlers do not list it
    # in jsonb_columns; the binder encodes a dict label anyway.
    body = {"policy": "urn:oid:1.3.6.1.4.1.32473.2", "v": 2, "dims": {}}
    write = Write(
        table="t", mode="upsert", key_columns=["id"],
        row={"id": "A1", "label_key": "lk2:" + "0" * 64, "label": body},
    )
    assert PostgresPool._bind_values(write) == ["A1", "lk2:" + "0" * 64, json.dumps(body)]


def test_label_none_and_other_columns_pass_through():
    write = Write(
        table="t", mode="upsert", key_columns=["id"],
        row={"id": "A1", "label": None, "other": {"k": "v"}},
    )
    assert PostgresPool._bind_values(write) == ["A1", None, {"k": "v"}]


def test_jsonb_none_passes_through_as_none():
    write = Write(
        table="t", mode="upsert", key_columns=["id"],
        row={"id": "A1", "blob": None}, jsonb_columns={"blob"},
    )
    assert PostgresPool._bind_values(write) == ["A1", None]


def test_staleness_sweep_sql_is_update_not_delete():
    """ADR-0044 §1: no deletes on the asset path. The staleness sweep must
    be an UPDATE — this pins that down at the SQL-text level so a future
    edit can't turn it into a DELETE without a test noticing."""
    sql = PostgresPool.build_staleness_sweep_sql(
        "telemetry_latest_state",
        sample_column="last_sample_at",
        reporting_column="reporting_status",
        reporting_at_column="reporting_status_at",
    )
    assert sql.strip().upper().startswith("UPDATE")
    assert "DELETE" not in sql.upper()
    assert '"telemetry_latest_state"' in sql
    assert '"reporting_status" = $1' in sql
    assert '"reporting_status_at" = $2' in sql
    # only rows not already flagged are touched, and only by staleness
    assert '"last_sample_at" < $2::timestamptz' in sql
    assert '"reporting_status" != $1' in sql


# -- build_prune_sql (ADR-0044 §1 rule 3) -------------------------------------

def test_prune_sql_non_asset_id_keyed_is_age_only():
    """A table not keyed by asset_id (e.g. inventory_items, keyed by "id")
    reproduces the pre-ADR age-only predicate byte-for-byte — nothing to
    join a terminal-status check against."""
    sql = PostgresPool.build_prune_sql(
        "inventory_items", "updated_at", asset_id_keyed=False)
    assert sql == (
        'DELETE FROM "inventory_items" WHERE '
        '"updated_at" < now() - ($1 || \' hours\')::interval'
    )
    assert "operational_status" not in sql
    assert "reporting_status" not in sql


def test_prune_sql_lifecycle_table_checks_its_own_terminal_status():
    sql = PostgresPool.build_prune_sql(
        "telemetry_latest_state", "updated_at", asset_id_keyed=True)
    assert '"updated_at" < now()' in sql
    assert '"operational_status" IN (' in sql
    for status in ("destroyed", "deactivated", "removed"):
        assert f"'{status}'" in sql
    assert "'operational'" not in sql
    assert "reporting_status" not in sql
    assert "EXISTS" not in sql


def test_prune_sql_dependent_asset_table_joins_lifecycle_table():
    """asset_cm_state has no operational_status column of its own — it
    EXISTS-joins telemetry_latest_state on asset_id instead."""
    sql = PostgresPool.build_prune_sql(
        "asset_cm_state", "updated_at", asset_id_keyed=True)
    assert 'DELETE FROM "asset_cm_state"' in sql
    assert '"updated_at" < now()' in sql
    assert 'EXISTS (SELECT 1 FROM "telemetry_latest_state"' in sql
    assert 'lc."asset_id" = t."asset_id"' in sql
    assert 'lc."operational_status" IN (' in sql
    for status in ("destroyed", "deactivated", "removed"):
        assert f"'{status}'" in sql
    assert "reporting_status" not in sql


def test_prune_sql_terminal_predicate_present_for_asset_tables_only():
    """Pins the asset_id_keyed=True/False split at the SQL-text level: the
    terminal-status predicate must appear for asset tables and must NOT
    appear when a table isn't asset_id-keyed."""
    asset_sql = PostgresPool.build_prune_sql(
        "asset_logistics_status", "updated_at", asset_id_keyed=True)
    non_asset_sql = PostgresPool.build_prune_sql(
        "inventory_items", "updated_at", asset_id_keyed=False)
    assert "operational_status" in asset_sql
    assert "operational_status" not in non_asset_sql


# -- Write.revive (ADR-0044: `deactivated` is reversible) ---------------------

def _revive_write(**over):
    kw = dict(
        table="t",
        mode="upsert",
        key_columns=["asset_id"],
        row={"asset_id": "A1", "x": 1, "updated_at": "now"},
        revive=Revive(
            column="operational_status",
            from_values=("deactivated",),
            to_value="operational",
            at_column="operational_status_at",
            at_from="updated_at",
        ),
    )
    kw.update(over)
    return Write(**kw)


def test_revive_upsert_sql_is_two_cases_on_the_old_row():
    sql = PostgresPool.build_sql(_revive_write())
    assert sql == (
        'INSERT INTO "t" ("asset_id", "x", "updated_at") '
        "VALUES ($1, $2, $3) "
        'ON CONFLICT ("asset_id") DO UPDATE SET '
        '"x" = EXCLUDED."x", "updated_at" = EXCLUDED."updated_at", '
        '"operational_status_at" = CASE WHEN "t"."operational_status" IN ($4) '
        'THEN EXCLUDED."updated_at" ELSE "t"."operational_status_at" END, '
        '"operational_status" = CASE WHEN "t"."operational_status" IN ($4) '
        'THEN $5 ELSE "t"."operational_status" END'
    )


def test_revive_params_are_numbered_after_the_row_and_bound_in_order():
    write = _revive_write(revive=Revive(
        column="operational_status",
        from_values=("deactivated", "parked"),
        to_value="operational",
        at_column="operational_status_at",
        at_from="updated_at",
    ))
    sql = PostgresPool.build_sql(write)
    assert 'IN ($4, $5) THEN EXCLUDED."updated_at"' in sql
    assert "THEN $6 ELSE" in sql
    # never interpolated
    assert "deactivated" not in sql and "'operational'" not in sql
    assert PostgresPool._bind_values(write) == [
        "A1", 1, "now", "deactivated", "parked", "operational",
    ]


def test_no_revive_leaves_sql_and_binds_unchanged():
    write = _revive_write(revive=None)
    assert "CASE" not in PostgresPool.build_sql(write)
    assert PostgresPool._bind_values(write) == ["A1", 1, "now"]


def test_revive_outside_upsert_is_refused():
    for mode in ("append", "update"):
        with pytest.raises(ValueError):
            PostgresPool.build_sql(_revive_write(mode=mode))


def test_revive_column_that_is_also_a_row_key_is_refused():
    for extra in ("operational_status", "operational_status_at"):
        row = {"asset_id": "A1", "updated_at": "now", extra: "x"}
        with pytest.raises(ValueError):
            PostgresPool.build_sql(_revive_write(row=row))


def test_revive_at_from_missing_from_row_is_refused():
    with pytest.raises(ValueError):
        PostgresPool.build_sql(_revive_write(row={"asset_id": "A1", "x": 1}))


# --- reconnect loops have no last retry ------------------------------------

_OUTAGE_ATTEMPTS = 1100  # past 1024, where 0.5 * 2**attempt overflows a float


def test_backoff_values_and_cap_for_any_attempt():
    pool = PostgresPool(
        "postgres://unused", retry_base_seconds=0.5, retry_max_seconds=30.0)
    assert [pool._backoff(a) for a in (0, 1, 2)] == [0.5, 1.0, 2.0]
    for attempt in (6, 7, 1023, 1024, 2000, 1_000_000):
        assert pool._backoff(attempt) == 30.0


def _count_sleeps(monkeypatch):
    delays: list[float] = []

    async def fake_sleep(delay):
        delays.append(delay)

    monkeypatch.setattr("persistence.postgres.asyncio.sleep", fake_sleep)
    return delays


def test_execute_survives_past_attempt_1024(monkeypatch, caplog):
    caplog.set_level(logging.CRITICAL)
    delays = _count_sleeps(monkeypatch)

    class _Conn:
        async def execute(self, sql, *values):
            return "INSERT 0 1"

    class _Acquire:
        def __init__(self, owner):
            self._owner = owner

        async def __aenter__(self):
            self._owner.entries += 1
            if self._owner.entries <= _OUTAGE_ATTEMPTS:
                raise OSError("postgres down")
            return _Conn()

        async def __aexit__(self, *exc):
            return False

    class _FakePool:
        entries = 0

        def acquire(self):
            return _Acquire(self)

    pool = PostgresPool("postgres://unused")
    pool._pool = _FakePool()
    write = Write(
        table="tactical_events",
        mode="append",
        key_columns=["id"],
        row={"id": "ce-1", "source": "cm", "type": "x", "subject": "A1",
             "data": {}},
        jsonb_columns={"data"},
    )
    assert asyncio.run(pool.execute(write)) is None
    assert len(delays) == _OUTAGE_ATTEMPTS
    assert all(d == 30.0 for d in delays[6:])


def test_connect_survives_past_attempt_1024(monkeypatch, caplog):
    caplog.set_level(logging.CRITICAL)
    delays = _count_sleeps(monkeypatch)
    sentinel = object()
    calls = {"n": 0}

    async def fake_create_pool(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] <= _OUTAGE_ATTEMPTS:
            raise OSError("postgres down")
        return sentinel

    monkeypatch.setattr("persistence.postgres.asyncpg.create_pool",
                        fake_create_pool)
    pool = PostgresPool("postgres://unused")
    asyncio.run(pool.connect())
    assert pool._pool is sentinel
    assert len(delays) == _OUTAGE_ATTEMPTS


# --- labelled append (band rows take the tier record's labels) -------------

def _band_write(**over):
    kw = dict(
        table="tactical_events", mode="append", key_columns=["id"],
        row={"id": "ce-b1", "type": "openddil.element.band",
             "subject": "asset-a", "data": {"band": "amber"}},
        jsonb_columns={"data"}, labels_from_record="asset-a",
    )
    kw.update(over)
    return Write(**kw)


def test_labelled_append_sql_reads_the_record_and_inserts_only_when_labelled():
    sql = PostgresPool.build_sql(_band_write())
    assert sql == (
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


def test_labelled_append_binds_the_row_then_the_asset_id():
    assert PostgresPool._bind_values(_band_write()) == [
        "ce-b1", "openddil.element.band", "asset-a",
        json.dumps({"band": "amber"}), "asset-a"]


def test_plain_append_is_unchanged_without_labels_from_record():
    write = _band_write(labels_from_record=None)
    assert "telemetry_latest_state" not in PostgresPool.build_sql(write)
    assert len(PostgresPool._bind_values(write)) == 4


def test_labels_from_record_outside_append_and_upsert_is_refused():
    with pytest.raises(ValueError):
        PostgresPool.build_sql(_band_write(mode="update"))


def test_labels_from_record_row_carrying_labels_is_refused():
    for extra in ({"originator_nation": "ATL"}, {"releasable_to": []}):
        row = {"id": "ce-b1", "subject": "asset-a", **extra}
        with pytest.raises(ValueError):
            PostgresPool.build_sql(_band_write(row=row))


# --- labelled upsert (inventory rows take the tier record's labels) --------

def _inv_write(**over):
    kw = dict(
        table="inventory_items", mode="upsert", key_columns=["id"],
        row={"id": "a1:L1", "asset_id": "a1", "available_count": 3},
        labels_from_record="a1",
    )
    kw.update(over)
    return Write(**kw)


def test_labelled_upsert_sql_switch_off(monkeypatch):
    monkeypatch.setattr("persistence.postgres.PROJECTOR_LABEL_APPEND", False)
    sql = PostgresPool.build_sql(_inv_write())
    assert sql == (
        "WITH lab AS (SELECT originator_nation, releasable_to "
        'FROM "telemetry_latest_state" WHERE "asset_id" = $4), '
        'ins AS (INSERT INTO "inventory_items" ("id", "asset_id", '
        '"available_count", "originator_nation", "releasable_to") '
        "SELECT $1, $2, $3, lab.originator_nation, "
        "COALESCE(lab.releasable_to, '{}'::text[]) FROM lab "
        "WHERE COALESCE(lab.originator_nation, '') <> '' "
        'ON CONFLICT ("id") DO UPDATE SET "asset_id" = EXCLUDED."asset_id", '
        '"available_count" = EXCLUDED."available_count", '
        '"originator_nation" = EXCLUDED."originator_nation", '
        '"releasable_to" = EXCLUDED."releasable_to" RETURNING 1), '
        'held AS (INSERT INTO "inventory_items" ("id", "asset_id", '
        '"available_count", "originator_nation", "releasable_to") '
        "SELECT $1, $2, $3, NULL::text, '{}'::text[] "
        "WHERE NOT EXISTS (SELECT 1 FROM lab "
        "WHERE COALESCE(lab.originator_nation, '') <> '') "
        'ON CONFLICT ("id") DO UPDATE SET "asset_id" = EXCLUDED."asset_id", '
        '"available_count" = EXCLUDED."available_count" '
        'WHERE "inventory_items"."originator_nation" IS NULL RETURNING 1) '
        "SELECT (SELECT count(*) FROM lab) AS lab_rows, "
        "(SELECT count(*) FROM lab "
        "WHERE COALESCE(originator_nation, '') <> '') AS labelled_rows, "
        "(SELECT count(*) FROM ins) AS inserted_rows"
    )
    assert "label_key" not in sql


def test_labelled_upsert_sql_switch_on(monkeypatch):
    from persistence.postgres import label_copy_key_sql
    monkeypatch.setattr("persistence.postgres.PROJECTOR_LABEL_APPEND", True)
    sql = PostgresPool.build_sql(_inv_write())
    key = label_copy_key_sql("lab.label", "lab.label_key")
    assert ("WITH lab AS (SELECT originator_nation, releasable_to, label_key, "
            'label FROM "telemetry_latest_state" WHERE "asset_id" = $4)') in sql
    assert ('"originator_nation", "releasable_to", "label_key", "label") '
            f"SELECT $1, $2, $3, lab.originator_nation, "
            f"COALESCE(lab.releasable_to, '{{}}'::text[]), {key}, lab.label "
            "FROM lab WHERE COALESCE(lab.originator_nation, '') <> '' ") in sql
    assert 'ON CONFLICT ("id") DO UPDATE SET' in sql
    assert ('"releasable_to" = EXCLUDED."releasable_to", '
            '"label_key" = EXCLUDED."label_key", '
            '"label" = EXCLUDED."label" RETURNING 1), '
            'held AS (INSERT INTO "inventory_items"') in sql
    assert ("SELECT $1, $2, $3, NULL::text, '{}'::text[], "
            "CASE WHEN EXISTS (SELECT 1 FROM lab) THEN "
            "'refused:label_record_unlabelled' "
            "ELSE 'refused:no_label_record' END, NULL::jsonb "
            "WHERE NOT EXISTS") in sql
    assert ('"available_count" = EXCLUDED."available_count" '
            'WHERE "inventory_items"."originator_nation" IS NULL '
            "RETURNING 1)") in sql


def test_held_cte_leaves_the_three_counts_alone(monkeypatch):
    monkeypatch.setattr("persistence.postgres.PROJECTOR_LABEL_APPEND", False)
    sql = PostgresPool.build_sql(_inv_write())
    assert sql.endswith(
        "SELECT (SELECT count(*) FROM lab) AS lab_rows, "
        "(SELECT count(*) FROM lab "
        "WHERE COALESCE(originator_nation, '') <> '') AS labelled_rows, "
        "(SELECT count(*) FROM ins) AS inserted_rows")


def test_inventory_release_sql_switch_off(monkeypatch):
    monkeypatch.setattr("persistence.postgres.PROJECTOR_LABEL_APPEND", False)
    assert PostgresPool.build_inventory_release_sql() == (
        'UPDATE "inventory_items" i SET '
        '"originator_nation" = l."originator_nation", '
        "\"releasable_to\" = COALESCE(l.\"releasable_to\", '{}'::text[]) "
        'FROM "telemetry_latest_state" l '
        'WHERE i."asset_id" = l."asset_id" '
        'AND i."originator_nation" IS NULL '
        "AND COALESCE(l.\"originator_nation\", '') <> ''"
    )


def test_inventory_release_sql_switch_on(monkeypatch):
    from persistence.postgres import label_copy_key_sql
    monkeypatch.setattr("persistence.postgres.PROJECTOR_LABEL_APPEND", True)
    sql = PostgresPool.build_inventory_release_sql()
    key = label_copy_key_sql('l."label"', 'l."label_key"')
    assert f'"label" = l."label", "label_key" = {key} FROM' in sql
    assert ("AND (i.\"label_key\" IS NULL OR i.\"label_key\" IN "
            "('refused:no_label_record', "
            "'refused:label_record_unlabelled'))") in sql
    assert "updated_at" not in sql
    assert "DELETE" not in sql


def test_labelled_upsert_binds_the_row_then_the_asset_id():
    assert PostgresPool._bind_values(_inv_write()) == ["a1:L1", "a1", 3, "a1"]


def test_labelled_upsert_refusals(monkeypatch):
    monkeypatch.setattr("persistence.postgres.PROJECTOR_LABEL_APPEND", True)
    from persistence import Revive
    revive = Revive(column="status", from_values=["x"], to_value="y",
                    at_column="at", at_from="t")
    with pytest.raises(ValueError):
        PostgresPool.build_sql(_inv_write(
            revive=revive, row={"id": "i", "t": 1}))
    with pytest.raises(ValueError):
        PostgresPool.build_sql(_inv_write(sticky_label=True))
    # a row archive_to itself would accept: the refusal is the combination's
    with pytest.raises(ValueError, match="must not use archive_to"):
        PostgresPool.build_sql(_inv_write(
            archive_to="inventory_items_history",
            row={"id": "a1:L1", "asset_id": "a1", "declared_at": "t"}))
    for extra in ("originator_nation", "releasable_to", "label_key", "label"):
        with pytest.raises(ValueError):
            PostgresPool.build_sql(_inv_write(row={"id": "i", extra: None}))


def test_labelled_append_outcome_from_the_three_counts():
    f = PostgresPool.labelled_append_outcome
    assert f(0, 0, 0) == "no_label_record"
    assert f(1, 0, 0) == "label_record_unlabelled"
    assert f(1, 1, 1) == "inserted"
    assert f(1, 1, 0) == "duplicate"


def test_labelled_append_retries_an_outage_and_never_returns_a_refusal(
        monkeypatch, caplog):
    caplog.set_level(logging.CRITICAL)
    delays = _count_sleeps(monkeypatch)

    class _Conn:
        async def fetchrow(self, sql, *values):
            return (1, 1, 1)

    class _Acquire:
        def __init__(self, owner):
            self._owner = owner

        async def __aenter__(self):
            self._owner.entries += 1
            if self._owner.entries <= 3:
                raise OSError("postgres down")
            return _Conn()

        async def __aexit__(self, *exc):
            return False

    class _FakePool:
        entries = 0

        def acquire(self):
            return _Acquire(self)

    pool = PostgresPool("postgres://unused")
    pool._pool = _FakePool()
    assert asyncio.run(pool.execute(_band_write())) == "inserted"
    assert len(delays) == 3
