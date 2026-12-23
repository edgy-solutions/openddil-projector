"""registry-sync -> asset_registry handler: record shape, refusals, tombstone."""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from handlers import get_handler
from handlers.asset_registry_sync import handle
from handlers.base import refused_rows
from persistence.postgres import PostgresPool


def _rec(**over):
    rec = {
        "v": 1, "asset_id": "A1", "edge_id": "edge-1", "region_id": "r1",
        "assignment_source": "static", "assigned_at": "2026-12-01T10:00:00Z",
        "assigned_by": "ops", "observed_edge_id": "edge-2", "divergent": True,
        "platform_variant": "v2", "rev": 1764583200000,
    }
    rec.update(over)
    return rec


def _refused(reason):
    return refused_rows().get(f"asset_registry_sync:{reason}", 0)


def test_registered_under_its_name():
    assert get_handler("asset_registry_sync") is handle


def test_good_record_becomes_a_guarded_upsert():
    w = handle("A1", _rec())
    assert (w.table, w.mode, w.key_columns) == ("asset_registry", "upsert", ["asset_id"])
    assert w.guard == ("sync_rev",)
    assert w.row == {
        "asset_id": "A1", "edge_id": "edge-1", "region_id": "r1",
        "assignment_source": "static",
        "assigned_at": datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc),
        "assigned_by": "ops", "observed_edge_id": "edge-2", "divergent": True,
        "platform_variant": "v2", "sync_rev": 1764583200000,
    }


def test_labels_and_observation_time_are_never_written():
    w = handle("A1", _rec())
    sql = PostgresPool.build_sql(w)
    for col in ("label_key", "label", "label_declared_under", "last_observed_at"):
        assert col not in w.row
        assert f'"{col}"' not in sql


def test_the_exact_sql_of_a_synced_record():
    sql = PostgresPool.build_sql(handle("A1", _rec()))
    assert sql == (
        'INSERT INTO "asset_registry" ("asset_id", "edge_id", "region_id", '
        '"assignment_source", "assigned_at", "assigned_by", "observed_edge_id", '
        '"divergent", "platform_variant", "sync_rev") '
        "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) "
        'ON CONFLICT ("asset_id") DO UPDATE SET '
        '"edge_id" = EXCLUDED."edge_id", "region_id" = EXCLUDED."region_id", '
        '"assignment_source" = EXCLUDED."assignment_source", '
        '"assigned_at" = EXCLUDED."assigned_at", '
        '"assigned_by" = EXCLUDED."assigned_by", '
        '"observed_edge_id" = EXCLUDED."observed_edge_id", '
        '"divergent" = EXCLUDED."divergent", '
        '"platform_variant" = EXCLUDED."platform_variant", '
        '"sync_rev" = EXCLUDED."sync_rev" '
        'WHERE "asset_registry"."sync_rev" IS NULL '
        'OR "asset_registry"."sync_rev" <= EXCLUDED."sync_rev"'
    )


def test_tombstone_is_a_delete_of_the_key():
    w = handle("A1", None)
    assert (w.table, w.mode, w.key_columns, w.row) == (
        "asset_registry", "delete", ["asset_id"], {"asset_id": "A1"})
    assert PostgresPool.build_sql(w) == (
        'DELETE FROM "asset_registry" WHERE "asset_id" = $1')


def test_tombstone_without_a_key_is_refused():
    before = _refused("missing_key")
    assert handle("", None) is None
    assert _refused("missing_key") == before + 1


@pytest.mark.parametrize("over,reason", [
    ({"v": 2}, "bad_version"),
    ({"v": None}, "bad_version"),
    ({"assignment_source": "failover"}, "bad_assignment_source"),
    ({"assignment_source": None}, "bad_assignment_source"),
    ({"asset_id": None}, "missing_field"),
    ({"asset_id": ""}, "missing_field"),
    ({"rev": None}, "missing_field"),
    ({"rev": "7"}, "missing_field"),
    ({"edge_id": None}, "missing_field"),
    ({"region_id": ""}, "missing_field"),
    ({"assigned_at": "not a time"}, "bad_timestamp"),
])
def test_refusals_write_nothing_and_are_counted(over, reason):
    before = _refused(reason)
    assert handle("A1", _rec(**over)) is None
    assert _refused(reason) == before + 1


def test_a_missing_asset_id_or_rev_key_is_refused():
    for col in ("asset_id", "rev", "v"):
        rec = _rec()
        del rec[col]
        assert handle("A1", rec) is None


def test_a_non_object_record_is_refused():
    assert handle("A1", ["x"]) is None  # type: ignore[arg-type]


@pytest.mark.parametrize("source", ["static", "connection", "position", "unspecified"])
def test_every_check_value_is_accepted(source):
    assert handle("A1", _rec(assignment_source=source)) is not None


def test_absent_optional_columns_are_stored_as_the_table_defaults():
    rec = _rec()
    for col in ("assigned_by", "observed_edge_id", "divergent", "platform_variant"):
        del rec[col]
    row = handle("A1", rec).row
    assert row["assigned_by"] is None and row["observed_edge_id"] is None
    assert row["divergent"] is False and row["platform_variant"] == ""
