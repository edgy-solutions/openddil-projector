"""asset_declaration: amend-dims and the replaced-record history.

Gate PROJECTOR_DECLARATION_DIMS (default off). Gate off, every row, SQL text
and refusal is what it was before the amend path existed.
"""
from __future__ import annotations

import pytest

import main
from handlers import asset_correlation, asset_declaration
from handlers.base import refused_rows
from persistence.postgres import PostgresPool, Write

BASE_KEYS = {
    "asset_id", "serial", "unit", "originator_nation", "releasable_to",
    "baseline_id", "declared_by", "declared_at", "source", "edge_id",
    "region_id", "owning_tier", "updated_at",
}
SECRET_DIM = "zz-dim-value-9"
SECRET_NATION = "ZQN"


def _rec(**over):
    rec = {
        "asset_id": "asset-1", "serial": "SN-1", "unit": "unit-a",
        "originator_nation": SECRET_NATION, "releasable_to": ["BDR"],
        "baseline_id": "bl-1", "declared_by": "operator-1",
        "declared_at": "2026-10-15T12:00:00Z", "source": "declare",
        "edge_id": "edge-01", "region_id": "region-1", "owning_tier": "edge",
    }
    rec.update(over)
    return rec


def _amend(**over):
    return _rec(source="amend-dims", reason="corrected holder",
                dims={"holder": [SECRET_DIM]}, **over)


@pytest.fixture
def gate_on(monkeypatch):
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)


@pytest.fixture
def gate_off(monkeypatch):
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", False)


def _refused(reason, label="asset_declaration"):
    return refused_rows().get(f"{label}:{reason}", 0)


# -- gate off ---------------------------------------------------------------

def test_gate_off_row_and_sql_unchanged(gate_off):
    w = asset_declaration.handle("asset-1", _rec())
    assert set(w.row) == BASE_KEYS
    assert w.archive_to is None
    assert PostgresPool.build_sql(w) == (
        'INSERT INTO "asset_declaration" ("asset_id", "serial", "unit", '
        '"originator_nation", "releasable_to", "baseline_id", "declared_by", '
        '"declared_at", "source", "edge_id", "region_id", "owning_tier", '
        '"updated_at") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, '
        '$12, $13) ON CONFLICT ("asset_id") DO UPDATE SET "serial" = '
        'EXCLUDED."serial", "unit" = EXCLUDED."unit", "originator_nation" = '
        'EXCLUDED."originator_nation", "releasable_to" = '
        'EXCLUDED."releasable_to", "baseline_id" = EXCLUDED."baseline_id", '
        '"declared_by" = EXCLUDED."declared_by", "declared_at" = '
        'EXCLUDED."declared_at", "source" = EXCLUDED."source", "edge_id" = '
        'EXCLUDED."edge_id", "region_id" = EXCLUDED."region_id", '
        '"owning_tier" = EXCLUDED."owning_tier", "updated_at" = '
        'EXCLUDED."updated_at"')


def test_gate_off_amend_is_bad_source_in_both_handlers(gate_off):
    before = (_refused("bad_source"), _refused("bad_source", "asset_correlation"))
    assert asset_declaration.handle("asset-1", _amend()) is None
    assert asset_correlation.handle("asset-1", _amend()) is None
    assert _refused("bad_source") == before[0] + 1
    assert _refused("bad_source", "asset_correlation") == before[1] + 1


def test_gate_off_coalesce_keeps_last(gate_off):
    assert _coalesced(["a", "b"]) == ["b"]


def test_gate_off_correlation_is_an_upsert(gate_off):
    w = asset_correlation.handle("asset-1", _rec())
    assert w.mode == "upsert"


# -- gate on: handler -------------------------------------------------------

def test_amend_write_carries_reason_and_archive(gate_on):
    w = asset_declaration.handle("asset-1", _amend())
    assert w.mode == "upsert" and w.key_columns == ["asset_id"]
    assert w.archive_to == "asset_declaration_history"
    assert w.row["amend_reason"] == "corrected holder"
    assert w.row["source"] == "amend-dims"
    assert w.jsonb_columns == {"dims", "authority"}


def test_declare_stores_null_reason_and_still_archives(gate_on):
    w = asset_declaration.handle("asset-1", _rec(reason="ignored"))
    assert w.row["amend_reason"] is None
    assert w.archive_to == "asset_declaration_history"


@pytest.fixture
def calls(monkeypatch):
    seen = []
    monkeypatch.setattr(asset_declaration, "refuse_row",
                        lambda label, reason, detail="": seen.append(
                            (label, reason, detail)))
    return seen


@pytest.mark.parametrize("reason", [None, "", "   ", 5, ["x"]])
def test_amend_without_reason_is_refused_by_field_name(gate_on, calls, reason):
    rec = _amend()
    rec["reason"] = reason
    assert asset_declaration.handle("asset-1", rec) is None
    assert calls == [("asset_declaration", "missing_field", "reason")]


def test_amend_missing_reason_key(gate_on):
    rec = _amend()
    del rec["reason"]
    before = _refused("missing_field")
    assert asset_declaration.handle("asset-1", rec) is None
    assert _refused("missing_field") == before + 1


def test_refusal_details_carry_no_dims_value(gate_on, calls):
    rec = _amend()
    rec["dims"] = {"holder": [SECRET_DIM], "nation": SECRET_NATION}
    assert asset_declaration.handle("asset-1", rec) is None
    rec = _amend()
    rec["dims"] = {SECRET_DIM: 5}
    assert asset_declaration.handle("asset-1", rec) is None
    for _, _, detail in calls:
        assert SECRET_NATION not in detail
    assert SECRET_DIM not in calls[0][2]


# -- gate on: SQL -----------------------------------------------------------

def test_archive_sql_one_statement_columns_and_params(gate_on):
    w = asset_declaration.handle("asset-1", _amend())
    sql = PostgresPool.build_sql(w)
    cols = [c for c in w.row if c != "updated_at"]
    n = list(w.row).index
    copied = ", ".join(f'"{c}"' for c in cols)
    src = ", ".join(f'"asset_declaration"."{c}"' for c in cols)
    assert sql.startswith(
        'WITH arch AS (INSERT INTO "asset_declaration_history" '
        f'({copied}, "replaced_at") SELECT {src}, now() '
        'FROM "asset_declaration" '
        f'WHERE "asset_declaration"."asset_id" = ${n("asset_id") + 1} '
        f'AND "asset_declaration"."declared_at" < ${n("declared_at") + 1} '
        "ON CONFLICT DO NOTHING) INSERT INTO \"asset_declaration\" (")
    assert 'ON CONFLICT ("asset_id") DO UPDATE SET' in sql
    assert '"amend_reason" = EXCLUDED."amend_reason"' in sql
    assert '"updated_at" = EXCLUDED."updated_at"' in sql
    assert ";" not in sql
    assert sql.count("INSERT INTO") == 2
    assert '"updated_at"' not in sql.split(") INSERT INTO")[0]
    # the same placeholders as the upsert: nothing past the row's own
    assert f"${len(w.row) + 1}" not in sql
    vals = PostgresPool._bind_values(w)
    assert len(vals) == len(w.row)
    assert vals[n("amend_reason")] == "corrected holder"
    assert vals[n("asset_id")] == "asset-1"


def test_archive_sql_does_not_depend_on_row_order(gate_on):
    w = asset_declaration.handle("asset-1", _amend())
    flipped = Write(table=w.table, mode=w.mode, key_columns=w.key_columns,
                    row=dict(reversed(list(w.row.items()))),
                    jsonb_columns=w.jsonb_columns, archive_to=w.archive_to)
    sql = PostgresPool.build_sql(flipped)
    k = list(flipped.row).index
    assert f'"asset_declaration"."asset_id" = ${k("asset_id") + 1}' in sql
    assert f'"declared_at" < ${k("declared_at") + 1} ' in sql


def test_archive_upsert_is_gated_on_declared_at_and_keeps_the_copy_condition(gate_on):
    w = asset_declaration.handle("asset-1", _amend())
    sql = PostgresPool.build_sql(w)
    k = list(w.row).index
    assert sql.endswith(' WHERE "asset_declaration"."declared_at" < EXCLUDED."declared_at"')
    assert f'AND "asset_declaration"."declared_at" < ${k("declared_at") + 1} ' in sql
    assert sql.count("EXCLUDED.\"declared_at\"") == 2  # the SET and the WHERE


def test_write_without_archive_to_renders_as_before(gate_on, monkeypatch):
    w = asset_declaration.handle("asset-1", _amend())
    plain = Write(table=w.table, mode=w.mode, key_columns=w.key_columns,
                  row=w.row, jsonb_columns=w.jsonb_columns)
    sql = PostgresPool.build_sql(plain)
    assert sql.startswith('INSERT INTO "asset_declaration"')
    assert "WHERE" not in sql and "WITH" not in sql
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", False)
    off = asset_declaration.handle("asset-1", _rec())
    assert off.archive_to is None
    off_plain = Write(table=off.table, mode=off.mode, key_columns=off.key_columns,
                      row=off.row, jsonb_columns=off.jsonb_columns)
    assert PostgresPool.build_sql(off) == PostgresPool.build_sql(off_plain)
    assert "WHERE" not in PostgresPool.build_sql(off)


def test_archive_to_only_for_upsert():
    row = {"asset_id": "a", "declared_at": 1}
    for mode in ("append", "update"):
        with pytest.raises(ValueError):
            PostgresPool.build_sql(Write(table="t", mode=mode,
                                         key_columns=["asset_id"], row=row,
                                         archive_to="h"))


def test_no_archive_to_means_plain_upsert():
    w = Write(table="t", mode="upsert", key_columns=["asset_id"],
              row={"asset_id": "a", "declared_at": 1})
    assert PostgresPool.build_sql(w).startswith('INSERT INTO "t"')


# -- gate on: coalesce ------------------------------------------------------

class _Msg:
    def __init__(self, key, tag):
        self._k, self.tag = key, tag

    def key(self):
        return self._k


def _coalesced(tags, table="asset_declaration"):
    from config import Mapping
    worker = main.ConsumerWorker.__new__(main.ConsumerWorker)
    worker.mapping = Mapping(topic="t", handler="h", table=table,
                             consumer_group="g", decode_as="json",
                             mode="upsert")
    return [m.tag for m in worker._coalesce([_Msg(b"k", t) for t in tags])]


def test_gate_on_coalesce_keeps_every_declaration(gate_on):
    assert _coalesced(["a", "b"]) == ["a", "b"]


def test_gate_on_other_mappings_still_collapse(gate_on):
    assert _coalesced(["a", "b"], table="asset_correlation") == ["b"]


# -- gate on: correlation ---------------------------------------------------

def test_amend_correlation_is_an_append(gate_on):
    w = asset_correlation.handle("asset-1", _amend())
    assert w.mode == "append" and w.key_columns == ["serial"]
    assert w.row["source"] == "amend-dims"
    sql = PostgresPool.build_sql(w)
    assert sql.endswith('ON CONFLICT ("serial") DO NOTHING')


def test_declare_correlation_still_upserts_with_gate_on(gate_on):
    assert asset_correlation.handle("asset-1", _rec()).mode == "upsert"


def test_amend_without_serial_yields_nothing(gate_on):
    assert asset_correlation.handle("asset-1", _amend(serial="none")) is None
