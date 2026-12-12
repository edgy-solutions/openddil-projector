"""asset_declaration: PROJECTOR_DECLARATION_DIMS gate, dims, declared_under."""
from __future__ import annotations

import pytest

from handlers import asset_declaration
from handlers.base import refused_rows

BASE_KEYS = {
    "asset_id", "serial", "unit", "originator_nation", "releasable_to",
    "baseline_id", "declared_by", "declared_at", "source", "edge_id",
    "region_id", "owning_tier", "updated_at",
}


def _decl(**over):
    rec = {
        "asset_id": "asset-1", "serial": "SN-1", "unit": "unit-a",
        "originator_nation": "ATL", "releasable_to": ["BDR"],
        "baseline_id": "bl-1", "declared_by": "operator-1",
        "declared_at": "2026-10-15T12:00:00Z", "source": "declare",
        "edge_id": "edge-01", "region_id": "region-1", "owning_tier": "edge",
    }
    rec.update(over)
    return rec


@pytest.fixture
def gate_on(monkeypatch):
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)


def _bad_dims_count():
    return refused_rows().get("asset_declaration:bad_dims", 0)


def test_gate_off_row_is_unchanged(monkeypatch):
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", False)
    w = asset_declaration.handle(
        "asset-1", _decl(dims={"data_rights_holder": ["H1"]},
                         declared_under="urn:oid:1.3.6.1.4.1.32473.2"))
    assert set(w.row) == BASE_KEYS
    assert not w.jsonb_columns


def test_gate_on_carries_dims_and_declared_under(gate_on):
    dims = {"data_rights_holder": ["H2", "H1"], "level": "CRD"}
    w = asset_declaration.handle(
        "asset-1", _decl(dims=dims, declared_under="urn:oid:1.3.6.1.4.1.32473.2"))
    assert w.row["dims"] == dims  # stored as given, not sorted or normalised
    assert w.row["declared_under"] == "urn:oid:1.3.6.1.4.1.32473.2"
    assert "dims" in w.jsonb_columns


def test_gate_on_absent_dims_is_null_not_empty(gate_on):
    w = asset_declaration.handle("asset-1", _decl())
    assert w.row["dims"] is None
    assert w.row["declared_under"] is None
    w = asset_declaration.handle("asset-1", _decl(declared_under=""))
    assert w.row["declared_under"] is None


def test_gate_on_nation_key_refused(gate_on):
    before = _bad_dims_count()
    assert asset_declaration.handle(
        "asset-1", _decl(dims={"nation": ["ATL"]})) is None
    assert _bad_dims_count() == before + 1


@pytest.mark.parametrize("dims", [
    {"holder": 5}, {"holder": ["H1", 2]}, {"holder": None}, ["H1"], "H1",
])
def test_gate_on_non_string_values_refused(gate_on, dims):
    before = _bad_dims_count()
    assert asset_declaration.handle("asset-1", _decl(dims=dims)) is None
    assert _bad_dims_count() == before + 1


def test_gate_defaults_off_when_env_unset():
    # No monkeypatch: the module as imported, with the variable absent.
    import os
    if os.environ.get("PROJECTOR_DECLARATION_DIMS") == "1":
        pytest.skip("PROJECTOR_DECLARATION_DIMS is set in this environment")
    assert asset_declaration.DECLARATION_DIMS is False
    w = asset_declaration.handle("asset-1", _decl(dims={"holder": ["H1"]}))
    assert set(w.row) == BASE_KEYS
