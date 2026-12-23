"""Startup check: declaration history on needs its table (fake pool)."""
from __future__ import annotations

import logging

import pytest

import main
from config import Mapping
from handlers import asset_declaration


class FakePool:
    def __init__(self, exists, columns=True):
        self.exists = exists
        self.columns = columns  # True, or the set of tables lacking it
        self.calls = []
        self.column_calls = []

    async def column_exists(self, table, column):
        self.column_calls.append((table, column))
        return self.columns is True or table not in self.columns

    async def table_exists(self, name):
        self.calls.append(name)
        return self.exists


def _config(*handlers):
    class C:
        mappings = [Mapping.__new__(Mapping) for _ in handlers]
    for m, h in zip(C.mappings, handlers):
        object.__setattr__(m, "handler", h)
    return C()


async def test_gate_on_table_missing_exits_and_names_table_and_variable(monkeypatch, caplog):
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)
    pool = FakePool(False)
    with caplog.at_level(logging.ERROR, logger="projector"):
        with pytest.raises(SystemExit) as exc:
            await main.check_declaration_history_table(_config("asset_declaration"), pool)
    assert exc.value.code not in (0, None)
    assert pool.calls == [asset_declaration.HISTORY_TABLE]
    msg = " ".join(r.getMessage() for r in caplog.records)
    assert asset_declaration.HISTORY_TABLE in msg
    assert "PROJECTOR_DECLARATION_DIMS" in msg


async def test_gate_on_table_present_returns(monkeypatch):
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)
    pool = FakePool(True)
    await main.check_declaration_history_table(_config("asset_declaration"), pool)
    assert pool.calls == [asset_declaration.HISTORY_TABLE]


async def test_gate_off_makes_no_call(monkeypatch):
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", False)
    pool = FakePool(False)
    await main.check_declaration_history_table(_config("asset_declaration"), pool)
    assert pool.calls == []


async def test_gate_on_handler_not_mapped_makes_no_call(monkeypatch):
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)
    pool = FakePool(False)
    await main.check_declaration_history_table(_config("asset_correlation"), pool)
    assert pool.calls == []


@pytest.mark.parametrize("table", ["asset_declaration", "asset_declaration_history"])
async def test_missing_authority_column_exits_and_names_table_column_variable(
        monkeypatch, caplog, table):
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)
    pool = FakePool(True, columns={table})
    with caplog.at_level(logging.ERROR, logger="projector"):
        with pytest.raises(SystemExit) as exc:
            await main.check_declaration_history_table(_config("asset_declaration"), pool)
    assert exc.value.code not in (0, None)
    msg = " ".join(r.getMessage() for r in caplog.records)
    assert table in msg and "authority" in msg
    assert "PROJECTOR_DECLARATION_DIMS" in msg


async def test_both_authority_columns_present_returns(monkeypatch):
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)
    pool = FakePool(True)
    await main.check_declaration_history_table(_config("asset_declaration"), pool)
    assert pool.column_calls == [("asset_declaration", "authority"),
                                 ("asset_declaration_history", "authority")]


async def test_gate_off_or_unmapped_makes_no_column_call(monkeypatch):
    pool = FakePool(True, columns={"asset_declaration"})
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", False)
    await main.check_declaration_history_table(_config("asset_declaration"), pool)
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)
    await main.check_declaration_history_table(_config("asset_correlation"), pool)
    assert pool.column_calls == []
