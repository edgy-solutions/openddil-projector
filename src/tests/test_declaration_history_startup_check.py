"""Startup check: declaration history on needs its table (fake pool)."""
from __future__ import annotations

import logging

import pytest

import main
from config import Mapping
from handlers import asset_declaration


class FakePool:
    def __init__(self, exists):
        self.exists = exists
        self.calls = []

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
