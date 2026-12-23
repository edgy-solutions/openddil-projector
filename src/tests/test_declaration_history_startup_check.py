"""Startup check: declaration history on needs its table (fake pool)."""
from __future__ import annotations

import logging

import pytest

import main
from config import Mapping
from handlers import asset_declaration


class FakePool:
    def __init__(self, exists, columns=True, types=None):
        self.exists = exists
        self.columns = columns  # True, or the set of tables lacking it
        self.types = types or {}  # table -> type name; default jsonb
        self.calls = []
        self.column_calls = []
        self.type_calls = []

    async def column_type(self, table, column):
        self.type_calls.append((table, column))
        if self.columns is not True and table in self.columns:
            return None
        return self.types.get(table, "jsonb")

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


@pytest.mark.parametrize("table", ["asset_declaration", "asset_declaration_history"])
async def test_a_text_authority_column_exits_with_one_error_naming_the_type(
        monkeypatch, caplog, table):
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)
    pool = FakePool(True, types={table: "text"})
    with caplog.at_level(logging.ERROR, logger="projector"):
        with pytest.raises(SystemExit) as exc:
            await main.check_declaration_history_table(_config("asset_declaration"), pool)
    assert exc.value.code == 1
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert len(errors) == 1
    for word in (table, "authority", "text", "jsonb", "PROJECTOR_DECLARATION_DIMS"):
        assert word in errors[0]


async def test_two_jsonb_authority_columns_pass(monkeypatch):
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)
    pool = FakePool(True, types={})
    await main.check_declaration_history_table(_config("asset_declaration"), pool)
    assert pool.type_calls == [("asset_declaration", "authority"),
                               ("asset_declaration_history", "authority")]


async def test_gate_off_or_unmapped_makes_no_type_call(monkeypatch):
    pool = FakePool(True, types={"asset_declaration": "text"})
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", False)
    await main.check_declaration_history_table(_config("asset_declaration"), pool)
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)
    await main.check_declaration_history_table(_config("asset_correlation"), pool)
    assert pool.type_calls == []


async def test_gate_off_or_unmapped_makes_no_column_call(monkeypatch):
    pool = FakePool(True, columns={"asset_declaration"})
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", False)
    await main.check_declaration_history_table(_config("asset_declaration"), pool)
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)
    await main.check_declaration_history_table(_config("asset_correlation"), pool)
    assert pool.column_calls == []


async def test_wrong_type_line_says_to_change_the_type_not_to_apply_the_migration(monkeypatch, caplog):
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)
    pool = FakePool(True, types={"asset_declaration": "text"})
    with caplog.at_level(logging.ERROR, logger="projector"):
        with pytest.raises(SystemExit):
            await main.check_declaration_history_table(_config("asset_declaration"), pool)
    msg = " ".join(r.getMessage() for r in caplog.records)
    assert "change the column's type to jsonb" in msg
    assert "or unset PROJECTOR_DECLARATION_DIMS" in msg
    assert "apply the schema migration" not in msg


async def test_missing_column_line_still_says_to_apply_the_migration(monkeypatch, caplog):
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)
    pool = FakePool(True, columns={"asset_declaration"})
    with caplog.at_level(logging.ERROR, logger="projector"):
        with pytest.raises(SystemExit):
            await main.check_declaration_history_table(_config("asset_declaration"), pool)
    msg = " ".join(r.getMessage() for r in caplog.records)
    assert "apply the schema migration that adds it" in msg


# --- main() ordering: the check runs before any consumer is built or run ---

class _Stop(Exception):
    """Private: raised by the fake worker to stop main() once it is reached."""


class _MainPool(FakePool):
    def __init__(self, events, exists=True, columns=True, types=None):
        super().__init__(exists, columns, types)
        self.events = events

    async def connect(self):
        self.events.append("connect")

    async def table_exists(self, name):
        self.events.append("table_exists")
        return await super().table_exists(name)

    async def column_exists(self, table, column):
        self.events.append("column_exists")
        return await super().column_exists(table, column)

    async def column_type(self, table, column):
        self.events.append("column_type")
        return await super().column_type(table, column)


def _drive_main(monkeypatch, *, exists=True, columns=True, types=None):
    """Patch everything main() touches before the consumers; return the event list."""
    events = []

    class Settings:
        postgres_retry_base_seconds = 1
        postgres_retry_max_seconds = 1

    cfg = _config("asset_declaration")
    cfg.edge_assignment = None
    cfg.settings = Settings()

    class FakeWorker:
        def __init__(self, mapping, pool):
            events.append("worker_constructed")
            raise _Stop()

        async def run(self):
            events.append("worker_run")

    async def fake_load_declared_load(pool):
        events.append("load_declared_load")

    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)
    monkeypatch.setattr(main, "load_config", lambda: cfg)
    monkeypatch.setattr(main, "configure_edge_assignment", lambda c: None)
    monkeypatch.setattr(main, "start_metrics_server", lambda: 0)
    monkeypatch.setattr(main, "store_dsn_from_env", lambda: "fake-dsn")
    monkeypatch.setattr(main, "PostgresPool",
                        lambda *a, **k: _MainPool(events, exists, columns, types))
    monkeypatch.setattr(main, "load_declared_load", fake_load_declared_load)
    monkeypatch.setattr(main, "ConsumerWorker", FakeWorker)
    return events


async def test_main_table_missing_exits_before_any_consumer(monkeypatch):
    events = _drive_main(monkeypatch, exists=False)
    with pytest.raises(SystemExit) as exc:
        await main.main()
    assert exc.value.code == 1
    assert "table_exists" in events
    assert "worker_constructed" not in events
    assert "worker_run" not in events


async def test_main_authority_column_missing_exits_before_any_consumer(monkeypatch):
    events = _drive_main(monkeypatch, columns={"asset_declaration_history"})
    with pytest.raises(SystemExit) as exc:
        await main.main()
    assert exc.value.code == 1
    assert "column_exists" in events
    assert "worker_constructed" not in events
    assert "worker_run" not in events


async def test_main_check_queries_precede_first_consumer_construction(monkeypatch):
    events = _drive_main(monkeypatch)
    with pytest.raises(_Stop):
        await main.main()
    assert "worker_constructed" in events
    first = events.index("worker_constructed")
    assert "table_exists" in events[:first]
    assert "column_exists" in events[:first]
    assert "column_type" in events[:first]


async def test_main_authority_column_wrong_type_exits_before_any_consumer(monkeypatch):
    events = _drive_main(monkeypatch, types={"asset_declaration": "text"})
    with pytest.raises(SystemExit) as exc:
        await main.main()
    assert exc.value.code == 1
    assert "column_type" in events
    assert "worker_constructed" not in events
    assert "worker_run" not in events
