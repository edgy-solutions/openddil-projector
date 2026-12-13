"""main._persist for an inventory row the tier cannot label.

The pool answers with a refusal reason; the worker counts it under
openddil_inventory_rows_held_total{reason} and does not count a UPSERT.
"""
from __future__ import annotations

import asyncio

import pytest

import main
from config import Mapping
from handlers import get_handler
from metrics import BAND_ROWS_REFUSED, INVENTORY_ROWS_HELD, UPSERTS


@pytest.fixture(autouse=True)
def _switch_on(monkeypatch):
    monkeypatch.setattr(
        "handlers.asset_element_inventory.PROJECTOR_INVENTORY_LABEL_FROM_RECORD",
        True)


class _Msg:
    def __init__(self, value):
        self._value = value

    def value(self):
        return self._value

    def key(self):
        return b"asset-a"


class _Pool:
    def __init__(self, answer):
        self.answer = answer
        self.writes = []

    async def execute(self, write):
        self.writes.append(write)
        return self.answer


def _worker(pool):
    worker = main.ConsumerWorker.__new__(main.ConsumerWorker)
    worker.mapping = Mapping(
        topic="asset-element-inventory", handler="asset_element_inventory",
        table="inventory_items", consumer_group="g",
        decode_as="json", mode="upsert")
    worker._pool = pool
    worker._handler = get_handler("asset_element_inventory")
    worker._decode = lambda raw: raw
    return worker


def _envelope():
    return {"asset_id": "asset-a", "layer_name": "L1", "available_count": 3,
            "allocated_count": 1, "total_count": 4}


def _value(counter, **labels):
    return counter.labels(**labels)._value.get()


def _band_total():
    return sum(_value(BAND_ROWS_REFUSED, type=t, reason=r)
               for t in ("openddil.element.band", "openddil.element.bandcount")
               for r in ("no_label_record", "label_record_unlabelled"))


@pytest.mark.parametrize("reason", ["no_label_record", "label_record_unlabelled"])
def test_held_row_is_counted_with_reason_and_is_not_an_upsert(reason):
    pool = _Pool(reason)
    held_before = _value(INVENTORY_ROWS_HELD, reason=reason)
    upserts_before = _value(UPSERTS, table="inventory_items")
    band_before = _band_total()

    asyncio.run(_worker(pool)._persist(_Msg(_envelope())))

    assert pool.writes[0].labels_from_record == "asset-a"
    assert _value(INVENTORY_ROWS_HELD, reason=reason) == held_before + 1
    assert _value(UPSERTS, table="inventory_items") == upserts_before
    assert _band_total() == band_before


def test_a_written_inventory_row_is_an_upsert_and_not_held():
    pool = _Pool("inserted")
    upserts_before = _value(UPSERTS, table="inventory_items")
    held_before = {r: _value(INVENTORY_ROWS_HELD, reason=r)
                   for r in ("no_label_record", "label_record_unlabelled")}

    asyncio.run(_worker(pool)._persist(_Msg(_envelope())))

    assert _value(UPSERTS, table="inventory_items") == upserts_before + 1
    for r, v in held_before.items():
        assert _value(INVENTORY_ROWS_HELD, reason=r) == v


def test_switch_off_an_unlabelled_envelope_is_written_as_today(monkeypatch):
    """Off, the default: no record is consulted, nothing is held, and an
    envelope with no nation is written with no label columns, as before."""
    monkeypatch.setattr(
        "handlers.asset_element_inventory.PROJECTOR_INVENTORY_LABEL_FROM_RECORD",
        False)
    pool = _Pool(1)
    upserts_before = _value(UPSERTS, table="inventory_items")
    held_before = {r: _value(INVENTORY_ROWS_HELD, reason=r)
                   for r in ("no_label_record", "label_record_unlabelled")}

    asyncio.run(_worker(pool)._persist(_Msg(_envelope())))

    write = pool.writes[0]
    assert write.labels_from_record is None
    assert "originator_nation" not in write.row
    assert "releasable_to" not in write.row
    assert _value(UPSERTS, table="inventory_items") == upserts_before + 1
    for r, v in held_before.items():
        assert _value(INVENTORY_ROWS_HELD, reason=r) == v


def test_the_switch_is_off_unless_the_variable_is_1(monkeypatch):
    import importlib
    import handlers.asset_element_inventory as mod
    try:
        for value, want in ((None, False), ("", False), ("0", False),
                            ("true", False), ("1", True)):
            if value is None:
                monkeypatch.delenv("PROJECTOR_INVENTORY_LABEL_FROM_RECORD",
                                   raising=False)
            else:
                monkeypatch.setenv("PROJECTOR_INVENTORY_LABEL_FROM_RECORD", value)
            assert importlib.reload(
                mod).PROJECTOR_INVENTORY_LABEL_FROM_RECORD is want
    finally:
        monkeypatch.undo()
        importlib.reload(mod)
