"""A declaration the declared_at guard leaves unwritten is counted, not an upsert."""
from __future__ import annotations

import asyncio

import main
from config import Mapping
from metrics import DECLARATION_NOT_NEWER_DROPPED, UPSERTS
from persistence.postgres import Write


class _Msg:
    def value(self):
        return b"{}"

    def key(self):
        return b"asset-1"


class _Pool:
    def __init__(self, answer):
        self.answer = answer

    async def execute(self, write):
        return self.answer


def _persist(answer, archive_to, table="asset_declaration"):
    w = main.ConsumerWorker.__new__(main.ConsumerWorker)
    w.mapping = Mapping(topic="t", handler="h", table=table, consumer_group="g",
                        decode_as="json", mode="upsert")
    w._pool = _Pool(answer)
    w._decode = lambda raw: {}
    write = Write(table=table, mode="upsert", key_columns=["asset_id"],
                  row={"asset_id": "asset-1", "declared_at": 1}, archive_to=archive_to)
    w._handler = lambda key, rec: write
    asyncio.run(w._persist(_Msg()))


def _v(counter, table="asset_declaration"):
    return counter.labels(table=table)._value.get()


def test_a_guarded_upsert_that_wrote_nothing_is_counted_and_not_an_upsert():
    d, u = _v(DECLARATION_NOT_NEWER_DROPPED), _v(UPSERTS)
    _persist(0, "asset_declaration_history")
    assert _v(DECLARATION_NOT_NEWER_DROPPED) == d + 1
    assert _v(UPSERTS) == u


def test_a_guarded_upsert_that_wrote_a_row_is_an_upsert():
    d, u = _v(DECLARATION_NOT_NEWER_DROPPED), _v(UPSERTS)
    _persist(1, "asset_declaration_history")
    assert _v(DECLARATION_NOT_NEWER_DROPPED) == d
    assert _v(UPSERTS) == u + 1


def test_an_ordinary_upsert_is_unchanged():
    d, u = _v(DECLARATION_NOT_NEWER_DROPPED), _v(UPSERTS, "other")
    _persist(None, None, table="other")
    assert _v(DECLARATION_NOT_NEWER_DROPPED) == d
    assert _v(UPSERTS, "other") == u + 1


def test_the_series_exists_at_zero_after_import():
    from prometheus_client import REGISTRY
    assert REGISTRY.get_sample_value("projector_declaration_not_newer_dropped_total",
                                     {"table": "asset_declaration"}) is not None
