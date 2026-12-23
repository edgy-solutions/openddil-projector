"""main._persist counts a guarded upsert the guard dropped.

A guarded upsert answers 0 rows when the stored row is newer (or the record
has no value for the guard column). That is counted under
projector_stale_write_dropped_total and is not a UPSERT.
"""
from __future__ import annotations

import asyncio
import dataclasses

import main
from config import Mapping
from handlers import get_handler
from metrics import STALE_WRITE_DROPPED, UPSERTS
from prometheus_client import REGISTRY


class _Msg:
    def __init__(self, value):
        self._value = value

    def value(self):
        return self._value

    def key(self):
        return b"A1"


class _Pool:
    def __init__(self, answer):
        self.answer = answer

    async def execute(self, write):
        return self.answer


def _worker(pool, handler, table):
    worker = main.ConsumerWorker.__new__(main.ConsumerWorker)
    worker.mapping = Mapping(
        topic="t", handler=handler, table=table, consumer_group="g",
        decode_as="json", mode="upsert")
    worker._pool = pool
    worker._handler = get_handler(handler)
    worker._decode = lambda raw: raw
    return worker


def _cm_worker(answer):
    return _worker(_Pool(answer), "cm_state", "asset_cm_state")


_REC = {"asset_id": "A1", "edge_id": "e", "region_id": "r", "baseline_id": "B",
        "lifecycle": 2, "overall_status": 1, "as_of_ns": 1_780_000_000 * 10**9}


def _v(counter, table):
    return counter.labels(table=table)._value.get()


def test_dropped_guarded_upsert_is_counted_and_not_an_upsert():
    stale, ups = _v(STALE_WRITE_DROPPED, "asset_cm_state"), _v(UPSERTS, "asset_cm_state")
    asyncio.run(_cm_worker(0)._persist(_Msg(dict(_REC))))
    assert _v(STALE_WRITE_DROPPED, "asset_cm_state") == stale + 1
    assert _v(UPSERTS, "asset_cm_state") == ups


def test_written_guarded_upsert_is_an_upsert_only():
    stale, ups = _v(STALE_WRITE_DROPPED, "asset_cm_state"), _v(UPSERTS, "asset_cm_state")
    asyncio.run(_cm_worker(1)._persist(_Msg(dict(_REC))))
    assert _v(STALE_WRITE_DROPPED, "asset_cm_state") == stale
    assert _v(UPSERTS, "asset_cm_state") == ups + 1


def test_unguarded_upsert_returning_none_is_an_upsert_only():
    handler = get_handler("cm_state")
    write = handler("A1", dict(_REC))
    assert write.guard is not None
    worker = _cm_worker(None)
    worker._handler = lambda key, decoded: dataclasses.replace(
        handler(key, decoded), guard=None, table="unguarded_tbl")
    stale, ups = _v(STALE_WRITE_DROPPED, "unguarded_tbl"), _v(UPSERTS, "unguarded_tbl")
    asyncio.run(worker._persist(_Msg(dict(_REC))))
    assert _v(STALE_WRITE_DROPPED, "unguarded_tbl") == stale
    assert _v(UPSERTS, "unguarded_tbl") == ups + 1


def test_counter_sample_exists_at_import():
    assert REGISTRY.get_sample_value(
        "projector_stale_write_dropped_total",
        {"table": "asset_cm_state"}) is not None
