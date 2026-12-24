"""Latest-state time regression counter: module rules and the _persist hook.

Pure tests: no container, no database, no port.
"""
from __future__ import annotations

import asyncio
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import main
import metrics
import time_regression
from config import Mapping
from handlers import get_handler
from persistence.postgres import PostgresWriteError, Write

OUTCOMES = ("newer", "equal", "older", "nothing_stored",
            "no_sample_time", "table_full", "error")
T0 = datetime(2026, 11, 7, 3, 0, 0, tzinfo=timezone.utc)


def _t(n):
    return T0 + timedelta(seconds=n)


def _snapshot():
    return {o: metrics.TIME_REGRESSION_SAMPLES.labels(outcome=o)._value.get()
            for o in OUTCOMES}


def _delta(before):
    after = _snapshot()
    return {o: after[o] - before[o] for o in OUTCOMES}


def _expect(**moved):
    return {o: moved.get(o, 0) for o in OUTCOMES}


def _sample(asset="a1", at=None, **extra):
    row = {"asset_id": asset, "last_sample_at": at}
    row.update(extra)
    return Write(table="telemetry_latest_state", mode="upsert",
                 key_columns=["asset_id"], row=row)


@pytest.fixture(autouse=True)
def _clean_state():
    time_regression._last_written.clear()
    yield
    time_regression._last_written.clear()


# -- module rules ------------------------------------------------------------

def test_first_sample_for_an_asset_is_nothing_stored():
    before = _snapshot()
    time_regression.note_written(_sample(at=_t(10)))
    assert _delta(before) == _expect(nothing_stored=1)


def test_newer():
    time_regression.note_written(_sample(at=_t(10)))
    before = _snapshot()
    time_regression.note_written(_sample(at=_t(11)))
    assert _delta(before) == _expect(newer=1)


def test_equal():
    time_regression.note_written(_sample(at=_t(10)))
    before = _snapshot()
    time_regression.note_written(_sample(at=_t(10)))
    assert _delta(before) == _expect(equal=1)


def test_older():
    time_regression.note_written(_sample(at=_t(10)))
    before = _snapshot()
    time_regression.note_written(_sample(at=_t(9)))
    assert _delta(before) == _expect(older=1)


def test_compares_with_last_written_not_a_high_water_mark():
    seen = []
    for n in (10, 5, 7):
        before = _snapshot()
        time_regression.note_written(_sample(at=_t(n)))
        seen.append(_delta(before))
    assert seen == [_expect(nothing_stored=1), _expect(older=1),
                    _expect(newer=1)]


def test_offsets_compare_by_instant():
    plus2 = timezone(timedelta(hours=2))
    time_regression.note_written(
        _sample(at=datetime(2026, 11, 7, 10, 30, tzinfo=timezone.utc)))
    before = _snapshot()
    time_regression.note_written(
        _sample(at=datetime(2026, 11, 7, 12, 0, tzinfo=plus2)))
    assert _delta(before) == _expect(older=1)


def test_none_for_a_known_asset_then_a_dated_sample():
    time_regression.note_written(_sample(at=_t(10)))
    before = _snapshot()
    time_regression.note_written(_sample(at=None))
    assert _delta(before) == _expect(no_sample_time=1)
    assert time_regression._last_written["a1"] is None
    before = _snapshot()
    time_regression.note_written(_sample(at=_t(3)))
    assert _delta(before) == _expect(nothing_stored=1)


def test_none_for_a_new_asset_is_stored_as_none():
    before = _snapshot()
    time_regression.note_written(_sample(asset="new", at=None))
    assert _delta(before) == _expect(no_sample_time=1)
    assert "new" in time_regression._last_written
    assert time_regression._last_written["new"] is None


def test_non_sample_writes_count_nothing_and_touch_nothing():
    time_regression.note_written(_sample(at=_t(10)))
    kept = dict(time_regression._last_written)
    writes = [
        Write(table="telemetry_latest_state", mode="upsert",
              key_columns=["asset_id"],
              row={"asset_id": "a1", "operational_status": "destroyed"}),
        Write(table="other_table", mode="upsert", key_columns=["asset_id"],
              row={"asset_id": "a1", "last_sample_at": _t(1)}),
        Write(table="telemetry_latest_state", mode="update",
              key_columns=["asset_id"],
              row={"asset_id": "a1", "last_sample_at": _t(1)}),
        Write(table="telemetry_latest_state", mode="append",
              key_columns=["asset_id"],
              row={"asset_id": "a1", "last_sample_at": _t(1)}),
    ]
    before = _snapshot()
    for w in writes:
        time_regression.note_written(w)
    assert _delta(before) == _expect()
    assert time_regression._last_written == kept


@pytest.mark.parametrize("bad", [
    _sample(at=datetime(2026, 11, 7, 3, 0, 0)),
    _sample(at="2026-11-07T03:00:00Z"),
    _sample(at=12345),
    Write(table="telemetry_latest_state", mode="upsert",
          key_columns=["asset_id"], row={"last_sample_at": T0}),
    _sample(asset="", at=T0),
    _sample(asset=None, at=T0),
    _sample(asset=7, at=T0),
], ids=["naive", "string", "int", "no_asset", "empty_asset", "none_asset",
        "int_asset"])
def test_bad_values_count_error_and_leave_state_alone(bad):
    time_regression.note_written(_sample(at=_t(10)))
    kept = dict(time_regression._last_written)
    before = _snapshot()
    time_regression.note_written(bad)
    assert _delta(before) == _expect(error=1)
    assert time_regression._last_written == kept
    before = _snapshot()
    time_regression.note_written(_sample(at=_t(5)))
    assert _delta(before) == _expect(older=1)


@pytest.mark.parametrize("bad_time", [
    datetime(2026, 11, 7, 3, 0, 0), "2026-11-07T03:00:00Z", 12345,
], ids=["naive", "string", "int"])
def test_bad_sample_time_for_a_new_asset_is_not_stored(bad_time):
    before = _snapshot()
    time_regression.note_written(_sample(asset="never-seen", at=bad_time))
    assert _delta(before) == _expect(error=1)
    assert time_regression._last_written == {}


class _BadRow:
    table = "telemetry_latest_state"
    mode = "upsert"
    row = None


@pytest.mark.parametrize("bad", [None, object(), _BadRow()],
                         ids=["none", "object", "row_none"])
def test_never_raises(bad):
    before = _snapshot()
    time_regression.note_written(bad)
    assert _delta(before) == _expect(error=1)


def test_bound_logic(monkeypatch):
    monkeypatch.setattr(time_regression, "MAX_ASSETS", 3)
    for name in ("a", "b", "c"):
        time_regression.note_written(_sample(asset=name, at=_t(10)))
    before = _snapshot()
    time_regression.note_written(_sample(asset="d", at=_t(10)))
    assert _delta(before) == _expect(table_full=1)
    assert "d" not in time_regression._last_written
    before = _snapshot()
    time_regression.note_written(_sample(asset="a", at=_t(1)))
    assert _delta(before) == _expect(older=1)
    assert set(time_regression._last_written) == {"a", "b", "c"}


def test_bound_real_size():
    assert time_regression.MAX_ASSETS == 65536
    started = time.monotonic()
    for i in range(65536):
        time_regression.note_written(_sample(asset=f"asset-{i}", at=T0))
    print(f"fill took {time.monotonic() - started:.2f}s")
    assert len(time_regression._last_written) == 65536
    before = _snapshot()
    time_regression.note_written(_sample(asset="one-more", at=T0))
    assert _delta(before) == _expect(table_full=1)
    assert len(time_regression._last_written) == 65536


def test_all_outcomes_exist_at_import():
    """A fresh interpreter that only imports the metrics module: every
    outcome is already a series at zero. Checked out of process, because
    reading a label in this process would create it."""
    src = str(Path(__file__).resolve().parents[1])
    code = (
        "import metrics, prometheus_client\n"
        "for o in %r:\n"
        "    v = prometheus_client.REGISTRY.get_sample_value(\n"
        "        'projector_time_regression_samples_total', {'outcome': o})\n"
        "    print(o, v)\n" % (OUTCOMES,))
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [src] + [p for p in env.get("PYTHONPATH", "").split(os.pathsep) if p])
    out = subprocess.run([sys.executable, "-B", "-c", code], env=env,
                         capture_output=True, text=True, timeout=60,
                         stdin=subprocess.DEVNULL)
    assert out.returncode == 0, out.stderr[-400:]
    assert out.stdout.split() == [w for o in OUTCOMES for w in (o, "0.0")]


# -- the _persist hook -------------------------------------------------------

class _Msg:
    def __init__(self, key, value):
        self._key = key
        self._value = value

    def value(self):
        return self._value

    def key(self):
        return self._key


class _Pool:
    def __init__(self, answer=1, error=None):
        self.answer = answer
        self.error = error
        self.writes = []

    async def execute(self, write):
        self.writes.append(write)
        if self.error:
            raise self.error
        return self.answer


def _worker(pool):
    worker = main.ConsumerWorker.__new__(main.ConsumerWorker)
    worker.mapping = Mapping(
        topic="telemetry-latest", handler="telemetry_latest",
        table="telemetry_latest_state", consumer_group="g",
        decode_as="proto", mode="upsert")
    worker._pool = pool
    worker._handler = get_handler("telemetry_latest")
    worker._decode = lambda raw: raw
    return worker


def _full(asset, sample_time):
    return {
        "asset": {"asset_id": asset, "callsign": "IRON-6"},
        "kinematics": {"position": {"ecef": {"x": {"value": 1.0, "unit": "m"}}}},
        "provenance": {"edge_id": "edge-01", "region_id": "region-01",
                       "sample_time": sample_time},
        "schema_revision": 1,
    }


def _status_only(asset, status="OPERATIONAL_STATUS_DESTROYED"):
    return {
        "asset": {"asset_id": asset},
        "operational_state": {"operational_status": status},
        "provenance": {"edge_id": "edge-01", "region_id": "region-01"},
    }


def _upserts():
    return metrics.UPSERTS.labels(table="telemetry_latest_state")._value.get()


def test_persist_counts_an_older_second_sample_and_changes_no_write():
    pool = _Pool()
    first = _full("a1", "2026-11-07T03:00:10Z")
    second = _full("a1", "2026-11-07T03:00:05Z")
    worker = _worker(pool)
    before, upserts = _snapshot(), _upserts()
    asyncio.run(worker._persist(_Msg(b"a1", first)))
    asyncio.run(worker._persist(_Msg(b"a1", second)))
    handler = get_handler("telemetry_latest")
    assert len(pool.writes) == 2
    for got, record in zip(pool.writes, (first, second)):
        want = handler("a1", record)
        # updated/status timestamps come from the clock: align them
        for k in ("updated_at", "reporting_status_at", "operational_status_at"):
            if k in want.row and k in got.row:
                want.row[k] = got.row[k]
        assert got == want
    assert _delta(before) == _expect(nothing_stored=1, older=1)
    assert _upserts() == upserts + 2


def test_persist_write_error_counts_nothing():
    worker = _worker(_Pool(error=PostgresWriteError("bad")))
    before = _snapshot()
    asyncio.run(worker._persist(_Msg(b"a1", _full("a1", "2026-11-07T03:00:10Z"))))
    assert _delta(before) == _expect()
    assert time_regression._last_written == {}


def test_persist_status_only_record_writes_but_counts_nothing():
    pool = _Pool()
    before = _snapshot()
    asyncio.run(_worker(pool)._persist(_Msg(b"a1", _status_only("a1"))))
    assert len(pool.writes) == 1
    assert "last_sample_at" not in pool.writes[0].row
    assert _delta(before) == _expect()
    assert time_regression._last_written == {}


def test_persist_removal_matching_no_row_counts_nothing():
    pool = _Pool(answer=0)
    before = _snapshot()
    asyncio.run(_worker(pool)._persist(
        _Msg(b"a1", _status_only("a1", "OPERATIONAL_STATUS_REMOVED"))))
    assert len(pool.writes) == 1
    assert pool.writes[0].mode == "update"
    assert _delta(before) == _expect()


def test_todays_behaviour_pinned_coalesced_message_is_never_compared():
    """Pins what happens today: of two messages for one key in one batch only
    the last survives _coalesce, so the dropped one is never compared."""
    worker = _worker(_Pool())
    batch = [_Msg(b"a1", _full("a1", "2026-11-07T03:00:10Z")),
             _Msg(b"a1", _full("a1", "2026-11-07T03:00:05Z"))]
    left = worker._coalesce(batch)
    assert len(left) == 1
    before = _snapshot()
    for msg in left:
        asyncio.run(worker._persist(msg))
    delta = _delta(before)
    assert sum(delta.values()) == 1
    assert delta["nothing_stored"] == 1


def test_main_calls_note_written_once_right_after_the_upsert_count():
    text = (Path(main.__file__)).read_text()
    assert text.count("note_written(write)") == 1
    match = re.search(
        r"async def _persist\(.*?\n(?=    (?:async )?def |\Z)", text, re.S)
    assert match is not None
    lines = [ln.strip() for ln in match.group(0).splitlines() if ln.strip()]
    i = lines.index("UPSERTS.labels(table=write.table).inc()")
    assert lines[i + 1] == "note_written(write)"
