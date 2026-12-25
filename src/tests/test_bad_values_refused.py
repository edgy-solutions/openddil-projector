"""Three bad values that used to raise are refused instead.

A munition type that cannot be keyed (in a fire, a resupply line or a
munition track), a detonation result no whole number can be read from, and a
parts-availability time no datetime holds each raised out of the handler.
Each is now refused under a reason of its own, before anything is written,
and the refusal line gives the field and the value's shape, never the value.

Values that were written before are still written; the tests at the end of
each part pin them.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone

import pytest

import metrics
from handlers import base, effector_launch, munition_track, parts_availability
from handlers.base import refused_rows
from handlers.effector_launch import munition_type_key
from persistence import Write

INF = float("inf")
NAN = float("nan")
GOOD_TYPE = {"kind": 2, "domain": 9, "country": 225, "category": 2,
             "subcategory": 1, "specific": 1, "extra": 0}
OTHER_TYPE = {**GOOD_TYPE, "specific": 2}
NEW_REASONS = [("effector_launch", "bad_munition_type"),
               ("effector_resupply", "bad_munition_type"),
               ("munition_track", "bad_munition_type"),
               ("effector_launch", "bad_detonation_result"),
               ("parts_availability", "observed_at_out_of_range")]
# Read when this file is imported, before any test has made a series.
_TRACK_REASONS_AT_IMPORT = {k[0] for k in metrics.MUNITION_TRACK_REFUSED._metrics}


class _Pool:
    """Records every write the handlers ask for. A read is not a write."""

    def __init__(self, *, admitted: bool = True):
        self._admitted = admitted
        self.writes: list[tuple[str, object]] = []

    async def row_exists(self, table, column, value):
        return self._admitted

    async def execute(self, write: Write):
        self.writes.append(("execute", write))

    async def apply_effector_detonation(self, **kwargs):
        self.writes.append(("apply_effector_detonation", kwargs))
        return "updated", None

    async def terminate_munition_track(self, **kwargs):
        self.writes.append(("terminate_munition_track", kwargs))
        return "terminated"

    async def join_munition_track_launcher(self, **kwargs):
        self.writes.append(("join_munition_track_launcher", kwargs))
        return 0

    async def upsert_munition_track(self, **kwargs):
        self.writes.append(("upsert_munition_track", kwargs))
        return "inserted", False


def _fire(**over):
    rec = {"pdu_type": "fire", "event_urn": "zq-event:1", "launcher_urn": "zq-launcher:1",
           "munition_urn": "zq-munition:1", "target_urn": None,
           "munition_type": dict(GOOD_TYPE), "quantity": 1,
           "ingest_timestamp": "2026-10-06T00:00:00Z",
           "provenance": {"edge_id": "edge-01", "region_id": "region-01"}}
    rec.update(over)
    return rec


def _detonation(**over):
    rec = {"pdu_type": "detonation", "event_urn": "zq-event:1",
           "munition_urn": "zq-munition:1", "detonation_result": 1,
           "ingest_timestamp": "2026-10-06T00:00:10Z",
           "provenance": {"edge_id": "edge-01", "region_id": "region-01"}}
    rec.update(over)
    return rec


def _resupply(munition_type):
    """Two good lines around the line under test."""
    return {"pdu_type": "resupply_received", "event_urn": "zq-event:7",
            "launcher_urn": "zq-launcher:1",
            "supplies": [{"munition_type": dict(GOOD_TYPE), "quantity": 4},
                         {"munition_type": munition_type, "quantity": 5},
                         {"munition_type": dict(OTHER_TYPE), "quantity": 6}],
            "ingest_timestamp": "2026-10-06T00:00:20Z",
            "provenance": {"edge_id": "edge-01", "region_id": "region-01"}}


def _track(**over):
    rec = {"munition_urn": "zq-munition:1", "munition_type": dict(GOOD_TYPE),
           "location_ecef": {"x": 1.0, "y": 2.0, "z": 3.0},
           "sample_time": "2026-10-06T00:00:05Z",
           "provenance": {"edge_id": "edge-01", "region_id": "region-01"}}
    rec.update(over)
    return rec


def _parts(**over):
    rec = {"site": "zq-site", "part_ref": "zq-part", "on_hand": 5,
           "observed_at_ns": 1_760_000_000_123_000_000,
           "provenance": {"originator_nation": "AAA", "releasable_to": []}}
    rec.update(over)
    return rec


def _count(label, reason):
    return refused_rows().get(f"{label}:{reason}", 0)


def _lines(caplog, label):
    return [r.getMessage() for r in caplog.records
            if r.name == label and r.getMessage().startswith("REFUSED row")]


def _track_refused(reason):
    return metrics.MUNITION_TRACK_REFUSED.labels(reason=reason)._value.get()


@pytest.fixture(autouse=True)
def _every_refusal_logs():
    """refuse_row writes one line a minute for each reason; start each test fresh."""
    for key in NEW_REASONS:
        base._refuse_last_warn.pop(key, None)
    yield
    for key in NEW_REASONS:
        base._refuse_last_warn.pop(key, None)


# -- a munition type that cannot be keyed ---------------------------------------

def _with(part, value):
    return {**GOOD_TYPE, part: value}


# the munition type, the detail the refusal line gives, text that must not be in it
BAD_TYPE = {
    "the whole value is text": (
        "zq-shell", "munition_type: expected a mapping, got str of length 8", ["zq-shell"]),
    "the whole value is a list": (
        [2, 9, 90817], "munition_type: expected a mapping, got list of length 3", ["90817"]),
    "the whole value is a number": (
        90817, "munition_type: expected a mapping, got int", ["90817"]),
    "the whole value is true": (
        True, "munition_type: expected a mapping, got bool", ["True"]),
    "kind is text": (
        _with("kind", "zq-kind"),
        "munition_type.kind: expected a whole number, got str of length 7", ["zq-kind"]),
    "domain is empty text": (
        _with("domain", ""),
        "munition_type.domain: expected a whole number, got str of length 0", []),
    "country is a list": (
        _with("country", [90817]),
        "munition_type.country: expected a whole number, got list of length 1", ["90817"]),
    "category is a mapping": (
        _with("category", {"zq-key": 90817}),
        "munition_type.category: expected a whole number, got dict of length 1",
        ["zq-key", "90817"]),
    "subcategory is null": (
        _with("subcategory", None),
        "munition_type.subcategory: expected a whole number, got NoneType", []),
    "specific is infinity": (
        _with("specific", INF),
        "munition_type.specific: expected a whole number, got float", ["inf"]),
    "extra is not a number": (
        _with("extra", NAN),
        "munition_type.extra: expected a whole number, got float", ["nan"]),
}
URNS = ["zq-event", "zq-launcher", "zq-munition"]


def _check_refusal(caplog, label, reason, before, detail, hidden):
    assert _count(label, reason) == before + 1
    lines = _lines(caplog, label)
    assert lines == [f"REFUSED row: {reason} (total={before + 1} this process) {detail}"]
    assert not [h for h in hidden if h in lines[0]]


@pytest.mark.parametrize("case", sorted(BAD_TYPE))
async def test_fire_with_a_bad_munition_type_is_refused_and_writes_nothing(caplog, case):
    value, detail, hidden = BAD_TYPE[case]
    pool = _Pool()
    before = _count("effector_launch", "bad_munition_type")
    caplog.set_level(logging.WARNING, logger="effector_launch")

    await effector_launch.handle("k", _fire(munition_type=value), pool)

    assert pool.writes == []
    _check_refusal(caplog, "effector_launch", "bad_munition_type", before,
                   detail, hidden + URNS)


@pytest.mark.parametrize("case", sorted(BAD_TYPE))
async def test_resupply_with_a_bad_munition_type_line_is_refused_whole(caplog, case):
    value, detail, hidden = BAD_TYPE[case]
    pool = _Pool()
    before = _count("effector_resupply", "bad_munition_type")
    caplog.set_level(logging.WARNING, logger="effector_resupply")

    await effector_launch.handle("k", _resupply(value), pool)

    # The two good lines around it are not written either: all or nothing.
    assert pool.writes == []
    _check_refusal(caplog, "effector_resupply", "bad_munition_type", before,
                   detail, hidden + URNS)


@pytest.mark.parametrize("case", sorted(BAD_TYPE))
async def test_munition_track_with_a_bad_munition_type_is_refused(caplog, case):
    value, detail, hidden = BAD_TYPE[case]
    pool = _Pool()
    before = _count("munition_track", "bad_munition_type")
    metric_before = _track_refused("bad_munition_type")
    caplog.set_level(logging.WARNING, logger="munition_track")

    await munition_track.handle("k", _track(munition_type=value), pool)

    assert pool.writes == []
    assert _track_refused("bad_munition_type") == metric_before + 1
    _check_refusal(caplog, "munition_track", "bad_munition_type", before,
                   detail, hidden + URNS)


def test_the_track_reason_has_a_series_from_the_start():
    assert "bad_munition_type" in _TRACK_REASONS_AT_IMPORT


async def test_an_unknown_launcher_is_still_counted_as_that_first():
    """The launcher is tested before the munition type, as before."""
    pool = _Pool(admitted=False)
    before = _count("effector_launch", "bad_munition_type")
    unknown = metrics.EFFECTOR_REFUSED.labels(reason="unknown_launcher")._value.get()

    await effector_launch.handle("k", _fire(munition_type="zq-shell"), pool)

    assert pool.writes == []
    assert _count("effector_launch", "bad_munition_type") == before
    assert (metrics.EFFECTOR_REFUSED.labels(reason="unknown_launcher")._value.get()
            == unknown + 1)


# the munition type, the key it is stored under: written before, written now
KEYED = {
    "a part given as digit text": (_with("kind", "7"), "7.9.225.2.1.1.0"),
    "a fraction is cut down": (_with("domain", 9.9), "2.9.225.2.1.1.0"),
    "true counts as one": (_with("extra", True), "2.9.225.2.1.1.1"),
    "a negative number": (_with("extra", -3), "2.9.225.2.1.1.-3"),
    "a missing part is zero": ({"kind": 2}, "2.0.0.0.0.0.0"),
    "null is all zeros": (None, "0.0.0.0.0.0.0"),
    "an empty mapping is all zeros": ({}, "0.0.0.0.0.0.0"),
    "empty text is all zeros": ("", "0.0.0.0.0.0.0"),
    "an empty list is all zeros": ([], "0.0.0.0.0.0.0"),
    "zero is all zeros": (0, "0.0.0.0.0.0.0"),
}


@pytest.mark.parametrize("case", sorted(KEYED))
async def test_a_munition_type_keyed_before_is_still_written(case):
    value, key = KEYED[case]
    fire, track = _Pool(), _Pool()

    await effector_launch.handle("k", _fire(munition_type=value), fire)
    await munition_track.handle("k", _track(munition_type=value), track)

    assert fire.writes[0][0] == "execute"
    assert fire.writes[0][1].row["munition_type"] == key
    assert track.writes == [("upsert_munition_track", track.writes[0][1])]
    assert track.writes[0][1]["munition_type"] == key


ODD = ["zq", "7", "", [1], [], {"a": 1}, {}, None, True, False, 1.5, INF, NAN,
       10**30, -3, 0]


def test_the_check_refuses_exactly_what_the_key_function_raises_on():
    values = list(ODD) + [_with(part, odd) for odd in ODD
                          for part in ("kind", "category", "extra")]
    disagree = []
    for value in values:
        try:
            munition_type_key(value)
            keyed = True
        except Exception:  # noqa: BLE001 - any raise is the point
            keyed = False
        if keyed != (effector_launch.munition_type_problem(value) is None):
            disagree.append(repr(value))
    assert disagree == []
    assert len(values) == 64


# -- a detonation result no whole number can be read from -----------------------

BAD_RESULT = {
    "text": ("zq-result", "str of length 9", ["zq-result"]),
    "a list": ([90817], "list of length 1", ["90817"]),
    "a mapping": ({"zq-key": 90817}, "dict of length 1", ["zq-key", "90817"]),
    "infinity": (INF, "float", ["inf"]),
    "not a number": (NAN, "float", ["nan"]),
}


@pytest.mark.parametrize("case", sorted(BAD_RESULT))
async def test_a_bad_detonation_result_is_refused_and_writes_nothing(caplog, case):
    value, shape, hidden = BAD_RESULT[case]
    pool = _Pool()
    before = _count("effector_launch", "bad_detonation_result")
    caplog.set_level(logging.WARNING, logger="effector_launch")

    await effector_launch.handle("k", _detonation(detonation_result=value), pool)

    # Neither the launch row nor the munition's track is touched.
    assert pool.writes == []
    _check_refusal(caplog, "effector_launch", "bad_detonation_result", before,
                   f"detonation_result: expected a whole number, got {shape}",
                   hidden + URNS)


# the result on the record, the code stored, the terminal state: as before
READ_RESULT = {
    "a whole number": (6, 6, "dud"),
    "digit text": ("5", 5, "detonated"),
    "a fraction is cut down": (6.7, 6, "dud"),
    "true counts as one": (True, 1, "entity_impact"),
    "null is zero": (None, 0, "other"),
    "empty text is zero": ("", 0, "other"),
    "an empty list is zero": ([], 0, "other"),
    "an unmapped code": (99, 99, "other"),
}


@pytest.mark.parametrize("case", sorted(READ_RESULT))
async def test_a_detonation_result_read_before_is_still_applied(case):
    value, code, state = READ_RESULT[case]
    pool = _Pool()
    before = _count("effector_launch", "bad_detonation_result")

    await effector_launch.handle("k", _detonation(detonation_result=value), pool)

    assert [name for name, _ in pool.writes] == ["apply_effector_detonation",
                                                 "terminate_munition_track"]
    for _, kwargs in pool.writes:
        assert kwargs["detonation_result"] == code
        assert kwargs["terminal_state"] == state
    assert _count("effector_launch", "bad_detonation_result") == before


async def test_a_detonation_with_no_result_is_applied_as_zero():
    pool = _Pool()
    rec = _detonation()
    del rec["detonation_result"]

    await effector_launch.handle("k", rec, pool)

    assert [k["detonation_result"] for _, k in pool.writes] == [0, 0]
    assert [k["terminal_state"] for _, k in pool.writes] == ["other", "other"]


# -- a parts-availability time no datetime holds --------------------------------

YEAR_10000 = 253_402_300_800 * 10**9          # the first second of year 10000
BEFORE_YEAR_1 = -62_135_596_801 * 10**9       # the last second before year 1
OUT_OF_RANGE = {
    "the first second of year 10000": YEAR_10000,
    "far in the future": 10**40,
    "the last second before year 1": BEFORE_YEAR_1,
    "far in the past": -(10**40),
}


@pytest.mark.parametrize("case", sorted(OUT_OF_RANGE))
def test_a_parts_time_out_of_range_is_refused(caplog, case):
    value = OUT_OF_RANGE[case]
    before = _count("parts_availability", "observed_at_out_of_range")
    caplog.set_level(logging.WARNING, logger="parts_availability")

    write = parts_availability.handle("k", _parts(observed_at_ns=value))

    assert write is None
    _check_refusal(caplog, "parts_availability", "observed_at_out_of_range", before,
                   "observed_at_ns: expected nanoseconds within years 1 to 9999, "
                   "got int",
                   [str(abs(value)), "zq-site", "zq-part"])


@pytest.mark.parametrize("ns,expected", [
    (YEAR_10000 - 10**9, datetime(9999, 12, 31, 23, 59, 59, tzinfo=timezone.utc)),
    (BEFORE_YEAR_1 + 10**9, datetime(1, 1, 1, 0, 0, 0, tzinfo=timezone.utc)),
    (0, datetime(1970, 1, 1, tzinfo=timezone.utc)),
])
def test_a_parts_time_at_the_edge_of_the_range_is_still_written(ns, expected):
    before = _count("parts_availability", "observed_at_out_of_range")

    write = parts_availability.handle("k", _parts(observed_at_ns=ns))

    assert isinstance(write, Write)
    assert write.row["observed_at"] == expected
    assert _count("parts_availability", "observed_at_out_of_range") == before


# -- the fire row's quantity ----------------------------------------------------

@pytest.mark.parametrize("quantity", ["zq-many", "", [1], {"zq": 1}, None, INF, NAN])
async def test_a_fire_quantity_that_is_not_a_number_is_refused(quantity):
    """These raised out of the handler before, with nothing written. Now each
    is refused under `bad_quantity`, still with nothing written."""
    pool = _Pool()
    before = _count("effector_launch", "bad_quantity")

    await effector_launch.handle("k", _fire(quantity=quantity), pool)

    assert pool.writes == []
    assert _count("effector_launch", "bad_quantity") == before + 1
