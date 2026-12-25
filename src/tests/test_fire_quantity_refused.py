"""A fire whose quantity no whole number can be read from is refused.

The quantity cast used to raise out of the handler. Nothing was written
then either; what changes is that the fire is counted as a refusal under
`effector_launch:bad_quantity`, and the refusal line gives the field and
the value's shape, never the value.

What is refused is exactly what raised. A quantity that was written before
is still written, and the tests at the end pin each.
"""
from __future__ import annotations

import logging

import pytest

import metrics
from handlers import base, effector_launch
from handlers.base import refused_rows
from persistence import Write

INF = float("inf")
NAN = float("nan")
LABEL = "effector_launch"
KEY = (LABEL, "bad_quantity")
GOOD_TYPE = {"kind": 2, "domain": 9, "country": 225, "category": 2,
             "subcategory": 1, "specific": 1, "extra": 0}
_ABSENT = object()
IDS = ["zq-event", "zq-launcher", "zq-munition", "zq-target"]
# The interpreter reads digit text of up to 4,300 digits and raises on more.
DIGITS_AT_LIMIT = "7" * 4300
DIGITS_PAST_LIMIT = "7" * 4301

# the quantity, the detail the refusal line gives, text that must not be in it
BAD = {
    "text": ("zq-many", "str of length 7", ["zq-many"]),
    "empty text": ("", "str of length 0", []),
    "text with a decimal point": ("90817.5", "str of length 7", ["90817"]),
    "text of 10,000 characters": ("zq" * 5000, "str of length 10000", ["zqzq"]),
    "digit text past the digit limit": (
        DIGITS_PAST_LIMIT, "str of length 4301", ["7777"]),
    "bytes": (b"zq-many", "bytes of length 7", ["zq-many"]),
    "a list": ([90817], "list of length 1", ["90817"]),
    "a list of three": ([90817, 90818, 90819], "list of length 3", ["9081"]),
    "a list of 100": (list(range(90800, 90900)), "list of length 100", ["908"]),
    "an empty list": ([], "list of length 0", []),
    "a tuple": ((90817, 90818), "tuple of length 2", ["9081"]),
    "a mapping": ({"zq-key": 90817}, "dict of length 1", ["zq-key", "90817"]),
    "a mapping of three": (
        {"zq-a": 90817, "zq-b": 90818, "zq-c": 90819}, "dict of length 3",
        ["zq-", "9081"]),
    "an empty mapping": ({}, "dict of length 0", []),
    "null": (None, "NoneType", ["None "]),
    "infinity": (INF, "float", ["inf"]),
    "minus infinity": (-INF, "float", ["inf"]),
    "not a number": (NAN, "float", ["nan"]),
}

# the quantity, what is written for it: all written before this change too
WRITTEN = {
    "no quantity member": (_ABSENT, 0),
    "zero": (0, 0),
    "a whole number": (3, 3),
    "a negative number": (-3, -3),
    "digit text": ("3", 3),
    "digit text with spaces around": (" 3 ", 3),
    "digit text with an underscore": ("1_0", 10),
    "negative digit text": ("-3", -3),
    "a whole float": (3.0, 3),
    "a fraction, cut down": (3.9, 3),
    "a negative fraction, cut toward zero": (-3.9, -3),
    "true": (True, 1),
    "false": (False, 0),
    "a number past the store's column": (2**40, 2**40),
    "digit text at the digit limit": (DIGITS_AT_LIMIT, int(DIGITS_AT_LIMIT)),
}


class _Pool:
    """Records every call that writes. A read is not a write."""

    def __init__(self, *, admitted: bool = True):
        self._admitted = admitted
        self.writes: list[tuple[str, object]] = []

    async def row_exists(self, table, column, value):
        return self._admitted

    async def execute(self, write: Write):
        self.writes.append(("execute", write))

    async def join_munition_track_launcher(self, **kwargs):
        self.writes.append(("join_munition_track_launcher", kwargs))
        return 0


def _fire(quantity=1, **over):
    rec = {"pdu_type": "fire", "event_urn": "zq-event:1",
           "launcher_urn": "zq-launcher:1", "munition_urn": "zq-munition:1",
           "target_urn": "zq-target:1", "munition_type": dict(GOOD_TYPE),
           "ingest_timestamp": "2026-10-06T00:00:00Z",
           "provenance": {"edge_id": "edge-01", "region_id": "region-01"}}
    if quantity is not _ABSENT:
        rec["quantity"] = quantity
    rec.update(over)
    return rec


def _count(reason="bad_quantity", label=LABEL):
    return refused_rows().get(f"{label}:{reason}", 0)


def _refused_metric():
    return {labels: child._value.get()
            for labels, child in list(metrics.EFFECTOR_REFUSED._metrics.items())}


def _records(caplog):
    return [r for r in caplog.records if r.name == LABEL]


@pytest.fixture(autouse=True)
def _every_refusal_logs():
    """refuse_row writes one line a minute for each reason; start each test fresh."""
    keys = [KEY, (LABEL, "bad_munition_type"), (LABEL, "missing_key")]
    for key in keys:
        base._refuse_last_warn.pop(key, None)
    yield
    for key in keys:
        base._refuse_last_warn.pop(key, None)


# -- refused ---------------------------------------------------------------------

@pytest.mark.parametrize("case", sorted(BAD))
async def test_a_fire_with_a_bad_quantity_is_refused_and_writes_nothing(caplog, case):
    value, shape, hidden = BAD[case]
    pool = _Pool()
    before = _count()
    caplog.set_level(logging.DEBUG, logger=LABEL)

    await effector_launch.handle("k", _fire(value), pool)

    # Neither the launch row nor the munition track's join is asked for.
    assert pool.writes == []
    assert _count() == before + 1
    records = _records(caplog)
    assert [r.getMessage() for r in records] == [
        f"REFUSED row: bad_quantity (total={before + 1} this process) "
        f"quantity: expected a whole number, got {shape}"]
    assert records[0].levelno == logging.WARNING
    assert not [h for h in hidden + IDS if h in records[0].getMessage()]


@pytest.mark.parametrize("case", sorted(BAD))
async def test_a_bad_quantity_does_not_raise_and_counts_under_no_other_reason(case):
    value = BAD[case][0]
    before = dict(refused_rows())
    metric_before = _refused_metric()

    await effector_launch.handle("k", _fire(value), _Pool())

    after = dict(refused_rows())
    moved = {k: after[k] - before.get(k, 0) for k in after
             if after[k] != before.get(k, 0)}
    assert moved == {"effector_launch:bad_quantity": 1}
    # The refused-fires metric gets no series for it and none of its moves,
    # as it gets none for a missing key.
    assert _refused_metric() == metric_before


# -- the order of the refusals ---------------------------------------------------

async def test_a_fire_with_no_event_is_refused_for_its_key_first():
    before = (_count(), _count("missing_key"))
    pool = _Pool()

    await effector_launch.handle("k", _fire("zq-many", event_urn=None), pool)

    assert pool.writes == []
    assert (_count(), _count("missing_key")) == (before[0], before[1] + 1)


async def test_an_unknown_launcher_is_refused_before_the_quantity_is_read():
    before = _count()
    unknown = metrics.EFFECTOR_REFUSED.labels(reason="unknown_launcher")._value.get()
    pool = _Pool(admitted=False)

    await effector_launch.handle("k", _fire("zq-many"), pool)

    assert pool.writes == []
    assert _count() == before
    assert (metrics.EFFECTOR_REFUSED.labels(reason="unknown_launcher")._value.get()
            == unknown + 1)


async def test_a_fire_with_both_faults_is_counted_by_its_munition_type(caplog):
    before = (_count(), _count("bad_munition_type"))
    caplog.set_level(logging.DEBUG, logger=LABEL)
    pool = _Pool()

    await effector_launch.handle(
        "k", _fire("zq-many", munition_type={**GOOD_TYPE, "kind": "zq-kind"}), pool)

    assert pool.writes == []
    assert (_count(), _count("bad_munition_type")) == (before[0], before[1] + 1)
    assert len(_records(caplog)) == 1


# -- written before, written now -------------------------------------------------

@pytest.mark.parametrize("case", sorted(WRITTEN))
async def test_a_quantity_that_was_written_before_is_still_written(caplog, case):
    value, stored = WRITTEN[case]
    pool = _Pool()
    before = _count()
    caplog.set_level(logging.DEBUG, logger=LABEL)

    await effector_launch.handle("k", _fire(value), pool)

    assert [name for name, _ in pool.writes] == ["execute",
                                                 "join_munition_track_launcher"]
    row = pool.writes[0][1].row
    assert row["quantity"] == stored and type(row["quantity"]) is int
    assert row["event_urn"] == "zq-event:1"
    assert row["launcher_asset_id"] == "zq-launcher:1"
    assert row["munition_asset_id"] == "zq-munition:1"
    assert row["target_asset_id"] == "zq-target:1"
    assert row["munition_type"] == "2.9.225.2.1.1.0"
    assert _count() == before
    assert not [r for r in _records(caplog) if "REFUSED" in r.getMessage()]
