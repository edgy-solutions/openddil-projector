"""A resupply record with one refused line writes nothing.

A line is refused for its quantity or for its munition type. Either way the
record's good lines are not written without it: a record is written whole
or not at all.

Every line is read even after a refused one, so what is counted does not
depend on the order of the lines: one count for each bad quantity line, as
before, and one count for a record with a munition type that cannot be
keyed.
"""
from __future__ import annotations

import itertools
import logging

import pytest

import metrics
from handlers import base, effector_launch
from handlers.base import refused_rows
from persistence import Write

INF = float("inf")
NAN = float("nan")
LABEL = "effector_resupply"
REASONS = [(LABEL, "bad_quantity"), (LABEL, "bad_munition_type")]
GOOD_TYPE = {"kind": 2, "domain": 9, "country": 225, "category": 2,
             "subcategory": 1, "specific": 1, "extra": 0}
OTHER_TYPE = {**GOOD_TYPE, "specific": 2}
GOOD_KEY = "2.9.225.2.1.1.0"
OTHER_KEY = "2.9.225.2.1.2.0"
BAD_TYPE = {**GOOD_TYPE, "kind": "zq-kind"}
BAD_TYPE_DETAIL = "munition_type.kind: expected a whole number, got str of length 7"
SECOND_BAD_TYPE = {**GOOD_TYPE, "country": [90817]}
_ABSENT = object()

# A quantity that is not a whole number of zero or more.
BAD_QUANTITY = {
    "a negative number": -1,
    "a negative whole float": -2.0,
    "a fraction": 1.5,
    "true": True,
    "false": False,
    "text": "zq-many",
    "digit text": "3",
    "empty text": "",
    "null": None,
    "no quantity member": _ABSENT,
    "a list": [3],
    "a mapping": {"zq-key": 3},
    "infinity": INF,
    "not a number": NAN,
}
# A line that is not a mapping has no quantity to read.
BAD_LINE = {
    "text": "zq-line",
    "a number": 90817,
    "null": None,
    "a list": [{"munition_type": GOOD_TYPE, "quantity": 3}],
    "true": True,
}


class _Pool:
    """Records every write the handler asks for. A read is not a write."""

    def __init__(self):
        self.writes: list[Write] = []

    async def row_exists(self, table, column, value):
        return True

    async def execute(self, write: Write):
        self.writes.append(write)


def _line(quantity, munition_type=GOOD_TYPE):
    line = {"munition_type": dict(munition_type)
            if isinstance(munition_type, dict) else munition_type}
    if quantity is not _ABSENT:
        line["quantity"] = quantity
    return line


def _record(lines):
    return {"pdu_type": "resupply_received", "event_urn": "zq-event:7",
            "launcher_urn": "zq-launcher:1", "supplier_urn": "zq-supplier:1",
            "supplies": lines,
            "ingest_timestamp": "2026-10-06T00:00:20Z",
            "provenance": {"edge_id": "edge-01", "region_id": "region-01"}}


def _counts():
    rows = refused_rows()
    return (rows.get(f"{LABEL}:bad_quantity", 0),
            rows.get(f"{LABEL}:bad_munition_type", 0),
            metrics.EFFECTOR_RESUPPLY_ROWS._value.get())


def _refusal_lines(caplog, reason):
    return [r for r in caplog.records
            if r.name == LABEL
            and r.getMessage().startswith(f"REFUSED row: {reason} (total=")]


async def _run(lines, caplog):
    """Handle one record; give the writes and how far each count moved."""
    caplog.set_level(logging.DEBUG, logger=LABEL)
    pool = _Pool()
    before = _counts()
    await effector_launch.handle("k", _record(lines), pool)
    after = _counts()
    return pool.writes, tuple(a - b for a, b in zip(after, before))


def _in_place(bad, place):
    lines = [_line(4), _line(6, OTHER_TYPE)]
    lines.insert(place, bad)
    return lines


@pytest.fixture(autouse=True)
def _every_refusal_logs():
    """refuse_row writes one line a minute for each reason; start each test fresh."""
    for key in REASONS:
        base._refuse_last_warn.pop(key, None)
    yield
    for key in REASONS:
        base._refuse_last_warn.pop(key, None)


# -- one bad quantity line refuses the record -----------------------------------

@pytest.mark.parametrize("place", [0, 1, 2])
@pytest.mark.parametrize("case", sorted(BAD_QUANTITY))
async def test_a_bad_quantity_line_refuses_the_whole_record(caplog, case, place):
    lines = _in_place(_line(BAD_QUANTITY[case]), place)

    writes, moved = await _run(lines, caplog)

    # The two good lines beside it are not written either.
    assert writes == []
    assert moved == (1, 0, 0)
    told = _refusal_lines(caplog, "bad_quantity")
    assert len(told) == 1 and told[0].levelno == logging.WARNING
    assert not _refusal_lines(caplog, "bad_munition_type")


@pytest.mark.parametrize("place", [0, 1, 2])
@pytest.mark.parametrize("case", sorted(BAD_LINE))
async def test_a_line_that_is_not_a_mapping_refuses_the_whole_record(caplog, case,
                                                                    place):
    writes, moved = await _run(_in_place(BAD_LINE[case], place), caplog)

    assert writes == []
    assert moved == (1, 0, 0)


@pytest.mark.parametrize("place", [0, 1, 2])
async def test_a_line_with_both_faults_refuses_the_record_by_its_quantity(caplog,
                                                                         place):
    lines = _in_place(_line(-1, BAD_TYPE), place)

    writes, moved = await _run(lines, caplog)

    # The quantity is read first, so the line's munition type is not counted.
    assert writes == []
    assert moved == (1, 0, 0)
    assert not _refusal_lines(caplog, "bad_munition_type")


async def test_each_bad_quantity_line_is_counted_and_nothing_is_written(caplog):
    lines = [_line(-1), _line(4), _line(1.5, OTHER_TYPE), _line(6, OTHER_TYPE),
             _line(True)]

    writes, moved = await _run(lines, caplog)

    assert writes == []
    assert moved == (3, 0, 0)
    # One line a minute for a reason, however many lines are counted.
    assert len(_refusal_lines(caplog, "bad_quantity")) == 1


async def test_a_record_of_bad_quantity_lines_only_writes_nothing(caplog):
    writes, moved = await _run([_line(-1), _line(None)], caplog)

    assert writes == []
    assert moved == (2, 0, 0)


# -- both kinds of bad line in one record ----------------------------------------

_FOUR_LINES = {"good": _line(4), "bad quantity": _line(-1, OTHER_TYPE),
               "bad type": _line(5, BAD_TYPE), "other good": _line(6, OTHER_TYPE)}


@pytest.mark.parametrize("order", sorted(itertools.permutations(_FOUR_LINES)),
                         ids=lambda order: ", ".join(order))
async def test_the_counts_do_not_depend_on_the_order_of_the_lines(caplog, order):
    writes, moved = await _run([dict(_FOUR_LINES[name]) for name in order], caplog)

    assert writes == []
    assert moved == (1, 1, 0)
    told = _refusal_lines(caplog, "bad_munition_type")
    assert [r.getMessage() for r in told] == [
        "REFUSED row: bad_munition_type "
        f"(total={refused_rows()[f'{LABEL}:bad_munition_type']} this process) "
        f"{BAD_TYPE_DETAIL}"]
    assert told[0].levelno == logging.WARNING
    assert len(_refusal_lines(caplog, "bad_quantity")) == 1


@pytest.mark.parametrize("order", [("bad quantity", "bad type", "bad quantity"),
                                   ("bad type", "bad quantity", "bad quantity"),
                                   ("bad quantity", "bad quantity", "bad type")])
async def test_two_bad_quantity_lines_and_a_bad_type_count_the_same_in_any_order(
        caplog, order):
    writes, moved = await _run([dict(_FOUR_LINES[name]) for name in order], caplog)

    assert writes == []
    assert moved == (2, 1, 0)


# -- a bad munition type is counted once for the record --------------------------

@pytest.mark.parametrize("types", [(BAD_TYPE, SECOND_BAD_TYPE),
                                   (BAD_TYPE, BAD_TYPE, BAD_TYPE)])
async def test_several_bad_type_lines_are_one_count_with_the_first_detail(caplog,
                                                                         types):
    lines = [_line(4)] + [_line(5, t) for t in types] + [_line(6, OTHER_TYPE)]

    writes, moved = await _run(lines, caplog)

    assert writes == []
    assert moved == (0, 1, 0)
    told = [r.getMessage() for r in _refusal_lines(caplog, "bad_munition_type")]
    assert len(told) == 1 and told[0].endswith(f" this process) {BAD_TYPE_DETAIL}")
    assert "90817" not in told[0] and "zq-" not in told[0]


# -- a good record is still written whole ----------------------------------------

async def test_a_good_record_is_written_whole_and_summed(caplog):
    lines = [_line(4), _line(6, OTHER_TYPE), _line(3.0), _line(0, OTHER_TYPE)]

    writes, moved = await _run(lines, caplog)

    assert moved == (0, 0, 2)
    assert {w.row["munition_type"]: w.row["quantity"] for w in writes} == {
        GOOD_KEY: 7, OTHER_KEY: 6}
    assert len(writes) == 2
    assert all(type(w.row["quantity"]) is int for w in writes)
    assert {w.row["event_urn"] for w in writes} == {"zq-event:7"}
    assert not [r for r in caplog.records if "REFUSED" in r.getMessage()]


async def test_one_good_line_is_one_row(caplog):
    writes, moved = await _run([_line(0)], caplog)

    assert moved == (0, 0, 1)
    assert [(w.row["munition_type"], w.row["quantity"]) for w in writes] == [
        (GOOD_KEY, 0)]
