"""indicators -> indicators (ADR-0053 section 1, projector side).

A row is one open-to-close span keyed (indicator_id, opened_at). While open its
count may rise and it may close; nothing else changes and a closed row never
changes. The first part needs no database. The real-Postgres part skips when
PROJECTOR_TEST_PG_DSN is unset (and fails under CI). It creates the two tables
from a copy of the stack repository's DDL kept in this file; one test compares
the copy with the migration file whenever that file is beside this repository.
"""
from __future__ import annotations

import copy
import json
import logging
import os
import re
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest

import handlers.base as base_mod
import handlers.indicators as ind_mod
from config import NEVER_PRUNED_TABLES, load_config
from handlers import get_handler
from handlers.base import refused_rows
from handlers.failure_episodes import body_sha256 as fe_body_sha256
from handlers.indicators import DETECTORS, DETECTORS_NOT_BUILT, handle
from metrics import INDICATOR_WRITES
from persistence.postgres import PostgresPool, PostgresWriteError, StoredHashOutcome

CONFIG_YAML = Path(__file__).parent.parent / "config" / "projector_config.yaml"
ROW_COLUMNS = [
    "indicator_id", "opened_at", "detector", "asset_id", "source",
    "owning_tier", "left_side", "right_side", "closed_at", "count",
    "originator_nation", "releasable_to", "label_key", "label", "body_sha256",
    "updated_at"]
IDENTITY = ["detector", "asset_id", "source", "owning_tier", "left_side",
            "right_side", "originator_nation", "releasable_to"]
OUTCOMES = ("inserted", "advanced", "closed", "duplicate", "stale", "conflict",
            "withheld")
T0 = 1700000000000000000


def side(record: str = "tracks", value=None, source_class: str = "observed") -> dict:
    return {"record": record, "columns": ["lat", "lon"],
            "value": {"lat": 1.5, "lon": 2.5} if value is None else value,
            "provenance": {"source_class": source_class}}


def rec(n: int = 1, **over) -> dict:
    r = {
        "indicator_id": f"ind-t-{n:05d}",
        "detector": "duplicate_id",
        "asset_id": "asset-t-1",
        "owning_tier": "edge",
        "left": side("tracks", {"x": 1}, "observed"),
        "right": side("declarations", {"x": 2}, "declared"),
        "opened_at_ns": T0 + n * 1_000_000_000,
        "count": 1,
        "originator_nation": "ATL",
        "releasable_to": ["BDR"],
    }
    r.update(over)
    return r


def closed(r: dict, count: int | None = None, after_s: int = 10) -> dict:
    c = copy.deepcopy(r)
    c["closed_at_ns"] = r["opened_at_ns"] + after_s * 1_000_000_000
    if count is not None:
        c["count"] = count
    return c


class FakePool:
    """Stand-in for PostgresPool.write_indicator and the withheld upsert."""

    def __init__(self, outcome="inserted"):
        self.outcome = outcome
        self.writes: list[dict] = []
        self.withheld: dict[tuple, dict] = {}
        self.raise_on_write: Exception | None = None
        self.policy: str | None = None

    async def fetch_label_policy_id(self) -> str | None:
        return self.policy

    async def upsert_indicator_withheld(self, row: dict) -> None:
        k = (row["body_sha256"], row["stage"], row["reason"])
        if k in self.withheld:
            self.withheld[k]["times_seen"] += 1
        else:
            self.withheld[k] = {**row, "times_seen": 1}

    async def write_indicator(self, row: dict) -> str:
        self.writes.append(dict(row))
        if self.raise_on_write is not None:
            raise self.raise_on_write
        return self.outcome


def count_of(outcome: str) -> float:
    return INDICATOR_WRITES.labels(outcome=outcome)._value.get()


def counts() -> dict[str, float]:
    return {o: count_of(o) for o in OUTCOMES}


async def project(pool: FakePool, record: dict) -> None:
    await handle("k", record, pool)


async def written(record: dict) -> dict:
    p = FakePool()
    await project(p, record)
    assert len(p.writes) == 1 and not p.withheld
    return p.writes[0]


def only_withheld(p: FakePool) -> dict:
    assert len(p.withheld) == 1
    return next(iter(p.withheld.values()))


# -- the good records ---------------------------------------------------------

async def test_good_open_record_one_write_every_column_in_order():
    r = rec()
    row = await written(r)
    assert list(row) == ROW_COLUMNS
    assert row["indicator_id"] == r["indicator_id"]
    assert row["opened_at"] == datetime(2023, 11, 14, 22, 13, 21, tzinfo=timezone.utc)
    assert row["source"] is None and row["asset_id"] == "asset-t-1"
    assert row["closed_at"] is None and row["count"] == 1
    assert row["left_side"] == r["left"] and row["right_side"] == r["right"]
    assert row["releasable_to"] == ["BDR"] and row["originator_nation"] == "ATL"
    assert row["label_key"] is None and row["label"] is None
    assert row["body_sha256"] == fe_body_sha256(r)
    assert isinstance(row["updated_at"], datetime)


async def test_good_closed_record():
    r = closed(rec(), count=4)
    row = await written(r)
    assert row["closed_at"] == datetime(2023, 11, 14, 22, 13, 31, tzinfo=timezone.utc)
    assert row["count"] == 4


async def test_source_only_record_names_no_asset():
    r = rec()
    del r["asset_id"]
    r["source"] = "feed-1"
    row = await written(r)
    assert row["asset_id"] is None and row["source"] == "feed-1"


async def test_record_with_both_subjects():
    r = rec(source="feed-1")
    row = await written(r)
    assert (row["asset_id"], row["source"]) == ("asset-t-1", "feed-1")


@pytest.mark.parametrize("name", DETECTORS)
async def test_each_built_detector_is_accepted(name):
    row = await written(rec(detector=name))
    assert row["detector"] == name


async def test_detector_names_are_the_eight():
    assert len(DETECTORS) == 8 and DETECTORS_NOT_BUILT == ("config_drift",)


async def test_null_value_is_accepted():
    r = rec()
    r["left"]["value"] = None
    row = await written(r)
    assert row["left_side"]["value"] is None and "value" in row["left_side"]


async def test_provenance_with_extra_keys_is_stored_as_given():
    r = rec()
    r["right"]["provenance"] = {"source_class": "derived", "from": ["a", "b"], "n": 3}
    row = await written(r)
    assert row["right_side"]["provenance"] == r["right"]["provenance"]


# -- refusals -----------------------------------------------------------------

def _del(key):
    return lambda r: r.pop(key)


def _set(key, value):
    return lambda r: r.__setitem__(key, value)


def _side_cases():
    cases = [
        ("not_an_object", lambda s: "text"),
        ("a_list", lambda s: [s]),
        ("null", lambda s: None),
        ("empty_record", lambda s: {**s, "record": ""}),
        ("record_not_string", lambda s: {**s, "record": 4}),
        ("columns_not_a_list", lambda s: {**s, "columns": "lat"}),
        ("empty_columns", lambda s: {**s, "columns": []}),
        ("non_string_column", lambda s: {**s, "columns": ["lat", 3]}),
        ("empty_column", lambda s: {**s, "columns": ["lat", ""]}),
        ("provenance_not_an_object", lambda s: {**s, "provenance": "observed"}),
        ("missing_source_class", lambda s: {**s, "provenance": {"other": 1}}),
        ("unknown_source_class", lambda s: {**s, "provenance": {"source_class": "guessed"}}),
        ("source_class_not_string", lambda s: {**s, "provenance": {"source_class": ["observed"]}}),
        ("extra_key", lambda s: {**s, "extra": 1}),
    ]
    for k in ("record", "columns", "value", "provenance"):
        cases.append((f"missing_{k}", lambda s, k=k: {a: b for a, b in s.items() if a != k}))
    return cases


SIDE_CASES = _side_cases()
SIDE_PARAMS = [pytest.param(which, fn, id=f"{which}-{name}")
               for which in ("left", "right") for name, fn in SIDE_CASES]

REFUSALS = [
    (_del("indicator_id"), "missing_indicator_id"),
    (_set("indicator_id", ""), "missing_indicator_id"),
    (_set("indicator_id", 7), "missing_indicator_id"),
    (_del("opened_at_ns"), "missing_opened_at"),
    (_set("opened_at_ns", 0), "missing_opened_at"),
    (_set("opened_at_ns", True), "missing_opened_at"),
    (_set("opened_at_ns", "1"), "missing_opened_at"),
    (_set("opened_at_ns", 1.5), "missing_opened_at"),
    (_set("extra", 1), "unknown_field"),
    (_set("detector", "config_drift"), "detector_not_built"),
    (_set("detector", "no_such"), "unknown_detector"),
    (_set("detector", 5), "unknown_detector"),
    (_set("detector", ["duplicate_id"]), "unknown_detector"),
    (_del("detector"), "unknown_detector"),
    (_del("owning_tier"), "missing_owning_tier"),
    (_set("owning_tier", ""), "missing_owning_tier"),
    (_set("asset_id", ""), "bad_asset_id"),
    (_set("asset_id", None), "bad_asset_id"),
    (_set("asset_id", 3), "bad_asset_id"),
    (_set("source", ""), "bad_source"),
    (_set("source", None), "bad_source"),
    (_set("source", ["x"]), "bad_source"),
    (_del("asset_id"), "missing_subject"),
    (_del("left"), "bad_left"),
    (_del("right"), "bad_right"),
    (lambda r: r.__setitem__("right", copy.deepcopy(r["left"])), "sides_identical"),
    (_set("closed_at_ns", None), "bad_closed_at"),
    (_set("closed_at_ns", 0), "bad_closed_at"),
    (_set("closed_at_ns", True), "bad_closed_at"),
    (_set("closed_at_ns", "5"), "bad_closed_at"),
    (lambda r: r.__setitem__("closed_at_ns", r["opened_at_ns"] - 1), "closed_before_opened"),
    (_del("count"), "bad_count"),
    (_set("count", 0), "bad_count"),
    (_set("count", -1), "bad_count"),
    (_set("count", True), "bad_count"),
    (_set("count", 1.0), "bad_count"),
    (_set("count", "1"), "bad_count"),
    (_set("count", 9223372036854775808), "bad_count"),
    (_del("originator_nation"), "unlabelled"),
    (_set("originator_nation", ""), "unlabelled"),
    (_del("releasable_to"), "missing_releasable_to"),
    (_set("releasable_to", None), "missing_releasable_to"),
    (_set("releasable_to", "BDR"), "bad_releasable_to"),
    (_set("releasable_to", ["BDR", 7]), "bad_releasable_to"),
    (_set("releasable_to", ["BDR", ""]), "bad_releasable_to"),
    (_set("releasable_to", [None]), "bad_releasable_to"),
    (_set("releasable_to", [["BDR"]]), "bad_releasable_to"),
    (_set("releasable_to", [True]), "bad_releasable_to"),
]


@pytest.mark.parametrize("mutate, reason", REFUSALS)
async def test_refusals_counted_and_kept(mutate, reason):
    name = f"indicators:{reason}"
    before = refused_rows().get(name, 0)
    r = rec()
    mutate(r)
    p = FakePool()
    w0 = count_of("withheld")
    await handle("k", r, p)
    assert not p.writes
    assert refused_rows().get(name, 0) == before + 1
    w = only_withheld(p)
    assert (w["stage"], w["reason"]) == ("projector", reason)
    assert w["body"] == r and w["body_sha256"] == fe_body_sha256(r)
    assert count_of("withheld") == w0 + 1


# A time no datetime can hold: past year 9999, and past what a timedelta holds.
TOO_LARGE = [10**21, 10**30]


@pytest.mark.parametrize("ns", TOO_LARGE)
async def test_an_opened_at_too_large_for_a_datetime_is_refused_not_raised(ns):
    r = rec(opened_at_ns=ns)
    p = FakePool()
    await handle("k", r, p)
    assert not p.writes
    w = only_withheld(p)
    assert (w["stage"], w["reason"]) == ("projector", "missing_opened_at")
    assert w["opened_at"] is None and w["body"] == r


@pytest.mark.parametrize("ns", TOO_LARGE)
async def test_a_closed_at_too_large_for_a_datetime_is_refused_not_raised(ns):
    r = rec(closed_at_ns=ns)
    p = FakePool()
    await handle("k", r, p)
    assert not p.writes
    w = only_withheld(p)
    assert (w["stage"], w["reason"]) == ("projector", "bad_closed_at")
    assert w["opened_at"] is not None


@pytest.mark.parametrize("left, right", [
    (True, 1), (1, True), (False, 0), ({"a": [True]}, {"a": [1]}),
    ([1, 2], [1, 2, 3]), ({"a": 1}, {"a": 1, "b": None}), ("1", 1),
    (None, 0), ([1], {"0": 1}),
])
async def test_sides_that_differ_as_json_values_are_written(left, right):
    r = rec()
    r["right"] = copy.deepcopy(r["left"])
    r["left"]["value"], r["right"]["value"] = left, right
    row = await written(r)
    assert row["left_side"]["value"] is left or row["left_side"]["value"] == left
    assert type(row["left_side"]["value"]) is type(left)
    assert type(row["right_side"]["value"]) is type(right)


@pytest.mark.parametrize("left, right", [
    (1, 1.0), ({"a": 1, "b": [2.0]}, {"b": [2], "a": 1.0}), (True, True),
    (None, None), ("x", "x"),
])
async def test_sides_equal_as_json_values_are_refused_as_identical(left, right):
    r = rec()
    r["right"] = copy.deepcopy(r["left"])
    r["left"]["value"], r["right"]["value"] = left, right
    p = FakePool()
    await handle("k", r, p)
    assert not p.writes
    assert only_withheld(p)["reason"] == "sides_identical"


@pytest.mark.parametrize("which, fn", SIDE_PARAMS)
async def test_a_wrong_side_is_refused(which, fn):
    r = rec()
    r[which] = fn(r[which])
    p = FakePool()
    w0 = count_of("withheld")
    await handle("k", r, p)
    assert not p.writes
    w = only_withheld(p)
    assert (w["stage"], w["reason"]) == ("projector", f"bad_{which}")
    assert count_of("withheld") == w0 + 1


@pytest.mark.parametrize("policy, nation, reason", [
    ("bad policy!", "ATL", "label_policy_invalid"),
    ("example:policy-1", "atl", "label_invalid"),
])
async def test_label_refusals(policy, nation, reason):
    p = FakePool()
    p.policy = policy
    await handle("k", rec(originator_nation=nation), p)
    assert not p.writes
    assert only_withheld(p)["reason"] == reason


ORDER = [
    (_del("indicator_id"), _del("opened_at_ns"), "missing_indicator_id"),
    (_del("opened_at_ns"), _set("extra", 1), "missing_opened_at"),
    (_set("extra", 1), _set("detector", "config_drift"), "unknown_field"),
    (_set("detector", "config_drift"), _del("owning_tier"), "detector_not_built"),
    (_set("detector", "no_such"), _del("owning_tier"), "unknown_detector"),
    (_del("owning_tier"), _set("asset_id", ""), "missing_owning_tier"),
    (_set("asset_id", ""), _set("source", ""), "bad_asset_id"),
    (_set("source", ""), _del("left"), "bad_source"),
    (_del("asset_id"), _del("left"), "missing_subject"),
    (_del("left"), _del("right"), "bad_left"),
    (_del("right"), _set("closed_at_ns", None), "bad_right"),
    (lambda r: r.__setitem__("right", copy.deepcopy(r["left"])),
     _set("closed_at_ns", None), "sides_identical"),
    (_set("closed_at_ns", None), _set("count", 0), "bad_closed_at"),
    (lambda r: r.__setitem__("closed_at_ns", r["opened_at_ns"] - 1),
     _set("count", 0), "closed_before_opened"),
    (_set("count", 0), _del("originator_nation"), "bad_count"),
    (_del("originator_nation"), _del("releasable_to"), "unlabelled"),
    (_del("releasable_to"), _set("releasable_to", None), "missing_releasable_to"),
]


@pytest.mark.parametrize("first, second, reason", ORDER)
async def test_a_record_wrong_in_two_ways_is_refused_for_the_earlier(first, second, reason):
    r = rec()
    first(r)
    second(r)
    p = FakePool()
    await handle("k", r, p)
    assert only_withheld(p)["reason"] == reason


async def test_order_bad_releasable_to_before_label_checks():
    r = rec(releasable_to="BDR")
    p = FakePool()
    p.policy = "bad policy!"
    await handle("k", r, p)
    assert only_withheld(p)["reason"] == "bad_releasable_to"


async def test_config_drift_is_not_built_and_other_names_are_unknown():
    for value, reason in (("config_drift", "detector_not_built"),
                          ("Duplicate_ID", "unknown_detector"),
                          (None, "unknown_detector"), (3, "unknown_detector"),
                          ({"a": 1}, "unknown_detector")):
        p = FakePool()
        await handle("k", rec(detector=value), p)
        assert only_withheld(p)["reason"] == reason, value


# -- what a refusal logs ------------------------------------------------------

M_VALUE, M_SUBJ, M_KEY, M_KEYVAL, M_SRC = (
    "MARK-value-7f3a", "MARK-subject-91bc", "MARK-keyname-2d4e",
    "MARK-keyval-c80a", "MARK-source-55e1")


def _marked_records() -> list[dict]:
    a = rec(11, asset_id=M_SUBJ, source=M_SRC)
    a["left"]["value"] = M_VALUE
    a[M_KEY] = M_KEYVAL
    b = rec(12, asset_id=M_SUBJ, count=M_KEYVAL)
    b["left"]["value"] = {"deep": M_VALUE}
    c = rec(13, asset_id=[M_SUBJ])
    c["right"]["value"] = M_VALUE
    d = rec(14, asset_id=M_SUBJ)
    d["left"] = {"record": "r", "columns": ["c"], "value": M_VALUE,
                 "provenance": {"source_class": "observed"}, "extra": M_KEYVAL}
    e = rec(15, asset_id=M_SUBJ, source=M_SRC)
    e["left"]["value"] = M_VALUE
    e["right"] = copy.deepcopy(e["left"])
    f = rec(16, asset_id=M_SUBJ, releasable_to=M_KEYVAL)
    f["left"]["value"] = M_VALUE
    g = rec(17, asset_id=M_SUBJ, closed_at_ns=M_KEYVAL)
    g["left"]["value"] = M_VALUE
    h = rec(18, detector=M_KEYVAL, asset_id=M_SUBJ)
    i = rec(19, owning_tier=None, asset_id=M_SUBJ)
    i["left"]["value"] = M_VALUE
    j = rec(20, indicator_id=None, asset_id=M_SUBJ)
    j["left"]["value"] = M_VALUE
    return [a, b, c, d, e, f, g, h, i, j]


async def test_refusal_logs_and_details_hold_no_value(caplog, monkeypatch):
    details: list[str] = []
    real = ind_mod.refuse_row

    def spy(label, reason, detail=""):
        details.append(f"{label} {reason} {detail}")
        real(label, reason, detail)

    monkeypatch.setattr(ind_mod, "refuse_row", spy)
    base_mod._refuse_last_warn.clear()
    records = _marked_records()
    with caplog.at_level(logging.DEBUG):
        for r in records:
            base_mod._refuse_last_warn.clear()
            p = FakePool()
            await handle("k", r, p)
            assert not p.writes and len(p.withheld) == 1
    assert len(details) == len(records)
    text = "\n".join(details + [x.getMessage() for x in caplog.records])
    assert "REFUSED row" in text
    for marker in (M_VALUE, M_SUBJ, M_KEY, M_KEYVAL, M_SRC):
        assert marker not in text, marker


async def test_unknown_key_detail_gives_a_count_only(monkeypatch):
    details: list[str] = []
    real = ind_mod.refuse_row
    monkeypatch.setattr(ind_mod, "refuse_row",
                        lambda l, r, d="": (details.append(d), real(l, r, d)))
    r = rec(a1=1, a2=2, a3=3)
    await handle("k", r, FakePool())
    assert "unknown keys=3" in details[0] and "a1" not in details[0]


async def test_write_error_and_conflict_logs_hold_no_value(caplog):
    r = rec(21, asset_id=M_SUBJ)
    r["left"]["value"] = M_VALUE
    p = FakePool()
    p.raise_on_write = PostgresWriteError(f"detail {M_VALUE} {M_SUBJ}")
    with caplog.at_level(logging.DEBUG):
        await handle("k", r, p)
        r2 = rec(22, asset_id=M_SUBJ)
        r2["left"]["value"] = M_VALUE
        await handle("k", r2, FakePool(StoredHashOutcome("conflict", "ab" * 32)))
    text = "\n".join(x.getMessage() for x in caplog.records)
    assert r["indicator_id"] in text and r2["indicator_id"] in text
    for marker in (M_VALUE, M_SUBJ):
        assert marker not in text


LONG_ID_TAIL = "tail-past-the-cut"
LONG_ID = "i" * 64 + LONG_ID_TAIL


async def test_write_error_line_cuts_the_id_at_64_characters(caplog):
    r = rec(23, indicator_id=LONG_ID)
    p = FakePool()
    p.raise_on_write = PostgresWriteError("refused")
    with caplog.at_level(logging.DEBUG):
        await handle("k", r, p)
    lines = [x.getMessage() for x in caplog.records
             if "not written" in x.getMessage()]
    assert lines == [f"indicator {'i' * 64!r} not written"]
    assert LONG_ID_TAIL not in caplog.text
    # The withheld record still carries the whole id.
    assert only_withheld(p)["indicator_id"] == LONG_ID


async def test_conflict_line_cuts_the_id_at_64_characters(caplog):
    r = rec(24, indicator_id=LONG_ID)
    with caplog.at_level(logging.DEBUG):
        await handle("k", r, FakePool(StoredHashOutcome("conflict", "ab" * 32)))
    lines = [x.getMessage() for x in caplog.records
             if "CONFLICT" in x.getMessage()]
    assert len(lines) == 1
    assert f"indicator {'i' * 64!r} already stored" in lines[0]
    assert LONG_ID_TAIL not in caplog.text


@pytest.mark.parametrize("outcome", ["write_error", "conflict"])
async def test_an_id_with_a_line_break_stays_on_one_log_line(caplog, outcome):
    r = rec(25, indicator_id="first\nsecond")
    p = FakePool(StoredHashOutcome("conflict", "ab" * 32))
    if outcome == "write_error":
        p = FakePool()
        p.raise_on_write = PostgresWriteError("refused")
    with caplog.at_level(logging.DEBUG):
        await handle("k", r, p)
    lines = [x.getMessage() for x in caplog.records
             if "not written" in x.getMessage() or "CONFLICT" in x.getMessage()]
    assert len(lines) == 1
    assert "\n" not in lines[0] and "first\\nsecond" in lines[0]


async def test_refusal_fills_what_parses_and_defaults_the_rest():
    r = rec(originator_nation="")
    p = FakePool()
    await handle("k", r, p)
    w = only_withheld(p)
    assert (w["indicator_id"], w["detector"], w["asset_id"], w["source"],
            w["owning_tier"]) == (r["indicator_id"], "duplicate_id", "asset-t-1", "", "edge")
    assert w["opened_at"] == datetime(2023, 11, 14, 22, 13, 21, tzinfo=timezone.utc)
    p2 = FakePool()
    await handle("k", {"x": 1}, p2)
    w = only_withheld(p2)
    assert (w["indicator_id"], w["detector"], w["asset_id"], w["source"],
            w["owning_tier"], w["opened_at"]) == ("", "", "", "", "", None)
    p3 = FakePool()
    await handle("k", {"indicator_id": 5, "detector": 6, "asset_id": None,
                       "source": ["s"], "owning_tier": 1.5, "opened_at_ns": True}, p3)
    w = only_withheld(p3)
    assert (w["indicator_id"], w["detector"], w["asset_id"], w["source"],
            w["owning_tier"], w["opened_at"]) == ("", "", "", "", "", None)


# -- counting -----------------------------------------------------------------

@pytest.mark.parametrize("outcome", ["inserted", "advanced", "closed",
                                     "duplicate", "stale", "conflict", "withheld"])
async def test_each_outcome_is_counted_once(outcome):
    before = counts()
    if outcome == "withheld":
        p = FakePool()
        p.raise_on_write = PostgresWriteError("check violation")
    else:
        p = FakePool(StoredHashOutcome("conflict", "ab" * 32)
                     if outcome == "conflict" else outcome)
    await handle("k", rec(31), p)
    after = counts()
    assert {o: after[o] - before[o] for o in OUTCOMES} == {
        o: (1 if o == outcome else 0) for o in OUTCOMES}


def test_all_seven_outcomes_are_present_from_startup():
    # A fresh interpreter: in this one, other tests have already counted.
    code = (
        "import metrics\n"
        "from prometheus_client import REGISTRY\n"
        "for m in REGISTRY.collect():\n"
        "    for s in m.samples:\n"
        "        if s.name == 'projector_indicator_writes_total':\n"
        "            print(s.labels['outcome'], s.value)\n")
    done = subprocess.run(
        [sys.executable, "-c", code], cwd=Path(__file__).parent.parent,
        capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr[-400:]
    seen = dict(line.split() for line in done.stdout.splitlines())
    assert seen == {o: "0.0" for o in OUTCOMES}


async def test_conflict_warning_names_both_hashes_and_is_rate_limited(caplog):
    r = rec(32)
    with caplog.at_level(logging.WARNING, logger="projector.handlers.indicators"):
        await handle("k", r, FakePool(StoredHashOutcome("conflict", "ab" * 32)))
        await handle("k", r, FakePool(StoredHashOutcome("conflict", "ab" * 32)))
    msgs = [x.getMessage() for x in caplog.records if "CONFLICT" in x.getMessage()]
    assert len(msgs) == 1
    assert "abababababab" in msgs[0] and fe_body_sha256(r)[:12] in msgs[0]
    assert r["indicator_id"] in msgs[0]


async def test_write_error_keeps_a_withheld_row():
    p = FakePool()
    p.raise_on_write = PostgresWriteError("check violation")
    w0 = count_of("withheld")
    r = rec(33)
    await handle("k", r, p)
    w = only_withheld(p)
    assert (w["stage"], w["reason"]) == ("projector", "write_error")
    assert w["indicator_id"] == r["indicator_id"] and w["body"] == r
    assert count_of("withheld") == w0 + 1


async def test_other_exceptions_are_not_swallowed():
    p = FakePool()
    p.raise_on_write = RuntimeError("boom")
    with pytest.raises(RuntimeError):
        await handle("k", rec(), p)
    assert not p.withheld


async def test_withheld_write_failure_raises():
    class P(FakePool):
        async def upsert_indicator_withheld(self, row):
            raise PostgresWriteError("nope")

    with pytest.raises(PostgresWriteError):
        await handle("k", rec(originator_nation=""), P())


# -- statements and binding -----------------------------------------------------

def test_insert_sql_is_do_nothing_never_do_update():
    sql = PostgresPool.build_indicator_insert_sql(ROW_COLUMNS)
    assert 'ON CONFLICT ("indicator_id", "opened_at") DO NOTHING' in sql
    assert "DO UPDATE" not in sql and sql.startswith('INSERT INTO "indicators" ')


def _split_update(sql: str) -> tuple[str, str]:
    head, where = sql.split(" WHERE ", 1)
    return head.split(" SET ", 1)[1], where


def test_advance_sql_sets_exactly_four_columns_and_guards_the_rest():
    sql = PostgresPool.build_indicator_advance_sql()
    assert sql.startswith('UPDATE "indicators" SET ')
    set_part, where = _split_update(sql)
    assert set(re.findall(r'"(\w+)" =', set_part)) == {
        "count", "closed_at", "body_sha256", "updated_at"}
    assert set_part.count(" = ") == 4
    assert '"closed_at" IS NULL' in where
    assert '"body_sha256" <>' in where
    assert ('($12::bigint > "count" OR ($13::timestamptz IS NOT NULL '
            'AND $12::bigint >= "count"))') in where
    for c in ("indicator_id", "opened_at", *IDENTITY):
        assert f'"{c}"' in where, c
    assert '"asset_id" IS NOT DISTINCT FROM' in where
    assert '"source" IS NOT DISTINCT FROM' in where


def test_stored_sql_holds_the_identity_comparison():
    sql = PostgresPool.build_indicator_stored_sql()
    assert sql.startswith('SELECT "body_sha256", "closed_at", "count", (')
    assert "is_open" not in sql
    assert set(re.findall(r"\$(\d+)", sql)) == {str(i) for i in range(1, 11)}
    for c in ("body_sha256", "closed_at", "count", *IDENTITY):
        assert f'"{c}"' in sql, c
    assert '"asset_id" IS NOT DISTINCT FROM' in sql
    assert '"source" IS NOT DISTINCT FROM' in sql
    assert "UPDATE" not in sql and "DELETE" not in sql


def test_releasable_to_is_compared_sorted_in_both_statements():
    want = ('ARRAY(SELECT m FROM unnest("releasable_to") AS m ORDER BY m) '
            '= ARRAY(SELECT m FROM unnest($10::text[]) AS m ORDER BY m)')
    for sql in (PostgresPool.build_indicator_advance_sql(),
                PostgresPool.build_indicator_stored_sql()):
        assert sql.count(want) == 1
        assert '"releasable_to" = $10' not in sql


def test_withheld_sql_counts_a_repeat():
    sql = PostgresPool.build_indicator_withheld_sql(["body_sha256", "stage", "reason"])
    assert 'INSERT INTO "indicators_withheld"' in sql
    assert '"times_seen" = t."times_seen" + 1' in sql


class _Conn:
    """asyncpg connection stand-in. `statuses` answer execute() in order;
    `stored` answers fetchrow(); `fail` OSErrors come first."""

    def __init__(self, statuses, stored=None, fail=0):
        self.statuses = list(statuses)
        self.stored = stored
        self.fail = fail
        self.executed: list[tuple] = []
        self.fetched: list[tuple] = []

    async def execute(self, sql, *args):
        if self.fail:
            self.fail -= 1
            raise OSError("connection reset")
        self.executed.append((sql, args))
        return self.statuses.pop(0)

    async def fetchrow(self, sql, *args):
        self.fetched.append((sql, args))
        return self.stored


class _Acquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *a):
        return False


def _pool_over(conn) -> PostgresPool:
    p = PostgresPool("postgresql://unused")
    p._pool = type("P", (), {"acquire": lambda self: _Acquire(conn)})()
    p._backoff = lambda attempt: 0
    return p


async def _pool_row(record: dict) -> dict:
    return await written(record)


CLOSED_AT = datetime(2023, 11, 14, 22, 13, 31, tzinfo=timezone.utc)


def _stored(h="old", closed_at=None, count=1, same=True) -> dict:
    return {"body_sha256": h, "closed_at": closed_at, "count": count,
            "same_identity": same}


def test_the_closing_time_of_the_helper_record():
    assert ind_mod._when(closed(rec())["closed_at_ns"]) == CLOSED_AT


async def test_pool_binds_both_sides_and_label_as_json_text():
    row = await _pool_row(rec())
    row["label"] = {"v": 1}
    bound = dict(zip(row, PostgresPool(None)._bind_indicator_row(row)))
    assert isinstance(bound["left_side"], str) and json.loads(bound["left_side"]) == rec()["left"]
    assert isinstance(bound["right_side"], str) and json.loads(bound["right_side"]) == rec()["right"]
    assert json.loads(bound["label"]) == {"v": 1}
    assert bound["indicator_id"] == row["indicator_id"]
    assert bound["releasable_to"] == ["BDR"] and bound["asset_id"] == "asset-t-1"
    assert bound["source"] is None and bound["label_key"] is None


async def test_pool_binds_the_sides_as_json_text_in_the_advance_too():
    row = await _pool_row(rec())
    conn = _Conn(["INSERT 0 0", "UPDATE 1"])
    assert await _pool_over(conn).write_indicator(row) == "advanced"
    args = conn.executed[1][1]
    assert json.loads(args[6]) == rec()["left"] and isinstance(args[6], str)
    assert json.loads(args[7]) == rec()["right"] and isinstance(args[7], str)
    assert args[2:6] == ("duplicate_id", "asset-t-1", None, "edge")
    assert args[9] == ["BDR"] and args[10] == row["body_sha256"] and args[11] == 1
    assert args[12] is None
    ins = conn.executed[0][1]
    assert isinstance(ins[6], str) and isinstance(ins[7], str)


async def test_pool_inserted_and_transient_retry():
    conn = _Conn(["INSERT 0 1"], fail=2)
    assert await _pool_over(conn).write_indicator(await _pool_row(rec())) == "inserted"
    assert len(conn.executed) == 1 and not conn.fetched


async def test_pool_advanced_and_closed():
    conn = _Conn(["INSERT 0 0", "UPDATE 1"])
    assert await _pool_over(conn).write_indicator(await _pool_row(rec())) == "advanced"
    conn = _Conn(["INSERT 0 0", "UPDATE 1"])
    assert await _pool_over(conn).write_indicator(
        await _pool_row(closed(rec()))) == "closed"
    assert not conn.fetched


@pytest.mark.parametrize("record, stored, expected", [
    (rec(), _stored(h=fe_body_sha256(rec())), "duplicate"),
    (closed(rec()), _stored(h=fe_body_sha256(closed(rec())), closed_at=CLOSED_AT), "duplicate"),
    (rec(count=2), _stored(count=3), "stale"),
    (rec(count=3), _stored(count=3), "stale"),
    (rec(count=1), _stored(count=3, closed_at=CLOSED_AT), "stale"),
    (rec(count=3), _stored(count=3, closed_at=CLOSED_AT), "stale"),
    (rec(count=9), _stored(count=3, closed_at=CLOSED_AT), "conflict"),
    (closed(rec(), count=2), _stored(count=3), "conflict"),
    (closed(rec(), count=3), _stored(count=3, closed_at=CLOSED_AT), "stale"),
    (closed(rec(), count=3), _stored(count=3, closed_at=CLOSED_AT, same=False), "conflict"),
    (closed(rec(), count=2), _stored(count=3, closed_at=CLOSED_AT), "conflict"),
    (closed(rec(), count=4), _stored(count=3, closed_at=CLOSED_AT), "conflict"),
    (closed(rec(), count=3, after_s=20), _stored(count=3, closed_at=CLOSED_AT), "conflict"),
    (closed(rec(), count=3), _stored(count=3), "conflict"),
    (rec(count=2), _stored(count=1, same=False), "conflict"),
    (rec(count=1), _stored(count=3, same=False), "conflict"),
    (rec(count=9), _stored(count=3), "conflict"),
])
async def test_pool_outcome_from_the_stored_row(record, stored, expected):
    conn = _Conn(["INSERT 0 0", "UPDATE 0"], stored=stored)
    got = await _pool_over(conn).write_indicator(await _pool_row(record))
    assert got == expected
    if expected == "conflict":
        assert isinstance(got, StoredHashOutcome) and got.stored_sha256 == "old"
    assert len(conn.fetched) == 1 and len(conn.fetched[0][1]) == 10


async def test_pool_no_stored_row_is_a_conflict_with_no_hash():
    conn = _Conn(["INSERT 0 0", "UPDATE 0"], stored=None)
    got = await _pool_over(conn).write_indicator(await _pool_row(rec()))
    assert got == "conflict" and got.stored_sha256 == ""


async def test_other_postgres_error_raises_write_error():
    import asyncpg

    class Bad(_Conn):
        async def execute(self, sql, *args):
            raise asyncpg.PostgresError("check violation")

    with pytest.raises(PostgresWriteError):
        await _pool_over(Bad([])).write_indicator(await _pool_row(rec()))


async def test_real_pool_withheld_upsert_binds_body_as_json():
    conn = _Conn(["INSERT 0 1"])
    await _pool_over(conn).upsert_indicator_withheld(
        {"body_sha256": "h", "stage": "projector", "reason": "r",
         "body": {"a": [1]}, "indicator_id": "i"})
    sql, args = conn.executed[0]
    assert "indicators_withheld" in sql
    assert args[3] == json.dumps({"a": [1]})


def test_body_hash_ignores_key_order():
    a = rec()
    b = {k: a[k] for k in reversed(list(a))}
    b["left"] = {k: a["left"][k] for k in reversed(list(a["left"]))}
    assert fe_body_sha256(a) == fe_body_sha256(b)


# -- registration -------------------------------------------------------------

def test_registered():
    assert get_handler("indicators") is handle


def test_both_tables_are_never_pruned():
    assert {"indicators", "indicators_withheld"} <= NEVER_PRUNED_TABLES


def test_shipped_config_maps_no_topic_to_the_indicators_handler_or_tables():
    cfg = load_config(CONFIG_YAML)
    for m in cfg.mappings:
        assert m.handler != "indicators", m.topic
        assert m.table not in ("indicators", "indicators_withheld"), m.topic


# -- real Postgres (skipped locally, failed under CI when unset) -------------

async def test_a_bad_releasable_to_member_is_named_by_type_not_value(caplog):
    r = rec(releasable_to=["BDR", 4471])
    p = FakePool()
    with caplog.at_level(logging.WARNING):
        base_mod._refuse_last_warn.clear()
        await handle("k", r, p)
    assert only_withheld(p)["reason"] == "bad_releasable_to"
    text = caplog.text
    assert "a releasable_to member is int" in text
    assert "4471" not in text and "BDR" not in text


async def test_releasable_to_is_stored_as_given():
    row = await written(rec(releasable_to=["BDR", "CCC"]))
    assert row["releasable_to"] == ["BDR", "CCC"]


async def test_a_close_at_the_instant_of_opening_is_taken():
    c = closed(rec(), after_s=0)
    assert c["closed_at_ns"] == c["opened_at_ns"]
    row = await written(c)
    assert row["closed_at"] == row["opened_at"]


# The next tests pin what the handler does today with a record it can neither
# write nor withhold: it raises, and its caller drops the record. They state
# what happens, not that it is wanted.


@pytest.mark.parametrize("record", [[], "text", 7, None],
                         ids=["list", "str", "int", "null"])
async def test_pinned_a_record_that_is_not_an_object_raises_and_nothing_is_kept(record):
    p = FakePool()
    with pytest.raises(AttributeError):
        await handle("k", record, p)
    assert not p.writes and not p.withheld


LONE = "\ud800"


def _lone_and_refused(r):
    r["asset_id"] = LONE
    r["count"] = 0


@pytest.mark.parametrize("mutate", [
    _set("indicator_id", "ind-" + LONE),
    _set("asset_id", LONE),
    _set("left", side("tracks", {"x": LONE}, "observed")),
    _lone_and_refused,
], ids=["indicator_id", "asset_id", "side-value", "in-a-refused-record"])
async def test_pinned_a_lone_surrogate_raises_and_nothing_is_kept(mutate):
    r = rec()
    mutate(r)
    p = FakePool()
    with pytest.raises(UnicodeEncodeError):
        await handle("k", r, p)
    assert not p.writes and not p.withheld


DSN = os.environ.get("PROJECTOR_TEST_PG_DSN")
MIGRATION_NAME = "20261224040000_indicators.sql"


# The two tables as the stack repository's migration creates them, without its
# comments. A copy, so these tests run where the stack checkout beside this
# repository does not hold the migration yet; the test below compares the copy
# with the file whenever the file is there.
INDICATORS_DDL = """
CREATE TABLE "public"."indicators" (
  "indicator_id" text NOT NULL,
  "opened_at" timestamptz NOT NULL,
  "detector" text NOT NULL,
  "asset_id" text NULL,
  "source" text NULL,
  "owning_tier" text NOT NULL,
  "left_side" jsonb NOT NULL,
  "right_side" jsonb NOT NULL,
  "closed_at" timestamptz NULL,
  "count" bigint NOT NULL,
  "originator_nation" text NOT NULL,
  "releasable_to" text[] NOT NULL,
  "label_key" text NULL,
  "label" jsonb NULL,
  "body_sha256" text NOT NULL,
  "updated_at" timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY ("indicator_id", "opened_at"),
  CONSTRAINT "indicators_label_key_form" CHECK ("label_key" IS NULL OR "label_key" ~ '^lk1:[0-9a-f]{64}$'),
  CONSTRAINT "indicators_label_pair" CHECK (("label_key" IS NULL) = ("label" IS NULL)),
  CONSTRAINT "indicators_names_not_empty" CHECK ("indicator_id" <> '' AND "detector" <> '' AND "owning_tier" <> ''),
  CONSTRAINT "indicators_subject" CHECK (("asset_id" IS NULL OR "asset_id" <> '') AND ("source" IS NULL OR "source" <> '') AND ("asset_id" IS NOT NULL OR "source" IS NOT NULL)),
  CONSTRAINT "indicators_sides_are_objects" CHECK (jsonb_typeof("left_side") = 'object' AND jsonb_typeof("right_side") = 'object'),
  CONSTRAINT "indicators_count_at_least_one" CHECK ("count" >= 1),
  CONSTRAINT "indicators_closed_not_before_opened" CHECK ("closed_at" IS NULL OR "closed_at" >= "opened_at")
);
CREATE INDEX "idx_indicators_asset_id" ON "public"."indicators" ("asset_id");
CREATE INDEX "idx_indicators_label_key" ON "public"."indicators" ("label_key");
CREATE TABLE "public"."indicators_withheld" (
  "body_sha256" text NOT NULL,
  "stage" text NOT NULL,
  "reason" text NOT NULL,
  "indicator_id" text NOT NULL DEFAULT '',
  "detector" text NOT NULL DEFAULT '',
  "asset_id" text NOT NULL DEFAULT '',
  "source" text NOT NULL DEFAULT '',
  "opened_at" timestamptz NULL,
  "body" jsonb NOT NULL,
  "owning_tier" text NOT NULL DEFAULT '',
  "first_seen_at" timestamptz NOT NULL DEFAULT now(),
  "last_seen_at" timestamptz NOT NULL DEFAULT now(),
  "times_seen" bigint NOT NULL DEFAULT 1,
  PRIMARY KEY ("body_sha256", "stage", "reason")
);
CREATE INDEX "idx_indicators_withheld_indicator_id" ON "public"."indicators_withheld" ("indicator_id");
"""


def _migration_path() -> Path:
    """The stack repository's migration file: under PROJECTOR_TEST_STACK_DIR
    when that is set, otherwise in the `openddil-stack` folder beside this
    repository."""
    base = os.environ.get("PROJECTOR_TEST_STACK_DIR")
    root = Path(base) if base else Path(__file__).resolve().parents[3] / "openddil-stack"
    return root / "schema" / "migrations" / MIGRATION_NAME


def _ddl_words(sql: str) -> list[str]:
    """The statements that create something, comments and layout removed."""
    code = re.sub(r"--[^\n]*", "", sql)
    stmts = [" ".join(x.split()) for x in code.split(";")]
    return [x for x in stmts if x.startswith("CREATE ")]


def test_the_copied_ddl_is_the_stack_migration_when_that_file_is_there():
    path = _migration_path()
    if not path.is_file():
        pytest.skip(f"{MIGRATION_NAME} is not in the stack checkout beside this repository")
    assert _ddl_words(INDICATORS_DDL) == _ddl_words(path.read_text(encoding="utf-8"))
    assert len(_ddl_words(INDICATORS_DDL)) == 5


def _require_dsn() -> str:
    if DSN:
        return DSN
    if os.environ.get("CI"):
        pytest.fail("PROJECTOR_TEST_PG_DSN is unset under CI; the writes would go unchecked")
    pytest.skip("PROJECTOR_TEST_PG_DSN unset; real-Postgres indicators test not run")


@pytest.fixture
async def pool():
    import asyncpg
    dsn = _require_dsn()
    schema = f"ind_test_{uuid.uuid4().hex[:12]}"
    admin = await asyncpg.connect(dsn)
    await admin.execute(f'CREATE SCHEMA "{schema}"')
    sep = "&" if "?" in dsn else "?"
    p = PostgresPool(f"{dsn}{sep}search_path={schema}")
    await p.connect()
    async with p._pool.acquire() as conn:
        await conn.execute(INDICATORS_DDL.replace('"public".', ""))
    try:
        yield p
    finally:
        await p.close()
        await admin.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await admin.close()


async def put(pool, record: dict) -> str:
    """Project one record; return the outcome that was counted."""
    before = counts()
    await handle("k", record, pool)
    after = counts()
    changed = [o for o in OUTCOMES if after[o] != before[o]]
    assert len(changed) == 1 and after[changed[0]] == before[changed[0]] + 1
    return changed[0]


async def rows(pool) -> list[dict]:
    async with pool._pool.acquire() as conn:
        got = await conn.fetch('SELECT * FROM "indicators" ORDER BY "opened_at"')
    return [dict(r) for r in got]


async def only_row(pool) -> dict:
    got = await rows(pool)
    assert len(got) == 1
    return got[0]


async def test_real_pg_open_then_the_same_record_is_a_duplicate(pool):
    r = rec(1)
    assert await put(pool, r) == "inserted"
    assert await put(pool, r) == "duplicate"
    row = await only_row(pool)
    assert row["closed_at"] is None and row["count"] == 1
    assert row["releasable_to"] == ["BDR"] and row["source"] is None
    assert json.loads(row["left_side"]) == r["left"]
    assert json.loads(row["right_side"]) == r["right"]
    assert row["body_sha256"] == fe_body_sha256(r)


async def test_real_pg_a_higher_count_advances_the_open_row(pool):
    await put(pool, rec(1, count=1))
    before = await only_row(pool)
    r3 = rec(1, count=3)
    assert await put(pool, r3) == "advanced"
    row = await only_row(pool)
    assert row["count"] == 3 and row["closed_at"] is None
    assert row["body_sha256"] == fe_body_sha256(r3)
    for c in IDENTITY + ["indicator_id", "opened_at", "label_key", "label"]:
        assert row[c] == before[c], c


async def test_real_pg_an_earlier_count_is_stale_and_the_row_is_untouched(pool):
    await put(pool, rec(1, count=1))
    await put(pool, rec(1, count=3))
    before = await only_row(pool)
    assert await put(pool, rec(1, count=2)) == "stale"
    assert await only_row(pool) == before


def _left_float(r):
    r["left"]["value"] = {"x": 1.0}


def _one_ns_later(r):
    r["opened_at_ns"] += 1


@pytest.mark.parametrize("change", [_left_float, _one_ns_later],
                         ids=["1-as-1.0", "under-a-microsecond-later"])
async def test_real_pg_an_equal_count_in_another_form_is_stale_and_the_row_is_untouched(
        pool, change):
    first = rec(1, count=3)
    assert await put(pool, first) == "inserted"
    before = await only_row(pool)
    again = copy.deepcopy(first)
    change(again)
    assert fe_body_sha256(again) != fe_body_sha256(first)
    assert await put(pool, again) == "stale"
    assert await only_row(pool) == before


async def test_real_pg_a_close_with_an_equal_count_closes_the_row(pool):
    await put(pool, rec(1, count=3))
    c = closed(rec(1), count=3)
    assert await put(pool, c) == "closed"
    row = await only_row(pool)
    assert row["closed_at"] is not None and row["count"] == 3
    assert row["body_sha256"] == fe_body_sha256(c)


async def test_real_pg_a_close_at_the_instant_of_opening_is_stored(pool):
    c = closed(rec(1), after_s=0)
    assert await put(pool, c) == "inserted"
    row = await only_row(pool)
    assert row["closed_at"] == row["opened_at"]


@pytest.mark.parametrize("bad", [float("nan"), float("inf")], ids=["nan", "inf"])
async def test_real_pg_pinned_a_number_json_cannot_hold_raises_and_nothing_is_kept(
        pool, bad):
    r = rec(1)
    r["left"]["value"] = {"x": bad}
    with pytest.raises(PostgresWriteError):
        await handle("k", r, pool)
    assert await rows(pool) == []
    async with pool._pool.acquire() as conn:
        assert await conn.fetchval('SELECT count(*) FROM "indicators_withheld"') == 0


async def test_real_pg_close_then_the_same_close_is_a_duplicate(pool):
    await put(pool, rec(1, count=1))
    await put(pool, rec(1, count=3))
    c = closed(rec(1), count=3)
    assert await put(pool, c) == "closed"
    row = await only_row(pool)
    assert row["closed_at"] == datetime(2023, 11, 14, 22, 13, 31, tzinfo=timezone.utc)
    assert row["count"] == 3 and row["body_sha256"] == fe_body_sha256(c)
    assert await put(pool, c) == "duplicate"
    assert await only_row(pool) == row


def _closed_one_ns_later(r):
    r["closed_at_ns"] += 1


@pytest.mark.parametrize("change", [_left_float, _one_ns_later, _closed_one_ns_later],
                         ids=["1-as-1.0", "opened-under-a-microsecond-later",
                              "closed-under-a-microsecond-later"])
async def test_real_pg_an_equal_close_in_another_form_is_stale_and_the_row_is_untouched(
        pool, change, caplog):
    await put(pool, rec(1, count=3))
    first = closed(rec(1), count=3)
    assert await put(pool, first) == "closed"
    before = await only_row(pool)
    again = copy.deepcopy(first)
    change(again)
    assert fe_body_sha256(again) != fe_body_sha256(first)
    ind_mod._conflict_last_warn.clear()
    with caplog.at_level(logging.WARNING, logger=ind_mod.log.name):
        assert await put(pool, again) == "stale"
    assert await only_row(pool) == before
    assert "conflict" not in caplog.text


@pytest.mark.parametrize("change", [
    lambda r: r.update(count=2), lambda r: r.update(count=4),
    lambda r: r.update(closed_at_ns=r["closed_at_ns"] + 1000),
    lambda r: r.update(closed_at_ns=r["closed_at_ns"] - 1),
], ids=["lower-count", "higher-count", "a-microsecond-later", "a-nanosecond-earlier"])
async def test_real_pg_a_close_that_differs_from_the_stored_close_is_a_conflict(
        pool, change):
    await put(pool, rec(1, count=3))
    first = closed(rec(1), count=3)
    assert await put(pool, first) == "closed"
    before = await only_row(pool)
    other = copy.deepcopy(first)
    change(other)
    assert await put(pool, other) == "conflict"
    assert await only_row(pool) == before


@pytest.mark.parametrize("first, second", [
    (["BDR", "CCC"], ["CCC", "BDR"]),
    (["CCC", "BDR", "ATL"], ["ATL", "BDR", "CCC"]),
    (["BDR", "CCC", "BDR"], ["BDR", "BDR", "CCC"]),
    ([], []),
], ids=["two-swapped", "three-sorted", "a-repeat-kept", "both-empty"])
async def test_real_pg_releasable_to_in_another_order_is_the_same_identity(
        pool, first, second):
    assert await put(pool, rec(1, count=1, releasable_to=first)) == "inserted"
    assert await put(pool, rec(1, count=2, releasable_to=second)) == "advanced"
    row = await only_row(pool)
    assert row["count"] == 2 and row["releasable_to"] == first
    assert await put(pool, rec(1, count=1, releasable_to=second)) == "stale"
    assert await put(pool, closed(rec(1, releasable_to=second), count=2)) == "closed"
    assert (await only_row(pool))["releasable_to"] == first


@pytest.mark.parametrize("first, second", [
    (["BDR", "CCC"], ["BDR"]),
    (["BDR"], ["BDR", "BDR"]),
    (["BDR", "CCC"], ["BDR", "ccc"]),
    (["BDR"], []),
], ids=["a-member-gone", "a-member-twice", "another-case", "emptied"])
async def test_real_pg_other_releasable_to_members_are_a_conflict(pool, first, second):
    assert await put(pool, rec(1, count=1, releasable_to=first)) == "inserted"
    before = await only_row(pool)
    assert await put(pool, rec(1, count=2, releasable_to=second)) == "conflict"
    assert await only_row(pool) == before


async def test_real_pg_a_closed_row_never_changes(pool):
    await put(pool, rec(1, count=3))
    await put(pool, closed(rec(1), count=3))
    before = await only_row(pool)
    assert await put(pool, rec(1, count=1)) == "stale"
    assert await only_row(pool) == before
    assert await put(pool, rec(1, count=9)) == "conflict"
    assert await only_row(pool) == before
    other = closed(rec(1), count=3, after_s=20)
    assert await put(pool, other) == "conflict"
    assert await only_row(pool) == before


def _left_value(r):
    r["left"]["value"] = {"x": 99}


def _right_class(r):
    r["right"]["provenance"]["source_class"] = "derived"


def _swap_subject(r):
    del r["asset_id"]
    r["source"] = "feed-1"


IDENTITY_CHANGES = [
    ("detector", lambda r: r.update(detector="time_regression")),
    ("asset_id", lambda r: r.update(asset_id="asset-t-2")),
    ("asset_removed_source_added", _swap_subject),
    ("owning_tier", lambda r: r.update(owning_tier="hq")),
    ("left_value", _left_value),
    ("right_source_class", _right_class),
    ("originator_nation", lambda r: r.update(originator_nation="BTL")),
    ("releasable_to", lambda r: r.update(releasable_to=["BDR", "CCC"])),
]


@pytest.mark.parametrize("name, change", IDENTITY_CHANGES, ids=[n for n, _ in IDENTITY_CHANGES])
async def test_real_pg_an_identity_difference_is_a_conflict(pool, name, change):
    await put(pool, rec(1, count=1))
    before = await only_row(pool)
    r = rec(1, count=2)
    change(r)
    assert await put(pool, r) == "conflict"
    assert await only_row(pool) == before


async def test_real_pg_a_close_below_the_stored_count_is_a_conflict(pool):
    await put(pool, rec(1, count=5))
    before = await only_row(pool)
    assert await put(pool, closed(rec(1), count=4)) == "conflict"
    assert await only_row(pool) == before


async def test_real_pg_a_first_write_that_is_already_closed(pool):
    assert await put(pool, closed(rec(1), count=2)) == "inserted"
    row = await only_row(pool)
    assert row["closed_at"] is not None and row["count"] == 2


async def test_real_pg_a_later_opened_at_is_a_new_span(pool):
    await put(pool, closed(rec(1, count=2)))
    first = await only_row(pool)
    later = rec(1, count=1)
    later["opened_at_ns"] += 60_000_000_000
    assert await put(pool, later) == "inserted"
    got = await rows(pool)
    assert len(got) == 2 and got[0] == first
    assert got[1]["closed_at"] is None


async def test_real_pg_a_source_only_indicator_advances_and_closes(pool):
    def src(count, close=False):
        r = rec(1, count=count)
        del r["asset_id"]
        r["source"] = "feed-1"
        return closed(r, count=count) if close else r

    assert await put(pool, src(1)) == "inserted"
    assert await put(pool, src(2)) == "advanced"
    assert await put(pool, src(2, close=True)) == "closed"
    row = await only_row(pool)
    assert row["asset_id"] is None and row["source"] == "feed-1"
    assert row["count"] == 2 and row["closed_at"] is not None


async def test_real_pg_key_order_and_number_form_are_the_same_identity(pool):
    first = rec(1, count=1)
    first["left"] = {"record": "r", "columns": ["c"], "value": {"a": 1, "b": 2.5},
                     "provenance": {"source_class": "observed"}}
    second = rec(1, count=2)
    second["left"] = {"provenance": {"source_class": "observed"},
                      "value": {"b": 2.5, "a": 1.0}, "columns": ["c"], "record": "r"}
    assert await put(pool, first) == "inserted"
    assert await put(pool, second) == "advanced"
    assert (await only_row(pool))["count"] == 2


async def test_real_pg_label_columns_with_and_without_a_policy(pool):
    await put(pool, rec(1))
    first = await only_row(pool)
    assert first["label_key"] is None and first["label"] is None
    async with pool._pool.acquire() as conn:
        await conn.execute('CREATE TABLE "label_policy" ("policy_id" text NOT NULL)')
        await conn.execute("INSERT INTO \"label_policy\" VALUES ('example:policy-1')")
    pool._label_policy_loaded = False
    await put(pool, rec(2))
    got = await rows(pool)
    assert len(got) == 2
    labelled = got[1]
    assert labelled["label_key"].startswith("lk1:")
    assert json.loads(labelled["label"])["v"] == 1


async def test_real_pg_withheld_upsert_counts_a_repeat(pool):
    r = rec(1, originator_nation="")
    await handle("k", r, pool)
    await handle("k", r, pool)
    assert await rows(pool) == []
    async with pool._pool.acquire() as conn:
        got = await conn.fetch('SELECT * FROM "indicators_withheld"')
    assert len(got) == 1
    assert got[0]["times_seen"] == 2
    assert (got[0]["stage"], got[0]["reason"]) == ("projector", "unlabelled")
    assert got[0]["indicator_id"] == r["indicator_id"]
    assert json.loads(got[0]["body"]) == r
