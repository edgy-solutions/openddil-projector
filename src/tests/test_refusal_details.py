"""A refusal detail gives the field, the expected form and the value's shape.

It never carries a value taken from the refused record, nor an identifier
from it (urn, site, part reference, serial, dims key). Each case plants a
marker in the record and checks it is absent from the detail and from the
log line, while the field name and the shape text are present.

Pure: no database, no port.
"""
from __future__ import annotations

import asyncio
import logging

import pytest

import main
import metrics
from config import Mapping
from handlers import asset_declaration, asset_fielding, base
from handlers import effector_launch, munition_track, parts_availability
from persistence import Write

MARK = "PLANTED-zq7-MARKER"
MARK2 = "PLANTED-k3x-OTHER"
NUM = "918273645"


class _Recorder:
    def __init__(self, caplog):
        self.calls: list[tuple[str, str, str]] = []
        self.caplog = caplog

    def install(self, monkeypatch, module):
        def recorder(label, reason, detail=""):
            self.calls.append((label, reason, detail))
            base.refuse_row(label, reason, detail)
        monkeypatch.setattr(module, "refuse_row", recorder)

    def check(self, reason, *, absent=(), present=(), not_named=(), count=1):
        assert len(self.calls) == count, self.calls
        for _label, got_reason, detail in self.calls:
            assert got_reason == reason
            for text in absent:
                assert text not in detail
            for text in present:
                assert text in detail
            for text in not_named:
                assert text not in detail
        for text in absent:
            assert text not in self.caplog.text
        assert "REFUSED row" in self.caplog.text
        return self.calls[0][2]


@pytest.fixture
def rec(caplog):
    base._refused.clear()
    base._refuse_last_warn.clear()
    with caplog.at_level(logging.WARNING):
        yield _Recorder(caplog)
    base._refused.clear()
    base._refuse_last_warn.clear()


def _shape(value):
    """The expected shape text, spelled out here and not taken from the
    helper under test."""
    if isinstance(value, (str, bytes, list, tuple, dict)):
        return f"{type(value).__name__} of length {len(value)}"
    return type(value).__name__


# -- value_shape ---------------------------------------------------------------

def test_value_shape_examples():
    from handlers.base import value_shape
    assert value_shape("abc") == "str of length 3"
    assert value_shape(b"ab") == "bytes of length 2"
    assert value_shape([1, 2]) == "list of length 2"
    assert value_shape((1,)) == "tuple of length 1"
    assert value_shape({"a": 1}) == "dict of length 1"
    assert value_shape(None) == "NoneType"
    assert value_shape(7) == "int"
    assert value_shape(1.5) == "float"
    assert value_shape(True) == "bool"


def test_band_row_types_are_the_two_words_and_pre_created():
    from metrics import BAND_ROW_TYPES, BAND_ROWS_REFUSED
    assert BAND_ROW_TYPES == ("openddil.element.band",
                              "openddil.element.bandcount")
    for word in BAND_ROW_TYPES:
        for reason in ("no_label_record", "label_record_unlabelled"):
            assert (word, reason) in {
                tuple(k) for k in BAND_ROWS_REFUSED._metrics}


# -- asset_declaration ---------------------------------------------------------

_DECL_REQUIRED = ("asset_id", "unit", "originator_nation", "declared_by",
                  "edge_id", "owning_tier")


def _decl():
    rec_ = {c: f"ok-{c}" for c in _DECL_REQUIRED}
    rec_.update(source="declare", declared_at="2026-11-07T03:00:00Z",
                releasable_to=[])
    return rec_


@pytest.mark.parametrize("col", _DECL_REQUIRED)
def test_declaration_missing_field(monkeypatch, rec, col):
    rec.install(monkeypatch, asset_declaration)
    record = _decl()
    other = "unit" if col != "unit" else "declared_by"
    record[other] = MARK2
    record[col] = [MARK]
    assert asset_declaration.handle("k", record) is None
    detail = rec.check("missing_field", absent=(MARK, MARK2),
                       present=(col, _shape([MARK])))
    assert "expected a non-empty string" in detail


def test_declaration_bad_source(monkeypatch, rec):
    rec.install(monkeypatch, asset_declaration)
    record = _decl()
    record["source"] = MARK
    record["unit"] = MARK2
    assert asset_declaration.handle("k", record) is None
    rec.check("bad_source", absent=(MARK, MARK2),
              present=("source", _shape(MARK)))


def test_declaration_bad_declared_at(monkeypatch, rec):
    rec.install(monkeypatch, asset_declaration)
    record = _decl()
    record["declared_at"] = MARK
    record["unit"] = MARK2
    assert asset_declaration.handle("k", record) is None
    rec.check("bad_declared_at", absent=(MARK, MARK2),
              present=("declared_at", _shape(MARK)))


def test_declaration_bad_releasable_to(monkeypatch, rec):
    rec.install(monkeypatch, asset_declaration)
    record = _decl()
    record["releasable_to"] = MARK
    record["unit"] = MARK2
    assert asset_declaration.handle("k", record) is None
    rec.check("bad_releasable_to", absent=(MARK, MARK2),
              present=("releasable_to", _shape(MARK)))


@pytest.mark.parametrize("value", [{MARK2: 1}, [1, 2, 3], 5])
def test_declaration_bad_dims_key_is_not_named(monkeypatch, rec, value):
    monkeypatch.setattr(asset_declaration, "DECLARATION_DIMS", True)
    rec.install(monkeypatch, asset_declaration)
    record = _decl()
    record["dims"] = {MARK: value}
    assert asset_declaration.handle("k", record) is None
    rec.check("bad_dims", absent=(MARK, MARK2),
              present=("dims", _shape(value), _shape(MARK)))


# -- asset_fielding ------------------------------------------------------------

_FIELD_REQUIRED = ("serial", "platform_variant", "unit", "site")
_NS = 1_700_000_000_000_000_000


def _field():
    record = {c: f"ok-{c}" for c in _FIELD_REQUIRED}
    record.update(provenance={"originator_nation": "NATION",
                              "releasable_to": []},
                  due_by_ns=_NS, observed_at_ns=_NS)
    return record


@pytest.mark.parametrize("col", _FIELD_REQUIRED)
def test_fielding_missing_field(monkeypatch, rec, col):
    rec.install(monkeypatch, asset_fielding)
    record = _field()
    record["extras"] = {"note": MARK2}
    record[col] = [MARK]
    assert asset_fielding.handle("k", record) is None
    rec.check("missing_field", absent=(MARK, MARK2),
              present=(col, _shape([MARK])))


def test_fielding_unset_serial(monkeypatch, rec):
    rec.install(monkeypatch, asset_fielding)
    record = _field()
    record["serial"] = "none"
    record["unit"] = MARK2
    assert asset_fielding.handle("k", record) is None
    rec.check("missing_field", absent=(MARK2,),
              present=("serial", _shape("none")))


def test_fielding_bad_nation(monkeypatch, rec):
    rec.install(monkeypatch, asset_fielding)
    record = _field()
    record["provenance"] = {"originator_nation": [MARK]}
    record["unit"] = MARK2
    assert asset_fielding.handle("k", record) is None
    rec.check("missing_field", absent=(MARK, MARK2),
              present=("provenance.originator_nation", _shape([MARK])))


def test_fielding_bad_releasable_to(monkeypatch, rec):
    rec.install(monkeypatch, asset_fielding)
    record = _field()
    record["provenance"] = {"originator_nation": "NATION",
                            "releasable_to": MARK}
    record["unit"] = MARK2
    assert asset_fielding.handle("k", record) is None
    rec.check("bad_releasable_to", absent=(MARK, MARK2),
              present=("releasable_to", _shape(MARK)))


@pytest.mark.parametrize("bad,good", [
    (("due_by_ns",), "observed_at_ns"),
    (("observed_at_ns",), "due_by_ns"),
])
def test_fielding_one_bad_timestamp(monkeypatch, rec, bad, good):
    rec.install(monkeypatch, asset_fielding)
    record = _field()
    record["unit"] = MARK2
    record[bad[0]] = MARK
    assert asset_fielding.handle("k", record) is None
    rec.check("bad_timestamp", absent=(MARK, MARK2),
              present=(bad[0], _shape(MARK)), not_named=(good,))


def test_fielding_both_timestamps_bad(monkeypatch, rec):
    rec.install(monkeypatch, asset_fielding)
    record = _field()
    record["due_by_ns"] = MARK
    record["observed_at_ns"] = MARK2
    assert asset_fielding.handle("k", record) is None
    detail = rec.check("bad_timestamp", absent=(MARK, MARK2),
                       present=("due_by_ns", "observed_at_ns",
                                _shape(MARK), _shape(MARK2)))
    assert detail.index("due_by_ns") < detail.index("observed_at_ns")


# -- parts_availability --------------------------------------------------------

def test_parts_bad_site_beside_good_part_ref(monkeypatch, rec):
    rec.install(monkeypatch, parts_availability)
    record = {"site": [MARK], "part_ref": MARK2, "observed_at_ns": _NS}
    assert parts_availability.handle("k", record) is None
    rec.check("missing_key", absent=(MARK, MARK2), present=("site",),
              not_named=("part_ref",))


def test_parts_bad_part_ref_beside_good_site(monkeypatch, rec):
    rec.install(monkeypatch, parts_availability)
    record = {"site": MARK2, "part_ref": [MARK], "observed_at_ns": _NS}
    assert parts_availability.handle("k", record) is None
    rec.check("missing_key", absent=(MARK, MARK2), present=("part_ref",),
              not_named=("site",))


def test_parts_both_bad(monkeypatch, rec):
    rec.install(monkeypatch, parts_availability)
    record = {"site": [MARK], "part_ref": [MARK2], "observed_at_ns": _NS}
    assert parts_availability.handle("k", record) is None
    detail = rec.check("missing_key", absent=(MARK, MARK2),
                       present=("site", "part_ref", _shape([MARK])))
    assert detail.index("site") < detail.index("part_ref")


def test_parts_bad_observed_at(monkeypatch, rec):
    rec.install(monkeypatch, parts_availability)
    record = {"site": MARK, "part_ref": MARK2, "observed_at_ns": NUM}
    assert parts_availability.handle("k", record) is None
    rec.check("no_observed_at", absent=(MARK, MARK2, NUM),
              present=("observed_at_ns", _shape(NUM)))


# -- munition_track ------------------------------------------------------------

class _NoPool:
    def __getattr__(self, name):
        raise AssertionError(f"pool used: {name}")


async def test_munition_no_location(monkeypatch, rec):
    rec.install(monkeypatch, munition_track)
    record = {"munition_urn": MARK, "location_ecef": {"x": MARK2}}
    await munition_track.handle("k", record, _NoPool())
    rec.check("no_location", absent=(MARK, MARK2),
              present=("location_ecef", _shape({"x": MARK2})))


async def test_munition_bad_sample_time(monkeypatch, rec):
    rec.install(monkeypatch, munition_track)
    record = {"munition_urn": MARK, "sample_time": MARK2,
              "location_ecef": {"x": 1, "y": 2, "z": 3}}
    await munition_track.handle("k", record, _NoPool())
    rec.check("bad_sample_time", absent=(MARK, MARK2),
              present=("sample_time", _shape(MARK2)))


# -- effector_launch -----------------------------------------------------------

class _Pool:
    def __init__(self):
        self.executed = []

    async def row_exists(self, table, column, value):
        return True

    async def execute(self, write):
        self.executed.append(write)

    async def apply_effector_detonation(self, **kwargs):
        raise AssertionError("detonation not expected")


@pytest.mark.parametrize("pdu,label", [("fire", "fire"),
                                       ("resupply_received", "resupply")])
@pytest.mark.parametrize("have,missing", [("event_urn", "launcher_urn"),
                                          ("launcher_urn", "event_urn")])
async def test_effector_missing_one_urn(monkeypatch, rec, pdu, label, have,
                                        missing):
    rec.install(monkeypatch, effector_launch)
    record = {"pdu_type": pdu, have: MARK}
    await effector_launch.handle("k", record, _Pool())
    rec.check("missing_key", absent=(MARK,),
              present=(f"{label} {missing}", _shape(None)),
              not_named=(f"{label} {have}",))


@pytest.mark.parametrize("pdu,label", [("fire", "fire"),
                                       ("resupply_received", "resupply")])
async def test_effector_missing_both_urns(monkeypatch, rec, pdu, label):
    rec.install(monkeypatch, effector_launch)
    await effector_launch.handle("k", {"pdu_type": pdu}, _Pool())
    detail = rec.check("missing_key",
                       present=(f"{label} event_urn", f"{label} launcher_urn"))
    assert detail.index("event_urn") < detail.index("launcher_urn")


async def test_effector_no_supplies(monkeypatch, rec):
    rec.install(monkeypatch, effector_launch)
    record = {"pdu_type": "resupply_received", "event_urn": MARK,
              "launcher_urn": "L-1", "supplies": MARK2}
    await effector_launch.handle("k", record, _Pool())
    rec.check("no_supplies", absent=(MARK, MARK2),
              present=("resupply supplies", _shape(MARK2)))


async def test_effector_bad_quantity(monkeypatch, rec):
    rec.install(monkeypatch, effector_launch)
    record = {"pdu_type": "resupply_received", "event_urn": MARK,
              "launcher_urn": "L-1",
              "supplies": [{"quantity": -int(NUM)}, {"quantity": MARK2}]}
    pool = _Pool()
    await effector_launch.handle("k", record, pool)
    detail = rec.check("bad_quantity", absent=(MARK, MARK2, NUM),
                       present=("resupply line quantity",), count=2)
    assert _shape(-5) in detail
    assert _shape(MARK2) in rec.calls[1][2]
    assert pool.executed == []


async def test_effector_unknown_pdu_type(monkeypatch, rec):
    rec.install(monkeypatch, effector_launch)
    await effector_launch.handle("k", {"pdu_type": MARK}, _Pool())
    rec.check("unknown_pdu_type", absent=(MARK,),
              present=("pdu_type", _shape(MARK)))


# -- main._persist label refusal -----------------------------------------------

class _Msg:
    def __init__(self, value):
        self._value = value

    def value(self):
        return self._value

    def key(self):
        return b"asset-a"


class _AnswerPool:
    def __init__(self, answer):
        self.answer = answer

    async def execute(self, write):
        return self.answer


def _worker(pool, handler=None):
    from handlers import get_handler
    worker = main.ConsumerWorker.__new__(main.ConsumerWorker)
    worker.mapping = Mapping(
        topic="tactical-events", handler="tactical_events",
        table="tactical_events", consumer_group="g",
        decode_as="cloudevents.json", mode="append")
    worker._pool = pool
    worker._handler = handler or get_handler("tactical_events")
    worker._decode = lambda raw: raw
    return worker


def _event(event_type, subject):
    return {"id": f"ce-{event_type}", "source": "/openddil/faust-edge",
            "type": event_type, "subject": subject,
            "time": "2026-11-07T03:00:00Z", "data": {}}


def test_main_band_refusal_names_type_word_not_subject(monkeypatch, rec):
    rec.install(monkeypatch, main)
    def handler(key, decoded):
        return Write(table="tactical_events", mode="append", key_columns=[],
                     row={"type": "openddil.element.band"},
                     labels_from_record=MARK)

    worker = _worker(_AnswerPool("no_label_record"), handler)
    asyncio.run(worker._persist(_Msg(_event("x", "y"))))
    rec.check("no_label_record", absent=(MARK,),
              present=("openddil.element.band", "subject", _shape(MARK)))


def test_main_unknown_type_is_named_by_shape(monkeypatch, rec):
    rec.install(monkeypatch, main)

    def handler(key, decoded):
        return Write(table="tactical_events", mode="append", key_columns=[],
                     row={"type": MARK2}, labels_from_record=MARK)

    worker = _worker(_AnswerPool("label_record_unlabelled"), handler)
    asyncio.run(worker._persist(_Msg(_event("x", "y"))))
    rec.check("label_record_unlabelled", absent=(MARK, MARK2),
              present=("type", _shape(MARK2), _shape(MARK)))


def test_main_unhashable_type_does_not_raise(monkeypatch, rec):
    rec.install(monkeypatch, main)

    def handler(key, decoded):
        return Write(table="tactical_events", mode="append", key_columns=[],
                     row={"type": [MARK2]}, labels_from_record=MARK)

    worker = _worker(_AnswerPool("no_label_record"), handler)
    asyncio.run(worker._persist(_Msg(_event("x", "y"))))
    rec.check("no_label_record", absent=(MARK, MARK2),
              present=("type", _shape([MARK2]), _shape(MARK)))


def test_band_row_types_are_the_types_the_handler_labels_from_the_record():
    from handlers.tactical_events import RECORD_LABELLED_TYPES
    assert set(metrics.BAND_ROW_TYPES) == set(RECORD_LABELLED_TYPES)
