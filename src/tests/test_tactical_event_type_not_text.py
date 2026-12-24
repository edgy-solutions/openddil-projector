"""A tactical event whose type is not text is refused under its own reason.

The envelope check asks only that a type is present, so a list, a dict, a
number or a boolean reaches the handler. The handler refuses each before it
compares the type with the band words, counts it, and says in the refusal
line what shape the value had, never the value.
"""
from __future__ import annotations

import asyncio
import logging

import pytest

import main
from config import Mapping
from handlers import base, get_handler
from handlers.base import refused_rows
from metrics import DECODE_ERRORS, UPSERTS

KEY = "tactical_events:type_not_text"
EMPTY_SUBJECT = "tactical_events:empty subject"
TOPIC = "tactical-events"

# value, the shape the refusal line gives, text that must not be in the line
NOT_TEXT = {
    "a list": (["openddil.element.band", "zq-member"], "list of length 2",
               ["openddil.element.band", "zq-member"]),
    "a dict": ({"zq-key": "zq-value"}, "dict of length 1", ["zq-key", "zq-value"]),
    "a whole number": (90817, "int", ["90817"]),
    "a fraction": (908.25, "float", ["908"]),
    "true": (True, "bool", ["True"]),
}
TEXT = ["openddil.element.band", "openddil.element.bandcount",
        "openddil.config.alert", "openddil.element.band ", "7"]


def _event(event_type, subject="asset-a"):
    return {"id": "ce-1", "source": "/openddil/faust-edge", "type": event_type,
            "subject": subject, "time": "2026-11-07T03:00:00Z", "data": {}}


def _count(key=KEY):
    return refused_rows().get(key, 0)


def _refused_lines(caplog):
    return [r.getMessage() for r in caplog.records
            if r.name == "tactical_events" and r.getMessage().startswith("REFUSED row")]


@pytest.fixture(autouse=True)
def _every_refusal_logs():
    """refuse_row writes one line a minute for each reason; start each test fresh."""
    base._refuse_last_warn.pop(("tactical_events", "type_not_text"), None)
    yield
    base._refuse_last_warn.pop(("tactical_events", "type_not_text"), None)


@pytest.mark.parametrize("case", sorted(NOT_TEXT))
def test_a_type_that_is_not_text_is_refused_and_counted(caplog, case):
    value, shape, hidden = NOT_TEXT[case]
    before = _count()
    caplog.set_level(logging.WARNING, logger="tactical_events")

    write = get_handler("tactical_events")("asset-a", _event(value))

    assert write is None
    assert _count() == before + 1
    lines = _refused_lines(caplog)
    assert lines == [f"REFUSED row: type_not_text (total={before + 1} this process) "
                     f"type: expected text, got {shape}"]
    assert not [h for h in hidden if h in lines[0]]


@pytest.mark.parametrize("case", sorted(NOT_TEXT))
def test_the_refusal_names_no_subject_and_no_event_id(caplog, case):
    value, _, _ = NOT_TEXT[case]
    caplog.set_level(logging.WARNING, logger="tactical_events")
    event = _event(value, subject="zq-subject")
    event["id"] = "zq-event-id"

    assert get_handler("tactical_events")("zq-message-key", event) is None

    (line,) = _refused_lines(caplog)
    assert not [w for w in ("zq-subject", "zq-event-id", "zq-message-key") if w in line]


@pytest.mark.parametrize("event_type", TEXT)
def test_a_text_type_is_not_refused(event_type):
    before = _count()

    write = get_handler("tactical_events")("asset-a", _event(event_type))

    assert write is not None and write.row["type"] == event_type
    assert _count() == before
    band = event_type in ("openddil.element.band", "openddil.element.bandcount")
    assert write.labels_from_record == ("asset-a" if band else None)


@pytest.mark.parametrize("case", sorted(NOT_TEXT))
def test_an_empty_subject_is_still_refused_first(case):
    value, _, _ = NOT_TEXT[case]
    before, subject_before = _count(), _count(EMPTY_SUBJECT)

    assert get_handler("tactical_events")("", _event(value, subject="")) is None

    assert _count(EMPTY_SUBJECT) == subject_before + 1
    assert _count() == before


class _Msg:
    def __init__(self, value):
        self._value = value

    def value(self):
        return self._value

    def key(self):
        return b"asset-a"


class _Pool:
    def __init__(self):
        self.writes = []

    async def execute(self, write):
        self.writes.append(write)
        return "inserted"


def _worker(pool):
    worker = main.ConsumerWorker.__new__(main.ConsumerWorker)
    worker.mapping = Mapping(
        topic=TOPIC, handler="tactical_events", table="tactical_events",
        consumer_group="g", decode_as="cloudevents.json", mode="append")
    worker._pool = pool
    worker._handler = get_handler("tactical_events")
    worker._decode = lambda raw: raw
    return worker


def _value(counter, **labels):
    return counter.labels(**labels)._value.get()


@pytest.mark.parametrize("case", sorted(NOT_TEXT))
def test_through_the_consumer_it_is_a_refusal_and_not_a_handler_exception(case):
    value, _, _ = NOT_TEXT[case]
    pool = _Pool()
    before = _count()
    raised_before = _value(DECODE_ERRORS, topic=TOPIC, reason="handler_exception")
    upserts_before = _value(UPSERTS, table="tactical_events")

    asyncio.run(_worker(pool)._persist(_Msg(_event(value))))

    assert pool.writes == []
    assert _count() == before + 1
    assert _value(DECODE_ERRORS, topic=TOPIC, reason="handler_exception") == raised_before
    assert _value(UPSERTS, table="tactical_events") == upserts_before


def test_through_the_consumer_a_text_type_is_still_written():
    pool = _Pool()
    before = _count()
    upserts_before = _value(UPSERTS, table="tactical_events")

    asyncio.run(_worker(pool)._persist(_Msg(_event("openddil.config.alert"))))

    assert [w.row["type"] for w in pool.writes] == ["openddil.config.alert"]
    assert _count() == before
    assert _value(UPSERTS, table="tactical_events") == upserts_before + 1
