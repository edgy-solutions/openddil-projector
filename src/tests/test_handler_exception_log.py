"""A handler's exception is logged by type, never by its text.

The text of an exception can quote the record being handled; the log line
names the handler, the topic and the exception type only.
"""
from __future__ import annotations

import asyncio
import logging
import re
from pathlib import Path

import pytest

import main
from config import Mapping
from metrics import DECODE_ERRORS

MARKER = "MARKER-7f3a-record-text"
TOPIC = "some-topic"


class _Msg:
    def value(self):
        return {"x": 1}

    def key(self):
        return b"asset-a"


class _MarkerError(Exception):
    def __str__(self):
        return MARKER

    def __repr__(self):
        return MARKER


def _unicode_error():
    return UnicodeEncodeError("ascii", MARKER, 0, len(MARKER), "ordinal not in range")


EXCEPTIONS = [
    pytest.param(lambda: ValueError(MARKER), "ValueError", id="value"),
    pytest.param(lambda: KeyError(MARKER), "KeyError", id="key"),
    pytest.param(_unicode_error, "UnicodeEncodeError", id="unicode"),
    pytest.param(lambda: _MarkerError(), "_MarkerError", id="custom"),
]


def _worker(custom, make_exc):
    worker = main.ConsumerWorker.__new__(main.ConsumerWorker)
    worker.mapping = Mapping(
        topic=TOPIC, handler="my_handler", table="t", consumer_group="g",
        decode_as="json", mode="custom" if custom else "upsert")
    worker._pool = object()
    worker._decode = lambda raw: raw
    if custom:
        async def h(key, decoded, pool):
            raise make_exc()
    else:
        def h(key, decoded):
            raise make_exc()
    worker._handler = h
    return worker


def _count():
    return DECODE_ERRORS.labels(topic=TOPIC, reason="handler_exception")._value.get()


def _run(custom, make_exc, caplog):
    worker = _worker(custom, make_exc)
    before = _count()
    with caplog.at_level(logging.DEBUG):
        asyncio.run(worker._persist(_Msg()))
    return before


@pytest.mark.parametrize("custom", [True, False], ids=["custom", "plain"])
@pytest.mark.parametrize("make_exc,type_name", EXCEPTIONS)
def test_no_exception_text_in_any_log_record(custom, make_exc, type_name, caplog):
    _run(custom, make_exc, caplog)
    assert caplog.records
    for record in caplog.records:
        assert MARKER not in record.getMessage()
        assert MARKER not in str(record.args)
        assert not record.exc_info
        assert not record.exc_text


@pytest.mark.parametrize("custom", [True, False], ids=["custom", "plain"])
@pytest.mark.parametrize("make_exc,type_name", EXCEPTIONS)
def test_error_line_names_type_handler_and_topic(custom, make_exc, type_name, caplog):
    _run(custom, make_exc, caplog)
    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1
    assert type_name in errors[0]
    assert "my_handler" in errors[0]
    assert TOPIC in errors[0]


@pytest.mark.parametrize("custom", [True, False], ids=["custom", "plain"])
@pytest.mark.parametrize("make_exc,type_name", EXCEPTIONS)
def test_counter_rises_by_one_and_persist_returns(custom, make_exc, type_name, caplog):
    before = _run(custom, make_exc, caplog)
    assert _count() == before + 1


def test_source_does_not_pass_exc_to_handler_error_logs():
    text = (Path(main.__file__)).read_text(encoding="utf-8")
    calls = re.findall(r'log\.error\(\s*"(?:custom )?handler %s raised on[^)]*\)', text)
    assert len(calls) == 2
    for call in calls:
        assert not re.search(r",\s*(?:str|repr)?\(?\s*exc\s*\)?\s*\)$", call), call
        assert "exc_info" not in call
