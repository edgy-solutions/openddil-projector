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

import decoders
import main
from config import Mapping
from decoders import DecodeError
from metrics import DECODE_ERRORS, POSTGRES_ERRORS, UPSERTS
from persistence.postgres import PostgresWriteError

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


# -- decode errors and skipped writes ---------------------------------------

DECODE_MARKER = "MARKER-55c1-record-text"
REAL_MARKER = "MARKER-9d2e-record-text"


@pytest.fixture
def clean_decode_reasons():
    main._logged_decode_reasons.clear()
    yield
    main._logged_decode_reasons.clear()


def _decode_worker(topic, texts):
    worker = main.ConsumerWorker.__new__(main.ConsumerWorker)
    worker.mapping = Mapping(
        topic=topic, handler="my_handler", table="t", consumer_group="g",
        decode_as="json", mode="upsert")
    worker._pool = object()
    pending = list(texts)

    def decode(raw):
        raise DecodeError(pending.pop(0))

    worker._decode = decode
    worker._handler = lambda key, decoded: None
    return worker


def _decode_count(topic):
    return DECODE_ERRORS.labels(topic=topic, reason="unspecified")._value.get()


def _assert_no_text(caplog, marker):
    assert caplog.records
    for record in caplog.records:
        assert marker not in record.getMessage()
        assert marker not in str(record.args)
        assert not record.exc_info
        assert not record.exc_text


def test_decode_error_logs_topic_and_type_only(clean_decode_reasons, caplog):
    worker = _decode_worker("decode-topic-a", [DECODE_MARKER + " " + "x" * 200])
    before = _decode_count("decode-topic-a")
    with caplog.at_level(logging.DEBUG):
        asyncio.run(worker._persist(_Msg()))
    _assert_no_text(caplog, DECODE_MARKER)
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "decode-topic-a" in warnings[0]
    assert "unspecified" in warnings[0]
    assert "(logged once)" in warnings[0]
    assert _decode_count("decode-topic-a") == before + 1
    for sig in main._logged_decode_reasons:
        assert all(DECODE_MARKER not in part for part in sig)


def test_decode_error_logged_once_per_topic_and_kind(clean_decode_reasons, caplog):
    before_a = _decode_count("decode-topic-b")
    before_c = _decode_count("decode-topic-c")
    worker_b = _decode_worker("decode-topic-b", ["first text", "second text"])
    worker_c = _decode_worker("decode-topic-c", ["third text"])
    with caplog.at_level(logging.DEBUG):
        asyncio.run(worker_b._persist(_Msg()))
        asyncio.run(worker_b._persist(_Msg()))
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert len(warnings) == 1
        asyncio.run(worker_c._persist(_Msg()))
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 2
    assert "decode-topic-c" in warnings[1]
    assert _decode_count("decode-topic-b") == before_a + 2
    assert _decode_count("decode-topic-c") == before_c + 1


def _real_worker(topic, decode, pending):
    worker = main.ConsumerWorker.__new__(main.ConsumerWorker)
    worker.mapping = Mapping(
        topic=topic, handler="my_handler", table="t", consumer_group="g",
        decode_as="json", mode="upsert")
    worker._pool = object()
    worker._decode = decode
    worker._handler = lambda key, decoded: None
    return worker


class _Raw:
    def __init__(self, value):
        self._value = value

    def value(self):
        return self._value

    def key(self):
        return b"asset-a"


def _send(worker, values, caplog):
    with caplog.at_level(logging.DEBUG):
        for value in values:
            asyncio.run(worker._persist(_Raw(value)))
    return [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]


def _kind_count(topic, kind):
    return DECODE_ERRORS.labels(topic=topic, reason=kind)._value.get()


def test_a_second_kind_of_failure_on_one_topic_gets_its_own_line(
        clean_decode_reasons, caplog):
    topic = "decode-topic-d"
    kinds = ["not_json", "not_object", "no_value"]
    before = {k: _kind_count(topic, k) for k in kinds}
    worker = _real_worker(topic, decoders.decode_json, None)
    values = [
        ("{" + REAL_MARKER + " one").encode(),
        b"[1, 2]",
        ("{" + REAL_MARKER + " two, different").encode(),
        None,
    ]
    warnings = _send(worker, values, caplog)
    assert len(warnings) == 3
    for line, kind in zip(warnings, kinds):
        assert topic in line
        assert kind in line
    assert main._logged_decode_reasons == {(topic, k) for k in kinds}
    assert _kind_count(topic, "not_json") == before["not_json"] + 2
    assert _kind_count(topic, "not_object") == before["not_object"] + 1
    assert _kind_count(topic, "no_value") == before["no_value"] + 1
    _assert_no_text(caplog, REAL_MARKER)


def test_cloudevent_kinds_are_told_apart_on_one_topic(clean_decode_reasons, caplog):
    topic = "decode-topic-ce"
    worker = _real_worker(topic, decoders.decode_cloudevent, None)
    warnings = _send(worker, [
        ('{"id": "' + REAL_MARKER + '"}').encode(),
        ("{" + REAL_MARKER).encode(),
    ], caplog)
    assert len(warnings) == 2
    assert "missing_attribute" in warnings[0]
    assert "not_json" in warnings[1]
    _assert_no_text(caplog, REAL_MARKER)


def test_proto_garbage_and_none_are_told_apart_on_one_topic(
        clean_decode_reasons, caplog):
    name = "openddil.configuration.v1.AsMaintainedConfiguration"
    try:
        decoder = decoders.ProtoDecoder(name)
    except DecodeError:
        pytest.skip("openddil-contracts gen/python not on PYTHONPATH")
    topic = "decode-topic-proto"
    garbage = b"\xff\xfe\xfd\xfc this is not protobuf at all \x00\x01"
    try:
        decoder.decode(garbage)
    except DecodeError:
        pass
    else:
        pytest.skip("no garbage bytes fail to parse for this message type")
    worker = _real_worker(topic, decoder.decode, None)
    warnings = _send(worker, [garbage, None], caplog)
    assert len(warnings) == 2
    assert "not_proto" in warnings[0]
    assert "no_value" in warnings[1]


def test_a_decode_error_with_no_kind_is_unspecified(clean_decode_reasons, caplog):
    topic = "decode-topic-u"
    before = _kind_count(topic, "unspecified")
    worker = _decode_worker(topic, ["a " + DECODE_MARKER, "b"])
    warnings = _send(worker, [b"x", b"y"], caplog)
    assert len(warnings) == 1
    assert "unspecified" in warnings[0]
    assert main._logged_decode_reasons == {(topic, "unspecified")}
    assert _kind_count(topic, "unspecified") == before + 2
    _assert_no_text(caplog, DECODE_MARKER)


def test_a_kind_outside_the_fixed_set_is_unspecified(clean_decode_reasons, caplog):
    topic = "decode-topic-v"
    bad = "KIND-" + DECODE_MARKER + "-" + "z" * 100
    before = _kind_count(topic, "unspecified")

    def decode(raw):
        exc = DecodeError("text")
        exc.kind = bad
        raise exc

    worker = _real_worker(topic, decode, None)
    warnings = _send(worker, [b"x"], caplog)
    assert len(warnings) == 1
    assert "unspecified" in warnings[0]
    _assert_no_text(caplog, DECODE_MARKER)
    assert main._logged_decode_reasons == {(topic, "unspecified")}
    assert _kind_count(topic, "unspecified") == before + 1
    labels = {s.labels.get("reason") for m in DECODE_ERRORS.collect() for s in m.samples}
    assert bad not in labels


@pytest.mark.parametrize("bad", [None, 7, ["not_json"], {"not_json": 1}],
                         ids=["none", "int", "list", "dict"])
def test_a_kind_that_is_not_a_string_is_unspecified(bad, clean_decode_reasons, caplog):
    """An unhashable kind must not raise out of the decode-error branch."""
    topic = "decode-topic-w"
    before = _kind_count(topic, "unspecified")

    def decode(raw):
        exc = DecodeError("text " + DECODE_MARKER)
        exc.kind = bad
        raise exc

    worker = _real_worker(topic, decode, None)
    warnings = _send(worker, [b"x"], caplog)
    assert len(warnings) == 1
    assert "unspecified" in warnings[0]
    _assert_no_text(caplog, DECODE_MARKER)
    assert main._logged_decode_reasons == {(topic, "unspecified")}
    assert _kind_count(topic, "unspecified") == before + 1


class _Write:
    table = "tbl_x"
    mode = "upsert"
    row: dict = {}
    labels_from_record = None


class _FailingPool:
    def __init__(self, make_exc):
        self._make_exc = make_exc

    async def execute(self, write):
        raise self._make_exc()


def _write_worker(make_exc):
    worker = main.ConsumerWorker.__new__(main.ConsumerWorker)
    worker.mapping = Mapping(
        topic=TOPIC, handler="my_handler", table="tbl_x", consumer_group="g",
        decode_as="json", mode="upsert")
    worker._pool = _FailingPool(make_exc)
    worker._decode = lambda raw: raw
    worker._handler = lambda key, decoded: _Write()
    return worker


def _run_write(make_exc, caplog):
    worker = _write_worker(make_exc)
    pg = POSTGRES_ERRORS.labels(operation="write:tbl_x")._value.get()
    up = UPSERTS.labels(table="tbl_x")._value.get()
    with caplog.at_level(logging.DEBUG):
        asyncio.run(worker._persist(_Msg()))
    assert POSTGRES_ERRORS.labels(operation="write:tbl_x")._value.get() == pg + 1
    assert UPSERTS.labels(table="tbl_x")._value.get() == up
    _assert_no_text(caplog, DECODE_MARKER)
    return [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]


def test_write_skipped_with_cause_names_both_types(caplog):
    def make():
        try:
            raise ValueError(DECODE_MARKER)
        except ValueError as cause:
            err = PostgresWriteError("non-retryable write to t: " + DECODE_MARKER)
            err.__cause__ = cause
            return err

    errors = _run_write(make, caplog)
    assert len(errors) == 1
    assert "tbl_x" in errors[0]
    assert "PostgresWriteError" in errors[0]
    assert "ValueError" in errors[0]


def test_write_skipped_without_cause_names_the_type(caplog):
    errors = _run_write(lambda: PostgresWriteError(DECODE_MARKER), caplog)
    assert len(errors) == 1
    assert "tbl_x" in errors[0]
    assert "PostgresWriteError" in errors[0]
    assert "ValueError" not in errors[0]


def test_source_does_not_pass_exc_to_decode_and_write_logs():
    text = Path(main.__file__).read_text(encoding="utf-8")
    warn = re.findall(r'log\.warning\(\s*"decode error on[^)]*\)', text)
    err = re.findall(r'log\.error\(\s*"postgres write skipped[^)]*\)', text)
    assert len(warn) == 1
    assert len(err) == 1
    for call in warn + err:
        assert not re.search(r"\bexc\b(?!\s*\.)", call.replace("type(exc)", "")), call
        assert "exc_info" not in call
    assert "str(exc)" not in text.split("async def _persist", 1)[1].split("async def run", 1)[0]


def test_source_decode_block_uses_the_kind_not_the_class_name():
    text = Path(main.__file__).read_text(encoding="utf-8")
    block = text.split("except DecodeError as exc:", 1)[1].split("return", 1)[0]
    assert "type(exc).__name__" not in block
    assert "DECODE_KINDS" in block
