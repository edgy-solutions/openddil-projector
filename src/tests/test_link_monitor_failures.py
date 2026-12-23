"""Link monitor: the two timing settings, the writer's pass and the consumer's
error counters. Pure: fakes only, no Kafka, no postgres."""
from __future__ import annotations

import asyncio

import pytest

import link_monitor as lm
import metrics
from tests.test_link_switch_import import _run_with_library

SETTINGS = ("LINK_STATUS_HEARTBEAT_S", "LINK_TRAFFIC_HOLD_S")
HB = "LINK_STATUS_HEARTBEAT_S"


# -- the two settings -----------------------------------------------------------

@pytest.mark.parametrize("name", SETTINGS)
@pytest.mark.parametrize("bad", ["nan", "inf", "-inf", "-1", "abc"])
def test_timing_setting_refused_and_value_not_echoed(name, bad):
    with pytest.raises(lm.LinkSettingError) as err:
        lm._non_negative({name: bad}, name)
    msg = str(err.value)
    assert name in msg and "a number of 0 or more" in msg
    assert bad not in msg.replace(name, "").replace("a number of 0 or more", "")


@pytest.mark.parametrize("name", SETTINGS)
@pytest.mark.parametrize("good,expected", [("0", 0.0), ("2.5", 2.5)])
def test_timing_setting_accepted(name, good, expected):
    assert lm._non_negative({name: good}, name) == expected


@pytest.mark.parametrize("name", SETTINGS)
@pytest.mark.parametrize("env", [{}, {"X": ""}])
def test_timing_setting_unset_is_none(name, env):
    assert lm._non_negative(env, name) is None


@pytest.mark.parametrize("name", SETTINGS)
def test_timing_setting_read_at_import_refuses_nan(name):
    r = _run_with_library(
        "import main, metrics\n"
        "assert main._load_link_monitor_loop() is None\n"
        "assert metrics.LINK_MONITOR_SETTING_REFUSED._value.get() == 1\n"
        "print('ok')",
        {name: "nan"})
    assert r.returncode == 0, r.stderr[-800:]
    assert "ok" in r.stdout
    assert r.stderr.count("CRITICAL") == 1
    assert name in r.stderr
    assert "Traceback" not in r.stderr


def test_timing_defaults_when_unset():
    r = _run_with_library(
        "import link_monitor as lm\n"
        "print(lm.LINK_STATUS_HEARTBEAT_S, lm.LINK_TRAFFIC_HOLD_S)",
        {HB: "", "LINK_TRAFFIC_HOLD_S": ""})
    assert r.returncode == 0, r.stderr[-800:]
    assert r.stdout.split() == ["30.0", "10.0"]


def test_other_value_error_at_import_propagates(tmp_path):
    (tmp_path / "link_monitor.py").write_text("raise ValueError('secret-value-123')\n")
    r = _run_with_library(
        f"sys.path.insert(0, {str(tmp_path)!r})\n"
        "import main, metrics\n"
        "try:\n"
        "    main._load_link_monitor_loop()\n"
        "except ValueError as e:\n"
        "    print('propagated', type(e).__name__)\n"
        "assert metrics.LINK_MONITOR_SETTING_REFUSED._value.get() == 0\n",
        {})
    assert r.returncode == 0, r.stderr[-800:]
    assert "propagated ValueError" in r.stdout
    assert "setting was refused" not in r.stderr


# -- the writer's pass ------------------------------------------------------------

class _Planner:
    def __init__(self):
        self.records = 0

    def plan(self, write, now):
        return "full", write

    def record(self, write, kind, now):
        self.records += 1

    def forget(self, link_id):
        pass


class _Built:
    row = {"id": "e1"}


class _State:
    def __init__(self, fail_rows=False):
        self.fail_rows = fail_rows
        self.passes = 0

    def rows(self, now):
        self.passes += 1
        if self.fail_rows and self.passes == 1:
            raise KeyError("secret-rows-text")
        return [_Built()]


class _Pool:
    def __init__(self):
        self.writes = 0

    async def execute(self, write):
        self.writes += 1
        return 1


def _drive_upsert(monkeypatch, state, pool, planner=None):
    monkeypatch.setattr(lm, "UPSERT_INTERVAL_S", 0)
    if planner is not None:
        monkeypatch.setattr(lm, "LinkWritePlanner", lambda hb: planner)

    async def go():
        task = asyncio.create_task(lm._upsert(state, pool))
        for _ in range(200):
            await asyncio.sleep(0)
            if pool.writes >= 1:
                break
        task.cancel()

    asyncio.run(go())


def test_pass_where_rows_raises_is_counted_and_next_pass_writes(monkeypatch, caplog):
    c = metrics.LINK_STATUS_PASS_FAILURES
    before = c._value.get()
    state, pool = _State(fail_rows=True), _Pool()
    with caplog.at_level("WARNING"):
        _drive_upsert(monkeypatch, state, pool, _Planner())
    assert c._value.get() == before + 1
    assert "KeyError" in caplog.text and "secret-rows-text" not in caplog.text
    assert pool.writes >= 1 and state.passes >= 2


def test_pass_where_planner_raises_is_counted_and_next_pass_writes(monkeypatch, caplog):
    class Bad(_Planner):
        calls = 0

        def plan(self, write, now):
            Bad.calls += 1
            if Bad.calls == 1:
                raise ZeroDivisionError("secret-plan-text")
            return super().plan(write, now)

    c = metrics.LINK_STATUS_PASS_FAILURES
    before = c._value.get()
    pool = _Pool()
    with caplog.at_level("WARNING"):
        _drive_upsert(monkeypatch, _State(), pool, Bad())
    assert c._value.get() == before + 1
    assert "ZeroDivisionError" in caplog.text and "secret-plan-text" not in caplog.text
    assert pool.writes >= 1


# -- the consumer -----------------------------------------------------------------

class _Msg:
    def __init__(self, err=None, value=b"x"):
        self._err, self._value = err, value

    def error(self):
        return self._err

    def value(self):
        return self._value


class _Consumer:
    def __init__(self, msgs):
        self.msgs = list(msgs)
        self.polled = 0

    def poll(self, timeout):
        self.polled += 1
        return self.msgs.pop(0) if self.msgs else None

    def close(self):
        pass


def _kind(kind):
    return metrics.LINK_HEARTBEAT_CONSUME_ERRORS.labels(kind=kind)._value.get()


def _run_consume(monkeypatch, state, opener, until):
    monkeypatch.setattr(lm, "_open_consumer", opener)

    async def go():
        task = asyncio.create_task(lm._consume(state))
        for _ in range(300):
            await asyncio.sleep(0.01)
            if until():
                break
        task.cancel()

    asyncio.run(go())


def test_message_error_is_counted(monkeypatch):
    cons = _Consumer([_Msg(err="broker said no")])
    before = _kind("message")
    _run_consume(monkeypatch, _State(), lambda: cons, lambda: cons.polled >= 2)
    assert _kind("message") == before + 1


def test_ingest_exception_is_counted_logged_by_class_and_next_message_read(monkeypatch, caplog):
    class Ingest:
        def __init__(self):
            self.seen = []

        def ingest(self, raw, now):
            self.seen.append(raw)
            if raw == b"bad":
                raise RuntimeError("secret-ingest-text")

    state = Ingest()
    cons = _Consumer([_Msg(value=b"bad"), _Msg(value=b"good")])
    before = _kind("ingest")
    with caplog.at_level("WARNING"):
        _run_consume(monkeypatch, state, lambda: cons, lambda: len(state.seen) >= 2)
    assert _kind("ingest") == before + 1
    assert state.seen == [b"bad", b"good"]
    assert "RuntimeError" in caplog.text and "secret-ingest-text" not in caplog.text


def test_consumer_exception_is_counted(monkeypatch):
    calls = []

    def opener():
        calls.append(1)
        raise RuntimeError("topic not available")

    before = _kind("consumer")
    _run_consume(monkeypatch, _State(), opener, lambda: _kind("consumer") > before)
    assert _kind("consumer") == before + 1
    assert _kind("message") >= 0 and len(calls) == 1
