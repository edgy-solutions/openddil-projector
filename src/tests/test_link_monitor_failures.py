"""Link monitor: the two timing settings, the writer's pass and the consumer's
error counters. Pure: fakes only, no Kafka, no postgres."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone

import pytest

import link_heartbeat as lh
import link_monitor as lm
import metrics
from tests.test_link_switch_import import _run_with_library

SETTINGS = ("LINK_STATUS_HEARTBEAT_S", "LINK_TRAFFIC_HOLD_S")
HB = "LINK_STATUS_HEARTBEAT_S"
lh_T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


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
    def __init__(self, link_id="e1"):
        self.row = {"id": link_id}


class _State:
    """A state whose rows can be made to fail for chosen links."""

    def __init__(self, links=("e1",), fail=()):
        self.expected = list(links)
        self.fail = set(fail)
        self.passes = 0

    def row_for(self, link_id, now):
        if link_id in self.fail:
            raise KeyError("secret-rows-text")
        return _Built(link_id)


class _Pool:
    def __init__(self):
        self.writes = 0
        self.ids = []

    async def execute(self, write):
        self.writes += 1
        self.ids.append(write.row["id"])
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


def _row_failures(link_id):
    return metrics.LINK_STATUS_ROW_FAILURES.labels(link_id=link_id)._value.get()


def _pass(state, planner, pool):
    asyncio.run(lm._upsert_pass(state, planner, pool, 1.0))


def test_pass_where_one_row_cannot_be_built_skips_it_and_writes_the_rest(caplog):
    state, pool = _State(("e1", "e2", "e3"), fail={"e2"}), _Pool()
    passes, rows2 = metrics.LINK_STATUS_PASS_FAILURES._value.get(), _row_failures("e2")
    with caplog.at_level("WARNING"):
        _pass(state, _Planner(), pool)
    assert pool.ids == ["e1", "e3"]
    assert _row_failures("e2") == rows2 + 1
    assert metrics.LINK_STATUS_PASS_FAILURES._value.get() == passes
    assert "KeyError" in caplog.text and "e2" in caplog.text and "secret-rows-text" not in caplog.text
    # the fault is gone: the next pass writes all three
    state.fail.clear()
    pool.ids.clear()
    _pass(state, _Planner(), pool)
    assert pool.ids == ["e1", "e2", "e3"]
    assert _row_failures("e2") == rows2 + 1


def test_pass_where_planner_raises_for_one_link_skips_it_and_writes_the_rest(caplog):
    class Bad(_Planner):
        broken = True

        def plan(self, write, now):
            if Bad.broken and write.row["id"] == "e2":
                raise ZeroDivisionError("secret-plan-text")
            return super().plan(write, now)

    state, pool, planner = _State(("e1", "e2", "e3")), _Pool(), Bad()
    passes, rows2 = metrics.LINK_STATUS_PASS_FAILURES._value.get(), _row_failures("e2")
    with caplog.at_level("WARNING"):
        _pass(state, planner, pool)
    assert pool.ids == ["e1", "e3"]
    assert _row_failures("e2") == rows2 + 1
    assert metrics.LINK_STATUS_PASS_FAILURES._value.get() == passes
    assert "ZeroDivisionError" in caplog.text and "secret-plan-text" not in caplog.text
    Bad.broken = False
    pool.ids.clear()
    _pass(state, planner, pool)
    assert pool.ids == ["e1", "e2", "e3"]


def test_pass_failure_outside_a_row_is_still_a_pass_failure():
    class Boom:
        @property
        def expected(self):
            raise RuntimeError("x")

    before = metrics.LINK_STATUS_PASS_FAILURES._value.get()
    _pass(Boom(), _Planner(), _Pool())
    assert metrics.LINK_STATUS_PASS_FAILURES._value.get() == before + 1


def test_real_rows_still_a_list_of_all_links():
    st = lm.LinkState(["e1", "e2"], [], 15.0, 0.0)
    assert [w.row["id"] for w in st.rows(1.0)] == ["e1", "e2"]


# -- ingest is all or nothing -------------------------------------------------------

def _real(links=("e1", "e2")):
    return lm.LinkState(list(links), [], 15.0, 0.0, wall_clock=lambda: lh_T0, traffic_hold_s=10.0)


def _snap(st, link, t):
    gap = st._gaps[link].tally(t)
    return (
        st._trackers[link].reach(t), st._trackers[link]._last, st._last.get(link),
        st._held.get(link), st._candidate.get(link), st._lag.get(link),
        gap.loss_ratio, repr(gap),
    )


def _counts(link):
    return (
        metrics.LINK_HEARTBEATS_RECEIVED.labels(link_id=link)._value.get(),
        sum(
            s.value for m in metrics.LINK_HEARTBEATS_NOT_COUNTED.collect()
            for s in m.samples if s.labels.get("link_id") == link and s.name.endswith("_total")
        ),
    )


def _hbm(link, traffic="ACTIVE", lag=0, seq=0):
    return lh.encode_heartbeat(link, lh_T0, traffic, lag, seq=seq, boot_id="b")


def _fail_once(monkeypatch, target, name):
    orig = getattr(target, name)
    calls = []

    def wrapper(*a, **k):
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("secret-ingest-text")
        return orig(*a, **k)

    monkeypatch.setattr(target, name, wrapper)


@pytest.mark.parametrize("step", ["gaps", "band", "backlog"])
def test_ingest_that_raises_leaves_the_link_untouched(monkeypatch, step):
    st = _real()
    st.ingest(_hbm("e1", "ACTIVE", lag=5, seq=1), 1.0)
    st.ingest(_hbm("e2", "ACTIVE", lag=1, seq=1), 1.0)
    before = _snap(st, "e1", 9.0), _counts("e1"), _snap(st, "e2", 9.0)
    if step == "gaps":
        _fail_once(monkeypatch, type(st._gaps["e1"]), "observe")
    elif step == "band":
        _fail_once(monkeypatch, st, "_observe_band")
    else:
        _fail_once(monkeypatch, st, "_observe_backlog")
    errors = _kind("ingest")
    msg = _Msg(value=_hbm("e1", "IDLE", lag=9, seq=2))
    lm._handle_message(st, msg, 5.0)
    assert _kind("ingest") == errors + 1
    assert (_snap(st, "e1", 9.0), _counts("e1"), _snap(st, "e2", 9.0)) == before
    # the next heartbeat is applied normally, and so is another link's
    lm._handle_message(st, _Msg(value=_hbm("e2", "ACTIVE", lag=2, seq=2)), 6.0)
    rec = _counts("e1")[0]
    lm._handle_message(st, _Msg(value=_hbm("e1", "ACTIVE", lag=9, seq=2)), 7.0)
    assert _kind("ingest") == errors + 1
    assert _counts("e1")[0] == rec + 1
    assert st._last["e1"].arrival == 7.0 and st._lag["e1"][0] == 9


def test_another_links_heartbeat_between_a_failure_and_its_retry_is_applied(monkeypatch):
    st = _real()
    st.ingest(_hbm("e1", seq=1), 1.0)
    _fail_once(monkeypatch, type(st._gaps["e1"]), "observe")
    lm._handle_message(st, _Msg(value=_hbm("e1", seq=2)), 2.0)
    r2 = _counts("e2")[0]
    lm._handle_message(st, _Msg(value=_hbm("e2", seq=1)), 3.0)
    assert _counts("e2")[0] == r2 + 1 and st._last["e2"].arrival == 3.0
    assert st._last["e1"].arrival == 1.0


def test_first_heartbeat_that_raises_leaves_no_entries(monkeypatch):
    st = _real()
    _fail_once(monkeypatch, st, "_observe_backlog")
    lm._handle_message(st, _Msg(value=_hbm("e1", lag=3)), 2.0)
    assert "e1" not in st._last and "e1" not in st._held and "e1" not in st._lag
    assert st._trackers["e1"]._last is None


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


def _fast_sleep(monkeypatch):
    real = asyncio.sleep

    async def sleep(_):
        await real(0)

    monkeypatch.setattr(lm.asyncio, "sleep", sleep)
    return real


def test_consumer_loop_warning_has_the_class_name_not_the_text(monkeypatch, caplog):
    real = _fast_sleep(monkeypatch)
    calls = []

    def opener():
        calls.append(1)
        raise RuntimeError("secret-marker-4711")

    monkeypatch.setattr(lm, "_open_consumer", opener)

    async def go():
        task = asyncio.create_task(lm._consume(_State()))
        before = _kind("consumer")
        for _ in range(300):
            await real(0.005)
            if _kind("consumer") > before:
                break
        await real(0.05)
        task.cancel()

    with caplog.at_level("WARNING"):
        asyncio.run(go())
    assert "RuntimeError" in caplog.text and "secret-marker-4711" not in caplog.text


def test_poll_exception_is_counted_as_consumer_and_the_loop_polls_again(monkeypatch):
    real = _fast_sleep(monkeypatch)

    class Cons(_Consumer):
        def poll(self, timeout):
            self.polled += 1
            if self.polled == 1:
                raise RuntimeError("poll broke")
            return super().poll(timeout)

    cons = Cons([])
    before = _kind("consumer")

    async def go():
        task = asyncio.create_task(lm._consume(_State()))
        for _ in range(300):
            await real(0.005)
            if cons.polled >= 3:
                break
        task.cancel()

    monkeypatch.setattr(lm, "_open_consumer", lambda: cons)
    asyncio.run(go())
    assert _kind("consumer") == before + 1
    assert cons.polled >= 3
