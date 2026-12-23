"""The link view: the sender's seq and boot_id, the receiver's thresholds, the
decision written beside the legacy `link_state`, and the extended row. Pure:
no Kafka, no postgres."""
from __future__ import annotations

import asyncio
import re
from datetime import datetime, timedelta, timezone

import pytest

import edge_buffer_monitor as ebm
import link_heartbeat as lh
import link_monitor as lm
from openddil_link import Thresholds

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
D = 15.0
HOLD = 10.0

VIEW_COLUMNS = {
    "parent_id", "bearer", "vantage", "state", "reason", "last_heard_at", "backlog",
    "loss_ratio", "throughput_bps", "decided_at", "imposed", "thresholds",
}
LEGACY_COLUMNS = {
    "id", "link_state", "traffic", "declared_idle", "heartbeat_age_s",
    "last_heartbeat_at", "bridge_lag", "updated_at",
}


class _Wall:
    t = T0

    def __call__(self):
        return self.t


def _hb(traffic="ACTIVE", lag=0, seq=0, boot="", emitted=T0, link="e1"):
    return lh.encode_heartbeat(link, emitted, traffic, lag, seq=seq, boot_id=boot)


def _mon(declared_active=(), thresholds=None, down_after=D, wall=None, parent=None, declared_idle=()):
    return lm.LinkState(
        ["e1"], list(declared_idle), down_after, 0.0, wall_clock=wall or _Wall(),
        traffic_hold_s=HOLD, thresholds=thresholds, declared_active=list(declared_active),
        parent_id=parent,
    )


def _row(mon, t):
    return mon.rows(t)[0].row


def _pair(mon, t):
    r = _row(mon, t)
    return r["state"], r["reason"]


# -- the sender ---------------------------------------------------------------

def test_sender_identity_seq_starts_at_one_and_adds_one():
    ident = lh.SenderIdentity()
    assert [ident.next_seq() for _ in range(4)] == [1, 2, 3, 4]


def test_sender_boot_id_is_hex_uuid_chosen_once_per_process():
    a, b = lh.SenderIdentity(), lh.SenderIdentity()
    assert re.fullmatch(r"[0-9a-f]{32}", a.boot_id)
    assert a.boot_id == a.boot_id and a.boot_id != b.boot_id


def test_heartbeat_roundtrip_carries_seq_and_boot_id():
    hb = lh.decode_heartbeat(_hb(seq=7, boot="abc"))
    assert hb.seq == 7 and hb.boot_id == "abc"
    old = lh.decode_heartbeat(lh.encode_heartbeat("e1", T0, "ACTIVE", 0))
    assert old.seq == 0 and old.boot_id == ""


async def test_heartbeat_loop_stamps_seq_and_one_boot_id(monkeypatch):
    import confluent_kafka

    sent: list[bytes] = []

    class _Producer:
        def __init__(self, conf):
            pass

        def produce(self, topic, value=None, key=None):
            sent.append(value)

        def poll(self, _):
            pass

    monkeypatch.setattr(confluent_kafka, "Producer", _Producer)
    monkeypatch.setattr(ebm, "LINK_ID", "e1")
    monkeypatch.setattr(ebm, "LINK_HEARTBEAT_PERIOD_S", 0.0)
    monkeypatch.setattr(ebm, "_probe_traffic_sum", lambda: 0)
    monkeypatch.setattr(ebm, "_SENDER", lh.SenderIdentity())
    task = asyncio.create_task(ebm.link_heartbeat_loop())
    for _ in range(200):
        if len(sent) >= 3:
            break
        await asyncio.sleep(0.01)
    task.cancel()
    decoded = [lh.decode_heartbeat(raw) for raw in sent[:3]]
    assert [h.seq for h in decoded] == [1, 2, 3]
    assert len({h.boot_id for h in decoded}) == 1 and decoded[0].boot_id


# -- thresholds ---------------------------------------------------------------

def test_thresholds_default_to_todays_values():
    th, overridden = lm.thresholds_from_env({})
    assert not overridden
    assert (th.heartbeat_period_s, th.relay_commit_period_s) == (2.0, 5.0)
    assert th.down_after_s == 15.0 and th.fresh_max_age_s == 15.0
    assert th.restore_arrivals == 3 and th.loss_ratio_max == 0.05 and th.loss_window == 60


def test_thresholds_follow_the_periods():
    th, _ = lm.thresholds_from_env({"LINK_HEARTBEAT_PERIOD_S": "5", "LINK_RELAY_COMMIT_PERIOD_S": "5"})
    assert th.down_after_s == 20.0 and th.fresh_max_age_s == 20.0


def test_down_after_override_wins_and_fresh_age_follows_it():
    th, overridden = lm.thresholds_from_env({"LINK_DOWN_AFTER_S": "40"})
    assert overridden and th.down_after_s == 40.0 and th.fresh_max_age_s == 40.0
    th, _ = lm.thresholds_from_env({"LINK_DOWN_AFTER_S": "40", "LINK_FRESH_MAX_AGE_S": "9"})
    assert th.down_after_s == 40.0 and th.fresh_max_age_s == 9.0


def test_down_after_override_moves_both_decisions():
    th, _ = lm.thresholds_from_env({"LINK_DOWN_AFTER_S": "40"})
    mon = _mon(thresholds=th, down_after=th.down_after_s)
    for t in (0.0, 20.0, 39.0):
        r = _row(mon, t)
        assert (r["state"], r["reason"], r["link_state"]) == ("unknown", "warm-up", "unknown")
    r = _row(mon, 41.0)
    assert (r["state"], r["reason"], r["link_state"]) == ("down", "unheard", "down")
    assert r["thresholds"]["down_after_s"] == 40.0


def test_parent_id_prefers_its_own_variable_then_the_tier_setting():
    assert lm.parent_id_from_env({"LINK_PARENT_ID": "r1", "OPENDDIL_REGION_ID": "x"}) == "r1"
    assert lm.parent_id_from_env({"OPENDDIL_REGION_ID": "x"}) == "x"
    assert lm.parent_id_from_env({}) is None


# -- the decision -------------------------------------------------------------

def test_warm_up_then_down_unheard_from_no_arrivals():
    mon = _mon()
    assert _pair(mon, 0.0) == ("unknown", "warm-up")
    assert _pair(mon, 14.0) == ("unknown", "warm-up")
    assert _pair(mon, 20.0) == ("down", "unheard")


def test_restoring_then_up_over_restore_arrivals_fresh_arrivals():
    mon = _mon()
    assert _pair(mon, 20.0) == ("down", "unheard")
    seen = []
    for t in (22.0, 24.0, 26.0):
        mon.ingest(_hb(), t)
        seen.append(_pair(mon, t))
    assert seen == [("down", "restoring"), ("down", "restoring"), ("up", None)]
    assert _pair(mon, 28.0) == ("up", None)


def test_stale_backlog_after_a_heal_stays_restoring():
    wall = _Wall()
    mon = _mon(wall=wall)
    assert _pair(mon, 20.0) == ("down", "unheard")
    for i, t in enumerate((22.0, 23.0, 24.0, 25.0, 26.0)):
        mon.ingest(_hb(emitted=T0 - timedelta(seconds=60 - i)), t)   # old: not fresh
        assert _pair(mon, t) == ("down", "restoring")


def test_degraded_lagging_from_a_rising_backlog_while_active():
    mon = _mon()
    states = {}
    for t in range(0, 31, 2):
        mon.ingest(_hb("ACTIVE", lag=t + 1), float(t))
        states[t] = _pair(mon, float(t))
    assert states[14] == ("up", None)
    assert states[16] == ("degraded", "lagging")
    assert states[30] == ("degraded", "lagging")
    mon.ingest(_hb("ACTIVE", lag=0), 32.0)               # the backlog fell
    assert _pair(mon, 32.0) == ("up", None)


def test_level_or_unknown_backlog_never_reads_lagging():
    mon = _mon()
    for t in range(0, 41, 2):
        mon.ingest(_hb("ACTIVE", lag=100), float(t))
        assert _pair(mon, float(t)) == ("up", None)
    mon = _mon()
    for t in range(0, 41, 2):
        mon.ingest(_hb("ACTIVE", lag=-1), float(t))
        assert _pair(mon, float(t)) == ("up", None)


def test_degraded_silent_for_a_declared_active_link_reporting_idle():
    mon = _mon(declared_active=["e1"])
    mon.ingest(_hb("IDLE"), 0.0)
    assert _pair(mon, 0.0) == ("degraded", "silent")
    plain = _mon()
    plain.ingest(_hb("IDLE"), 0.0)
    assert _pair(plain, 0.0) == ("idle", None)


def test_loss_ratio_is_none_without_seq():
    mon = _mon()
    for t in range(0, 130, 2):
        mon.ingest(_hb(seq=0, boot=""), float(t))
        assert _row(mon, float(t))["loss_ratio"] is None
    mon.ingest(_hb(seq=5, boot=""), 130.0)               # a seq without a boot id is no seq
    assert _row(mon, 130.0)["loss_ratio"] is None


def test_degraded_lossy_when_seqs_go_missing():
    th = Thresholds.from_periods(loss_window=10)
    mon = _mon(thresholds=th)
    seq = 0
    for t in range(0, 62, 2):
        seq += 1
        if seq % 5 == 0:
            continue                                      # never delivered
        mon.ingest(_hb(seq=seq, boot="b1", lag=0), float(t))
        state, reason = _pair(mon, float(t))
    assert (state, reason) == ("degraded", "lossy")
    assert _row(mon, 60.0)["loss_ratio"] > th.loss_ratio_max


# -- the row ------------------------------------------------------------------

def test_the_row_carries_every_new_column_and_every_legacy_one():
    wall = _Wall()
    mon = _mon(wall=wall, parent="hq")
    wall.t = T0 + timedelta(seconds=100)
    mon.ingest(_hb("ACTIVE", lag=7, emitted=T0 + timedelta(seconds=98)), 1.0)
    w = mon.rows(2.0)[0]
    r = w.row
    assert set(r) == LEGACY_COLUMNS | VIEW_COLUMNS
    assert r["parent_id"] == "hq" and r["bearer"] == "default" and r["vantage"] == "parent"
    assert (r["state"], r["reason"]) == ("up", None)
    assert r["last_heard_at"] == wall.t                   # the receiver's clock, not emitted_at
    assert r["last_heartbeat_at"] == T0 + timedelta(seconds=98)
    assert r["backlog"] == 7 and r["bridge_lag"] == 7
    assert r["loss_ratio"] is None and r["throughput_bps"] is None
    assert isinstance(r["decided_at"], datetime) and r["imposed"] == []
    assert set(r["thresholds"]) == {
        "heartbeat_period_s", "relay_commit_period_s", "down_after_s", "fresh_max_age_s",
        "restore_arrivals", "loss_ratio_max", "loss_window",
    }
    assert w.jsonb_columns == {"imposed", "thresholds"}


def test_the_row_before_any_arrival():
    r = _row(_mon(), 1.0)
    assert r["last_heard_at"] is None and r["backlog"] == -1 and r["parent_id"] is None


# -- link_state stays the legacy result ----------------------------------------

def test_link_state_matches_the_legacy_computation():
    """The same arrivals through the legacy pieces alone (tracker + classify)
    give the same link_state at every tick, whatever the view decides."""
    wall = _Wall()
    mon = _mon(wall=wall, declared_active=["e1"])
    ref = lm.LinkTracker(D, start=0.0, restore_arrivals=3, fresh_max_age_s=D)
    arrivals = set(range(0, 21, 2)) | set(range(60, 81, 2))
    for t in range(0, 100, 2):
        if t in arrivals:
            mon.ingest(_hb("ACTIVE", lag=t + 1), float(t))
            ref.on_arrival(float(t), 0.0)
        assert _row(mon, float(t))["link_state"] == lm.classify(ref.reach(float(t)), "ACTIVE", False), t


# -- the planner --------------------------------------------------------------

def test_a_reason_change_is_written_promptly():
    mon, planner = _mon(), lm.LinkWritePlanner(30.0)

    def tick(t):
        built = mon.rows(float(t))[0]
        plan = planner.plan(built, float(t))
        if plan is not None:
            planner.record(built, plan[0], float(t))
        return plan

    assert tick(0)[0] == "change"
    assert tick(20)[0] == "change"                        # down / unheard
    assert tick(22) is None                               # still unheard
    mon.ingest(_hb(), 24.0)
    plan = tick(24)                                       # link_state is still "down"
    assert plan is not None and plan[0] == "change"
    assert (plan[1].row["state"], plan[1].row["reason"]) == ("down", "restoring")
    assert plan[1].row["link_state"] == "down"


def test_a_state_change_with_the_same_legacy_state_is_written_promptly():
    mon, planner = _mon(), lm.LinkWritePlanner(30.0)
    kinds = {}
    for t in range(0, 31, 2):
        mon.ingest(_hb("ACTIVE", lag=t + 1), float(t))
        built = mon.rows(float(t))[0]
        plan = planner.plan(built, float(t))
        if plan is not None:
            planner.record(built, plan[0], float(t))
            kinds[t] = (plan[0], built.row["link_state"], built.row["state"])
    assert kinds[16] == ("change", "up", "degraded")


def test_the_liveness_write_refreshes_decided_at_beside_the_rest():
    mon, planner = _mon(), lm.LinkWritePlanner(30.0)
    plan = None
    for t in range(0, 31, 2):
        mon.ingest(_hb(), float(t))
        built = mon.rows(float(t))[0]
        plan = planner.plan(built, float(t))
        if plan is not None:
            planner.record(built, plan[0], float(t))
    kind, w = plan
    assert kind == "heartbeat" and w.mode == "update"
    assert set(w.row) == {
        "id", "updated_at", "last_heartbeat_at", "heartbeat_age_s", "bridge_lag",
        "last_heard_at", "backlog", "loss_ratio", "decided_at",
    }


# -- a failed row write is counted ----------------------------------------------

def test_failed_row_write_is_counted_and_the_loop_goes_on(monkeypatch, caplog):
    from metrics import LINK_STATUS_WRITE_FAILURES as C
    monkeypatch.setattr(lm, "UPSERT_INTERVAL_S", 0)
    mon = lm.LinkState(["e1", "e2"], [], D, 0.0, wall_clock=_Wall(), traffic_hold_s=HOLD)
    mon.ingest(_hb(link="e1"), 1.0)
    mon.ingest(_hb(link="e2"), 1.0)

    class Pool:
        def __init__(self):
            self.calls = 0

        async def execute(self, write):
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError('column "secret-ish text" does not exist')
            return 1

    async def go():
        pool = Pool()
        task = asyncio.create_task(lm._upsert(mon, pool))
        for _ in range(50):
            await asyncio.sleep(0)
            if pool.calls >= 2:
                break
        task.cancel()
        return pool.calls

    before = C._value.get()
    with caplog.at_level("WARNING"):
        calls = asyncio.run(go())
    assert calls >= 2
    assert C._value.get() == before + 1
    assert "RuntimeError" in caplog.text and "secret-ish" not in caplog.text


# -- a huge sequence number does not stall the receiver --------------------------

def _deadline(seconds: float = 5.0):
    import contextlib
    import signal

    @contextlib.contextmanager
    def cm():
        if not hasattr(signal, "SIGALRM"):
            yield
            return

        def _expired(signum, frame):
            raise AssertionError(f"rows() did not return within {seconds}s: the tally is walking the seq range")

        old = signal.signal(signal.SIGALRM, _expired)
        signal.setitimer(signal.ITIMER_REAL, seconds)
        try:
            yield
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, old)

    return cm()


def test_huge_seq_gap_finishes_quickly_and_gives_the_librarys_loss_ratio():
    from openddil_link import GapTracker
    mon = _mon()
    mon.ingest(_hb(seq=1, boot="A"), 1.0)
    mon.ingest(_hb(seq=2 ** 62, boot="A"), 2.0)
    ref = GapTracker(mon._th.fresh_max_age_s, mon._th.loss_window)
    ref.observe(1, "A", 0, 1.0)
    ref.observe(2 ** 62, "A", 0, 2.0)
    with _deadline():
        want = ref.tally(3.0).loss_ratio
        row = _row(mon, 3.0)
    # The ratio is whatever the library's rule gives (None while the window
    # holds too little to judge); the receiver must pass it through unchanged.
    if want is None:
        assert row["loss_ratio"] is None
    else:
        assert row["loss_ratio"] == pytest.approx(want)


# -- heartbeats the gap rule does not count -------------------------------------

@pytest.mark.parametrize("outcome", ["duplicate", "older_sender", "outside_window", "unsequenced"])
def test_skipped_heartbeat_is_counted_by_reason(monkeypatch, outcome):
    from metrics import LINK_HEARTBEATS_NOT_COUNTED as C
    mon = _mon()
    monkeypatch.setattr(mon._gaps["e1"], "observe", lambda *a: outcome)
    before = C.labels(link_id="e1", reason=outcome)._value.get()
    mon.ingest(_hb(seq=1, boot="A"), 1.0)
    mon.ingest(_hb(seq=1, boot="A"), 2.0)
    assert C.labels(link_id="e1", reason=outcome)._value.get() == before + 2


@pytest.mark.parametrize("outcome", ["stored", None])
def test_stored_or_unreported_heartbeat_counts_nothing(monkeypatch, outcome):
    from metrics import LINK_HEARTBEATS_NOT_COUNTED as C
    mon = _mon()
    monkeypatch.setattr(mon._gaps["e1"], "observe", lambda *a: outcome)

    def total():
        return sum(s.value for m in C.collect() for s in m.samples if s.name.endswith("_total"))

    before = total()
    mon.ingest(_hb(seq=1, boot="A"), 1.0)
    assert total() == before
    assert len(mon.rows(2.0)) == 1


# -- a setting of 0, or a bad value, is accepted or refused out loud --------------

def test_loss_ratio_zero_is_kept_and_any_loss_degrades():
    th, _ = lm.thresholds_from_env({"LINK_LOSS_RATIO_MAX": "0", "LINK_LOSS_WINDOW": "10"})
    assert th.loss_ratio_max == 0.0
    mon = _mon(thresholds=th)
    t = 0.0
    for seq in range(1, 13):
        t = seq * 4.0
        if seq != 6:                                      # one never delivered
            mon.ingest(_hb(seq=seq, boot="b1"), t)
    assert _row(mon, t)["loss_ratio"] > 0
    assert _pair(mon, t) == ("degraded", "lossy")


def test_loss_ratio_one_is_accepted():
    th, _ = lm.thresholds_from_env({"LINK_LOSS_RATIO_MAX": "1"})
    assert th.loss_ratio_max == 1.0


@pytest.mark.parametrize("name", [
    "LINK_HEARTBEAT_PERIOD_S", "LINK_RELAY_COMMIT_PERIOD_S", "LINK_FRESH_MAX_AGE_S",
    "LINK_DOWN_AFTER_S", "LINK_RESTORE_ARRIVALS", "LINK_LOSS_WINDOW",
])
@pytest.mark.parametrize("bad", ["0", "abc", "-1", "nan"])
def test_zero_or_non_number_is_refused_naming_the_variable(name, bad):
    with pytest.raises(ValueError, match=name):
        lm.thresholds_from_env({name: bad})


@pytest.mark.parametrize("name", ["LINK_RESTORE_ARRIVALS", "LINK_LOSS_WINDOW"])
def test_a_count_must_be_whole(name):
    with pytest.raises(ValueError, match=name):
        lm.thresholds_from_env({name: "2.5"})


@pytest.mark.parametrize("bad", ["abc", "-0.1", "1.5", "nan"])
def test_loss_ratio_outside_zero_to_one_is_refused(bad):
    with pytest.raises(ValueError, match="LINK_LOSS_RATIO_MAX"):
        lm.thresholds_from_env({"LINK_LOSS_RATIO_MAX": bad})


def test_empty_variable_gives_the_default():
    th, _ = lm.thresholds_from_env({"LINK_LOSS_WINDOW": "", "LINK_HEARTBEAT_PERIOD_S": "  "})
    assert th.loss_window == 60 and th.heartbeat_period_s == 2.0


# -- the backlog timer across a silence -------------------------------------------

def test_backlog_growth_does_not_span_a_silence(monkeypatch):
    seen = []
    real = lm.decide

    def spy(obs, th):
        seen.append(obs.backlog_growing_for_s)
        return real(obs, th)

    monkeypatch.setattr(lm, "decide", spy)
    mon = _mon()
    for t, lag in ((0.0, 1), (2.0, 2), (4.0, 3)):
        mon.ingest(_hb(lag=lag), t)
    mon.rows(5.0)
    assert seen[-1] == pytest.approx(5.0)                 # a real rise: growing since t=0
    mon.ingest(_hb(lag=4), 100.0)                         # after a cut far longer than down_after
    mon.rows(101.0)
    assert seen[-1] <= 1.0 + 1e-9                         # not 101 s
    mon.ingest(_hb(lag=5), 102.0)
    mon.rows(103.0)
    assert seen[-1] == pytest.approx(3.0)                 # growth counts again from the arrival at 100
