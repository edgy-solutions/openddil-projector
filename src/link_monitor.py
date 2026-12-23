"""Link monitor: per-link reachability measured by heartbeat ARRIVAL.

Each tier produces a LinkHeartbeat to its own broker; the relay forwards it
up the same path as the data. This module runs at every receiving tier (HQ for
its direct children, a region for its own), consumes `link-heartbeat` from
that tier's broker and writes one `link_status` row per expected link.

Two decisions are written per row. `link_state` is the legacy one described
below; today's consumers read it and its computation is unchanged. The link
view columns (`state`, `reason` and the columns that go with them) come from
`openddil_link.decide`, with thresholds built from the tier's own periods.

Why arrival at the parent, and not a probe from a pod: a NetworkPolicy cut of a
parent typically admits the relay's traffic but not an arbitrary connection
from some other pod, so a pod-side probe reads the path of the wrong pod --
SEVERED while data still flows, or UP while the relay is cut. A heartbeat
that rides the data path through the same relay either arrives or it does
not, and arrival is measured on the receiver's own monotonic clock, so there
is no cross-site clock skew. DOWN is decided on arrival silence alone. The
sender's `emitted_at` is used for one thing: restoring a DOWN link. After a
heal the bridge delivers the backlog queued during the cut; those heartbeats
arrive fresh but are old, so a restore counts only heartbeats whose
`emitted_at` is within LINK_FRESH_MAX_AGE_S of the receiver's wall-clock time.

States (per link):
  unknown  no heartbeat yet and uptime <= down_after (warm-up)
  down     last arrival older than down_after, or none after warm-up;
           restore needs N consecutive fresh heartbeats (LINK_RESTORE_ARRIVALS),
           each arriving <= down_after after the previous one
  idle     fresh, and the sender reported its source topics idle
  up       fresh, and traffic ACTIVE or UNSPECIFIED (IDLE is a refinement
           that needs evidence, so an unmeasured link is not shown idle)
A declared-idle link reads idle while fresh unless traffic is ACTIVE (a
declaration never hides traffic), and still reads down when stale (it never
hides unreachability).
"""
from __future__ import annotations

import asyncio
import copy
import logging
import os
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from typing import Callable, Mapping

from confluent_kafka import OFFSET_END, Consumer, TopicPartition
from openddil_link import GapTracker, Observation, Thresholds, decide

from link_heartbeat import MalformedHeartbeat, decode_heartbeat
from link_switch import link_monitor_enabled  # noqa: F401 - re-exported
from metrics import (
    LINK_HEARTBEATS_NOT_COUNTED,
    LINK_HEARTBEATS_RECEIVED,
    LINK_HEARTBEATS_REJECTED,
    LINK_HEARTBEAT_CONSUME_ERRORS,
    LINK_STATUS_PASS_FAILURES,
    LINK_STATUS_ROW_FAILURES,
    LINK_STATUS_WRITE_FAILURES,
)
from persistence import PostgresPool, Write

log = logging.getLogger("projector.link_monitor")

KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "redpanda-edge:9092")
LINK_HEARTBEAT_TOPIC = "link-heartbeat"


class LinkSettingError(ValueError):
    """A link monitor setting that is set but not valid. The message names the
    variable, the rule and what was wrong with the value."""


def _setting(env: Mapping[str, str], name: str, rule: str, whole: bool, ok: Callable[[float], bool]):
    """None when the variable is unset or empty; else the validated number.
    A set value that is not a number, not whole where it must be, or outside
    the rule raises LinkSettingError. There is no fallback to a default."""
    raw = env.get(name, "").strip()
    if not raw:
        return None
    try:
        val = int(raw) if whole else float(raw)
    except ValueError:
        kind = "not a whole number" if whole else "not a number"
        raise LinkSettingError(f"{name} must be {rule}: got a value that is {kind}") from None
    if val != val or val in (float("inf"), float("-inf")) or not ok(val):
        raise LinkSettingError(f"{name} must be {rule}: got a value out of range")
    return val


def _positive(env: Mapping[str, str], name: str) -> float | None:
    return _setting(env, name, "a number above 0", False, lambda v: v > 0)


def _non_negative(env: Mapping[str, str], name: str) -> float | None:
    return _setting(env, name, "a number of 0 or more", False, lambda v: v >= 0)


def _count(env: Mapping[str, str], name: str) -> int | None:
    return _setting(env, name, "a whole number of 1 or more", True, lambda v: v >= 1)


def _ratio(env: Mapping[str, str], name: str) -> float | None:
    return _setting(env, name, "a number from 0 to 1", False, lambda v: 0 <= v <= 1)


def _or(value, default):
    return default if value is None else value


def thresholds_from_env(env: Mapping[str, str] | None = None) -> tuple[Thresholds, bool]:
    """The thresholds, built from the tier's own periods by
    `Thresholds.from_periods`, and whether LINK_DOWN_AFTER_S overrode the
    derived down_after.

      LINK_HEARTBEAT_PERIOD_S      2
      LINK_RELAY_COMMIT_PERIOD_S   5
      LINK_FRESH_MAX_AGE_S         unset: follows down_after
      LINK_RESTORE_ARRIVALS        3
      LINK_LOSS_RATIO_MAX          0.05   (a placeholder, still to be set)
      LINK_LOSS_WINDOW             60     (a placeholder)

    With nothing set, down_after is 15 s, as before. LINK_DOWN_AFTER_S, when
    set, replaces the derived down_after, and an unset fresh age follows it."""
    env = os.environ if env is None else env
    fresh = _positive(env, "LINK_FRESH_MAX_AGE_S")
    th = Thresholds.from_periods(
        heartbeat_period_s=_or(_positive(env, "LINK_HEARTBEAT_PERIOD_S"), 2.0),
        relay_commit_period_s=_or(_positive(env, "LINK_RELAY_COMMIT_PERIOD_S"), 5.0),
        fresh_max_age_s=fresh,
        restore_arrivals=_or(_count(env, "LINK_RESTORE_ARRIVALS"), 3),
        loss_ratio_max=_or(_ratio(env, "LINK_LOSS_RATIO_MAX"), 0.05),
        loss_window=_or(_count(env, "LINK_LOSS_WINDOW"), 60),
    )
    override = _positive(env, "LINK_DOWN_AFTER_S")
    if override is None:
        return th, False
    return replace(th, down_after_s=override, fresh_max_age_s=override if fresh is None else fresh), True


THRESHOLDS, DOWN_AFTER_OVERRIDDEN = thresholds_from_env()
LINK_DOWN_AFTER_S = THRESHOLDS.down_after_s
LINK_RESTORE_ARRIVALS = THRESHOLDS.restore_arrivals
# A heartbeat counts toward a restore only if |receive time - emitted_at| is
# within this many seconds (absolute, so modest clock skew either way passes).
LINK_FRESH_MAX_AGE_S = THRESHOLDS.fresh_max_age_s
UPSERT_INTERVAL_S = 2.0
# An unchanged link row is rewritten (liveness columns only) this often.
LINK_STATUS_HEARTBEAT_S = _or(_non_negative(os.environ, "LINK_STATUS_HEARTBEAT_S"), 30.0)
# A traffic band change reaches the row only after the new band has been
# reported continuously for this long.
LINK_TRAFFIC_HOLD_S = _or(_non_negative(os.environ, "LINK_TRAFFIC_HOLD_S"), 10.0)


def _csv(name: str) -> list[str]:
    return [t.strip() for t in os.getenv(name, "").split(",") if t.strip()]


def parent_id_from_env(env: Mapping[str, str] | None = None) -> str | None:
    """The tier that receives the heartbeats: LINK_PARENT_ID, else the
    projector's existing tier setting OPENDDIL_REGION_ID (read without the
    "region-01" default handlers.base gives it, which names no real tier);
    None when neither is set."""
    env = os.environ if env is None else env
    return env.get("LINK_PARENT_ID") or env.get("OPENDDIL_REGION_ID") or None


class LinkTracker:
    """Reachability of one link from its arrival times. Pure: the caller
    supplies a monotonic `now`. `reach()` returns "unknown", "down" or
    "fresh"; down latches until `restore_arrivals` consecutive fresh
    heartbeats, each no more than `down_after_s` after the previous one.
    A heartbeat's `age_s` is receive wall-clock minus emitted_at (None when
    the sender set no emitted_at: it then counts by arrival alone)."""

    def __init__(
        self,
        down_after_s: float,
        start: float,
        restore_arrivals: int | None = None,
        fresh_max_age_s: float | None = None,
        link_id: str = "",
    ) -> None:
        self._down_after_s = down_after_s
        self._start = start
        self._restore_arrivals = LINK_RESTORE_ARRIVALS if restore_arrivals is None else restore_arrivals
        self._fresh_max_age_s = LINK_FRESH_MAX_AGE_S if fresh_max_age_s is None else fresh_max_age_s
        self._link_id = link_id
        self._last: float | None = None
        self._down = False
        self._restore_count = 0
        self._ages: list[float] = []
        self._stale_skipped = 0
        self._warned_no_emitted = False

    @property
    def fresh_in_a_row(self) -> int:
        """Consecutive fresh arrivals counted toward a restore. A link that is
        not latched down has no restore pending, so it reads as complete."""
        return self._restore_count if self._down else self._restore_arrivals

    def _go_down(self) -> None:
        self._down = True
        self._restore_count = 0
        self._ages = []
        self._stale_skipped = 0

    def on_arrival(self, now: float, age_s: float | None = None) -> None:
        gap = None if self._last is None else now - self._last
        # An arrival after a stale gap starts a restore even if no tick
        # noticed the staleness in between.
        if gap is not None and gap > self._down_after_s and not self._down:
            self._go_down()
        if self._down:
            self._count_toward_restore(gap, age_s)
        self._last = now

    def _count_toward_restore(self, gap: float | None, age_s: float | None) -> None:
        if age_s is None:
            if not self._warned_no_emitted:
                self._warned_no_emitted = True
                log.warning(
                    "link %s: heartbeat without emitted_at; restore not freshness-checked", self._link_id
                )
        elif abs(age_s) > self._fresh_max_age_s:
            self._restore_count = 0
            self._ages = []
            self._stale_skipped += 1
            return
        if gap is not None and gap <= self._down_after_s:
            self._restore_count += 1
        else:
            self._restore_count = 1
            self._ages = []
        if age_s is not None:
            self._ages.append(abs(age_s))
        if self._restore_count >= self._restore_arrivals:
            log.info(
                "link %s restored: streak=%d max_age_s=%.1f stale_skipped=%d",
                self._link_id, self._restore_count, max(self._ages, default=0.0), self._stale_skipped,
            )
            self._down = False
            self._restore_count = 0
            self._ages = []
            self._stale_skipped = 0

    def reach(self, now: float) -> str:
        if self._last is None:
            if now - self._start <= self._down_after_s:
                return "unknown"
            if not self._down:
                self._go_down()
            return "down"
        if now - self._last > self._down_after_s:
            if not self._down:
                self._go_down()
            return "down"
        return "down" if self._down else "fresh"


def classify(reach: str, traffic: str, declared_idle: bool) -> str:
    """Final link_state from reachability, last-reported traffic and the
    declaration. `traffic` is the payload's name (ACTIVE / IDLE / UNSPECIFIED)."""
    if reach != "fresh":
        return reach
    if declared_idle:
        return "up" if traffic == "ACTIVE" else "idle"
    return "idle" if traffic == "IDLE" else "up"


@dataclass(frozen=True)
class LastSeen:
    arrival: float          # monotonic
    emitted_at: datetime
    traffic: str
    bridge_lag: int
    heard_at: datetime | None = None   # the receiver's wall clock at arrival


@dataclass(frozen=True)
class ViewFields:
    """The link view columns of one row, from one decision."""
    parent_id: str | None
    state: str
    reason: str | None
    loss_ratio: float | None
    thresholds: dict


def build_row(
    link_id: str,
    state: str,
    last: LastSeen | None,
    declared_idle: bool,
    now_mono: float,
    traffic: str | None = None,
    view: ViewFields | None = None,
) -> Write:
    """`traffic` is the held band (ACTIVE / IDLE / UNSPECIFIED); when absent,
    the last reported band is used. `view`, when given, adds the link view
    columns beside the legacy ones."""
    from handlers.base import now_utc

    band = traffic if traffic is not None else (last.traffic if last else "UNSPECIFIED")
    now = now_utc()
    row = {
        "id": link_id,
        "link_state": state,
        "traffic": band.lower(),
        "declared_idle": declared_idle,
        "heartbeat_age_s": (now_mono - last.arrival) if last else None,
        "last_heartbeat_at": last.emitted_at if last else None,
        "bridge_lag": last.bridge_lag if last else -1,
        "updated_at": now,
    }
    if view is not None:
        row.update({
            "parent_id": view.parent_id,
            "bearer": "default",
            "vantage": "parent",
            "state": view.state,
            "reason": view.reason,
            # The receiver's wall clock at the last arrival, never emitted_at.
            "last_heard_at": last.heard_at if last else None,
            "backlog": last.bridge_lag if last else -1,
            "loss_ratio": view.loss_ratio,
            "throughput_bps": None,
            "decided_at": now,
            "imposed": [],
            "thresholds": view.thresholds,
        })
    return Write(
        table="link_status", mode="upsert", key_columns=["id"], row=row,
        jsonb_columns={"imposed", "thresholds"} if view is not None else set(),
    )


class LinkState:
    """All expected links' trackers and last payloads. No I/O."""

    def __init__(
        self,
        expected: list[str],
        declared_idle: list[str],
        down_after_s: float,
        start: float,
        wall_clock: Callable[[], datetime] | None = None,
        traffic_hold_s: float = LINK_TRAFFIC_HOLD_S,
        thresholds: Thresholds | None = None,
        declared_active: list[str] | None = None,
        parent_id: str | None = None,
    ) -> None:
        """`down_after_s` drives the legacy `link_state`; `thresholds` drive the
        link view decision. Without `thresholds`, the module's own, with
        down_after_s taken from the argument."""
        self._wall_clock = wall_clock or (lambda: datetime.now(timezone.utc))
        self._expected = list(expected)
        self._declared = set(declared_idle)
        self._declared_active = set(declared_active or ())
        self._parent_id = parent_id
        self._start = start
        self._th = thresholds or replace(THRESHOLDS, down_after_s=down_after_s)
        self._trackers = {
            i: LinkTracker(
                down_after_s, start,
                restore_arrivals=self._th.restore_arrivals,
                fresh_max_age_s=self._th.fresh_max_age_s,
                link_id=i,
            )
            for i in self._expected
        }
        self._gaps = {
            i: GapTracker(self._th.fresh_max_age_s, self._th.loss_window) for i in self._expected
        }
        # link -> (last bridge_lag, monotonic time its rise began or None,
        # monotonic time of that last arrival)
        self._lag: dict[str, tuple[int, float | None, float]] = {}
        self._prev_state: dict[str, str] = {}
        self._last: dict[str, LastSeen] = {}
        self._hold_s = traffic_hold_s
        self._held: dict[str, str] = {}
        # link -> (band, monotonic time it was first reported in this run)
        self._candidate: dict[str, tuple[str, float]] = {}

    def _observe_band(self, link_id: str, band: str, now_mono: float) -> None:
        held = self._held.get(link_id)
        if held is None:
            self._held[link_id] = band      # first band seen is taken as is
        elif band == held:
            self._candidate.pop(link_id, None)
        else:
            cand = self._candidate.get(link_id)
            if cand is None or cand[0] != band:
                self._candidate[link_id] = (band, now_mono)

    def _held_band(self, link_id: str, now_mono: float) -> str:
        cand = self._candidate.get(link_id)
        if cand is not None and now_mono - cand[1] >= self._hold_s:
            self._held[link_id] = cand[0]
            del self._candidate[link_id]
        return self._held.get(link_id, "UNSPECIFIED")

    def ingest(self, raw: bytes, now_mono: float) -> None:
        try:
            hb = decode_heartbeat(raw)
        except MalformedHeartbeat as exc:
            LINK_HEARTBEATS_REJECTED.labels(reason="malformed").inc()
            log.debug("malformed link heartbeat skipped: %s", exc)
            return
        tracker = self._trackers.get(hb.link_id)
        if tracker is None:
            LINK_HEARTBEATS_REJECTED.labels(reason="unexpected").inc()
            return
        link_id = hb.link_id
        # All or nothing: keep this link's entries as they are, run every step,
        # and put them back if any step raises. The counters move last.
        missing = object()
        saved = (
            copy.deepcopy(tracker), copy.deepcopy(self._gaps[link_id]),
            {
                name: d.get(link_id, missing)
                for name, d in (
                    ("_last", self._last), ("_lag", self._lag),
                    ("_held", self._held), ("_candidate", self._candidate),
                )
            },
        )
        try:
            # An unset emitted_at decodes to the epoch; treat it as absent.
            age_s = None if hb.emitted_at.timestamp() <= 0 else (self._wall_clock() - hb.emitted_at).total_seconds()
            tracker.on_arrival(now_mono, age_s)
            self._last[link_id] = LastSeen(now_mono, hb.emitted_at, hb.traffic, hb.bridge_lag, self._wall_clock())
            self._observe_band(link_id, hb.traffic, now_mono)
            outcome = self._gaps[link_id].observe(hb.seq, hb.boot_id, hb.bridge_lag, now_mono)
            self._observe_backlog(link_id, hb.bridge_lag, now_mono)
        except BaseException:
            self._trackers[link_id], self._gaps[link_id] = saved[0], saved[1]
            for name, old in saved[2].items():
                d = getattr(self, name)
                if old is missing:
                    d.pop(link_id, None)
                else:
                    d[link_id] = old
            raise
        LINK_HEARTBEATS_RECEIVED.labels(link_id=link_id).inc()
        # An older library returns None: nothing to count.
        if outcome is not None and outcome != "stored":
            LINK_HEARTBEATS_NOT_COUNTED.labels(link_id=link_id, reason=str(outcome)).inc()

    def _observe_backlog(self, link_id: str, lag: int, now_mono: float) -> None:
        """Track since when bridge_lag has been rising strictly from one
        arrival to the next. A fall, a level reading or -1 resets it, and a rise
        across a gap longer than down_after_s restarts the timer."""
        prev = self._lag.get(link_id)
        if lag < 0:
            self._lag.pop(link_id, None)
            return
        since = None
        if prev is not None and lag > prev[0]:
            if now_mono - prev[2] > self._th.down_after_s:
                # A rise measured across a silence is not growth: start again
                # from this arrival.
                since = now_mono
            else:
                since = prev[1] if prev[1] is not None else prev[2]
        self._lag[link_id] = (lag, since, now_mono)

    def _decide(self, link_id: str, band: str, now_mono: float):
        last = self._last.get(link_id)
        lag = self._lag.get(link_id)
        growing = now_mono - lag[1] if lag is not None and lag[1] is not None else 0.0
        tracker = self._trackers[link_id]
        loss = self._gaps[link_id].tally(now_mono).loss_ratio
        obs = Observation(
            receiver_uptime_s=now_mono - self._start,
            heartbeat_age_s=(now_mono - last.arrival) if last else None,
            was_down=self._prev_state.get(link_id) == "down",
            fresh_in_a_row=tracker.fresh_in_a_row,
            traffic=band.lower(),
            declared_active=True if link_id in self._declared_active else None,
            backlog_growing_for_s=growing,
            loss_ratio=loss,
        )
        decision = decide(obs, self._th)
        self._prev_state[link_id] = decision.state
        return decision, loss

    def row_for(self, link_id: str, now_mono: float) -> Write:
        last = self._last.get(link_id)
        declared = link_id in self._declared
        band = self._held_band(link_id, now_mono)
        state = classify(self._trackers[link_id].reach(now_mono), band, declared)
        decision, loss = self._decide(link_id, band, now_mono)
        view = ViewFields(
            self._parent_id, decision.state, decision.reason, loss, asdict(self._th),
        )
        return build_row(link_id, state, last, declared, now_mono, band, view)

    def rows(self, now_mono: float) -> list[Write]:
        return [self.row_for(link_id, now_mono) for link_id in self._expected]

    @property
    def expected(self) -> list[str]:
        return list(self._expected)


# The liveness columns an unchanged link row refreshes. The link view's own
# liveness columns ride with them, so decided_at never lags the row.
_HEARTBEAT_COLUMNS = (
    "updated_at", "last_heartbeat_at", "heartbeat_age_s", "bridge_lag",
    "last_heard_at", "backlog", "loss_ratio", "decided_at",
)


class LinkWritePlanner:
    """Decides, per link, whether a freshly built row is written, and how.
    No I/O and no clock reads: the caller passes the monotonic now.

    change     the (link_state, traffic, declared_idle, state, reason) tuple
               differs from the last one written, or nothing was written yet:
               the full row.
    heartbeat  unchanged, but `heartbeat_s` has passed since the last write of
               either kind: an update of the liveness columns only.
    None       nothing is due.
    `record` is called only after the write succeeded, so a failed write is
    retried on the next tick as whatever kind is then due."""

    def __init__(self, heartbeat_s: float) -> None:
        self._heartbeat_s = heartbeat_s
        self._written: dict[str, tuple[tuple, float]] = {}

    @staticmethod
    def _triple(write: Write) -> tuple:
        r = write.row
        return (r["link_state"], r["traffic"], r["declared_idle"], r.get("state"), r.get("reason"))

    def plan(self, write: Write, now_mono: float) -> tuple[str, Write] | None:
        link_id = write.row["id"]
        prev = self._written.get(link_id)
        if prev is None or prev[0] != self._triple(write):
            return "change", write
        if now_mono - prev[1] >= self._heartbeat_s:
            return "heartbeat", Write(
                table=write.table,
                mode="update",
                key_columns=["id"],
                row={"id": link_id, **{c: write.row[c] for c in _HEARTBEAT_COLUMNS if c in write.row}},
            )
        return None

    def record(self, write: Write, kind: str, now_mono: float) -> None:
        link_id = write.row["id"]
        if kind == "change":
            self._written[link_id] = (self._triple(write), now_mono)
        else:
            self._written[link_id] = (self._written[link_id][0], now_mono)

    def forget(self, link_id: str) -> None:
        """The row is not in the table (an update matched nothing): the next
        tick writes it in full."""
        self._written.pop(link_id, None)


def _open_consumer() -> Consumer:
    """Assign every partition of the heartbeat topic at the end; no group
    commits. Raises while the topic does not exist yet."""
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BROKERS,
        "group.id": "link-monitor",
        "enable.auto.commit": False,
    })
    meta = consumer.list_topics(LINK_HEARTBEAT_TOPIC, timeout=10).topics.get(LINK_HEARTBEAT_TOPIC)
    if meta is None or meta.error is not None or not meta.partitions:
        consumer.close()
        raise RuntimeError(f"topic {LINK_HEARTBEAT_TOPIC} not available")
    consumer.assign([TopicPartition(LINK_HEARTBEAT_TOPIC, p, OFFSET_END) for p in meta.partitions])
    return consumer


def _handle_message(state: LinkState, msg, now_mono: float) -> None:
    """One polled message: a consumer error message is counted and skipped;
    an exception from ingest is counted, logged by class name only, and the
    next message is read."""
    if msg.error():
        LINK_HEARTBEAT_CONSUME_ERRORS.labels(kind="message").inc()
        log.warning("link-heartbeat consume error: %s", msg.error())
        return
    try:
        state.ingest(msg.value() or b"", now_mono)
    except Exception as exc:  # noqa: BLE001 - one bad message must not stop the consumer
        LINK_HEARTBEAT_CONSUME_ERRORS.labels(kind="ingest").inc()
        log.warning("link-heartbeat ingest failed: %s", type(exc).__name__)


async def _consume(state: LinkState) -> None:
    loop = asyncio.get_running_loop()
    consumer = None
    while True:
        try:
            if consumer is None:
                consumer = await loop.run_in_executor(None, _open_consumer)
            msg = await loop.run_in_executor(None, consumer.poll, 0.5)
            if msg is None:
                continue
            _handle_message(state, msg, loop.time())
        except asyncio.CancelledError:
            if consumer is not None:
                consumer.close()
            raise
        except Exception as exc:  # noqa: BLE001 - keep trying; rows go stale meanwhile
            LINK_HEARTBEAT_CONSUME_ERRORS.labels(kind="consumer").inc()
            log.warning("link-heartbeat consumer: %s", type(exc).__name__)
            await asyncio.sleep(2)


async def _upsert_pass(state: LinkState, planner: LinkWritePlanner, pool: PostgresPool, now: float) -> None:
    """One write pass. A write that raises is counted as a write failure and
    the pass goes on; a link whose row cannot be built, planned or recorded is
    counted by link and skipped; any other exception (rows, plan, record) is counted as a
    pass failure and logged by class name only, so the loop reaches the next
    pass.

    A link that is skipped, or whose write failed, keeps the row it had: the
    row is frozen at its last view until a later pass writes it, the same as
    every row while the monitor is not started. Nothing marks such a row. A
    reader has to take a row whose `updated_at` is old as not current; the
    frontend's link reading does: a row older than two write refreshes plus
    10 s reads as unknown. The refresh meant is `LINK_STATUS_HEARTBEAT_S`
    above (30 s by default, so 70 s), which the chart also declares to the
    frontend as the link heartbeat; it is not `LINK_HEARTBEAT_PERIOD_S`, the
    2 s between heartbeats on the link. Nothing reads `decided_at` yet, and
    a reader of it needs the same rule."""
    try:
        for link_id in state.expected:
            try:
                built = state.row_for(link_id, now)
                planned = planner.plan(built, now)
                if planned is None:
                    continue
                kind, write = planned
                try:
                    result = await pool.execute(write)
                except Exception as exc:  # noqa: BLE001 - never let the monitor crash
                    LINK_STATUS_WRITE_FAILURES.inc()
                    log.warning("link_status write failed: %s", type(exc).__name__)
                    continue
                if kind == "heartbeat" and result == 0:
                    planner.forget(built.row["id"])
                else:
                    planner.record(built, kind, now)
            except Exception as exc:  # noqa: BLE001 - one bad row must not stop the others
                LINK_STATUS_ROW_FAILURES.labels(link_id=link_id).inc()
                log.warning("link_status row skipped: link=%s %s", link_id, type(exc).__name__)
    except Exception as exc:  # noqa: BLE001 - one bad pass must not end the writer
        LINK_STATUS_PASS_FAILURES.inc()
        log.warning("link_status pass failed: %s", type(exc).__name__)


async def _upsert(state: LinkState, pool: PostgresPool) -> None:
    loop = asyncio.get_running_loop()
    planner = LinkWritePlanner(LINK_STATUS_HEARTBEAT_S)
    while True:
        await asyncio.sleep(UPSERT_INTERVAL_S)
        await _upsert_pass(state, planner, pool, loop.time())


async def link_monitor_loop(pool: PostgresPool) -> None:
    expected = _csv("LINK_EXPECTED_IDS")
    declared = _csv("LINK_DECLARED_IDLE")
    declared_active = _csv("LINK_DECLARED_ACTIVE")
    parent_id = parent_id_from_env()
    loop = asyncio.get_running_loop()
    state = LinkState(
        expected, declared, THRESHOLDS.down_after_s, loop.time(),
        thresholds=THRESHOLDS, declared_active=declared_active, parent_id=parent_id,
    )
    if DOWN_AFTER_OVERRIDDEN:
        log.info(
            "LINK_DOWN_AFTER_S is set: down_after=%.1fs overrides the value derived from the periods; "
            "fresh_max_age=%.1fs",
            THRESHOLDS.down_after_s, THRESHOLDS.fresh_max_age_s,
        )
    log.info(
        "link monitor started: parent_id=%s expected=%s declared_idle=%s declared_active=%s "
        "down_after=%.1fs restore_arrivals=%d fresh_max_age=%.1fs loss_ratio_max=%.3f loss_window=%d "
        "status_heartbeat=%.1fs traffic_hold=%.1fs",
        parent_id, expected, declared, declared_active, THRESHOLDS.down_after_s, THRESHOLDS.restore_arrivals,
        THRESHOLDS.fresh_max_age_s, THRESHOLDS.loss_ratio_max, THRESHOLDS.loss_window,
        LINK_STATUS_HEARTBEAT_S, LINK_TRAFFIC_HOLD_S,
    )
    await asyncio.gather(_consume(state), _upsert(state, pool))
