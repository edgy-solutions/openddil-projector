"""Handler: indicators -> indicators (ADR-0053 section 1).

mode "custom": `async handle(key, decoded, pool) -> None`.

An indicator is the one output shape every detector writes: two records that
disagree, a `left` and a `right`, each with its own value and provenance, and
never merged into one entry. It opens and closes like an episode (ADR-0051
section 1). This handler writes one row per open-to-close span, keyed
(indicator_id, opened_at), into `indicators`.

Write rule (PostgresPool.write_indicator). While a span is open its `count`
may rise and it may be closed. Nothing else about it ever changes, and a
closed span never changes. The identity of a span is: detector, asset_id,
source, owning_tier, both sides, originator_nation and releasable_to (its
members in any order). For the same key:
  - not stored yet: `inserted`;
  - stored open, same identity, an open record with a `count` above the
    stored one: the row advances (`advanced`);
  - stored open, same identity, a record that closes it with a `count` not
    below the stored one: the row closes (`closed`);
    in both, only count, closed_at, body_sha256 and updated_at are set;
  - the same body hash as stored: `duplicate`;
  - same identity, an open record whose `count` is not above the stored
    one: `stale` (an earlier state delivered again; the stored row is kept);
  - same identity, a closing record with the stored `count` and the stored
    closing time, to the microsecond the store keeps: `stale` too (the
    stored close delivered again in another form);
  - anything else: a counted, logged `conflict`; the stored row never changes.
The same indicator_id with a later opened_at is a new span.

A record this handler refuses (any reason) or cannot write (write_error) is
kept in indicators_withheld with stage `projector` (ADR-0053 section 4).
Three kinds of record are not kept, because the handler raises on them and
its caller drops the record: one that is not a JSON object; one that holds
text no UTF-8 encoding exists for (a lone surrogate); and one that holds a
number the store's JSON type refuses (NaN or an infinity), which can be
neither written nor withheld. Every member of `releasable_to` must be a
nonempty string. A time too large for a datetime is refused like a missing one.
Two sides are identical when they are equal as JSON values (1 and 1.0 are
equal; true and 1 are not). Refusal log lines name the indicator id, the key that failed and
the type of a bad value, never a value, a side's content or a subject.

No topic is mapped to this handler yet: it is registered and nothing feeds it.
It takes a record that closes an open indicator as given; it trusts the
topic's writers to send a close only for a span they mean to end.
"""
from __future__ import annotations

import logging
import time
from datetime import datetime
from typing import Any

from metrics import INDICATOR_WRITES
from persistence import PostgresPool
from persistence.postgres import PostgresWriteError
from vendor.openddil_labels.lk1 import compile_lk1

from .base import _REFUSE_WARN_WINDOW_S, now_utc, refuse_row
from .failure_episodes import (
    _label_policy_id, _ns_to_dt, _nonempty_str, body_sha256,
)

log = logging.getLogger("projector.handlers.indicators")
_conflict_last_warn: dict[str, float] = {}

TABLE = "indicators"
LABEL = "indicators"

DETECTORS = ("undeclared_source", "duplicate_id", "implausible_motion",
             "time_regression", "source_rate", "undeclared_relabel",
             "undeclared_writer", "readiness_disagreement")
# Declared in ADR-0053, no source yet.
DETECTORS_NOT_BUILT = ("config_drift",)

_ALLOWED_KEYS = frozenset({
    "indicator_id", "detector", "asset_id", "source", "owning_tier", "left",
    "right", "opened_at_ns", "closed_at_ns", "count", "originator_nation",
    "releasable_to"})
_SIDE_KEYS = frozenset({"record", "columns", "value", "provenance"})
_SOURCE_CLASSES = ("observed", "declared", "derived")
_MAX_COUNT = 9223372036854775807


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _side_ok(side: Any) -> bool:
    if not isinstance(side, dict) or set(side) != _SIDE_KEYS:
        return False
    if not _nonempty_str(side["record"]):
        return False
    columns = side["columns"]
    if (not isinstance(columns, list) or not columns
            or not all(_nonempty_str(c) for c in columns)):
        return False
    provenance = side["provenance"]
    if not isinstance(provenance, dict):
        return False
    source_class = provenance.get("source_class")
    return isinstance(source_class, str) and source_class in _SOURCE_CLASSES


def _when(value: Any) -> datetime | None:
    """Integer ns -> UTC datetime; None for a value that is not a positive
    integer or that no datetime can hold."""
    try:
        return _ns_to_dt(value)
    except OverflowError:
        return None


def _same_json(a: Any, b: Any) -> bool:
    """Equal as JSON values, the way the store compares them: 1 and 1.0 are
    the same number, true is not 1, and key order does not matter."""
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a == b
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_same_json(a[k], b[k]) for k in a)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(map(_same_json, a, b))
    if isinstance(a, (dict, list)) or isinstance(b, (dict, list)):
        return False
    return a == b


def _note_conflict(indicator_id: str, stored: str, new: str) -> None:
    now = time.monotonic()
    last = _conflict_last_warn.get(indicator_id)
    if last is None or (now - last) >= _REFUSE_WARN_WINDOW_S:
        # The id is cut and quoted as in a refusal detail.
        log.warning("CONFLICT: indicator %r already stored with a different "
                    "record (stored %.12s.. new %.12s..); stored row "
                    "untouched", indicator_id[:64], stored, new)
        _conflict_last_warn[indicator_id] = now


def _str_or_empty(value: Any) -> str:
    return value if isinstance(value, str) else ""


async def withhold(pool: PostgresPool, decoded: Any, stage: str, reason: str,
                   *, indicator_id: Any = "", detector: Any = "",
                   asset_id: Any = "", source: Any = "",
                   owning_tier: Any = "",
                   opened_at: datetime | None = None) -> None:
    """Keep a record that could not be projected, with its reason, in
    indicators_withheld, and count it. Never drops."""
    await pool.upsert_indicator_withheld({
        "body_sha256": body_sha256(decoded),
        "stage": stage,
        "reason": reason,
        "body": decoded,
        "indicator_id": _str_or_empty(indicator_id),
        "detector": _str_or_empty(detector),
        "asset_id": _str_or_empty(asset_id),
        "source": _str_or_empty(source),
        "owning_tier": _str_or_empty(owning_tier),
        "opened_at": opened_at,
    })
    INDICATOR_WRITES.labels(outcome="withheld").inc()


async def _refuse(pool: PostgresPool, decoded: dict[str, Any], reason: str,
                  detail: str) -> None:
    refuse_row(LABEL, reason, detail)
    await withhold(
        pool, decoded, "projector", reason,
        indicator_id=decoded.get("indicator_id"),
        detector=decoded.get("detector"),
        asset_id=decoded.get("asset_id"), source=decoded.get("source"),
        owning_tier=decoded.get("owning_tier"),
        opened_at=_when(decoded.get("opened_at_ns")))


def _bad(key: str, value: Any) -> str:
    """Detail for a bad value: the key and the type name, never the value."""
    return f"{key} is {type(value).__name__}"


async def handle(key: str, decoded: dict[str, Any], pool: PostgresPool) -> None:
    indicator_id = decoded.get("indicator_id")
    if not _nonempty_str(indicator_id):
        await _refuse(pool, decoded, "missing_indicator_id",
                      _bad("indicator_id", indicator_id))
        return
    ind = f"indicator_id={indicator_id[:64]!r}"
    opened_at = _when(decoded.get("opened_at_ns"))
    if opened_at is None:
        await _refuse(pool, decoded, "missing_opened_at",
                      f"{ind} {_bad('opened_at_ns', decoded.get('opened_at_ns'))}")
        return
    unknown = [k for k in decoded if k not in _ALLOWED_KEYS]
    if unknown:
        await _refuse(pool, decoded, "unknown_field",
                      f"{ind} unknown keys={len(unknown)}")
        return
    detector = decoded.get("detector")
    if isinstance(detector, str) and detector in DETECTORS_NOT_BUILT:
        await _refuse(pool, decoded, "detector_not_built", ind)
        return
    if not isinstance(detector, str) or detector not in DETECTORS:
        await _refuse(pool, decoded, "unknown_detector",
                      f"{ind} {_bad('detector', detector)}")
        return
    if not _nonempty_str(decoded.get("owning_tier")):
        await _refuse(pool, decoded, "missing_owning_tier",
                      f"{ind} {_bad('owning_tier', decoded.get('owning_tier'))}")
        return
    for field, reason in (("asset_id", "bad_asset_id"), ("source", "bad_source")):
        if field in decoded and not _nonempty_str(decoded[field]):
            await _refuse(pool, decoded, reason,
                          f"{ind} {_bad(field, decoded[field])}")
            return
    if "asset_id" not in decoded and "source" not in decoded:
        await _refuse(pool, decoded, "missing_subject", ind)
        return
    for field, reason in (("left", "bad_left"), ("right", "bad_right")):
        if not _side_ok(decoded.get(field)):
            await _refuse(pool, decoded, reason,
                          f"{ind} {_bad(field, decoded.get(field))}")
            return
    if _same_json(decoded["left"], decoded["right"]):
        await _refuse(pool, decoded, "sides_identical", ind)
        return
    closed_at = None
    if "closed_at_ns" in decoded:
        closed_at = _when(decoded["closed_at_ns"])
        if closed_at is None:
            await _refuse(pool, decoded, "bad_closed_at",
                          f"{ind} {_bad('closed_at_ns', decoded['closed_at_ns'])}")
            return
        if decoded["closed_at_ns"] < decoded["opened_at_ns"]:
            await _refuse(pool, decoded, "closed_before_opened", ind)
            return
    count = decoded.get("count")
    if not _is_int(count) or not 1 <= count <= _MAX_COUNT:
        await _refuse(pool, decoded, "bad_count",
                      f"{ind} {_bad('count', count)}")
        return
    if not _nonempty_str(decoded.get("originator_nation")):
        await _refuse(pool, decoded, "unlabelled", ind)
        return
    releasable = decoded.get("releasable_to")
    if releasable is None:
        await _refuse(pool, decoded, "missing_releasable_to", ind)
        return
    if not isinstance(releasable, list):
        await _refuse(pool, decoded, "bad_releasable_to",
                      f"{ind} {_bad('releasable_to', releasable)}")
        return
    for member in releasable:
        if not _nonempty_str(member):
            await _refuse(pool, decoded, "bad_releasable_to",
                          f"{ind} {_bad('a releasable_to member', member)}")
            return
    # lk1 key and body, compiled at write, as the failure-episodes handler
    # does: a policy or label that will not compile is withheld with its
    # reason, never written with NULL label columns.
    policy_id = await _label_policy_id(pool)
    try:
        compiled = compile_lk1(policy_id, decoded["originator_nation"],
                               releasable)
    except ValueError:
        await _refuse(pool, decoded, "label_policy_invalid", ind)
        return
    if compiled is None and isinstance(policy_id, str) and policy_id:
        await _refuse(pool, decoded, "label_invalid", ind)
        return
    label_key, label = compiled if compiled is not None else (None, None)
    row: dict[str, Any] = {
        "indicator_id": indicator_id,
        "opened_at": opened_at,
        "detector": detector,
        "asset_id": decoded.get("asset_id"),
        "source": decoded.get("source"),
        "owning_tier": decoded["owning_tier"],
        "left_side": decoded["left"],
        "right_side": decoded["right"],
        "closed_at": closed_at,
        "count": count,
        "originator_nation": decoded["originator_nation"],
        "releasable_to": list(releasable),
        "label_key": label_key,
        "label": label,
        "body_sha256": body_sha256(decoded),
        "updated_at": now_utc(),
    }
    try:
        outcome = await pool.write_indicator(row)
    except PostgresWriteError:
        log.error("indicator %r not written", indicator_id[:64])
        await withhold(pool, decoded, "projector", "write_error",
                       indicator_id=indicator_id, detector=detector,
                       asset_id=row["asset_id"], source=row["source"],
                       owning_tier=row["owning_tier"], opened_at=opened_at)
        return
    INDICATOR_WRITES.labels(outcome=outcome).inc()
    if outcome == "conflict":
        _note_conflict(indicator_id, getattr(outcome, "stored_sha256", ""),
                       row["body_sha256"])
