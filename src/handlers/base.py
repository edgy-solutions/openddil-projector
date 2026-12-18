"""Handler interface + shared field-mapping helpers.

A handler is a pure function: it takes the Kafka message key and the decoded
message dict, and returns a `Write` (or None to skip). No I/O, no Kafka, no
Postgres — that makes every handler unit-testable in isolation.

The helpers here cover the recurring proto-JSON quirks:
  - Timestamps serialise as RFC3339 strings; Postgres timestamptz wants
    datetime objects.
  - Durations serialise as "3.5s" strings; we store whole seconds.
  - Enums serialise as their string names (use_integers_for_enums=False),
    which is exactly what the text columns want — stored as-is.
"""
from __future__ import annotations

import base64
import binascii
import json
import os
import re
from datetime import datetime, timezone
from typing import Any, Callable

from persistence import Write

# A handler maps (key, decoded) -> Write or None.
Handler = Callable[[str, dict[str, Any]], "Write | None"]


# -- origin-node provenance (ADR-0022) ----------------------------------------
# OpenDDIL is hierarchical streaming aggregation: edge -> regional -> HQ. The
# topology is currently collapsed to a single flat tier, so these are constant
# defaults — but every per-asset Write the projector emits carries them
# explicitly. The projector stays provenance-aware *in shape* even while
# running flat: when the hierarchy phase lands, only the value source changes
# (a per-tier deployment env, or a field on the message), not the handler
# signature or the row schema. Retrofitting an echelon dimension after the
# shapes, rollups, and ALCS/EAGLE egress bridges already exist is the
# expensive path this avoids.
ORIGIN_EDGE_ID = os.getenv("OPENDDIL_EDGE_ID", "edge-01")
ORIGIN_REGION_ID = os.getenv("OPENDDIL_REGION_ID", "region-01")


def origin_provenance() -> dict[str, str]:
    """The origin-node columns every per-asset projection row carries.

    Constant today (single-tier); env-overridable for a future per-tier
    deployment. See ADR-0022 for why this stays explicit rather than leaning
    on the DB column default. Named `origin_*` to stay distinct from the
    telemetry-message `provenance` blob (producer_id / source_protocol /
    sample_time) that telemetry_latest_state also carries."""
    return {"edge_id": ORIGIN_EDGE_ID, "region_id": ORIGIN_REGION_ID}


def now_utc() -> datetime:
    """Current UTC time — handlers stamp `updated_at`/`ingested_at` with this
    so the UPSERT refreshes it on every write (a DB default only fires on
    INSERT, not on ON CONFLICT DO UPDATE)."""
    return datetime.now(timezone.utc)


def parse_timestamp(value: Any) -> datetime | None:
    """RFC3339 string (proto JSON Timestamp) -> aware datetime, or None.

    Tolerates already-parsed datetimes and the trailing 'Z'.
    """
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str):
        return None
    text = value.replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def parse_ns_timestamp(value: Any) -> datetime | None:
    """Integer nanoseconds-since-epoch -> aware datetime, or None.

    cm-service serialises proto Timestamps as `*_ns` integers in its JSON
    payloads (not RFC3339 strings). 0 is treated as 'unset' -> None.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    try:
        ns = int(value)
    except (TypeError, ValueError):
        return None
    if ns <= 0:
        return None
    return datetime.fromtimestamp(ns / 1_000_000_000, tz=timezone.utc)


def duration_to_seconds(value: Any) -> int | None:
    """Proto JSON Duration ("3.5s", "120s") -> whole seconds, or None."""
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        return int(value)
    if not isinstance(value, str):
        return None
    text = value[:-1] if value.endswith("s") else value
    try:
        return int(float(text))
    except ValueError:
        return None


def first_present(d: dict[str, Any], *keys: str, default: Any = None) -> Any:
    """Return d[k] for the first key present and truthy-or-zero, else default.

    Proto JSON omits unset scalar fields entirely, so a missing key is normal.
    """
    for k in keys:
        if k in d and d[k] is not None:
            return d[k]
    return default


# -- Rate-limited fallback WARN helper (ADR-0023 Phase 6a/6b) -----------------
# Per-process throttle keyed by (handler_label, edge_id_we_fell_back_to,
# asset_id). One WARN per 60s per key, with a count of suppressed-in-window.
# Used by every per-asset handler that switched from env-default attribution
# to message-field provenance (Phase 6b §A).
import logging as _logging
import time as _time

_FALLBACK_WARN_WINDOW_S = 60.0
_fallback_last_warn: dict[tuple[str, str, str], tuple[float, int]] = {}


def warn_provenance_fallback(handler_label: str, edge_id: str,
                              asset_id: str) -> None:
    """Emit a WARN at most once per _FALLBACK_WARN_WINDOW_S per key, with
    suppressed-count in the next emission."""
    log = _logging.getLogger(handler_label)
    key = (handler_label, edge_id, asset_id)
    now = _time.monotonic()
    last = _fallback_last_warn.get(key)
    if last is None or (now - last[0]) >= _FALLBACK_WARN_WINDOW_S:
        if last is not None and last[1] > 0:
            log.warning(
                "provenance missing edge_id/region_id, falling back to env "
                "(asset=%s) [%d more suppressed in last %ds]",
                asset_id, last[1], int(_FALLBACK_WARN_WINDOW_S),
            )
        else:
            log.warning(
                "provenance missing edge_id/region_id, falling back to env "
                "(asset=%s)", asset_id,
            )
        _fallback_last_warn[key] = (now, 0)
    else:
        _fallback_last_warn[key] = (last[0], last[1] + 1)


# ---------------------------------------------------------------------------
# REFUSALS: rows this projector declines to write, counted so the decline is
# visible. A refusal that nobody counts is a silent drop.
# ---------------------------------------------------------------------------
# WHY A REFUSAL AND NOT A FALLBACK (the 2026-09-08 residue, found 2026-09-18).
#
# The tactical_events handler resolved its key as
#
#     "subject": decoded.get("subject") or key or ""
#
# A relay bug was producing null-keyed messages. Every one of them landed as a
# row with subject = "" and a fresh uuid id, so ON CONFLICT (id) DO NOTHING
# deduped nothing: 18,562 rows in one region store, from a single burst,
# invisible for ten days because the read path had never carried real data.
#
# The relay bug was fixed. THAT IS NOT THE SAME AS FIXING THIS. A fallback
# that answers where it cannot name the class it is answering for (AUDIT-
# 2026-08-11) will turn the NEXT null-key defect anywhere in the chain into
# the same 18k rows. An empty subject is not a subject; the honest response is
# to decline the row and say how many were declined.
#
# Counted rather than only logged, because the count is what a check can read.
# A log line is evidence for whoever is tailing at the time; a counter is
# evidence for whoever asks afterwards.
_refused: dict[tuple[str, str], int] = {}
_refuse_last_warn: dict[tuple[str, str], float] = {}
_REFUSE_WARN_WINDOW_S = 60.0


def refuse_row(handler_label: str, reason: str, detail: str = "") -> None:
    """Record (and rate-limit-log) a row this handler declined to write."""
    log = _logging.getLogger(handler_label)
    key = (handler_label, reason)
    _refused[key] = _refused.get(key, 0) + 1
    now = _time.monotonic()
    last = _refuse_last_warn.get(key)
    if last is None or (now - last) >= _REFUSE_WARN_WINDOW_S:
        log.warning("REFUSED row: %s (total=%d this process)%s",
                    reason, _refused[key], f" {detail}" if detail else "")
        _refuse_last_warn[key] = now


def refused_rows() -> dict[str, int]:
    """{'handler:reason': count} for the /healthz surface and for checks.

    Non-zero here is a FINDING, not a statistic: it means something upstream
    is emitting rows this projector cannot honestly key or label, and the fix
    is upstream, not here.
    """
    return {f"{h}:{r}": n for (h, r), n in sorted(_refused.items())}


def resolve_provenance_from_proto(provenance_msg: Any, asset_id: str,
                                    handler_label: str) -> dict[str, str]:
    """Read edge_id/region_id from a proto Provenance message; fall back to
    env defaults with rate-limited WARN when absent. Returns the dict
    callers spread into their Write.row."""
    msg_edge = getattr(provenance_msg, "edge_id", "") or ""
    msg_region = getattr(provenance_msg, "region_id", "") or ""
    if not msg_edge or not msg_region:
        warn_provenance_fallback(handler_label, ORIGIN_EDGE_ID, asset_id)
    return {
        "edge_id":   msg_edge or ORIGIN_EDGE_ID,
        "region_id": msg_region or ORIGIN_REGION_ID,
    }


def resolve_provenance_from_dict(provenance_dict: dict, asset_id: str,
                                   handler_label: str) -> dict[str, str]:
    """Read edge_id/region_id from a decoded message's `provenance` dict
    (proto-JSON shape). Same fallback semantics as the proto variant."""
    msg_edge = (provenance_dict or {}).get("edge_id") or ""
    msg_region = (provenance_dict or {}).get("region_id") or ""
    if not msg_edge or not msg_region:
        warn_provenance_fallback(handler_label, ORIGIN_EDGE_ID, asset_id)
    return {
        "edge_id":   msg_edge or ORIGIN_EDGE_ID,
        "region_id": msg_region or ORIGIN_REGION_ID,
    }


def resolve_provenance_from_top_level(envelope: dict, asset_id: str,
                                        handler_label: str) -> dict[str, str]:
    """Read edge_id/region_id from a JSON envelope's top-level keys (the
    cm-state shape — cm-service stamps these at the top, not nested in a
    provenance block, because asset-cm-state is JSON not proto per
    ADR-0018). Same fallback semantics."""
    msg_edge = (envelope or {}).get("edge_id") or ""
    msg_region = (envelope or {}).get("region_id") or ""
    if not msg_edge or not msg_region:
        warn_provenance_fallback(handler_label, ORIGIN_EDGE_ID, asset_id)
    return {
        "edge_id":   msg_edge or ORIGIN_EDGE_ID,
        "region_id": msg_region or ORIGIN_REGION_ID,
    }


# -- releasability labels (ADR-0029 §3) ---------------------------------------
# Stamped ONCE at ingress by the adapter that knows the source's national
# origin; the projector CARRIES them, it does not derive them. That asymmetry
# is the whole point of §3 and the reason this helper has no fallback,
# no default and no lookup table: a second place that can decide a label is a
# second answer to a question that must have exactly one.
#
# ABSENT STAYS ABSENT. A message with no labels produces no label columns in
# the row, so they persist as NULL and the ADR-0029 §7 completeness gate
# counts them. Substituting "" or "UNKNOWN" here would produce a
# labelled-LOOKING row that no policy could ever release and no gate would
# ever flag — the worst of both, and undetectable once written.
#
# One exception, a carry and not a derivation: element rows take the asset's
# own ingress stamp from telemetry_latest_state at write, because the element
# feed carries none (ADR-0029 §3, note of 2026-11-01).
#
# Empty-string and empty-list are treated as absent, deliberately. proto3
# cannot distinguish "producer said nothing" from "producer said empty" for
# either field (see Provenance's field comments), so the consumer must not
# pretend it can. Both read as UNLABELLED, which is the safe direction under
# deny-unlabeled.
def releasability_from(provenance_dict: dict | None) -> dict[str, Any]:
    """Provenance labels -> row columns. Returns {} when unlabelled.

    Callers splat this into the row dict, so an empty result simply omits
    both columns rather than writing NULLs explicitly — same outcome in
    Postgres, but it keeps "the projector had nothing to say" distinct from
    "the projector said null" in the generated SQL, which matters when
    reading a failing UPSERT."""
    prov = provenance_dict or {}
    # The declared label (Provenance.label, ADR-0055) is CARRIED beside the
    # nation pair and is not dropped when the nation is absent: a label with
    # no nation is a record the store must refuse (label_columns_mismatch),
    # and dropping it here would turn that refusal into a silent unlabelled
    # row. The projector never computes or verifies a key; the store does.
    carried = label_from(prov)
    nation = prov.get("originator_nation") or ""
    if not nation:
        return carried
    releasable = prov.get("releasable_to") or []
    # A declared nation with no additional release is the common coalition
    # posture, not a defect: the originator's own access comes from the
    # first clause of the §4 filter. Store [] rather than NULL so the row is
    # LABELLED on both columns and the gate can tell the two apart.
    return {"originator_nation": nation, "releasable_to": list(releasable),
            **carried}


_REFUSED_REASON = re.compile(r"[a-z][a-z0-9_]{0,62}")


def label_from(provenance_dict: dict | None) -> dict[str, Any]:
    """Provenance.label -> {"label_key", "label"} row columns, else {}.

    {} (nothing changes) when there is no label member, it is not a dict, or
    it has no non-empty `key`: that is every record today. Otherwise the
    body (base64 of the canonical JSON, as MessageToDict renders a proto
    `bytes`) is decoded to a dict. A body that cannot be decoded is still
    written, as the sentinel {"undecodable": <step>}: the store's BEFORE
    trigger refuses that body as `body_malformed`, so the refusal is counted
    in the store too, and the row is not silently lost here. Never raises;
    the log carries the step and a count, never the value.

    A key `refused:<reason>` is the ingest stamp saying it refused the label
    (design, section 5.5). It is written as that key with `label` NULL, and
    counted here under `stamp_<reason>`; the store keeps such a row as it is
    and does not count it again. Both columns are always returned, so an
    update of a row that had a label clears the old body. A body beside a
    refused key is dropped, and a reason that is not a plain word is written
    as `refused:reason_malformed`: no text from the wire reaches the column
    or the log."""
    prov = provenance_dict if isinstance(provenance_dict, dict) else {}
    label = prov.get("label")
    if not isinstance(label, dict):
        return {}
    key = label.get("key")
    if not isinstance(key, str) or not key:
        return {}
    if key.startswith("refused:"):
        reason = key[len("refused:"):]
        if not _REFUSED_REASON.fullmatch(reason):
            reason = "reason_malformed"
        refuse_row("label_from", f"stamp_{reason}")
        return {"label_key": f"refused:{reason}", "label": None}
    step = "base64"
    try:
        raw = base64.b64decode(label.get("body") or "", validate=True)
        step = "utf8"
        text = raw.decode("utf-8")
        step = "json"
        body = json.loads(text)
        step = "not_object"
        if not isinstance(body, dict):
            raise TypeError("not an object")
    except (binascii.Error, ValueError, TypeError, AttributeError):
        # Counted on the refused-rows surface under handler "label_from":
        # the row itself is still written; only its label is refused.
        refuse_row("label_from", "label_body_undecodable", f"step={step}")
        return {"label_key": key, "label": {"undecodable": step}}
    return {"label_key": key, "label": body}


def _label_source(decoded: dict[str, Any]) -> dict[str, Any]:
    nested = decoded.get("provenance")
    if isinstance(nested, dict) and nested.get("originator_nation"):
        return nested
    return decoded


def aggregate_releasability_from(provenance_dict: dict | None) -> dict[str, Any]:
    """Releasability for an AGGREGATE row. Never falls back to `{}`.

    `releasability_from` returns nothing when `originator_nation` is absent,
    which is right for an asset-bearing row: a row with no declared origin is
    unlabelled. It is WRONG for a rollup, whose originator_nation is
    deliberately never set -- an aggregate has no originator nation, and the
    PEP predicate is a disjunction where a non-null one would ALONE grant
    access and bypass the composed set. Using the asset helper here would
    silently discard the intersection the aggregator computed and leave the
    rollup unlabelled, which reads as a gap rather than as a decision.

    So this always writes BOTH columns:

        originator_nation  always NULL -- claiming nothing, on purpose
        releasable_to      the composed set, possibly EMPTY

    EMPTY IS NOT NULL IN THE DATABASE, and that difference carries the whole
    meaning. `[]` is LABELLED and releasable to no one: the intersection came
    out empty because a contributor was ATL-only or unlabelled. NULL means
    nobody composed anything. Under the §4 filter both deny, but only one is
    an answer, and the completeness gate counts them differently.

    ON THE WIRE, HOWEVER, ABSENT AND EMPTY ARE THE SAME BYTES, so this cannot
    branch on them -- see the comment below, which is the more useful half of
    this docstring.
    """
    # An earlier version of this function returned {} when `releasable_to` was
    # missing, on the reasoning that "the producer did not compose" deserves
    # to stay unlabelled rather than have an empty set invented for it. That
    # branch is UNREACHABLE and the attempt was actively harmful: proto3 does
    # not serialise an empty repeated field, so a composed-and-empty
    # intersection arrives byte-identical to one that was never composed. The
    # distinction was written into the docstring, into the migration, and into
    # the commit message -- and the wire had already documented that it cannot
    # carry it, 300 lines above the field, for these exact two columns.
    #
    # Measured: the first rollup emitted after the change landed as
    # releasable_to = NULL, which is the value this function exists to avoid
    # writing.
    #
    # So the reading is taken from the PRODUCER instead of from the payload.
    # The only writer of these tables is the regional aggregator, and it
    # composes on every emission -- so absent means the intersection was
    # empty. And for an aggregator too old to compose at all, `[]` denies
    # everyone, which is the safe reading of an unknown. Both cases want the
    # same value, which is why the branch was not worth keeping even in
    # principle.
    prov = provenance_dict or {}
    return {"originator_nation": None,
            "releasable_to": list(prov.get("releasable_to") or [])}


def aggregate_partition_key(provenance_dict: dict | None) -> str:
    """The releasability class of an aggregate partial: sorted, comma-joined.

    Derived from the label rather than carried as its own wire field, because
    the class IS the audience -- `releasable_to` already says it, and a second
    field stating the same thing is a second thing that can disagree with the
    first.

    It joins the primary key. These rollups are upserts, so keying a partial
    on region_id alone would have the classes overwrite one another and leave
    whichever arrived last standing as though it were the whole region: a
    wrong number wearing a right one's shape, which is the failure the
    partition exists to prevent.

    This is the nation-mode class; in label mode see aggregate_class_from.

    The empty string is a REAL class -- the audience of contributors
    releasable to nobody -- so it must key a row rather than be treated as
    "no class".
    """
    prov = provenance_dict or {}
    return ",".join(sorted(prov.get("releasable_to") or []))


def aggregate_class_from(provenance_dict: dict | None,
                         handler_label: str = "aggregate") -> dict[str, Any] | None:
    """The class columns of a region rollup row, or None when it has no class.

    Nation mode (no provenance.label): exactly the old columns,
    `releasability_class` from aggregate_partition_key plus
    aggregate_releasability_from. No label columns.

    Label mode (an `lk2:` key): the class IS the label key. The aggregator
    sends one row per label class, and two of them, "ATL, no holder" and
    "ATL, H1", can have the same releasable_to. The sorted releasable_to
    would give both the same class and they would overwrite each other. The
    key tells them apart, so it goes in `releasability_class`; the row also
    carries label_key and label (from label_from). The projector never
    computes or checks a key; the store does.

    Any other key (`refused:...`, `lk1:...`) gives None and a count under
    `handler_label`. A class row cannot be keyed without its lk2 key, and
    writing it under the nation class would put it over the real nation
    partial."""
    prov = provenance_dict if isinstance(provenance_dict, dict) else {}
    label = prov.get("label")
    key = label.get("key") if isinstance(label, dict) else None
    if not isinstance(key, str) or not key:
        return {"releasability_class": aggregate_partition_key(prov),
                **aggregate_releasability_from(prov)}
    # Decided from the key before label_from runs, so a refused stamp is
    # counted once, here, and not also under "label_from".
    if key.startswith("refused:"):
        refuse_row(handler_label, "rollup_label_refused")
        return None
    if not key.startswith("lk2:"):
        refuse_row(handler_label, "rollup_label_not_lk2")
        return None
    return {"releasability_class": key,
            **aggregate_releasability_from(prov),
            **label_from(prov)}


def resolve_origin_or_derive(
    provenance_dict: dict | None,
    asset_id: str,
    handler_label: str,
    *,
    asset_lat: float | None = None,
    asset_lon: float | None = None,
) -> dict[str, str]:
    """For customer-feed paths whose wire shape carries no edge_id.

    Provenance first, always: if the message DOES carry edge_id/region_id
    (the DIS path stamps them upstream), pass them through unchanged and
    never consult the strategy below. Only when provenance has no edge
    does this derive one via the configured edge_assignment strategy
    (nearest_fob, static -- i.e. static_map --, chain, …); see
    src/edge_assignment.py. Falls back to the configured last-resort
    (typically edge-unspecified / region-unspecified) when the strategy
    has nothing to go on.

    Distinct from resolve_provenance_from_dict — that one assumes the
    emitter SHOULD have stamped edge_id (cm-service, fusion) and WARNs
    when it didn't. Here the absence is expected (customer assets) and
    the strategy is the routine path, not a fallback warning."""
    msg_edge = (provenance_dict or {}).get("edge_id") or ""
    msg_region = (provenance_dict or {}).get("region_id") or ""
    if msg_edge and msg_region:
        return {"edge_id": msg_edge, "region_id": msg_region}
    # Import inside the function to avoid an import-order coupling — the
    # singleton is installed by main.py at startup, after handlers are
    # already imported.
    from edge_assignment import resolve_for
    assignment = resolve_for(asset_id, asset_lat, asset_lon, handler_label)
    return {"edge_id": assignment.edge_id, "region_id": assignment.region_id}
