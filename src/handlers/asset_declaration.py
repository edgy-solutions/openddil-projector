"""Handler: asset-declarations -> asset_declaration (ADR-0050 section 2).

Pure handler, `handle(key, decoded) -> Write | None`. Upsert keyed by
asset_id: one declaration row per asset, the latest record wins.

Wire shape (JSON): `asset_id`, `serial` (or null), `unit`,
`originator_nation`, `releasable_to` [..], `baseline_id` (or null),
`declared_by`, `declared_at` (RFC3339), `source` ("declare" |
"expect-confirm"), `edge_id`, `region_id` (or null), `owning_tier`.

With PROJECTOR_DECLARATION_DIMS=1 (default off) two more optional members
are carried: `dims` (object, no `nation` key, each value a string or a list
of strings; stored as jsonb, absent -> NULL, never []) and `declared_under`
(string, absent/empty -> NULL). Lists are stored as given; the door sorts.
With the gate off the row has neither key.

The gate also carries an optional `authority`: an object mapping a dimension
key (non-empty string) to "holder" or "central", who had the authority to
widen that dimension. It applies to every allowed source. Absent, null or {}
-> NULL (a newer record without it clears a stored one); stored as jsonb.
Anything else (not an object, an empty or non-string key, a value other than
the two) is refused as bad_authority, naming only the field. With the gate
off the row has no `authority` key.

`serial` and `baseline_id` of null / "" / "none" are stored as NULL.
Gate on, `source` may also be "amend-dims": a full declaration record plus
`reason` (non-empty string, required, else missing_field naming only the
field). The Write is the same upsert; with the gate on every Write carries
archive_to="asset_declaration_history". With the gate on, a record whose
declared_at is strictly newer than the stored row's copies that row to the
history and replaces it; a record that is not newer (same or older) leaves
the stored row alone, writes no history row, and is counted in
`projector_declaration_not_newer_dropped_total`. With the gate off there is
no guard. `reason` is stored in amend_reason (the amend's reason, else NULL).

Not pruned: the table has no asset_ttl_hours entry.
"""
from __future__ import annotations

import os
from typing import Any

from persistence import Write

from .base import now_utc, parse_timestamp, refuse_row

TABLE = "asset_declaration"
LABEL = "asset_declaration"
# Read once at import, like the other env settings in handlers/base.py.
DECLARATION_DIMS = os.getenv("PROJECTOR_DECLARATION_DIMS", "") == "1"
SOURCES = ("declare", "expect-confirm")
AMEND_SOURCE = "amend-dims"
HISTORY_TABLE = "asset_declaration_history"
_REQUIRED = ("asset_id", "unit", "originator_nation", "declared_by",
             "edge_id", "owning_tier")


def none_if_unset(value: Any) -> str | None:
    """null / "" / "none" (any case, padded) -> None; otherwise the string."""
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text or text.lower() == "none":
        return None
    return text


def _nonempty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def validate_declaration(decoded: dict[str, Any], label: str):
    """Shared by the declaration and correlation handlers. Returns
    (declared_at, releasable_to) or None after refusing the record."""
    for col in _REQUIRED:
        if not _nonempty_str(decoded.get(col)):
            refuse_row(label, "missing_field", f"{col}={decoded.get(col)!r}")
            return None
    allowed = SOURCES + (AMEND_SOURCE,) if DECLARATION_DIMS else SOURCES
    if decoded.get("source") not in allowed:
        refuse_row(label, "bad_source", f"source={decoded.get('source')!r}")
        return None
    declared_at = parse_timestamp(decoded.get("declared_at"))
    if declared_at is None:
        refuse_row(label, "bad_declared_at",
                   f"declared_at={decoded.get('declared_at')!r}")
        return None
    releasable = decoded.get("releasable_to") or []
    if not isinstance(releasable, list):
        refuse_row(label, "bad_releasable_to", f"releasable_to={releasable!r}")
        return None
    return declared_at, [str(r) for r in releasable]


def _checked_dims(decoded: dict[str, Any], label: str):
    """(ok, dims). dims is None when absent; ok False after refusing. The
    detail names offending keys only, never values."""
    dims = decoded.get("dims")
    if dims is None:
        return True, None
    if not isinstance(dims, dict):
        refuse_row(label, "bad_dims", "dims is not an object")
        return False, None
    if "nation" in dims:
        refuse_row(label, "bad_dims", "dims carries key 'nation'")
        return False, None
    for name, value in dims.items():
        ok = isinstance(value, str) or (
            isinstance(value, list) and all(isinstance(v, str) for v in value))
        if not ok:
            refuse_row(label, "bad_dims", f"dims key {name!r} not str/list[str]")
            return False, None
    return True, dims


_AUTHORITY_VALUES = ("holder", "central")


def _checked_authority(decoded: dict[str, Any], label: str):
    """(ok, authority). authority is None when absent, null or {}; ok False
    after refusing. The detail names the field and the type, never a value."""
    authority = decoded.get("authority")
    if authority is None:
        return True, None
    if not isinstance(authority, dict):
        refuse_row(label, "bad_authority",
                   f"authority is {type(authority).__name__}, not an object")
        return False, None
    for name, value in authority.items():
        if not _nonempty_str(name) or value not in _AUTHORITY_VALUES \
                or not isinstance(value, str):
            refuse_row(label, "bad_authority",
                       "authority has a bad key or value")
            return False, None
    return True, authority or None


def handle(key: str, decoded: dict[str, Any]) -> Write | None:
    checked = validate_declaration(decoded, LABEL)
    if checked is None:
        return None
    declared_at, releasable = checked
    row: dict[str, Any] = {
        "asset_id": decoded["asset_id"],
        "serial": none_if_unset(decoded.get("serial")),
        "unit": decoded["unit"],
        "originator_nation": decoded["originator_nation"],
        "releasable_to": releasable,
        "baseline_id": none_if_unset(decoded.get("baseline_id")),
        "declared_by": decoded["declared_by"],
        "declared_at": declared_at,
        "source": decoded["source"],
        "edge_id": decoded["edge_id"],
        "region_id": none_if_unset(decoded.get("region_id")),
        "owning_tier": decoded["owning_tier"],
        "updated_at": now_utc(),
    }
    if DECLARATION_DIMS:
        ok, dims = _checked_dims(decoded, LABEL)
        if not ok:
            return None
        # NULL, never {} or []: an absent dimension is not an empty one, and
        # a redeclaration without dims must overwrite (not keep) stale dims.
        row["dims"] = dims
        ok, authority = _checked_authority(decoded, LABEL)
        if not ok:
            return None
        row["authority"] = authority
        row["declared_under"] = none_if_unset(decoded.get("declared_under"))
        reason = None
        if decoded["source"] == AMEND_SOURCE:
            reason = decoded.get("reason")
            if not _nonempty_str(reason):
                refuse_row(LABEL, "missing_field", "reason")
                return None
        row["amend_reason"] = reason
    return Write(table=TABLE, mode="upsert",
                 key_columns=["asset_id"], row=row,
                 jsonb_columns={"dims", "authority"} if DECLARATION_DIMS else set(),
                 archive_to=HISTORY_TABLE if DECLARATION_DIMS else None)
