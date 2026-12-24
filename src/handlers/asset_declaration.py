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

`serial` and `baseline_id` of null / "" / "none" are stored as NULL.
Not pruned: the table has no asset_ttl_hours entry.
"""
from __future__ import annotations

import os
from typing import Any

from persistence import Write

from .base import now_utc, parse_timestamp, refuse_row, value_shape

TABLE = "asset_declaration"
LABEL = "asset_declaration"
# Read once at import, like the other env settings in handlers/base.py.
DECLARATION_DIMS = os.getenv("PROJECTOR_DECLARATION_DIMS", "") == "1"
SOURCES = ("declare", "expect-confirm")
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
            refuse_row(label, "missing_field",
                       f"{col}: expected a non-empty string, "
                       f"got {value_shape(decoded.get(col))}")
            return None
    if decoded.get("source") not in SOURCES:
        refuse_row(label, "bad_source",
                   f"source: expected a known source word, "
                   f"got {value_shape(decoded.get('source'))}")
        return None
    declared_at = parse_timestamp(decoded.get("declared_at"))
    if declared_at is None:
        refuse_row(label, "bad_declared_at",
                   f"declared_at: expected a timestamp, "
                   f"got {value_shape(decoded.get('declared_at'))}")
        return None
    releasable = decoded.get("releasable_to") or []
    if not isinstance(releasable, list):
        refuse_row(label, "bad_releasable_to",
                   f"releasable_to: expected a list, "
                   f"got {value_shape(releasable)}")
        return None
    return declared_at, [str(r) for r in releasable]


def _checked_dims(decoded: dict[str, Any], label: str):
    """(ok, dims). dims is None when absent; ok False after refusing. The
    detail names neither keys nor values."""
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
            refuse_row(label, "bad_dims",
                       "dims: expected each value to be a string or a list "
                       f"of strings, got {value_shape(value)} under a key "
                       f"that is {value_shape(name)}")
            return False, None
    return True, dims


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
        row["declared_under"] = none_if_unset(decoded.get("declared_under"))
    return Write(table=TABLE, mode="upsert",
                 key_columns=["asset_id"], row=row,
                 jsonb_columns={"dims"} if DECLARATION_DIMS else set())
