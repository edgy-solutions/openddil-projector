"""Handler: site-declarations -> site_declaration (ADR-0055 section 1a).

Pure handler, `handle(key, decoded) -> Write | None`. Upsert keyed by
declaration_id: one row per declaration, the latest record wins. A withdrawal
is a full record with the same id and `status: withdrawn`, so the row stays.

Wire shape (JSON): `declaration_id`, `kind` ("site" | "rule" | "exemption"),
`status` ("active" | "withdrawn"), `declared_by`, `declared_at` (RFC3339),
`declared_role`, `reason`, `supersedes` (or null), `edge_id`, `region_id` (or
null), `owning_tier`, and by kind:
  site, rule   `scope` {kind, id, records [..]}, `labels` {originator_nation,
               releasable_to [..], dims (optional)}, `declared_under` with dims
  rule         `match`, an object. Stored as given; the door parsed it.
  exemption    `asset_id`, and no scope, labels, match or declared_under.

A missing releasable_to is refused, never read as []. `dims` absent is stored
as NULL, never {}. No refusal names a value of labels or match.

The mapping is loaded only with PROJECTOR_SITE_DECLARATIONS=1
(projector_config.yaml, enabled_by_env). Not pruned.
"""
from __future__ import annotations

from typing import Any

from persistence import Write

from .asset_declaration import _checked_dims, _nonempty_str, none_if_unset
from .base import now_utc, parse_timestamp, refuse_row

TABLE = "site_declaration"
LABEL = "site_declaration"
KINDS = ("site", "rule", "exemption")
STATUSES = ("active", "withdrawn")
SCOPE_KINDS = ("edge", "tier", "logistics-site")
RECORDS = ("entity", "logistics", "spares")
_REQUIRED = ("declaration_id", "declared_by", "declared_role", "reason",
             "edge_id", "owning_tier")


def _refuse(reason: str, detail: str) -> None:
    refuse_row(LABEL, reason, detail)


def _exemption(decoded: dict[str, Any]) -> dict[str, Any] | None:
    if not _nonempty_str(decoded.get("asset_id")):
        return _refuse("missing_field", "asset_id")
    for name in ("scope", "labels", "match", "declared_under"):
        if decoded.get(name) is not None:
            return _refuse("not_for_kind", f"exemption with {name}")
    return {"asset_id": decoded["asset_id"]}


def _labelled(decoded: dict[str, Any], kind: str) -> dict[str, Any] | None:
    if decoded.get("asset_id") is not None:
        return _refuse("not_for_kind", f"{kind} with asset_id")
    match = decoded.get("match")
    if kind == "rule" and not (isinstance(match, dict) and match):
        return _refuse("bad_match", "rule without a match object")
    if kind == "site" and match is not None:
        return _refuse("not_for_kind", "site with match")

    scope = decoded.get("scope")
    if not isinstance(scope, dict) or scope.get("kind") not in SCOPE_KINDS \
            or not _nonempty_str(scope.get("id")):
        return _refuse("bad_scope", "scope kind or id")
    records = scope.get("records")
    if not isinstance(records, list) or not records \
            or any(r not in RECORDS for r in records):
        return _refuse("bad_records", "scope.records")

    labels = decoded.get("labels")
    if not isinstance(labels, dict) or not _nonempty_str(labels.get("originator_nation")):
        return _refuse("missing_field", "labels.originator_nation")
    releasable = labels.get("releasable_to")
    if not isinstance(releasable, list) or not all(isinstance(r, str) for r in releasable):
        return _refuse("bad_releasable_to", "labels.releasable_to is not a list of strings")
    ok, dims = _checked_dims(labels, LABEL)
    if not ok:
        return None
    declared_under = none_if_unset(decoded.get("declared_under"))
    if dims is not None and declared_under is None:
        return _refuse("missing_field", "declared_under")
    return {
        "scope_kind": scope["kind"],
        "scope_id": scope["id"],
        "records": records,
        "match": match,
        "originator_nation": labels["originator_nation"],
        "releasable_to": releasable,
        "dims": dims,
        "declared_under": declared_under,
    }


def handle(key: str, decoded: dict[str, Any]) -> Write | None:
    for col in _REQUIRED:
        if not _nonempty_str(decoded.get(col)):
            return _refuse("missing_field", col)
    kind = decoded.get("kind")
    if kind not in KINDS:
        return _refuse("bad_kind", "kind")
    if decoded.get("status") not in STATUSES:
        return _refuse("bad_status", "status")
    declared_at = parse_timestamp(decoded.get("declared_at"))
    if declared_at is None:
        return _refuse("bad_declared_at", "declared_at")
    part = _exemption(decoded) if kind == "exemption" else _labelled(decoded, kind)
    if part is None:
        return None
    # Every column is in every row, so a later record of the same id leaves no
    # value of the one before it.
    row: dict[str, Any] = {
        "declaration_id": decoded["declaration_id"],
        "kind": kind,
        "scope_kind": None, "scope_id": None, "records": None, "match": None,
        "asset_id": None, "originator_nation": None, "releasable_to": None,
        "dims": None, "declared_under": None,
        "declared_by": decoded["declared_by"],
        "declared_at": declared_at,
        "declared_role": decoded["declared_role"],
        "reason": decoded["reason"],
        "status": decoded["status"],
        "supersedes": none_if_unset(decoded.get("supersedes")),
        "edge_id": decoded["edge_id"],
        "region_id": none_if_unset(decoded.get("region_id")),
        "owning_tier": decoded["owning_tier"],
        "updated_at": now_utc(),
    }
    row.update(part)
    return Write(table=TABLE, mode="upsert", key_columns=["declaration_id"],
                 row=row, jsonb_columns={"match", "dims"})
