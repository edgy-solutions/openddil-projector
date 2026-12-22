"""Handler: registry-sync -> asset_registry (ADR-0032 part (c), edge consumer).

The hub publishes the asset registry to a compacted topic; each tier keeps a
local copy of the table. Key = asset_id (UTF-8). Value = JSON with `v` (1),
`asset_id`, `edge_id`, `region_id`, `assignment_source`, `assigned_at`
(RFC 3339), `assigned_by`, `observed_edge_id`, `divergent`, `platform_variant`
and `rev` (integer, epoch ms, increasing per key). A null value is a
tombstone: the mapping sets `tombstones: true` and the handler gets
`decoded=None`, which deletes the row.

Upsert keyed on asset_id, guarded on `sync_rev` so an older record replayed
after a newer one changes nothing (an equal rev rewrites: idempotent).

Never written, not even as NULL: `last_observed_at` (observation time is
edge-local) and the label columns (`label_key`, `label`,
`label_declared_under`; a trigger at the edge owns them).

A record with another `v`, an `assignment_source` outside the table's CHECK,
or without `asset_id` / `rev` (or a column the table requires) is refused
through refuse_row and never written.

Not pruned: asset_registry is in config.NEVER_PRUNED_TABLES.
"""
from __future__ import annotations

from typing import Any

from persistence import Write

from .base import parse_timestamp, refuse_row

TABLE = "asset_registry"
LABEL = "asset_registry_sync"
VERSION = 1
# The CHECK on asset_registry.assignment_source in the stack's migrations.
ASSIGNMENT_SOURCES = frozenset({"static", "connection", "position", "unspecified"})


def _text(v: Any) -> bool:
    return isinstance(v, str) and v.strip() != ""


def _int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def handle(key: str, decoded: dict[str, Any] | None) -> Write | None:
    if decoded is None:
        if not key:
            refuse_row(LABEL, "missing_key", "tombstone without a key")
            return None
        return Write(table=TABLE, mode="delete", key_columns=["asset_id"],
                     row={"asset_id": key})
    if not isinstance(decoded, dict):
        refuse_row(LABEL, "bad_record", f"type={type(decoded).__name__}")
        return None
    v = decoded.get("v")
    if not _int(v) or v != VERSION:
        refuse_row(LABEL, "bad_version", f"v={v!r}")
        return None
    asset_id = decoded.get("asset_id")
    if not _text(asset_id):
        refuse_row(LABEL, "missing_field", f"asset_id={asset_id!r}")
        return None
    rev = decoded.get("rev")
    if not _int(rev):
        refuse_row(LABEL, "missing_field", f"rev={rev!r} asset_id={asset_id}")
        return None
    source = decoded.get("assignment_source")
    if source not in ASSIGNMENT_SOURCES:
        refuse_row(LABEL, "bad_assignment_source",
                   f"assignment_source={source!r} asset_id={asset_id}")
        return None
    for col in ("edge_id", "region_id"):  # NOT NULL in the table
        if not _text(decoded.get(col)):
            refuse_row(LABEL, "missing_field",
                       f"{col}={decoded.get(col)!r} asset_id={asset_id}")
            return None
    assigned_at = parse_timestamp(decoded.get("assigned_at"))
    if assigned_at is None:
        refuse_row(LABEL, "bad_timestamp",
                   f"assigned_at={decoded.get('assigned_at')!r} "
                   f"asset_id={asset_id}")
        return None
    row: dict[str, Any] = {
        "asset_id": asset_id,
        "edge_id": decoded["edge_id"],
        "region_id": decoded["region_id"],
        "assignment_source": source,
        "assigned_at": assigned_at,
        "assigned_by": decoded.get("assigned_by"),
        "observed_edge_id": decoded.get("observed_edge_id"),
        "divergent": bool(decoded.get("divergent", False)),
        "platform_variant": decoded.get("platform_variant") or "",  # NOT NULL DEFAULT ''
        "sync_rev": rev,
    }
    return Write(table=TABLE, mode="upsert", key_columns=["asset_id"],
                 row=row, guard=("sync_rev",))
