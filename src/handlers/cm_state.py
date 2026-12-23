"""Handler: asset-cm-state -> asset_cm_state.

cm-service emits this topic as JSON (json.dumps of its internal payload),
NOT protobuf — confirmed against the running stack in Phase 4a. The JSON
shape differs from the AsMaintainedConfiguration proto in three ways the
handler normalises here:

  * timestamps are `*_ns` integer nanoseconds, not RFC3339 strings
  * enum fields (overall_status, lifecycle, last_alerted_status) are integer
    values, not string names — mapped back to names so the text columns and
    the UI get readable values
  * `manual_discrepancies` is present alongside `discrepancies` (ADR-0009
    keeps them separate); both are stored

Compacted topic, keyed by asset_id -> UPSERT guarded on as_of (a record
with an older as_of does not replace a newer row). Nested lists are stored as
JSONB blobs verbatim.
"""
from __future__ import annotations

import logging
from typing import Any

from persistence import Write

from .base import (now_utc, parse_ns_timestamp, releasability_from,
                   resolve_provenance_from_top_level)

log = logging.getLogger("projector.handler.cm_state")
TABLE = "asset_cm_state"

# Map cm-service's integer enum values back to their proto names. Imported
# best-effort: if the contracts stubs aren't on PYTHONPATH the handler still
# works, it just stores the integer as a string.
try:
    from openddil.configuration.v1 import as_maintained_pb2 as _pb

    _CONFIG_STATUS = _pb.ConfigurationStatus
    _LIFECYCLE = _pb.LifecycleState
except Exception:  # noqa: BLE001 - proto stubs optional at import time
    _CONFIG_STATUS = None
    _LIFECYCLE = None


def _enum_name(enum_type: Any, value: Any, default: str) -> str:
    """Integer enum value -> proto name. Pass-through if already a string;
    fall back to the raw value's string form if the lookup fails."""
    if value is None:
        return default
    if isinstance(value, str):
        return value
    if enum_type is None:
        return str(value)
    try:
        return enum_type.Name(int(value))
    except (ValueError, TypeError):
        return str(value)


def handle(key: str, decoded: dict[str, Any]) -> Write | None:
    asset_id = decoded.get("asset_id") or key
    if not asset_id:
        return None

    # ADR-0023 Phase 6b §A: cm-state is JSON (per ADR-0018) — cm-service
    # stamps edge_id/region_id at the top level of the envelope (not in a
    # nested provenance block). resolve_provenance_from_top_level reads
    # those with rate-limited env-default fallback.
    row = {
        "asset_id": asset_id,
        **resolve_provenance_from_top_level(decoded, asset_id, "cm_state"),
        # ADR-0029 §3. asset-cm-state is JSON, not proto (ADR-0018), and
        # cm-service stamps origin at the TOP LEVEL rather than in a nested
        # provenance block. The labels follow that same shape, so the
        # envelope itself is what carries them — passed to the shared helper
        # so the absence semantics stay identical across all five tables.
        **releasability_from(decoded),
        "baseline_id": decoded.get("baseline_id"),
        "lifecycle": _enum_name(
            _LIFECYCLE, decoded.get("lifecycle"), "LIFECYCLE_UNSPECIFIED"
        ),
        "overall_status": _enum_name(
            _CONFIG_STATUS, decoded.get("overall_status"),
            "CONFIG_STATUS_UNSPECIFIED",
        ),
        "last_alerted_status": (
            _enum_name(_CONFIG_STATUS, decoded["last_alerted_status"], "")
            if decoded.get("last_alerted_status") is not None
            else None
        ),
        "as_of": parse_ns_timestamp(decoded.get("as_of_ns")),
        # Always NULL: the asset's observation clock is the asset's reporting
        # row (telemetry_latest_state.last_sample_at). Old records that still
        # carry last_observed_at_ns are ignored too.
        "last_observed_at": None,
        "installed": decoded.get("installed", []),
        "mod_status": decoded.get("mod_status", []),
        "discrepancies": decoded.get("discrepancies", []),
        "manual_discrepancies": decoded.get("manual_discrepancies", []),
        "updated_at": now_utc(),
    }

    return Write(
        table=TABLE,
        mode="upsert",
        key_columns=["asset_id"],
        row=row,
        # Ordered by the record's as_of (cm-service's analysis time, which
        # rises per asset), not by receive time: a late or replayed older
        # record must not overwrite a newer row. An equal as_of rewrites. A
        # record with no as_of applies only while the stored as_of is also
        # NULL, because NULL <= x is not true in SQL, so it never replaces a
        # dated row. Each such drop is counted in
        # projector_stale_write_dropped_total{table="asset_cm_state"}.
        guard=("as_of",),
        jsonb_columns={
            "installed",
            "mod_status",
            "discrepancies",
            "manual_discrepancies",
        },
    )
