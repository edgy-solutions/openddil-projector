"""Handler: region-top-factors -> region_top_factors.

Decodes openddil.regional.v1.RegionTopFactors. Compacted topic, keyed by
region_id -> UPSERT. ADR-0023 Phase 6b §B.

The `factors` JSONB column receives the wire-message's repeated
FactorCount field as-is — a sorted-DESC-by-count array of
{factor_id, count, severity_breakdown} entries. The UI consumes the
JSON directly to render the stacked-bar per factor; the projector does
no per-entry normalization.

Empty `factors` arrays do NOT land — faust-regional's aggregator skips
emission entirely under cold start (no constraining factors seen yet),
and on a steady-state region with zero factors above OK the array would
be empty. Either way, no row written until there's something to show.
"""
from __future__ import annotations

from typing import Any

from persistence import Write

from .base import (aggregate_class_from,
                    now_utc, parse_timestamp)

TABLE = "region_top_factors"


def handle(key: str, decoded: dict[str, Any]) -> Write | None:
    region_id = decoded.get("region_id") or key
    if not region_id:
        return None

    factors = decoded.get("factors") or []

    cls = aggregate_class_from(decoded.get("provenance"), "region_top_factors")
    if cls is None:
        return None

    row = {
        "region_id":   region_id,
        "factors":     factors,
        "observed_at": parse_timestamp(decoded.get("observed_at")),
        "updated_at":  now_utc(),
        # The intersection the aggregator composed. Written even when EMPTY:
        # labelled-and-releasable-to-nobody is an answer, unlabelled is not.
        # One partial per releasability class; the class joins the key so
        # the classes upsert alongside each other rather than over one
        # another. In label mode the class is the label key. See
        # aggregate_class_from.
        **cls,
    }

    return Write(
        table=TABLE,
        mode="upsert",
        key_columns=["region_id", "releasability_class"],
        row=row,
        jsonb_columns={"factors"},
    )
