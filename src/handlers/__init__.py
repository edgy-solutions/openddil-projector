"""Handler registry.

Each handler module exposes a `handle(key, decoded) -> Write | None`
function. `get_handler` resolves the name from projector_config.yaml to the
function. Adding a topic = a new module here + a config entry.

ONE EXCEPTION: `effector_launch`'s `handle(key, decoded, pool)` is async and
takes the pool directly (config.Mapping mode "custom") — see that module's
docstring and main.py's `ConsumerWorker._persist` dispatch branch for
mode == "custom". `get_handler` resolves it the same way as every other
name; only the CALLING convention differs, at the one call site in main.py.
"""
from __future__ import annotations

from . import (
    asset_correlation,
    asset_declaration,
    asset_fielding,
    asset_element_inventory,
    asset_element_telemetry,
    capability_state,
    cm_state,
    effector_launch,
    failure_episodes,
    failure_episodes_withheld,
    indicators,
    logistics_status,
    munition_track,
    parts_availability,
    region_fleet_summary,
    region_top_factors,
    region_wear_trends,
    tactical_events,
    telemetry_latest,
    telemetry_windows,
)
from .base import Handler

_REGISTRY: dict[str, Handler] = {
    "cm_state": cm_state.handle,
    "logistics_status": logistics_status.handle,
    "telemetry_latest": telemetry_latest.handle,
    "tactical_events": tactical_events.handle,
    "telemetry_windows": telemetry_windows.handle,
    # ADR-0023 Phase 6b §B — regional rollups.
    "region_fleet_summary": region_fleet_summary.handle,
    "region_top_factors":   region_top_factors.handle,
    "region_wear_trends":   region_wear_trends.handle,
    # Recipe v3 Sub-phase E — customer-overlay capability snapshots.
    "capability_state":     capability_state.handle,
    # Phase 9 — openddil-logistics-sim per-element sub-component telemetry.
    "asset_element_telemetry": asset_element_telemetry.handle,
    # 2026-06-30: per-asset per-layer inventory aggregate (sim emits
    # alongside the per-element snapshot; drives maintainer Inventory card).
    "asset_element_inventory": asset_element_inventory.handle,
    # HQ spare-parts stand-in (keyed by site + part, not asset).
    "parts_availability": parts_availability.handle,
    # mode "custom" — owns its own Postgres I/O; see module docstring above.
    "effector_launch": effector_launch.handle,
    # mode "custom" — in-flight munition tracks (ADR-0049); see its docstring.
    "munition_track": munition_track.handle,
    # ADR-0050 declare-and-expect; pure upserts, never pruned.
    "asset_declaration": asset_declaration.handle,
    # ADR-0051 closed failure episodes; mode "custom", first write wins on
    # (episode_id, detected_at), a different body is a counted conflict.
    "failure_episodes": failure_episodes.handle,
    # Refused/withheld failure-episode records kept with their reason; mode
    # "custom", never pruned, operator-only.
    "failure_episodes_withheld": failure_episodes_withheld.handle,
    # ADR-0053 indicators; mode "custom", one row per open-to-close span, a
    # span's count may rise and it may close, nothing else changes. No topic
    # is mapped to it yet.
    "indicators": indicators.handle,
    "asset_correlation": asset_correlation.handle,
    "asset_fielding": asset_fielding.handle,
}


def get_handler(name: str) -> Handler:
    """Resolve a handler name to its function. Raises KeyError if unknown."""
    if name not in _REGISTRY:
        raise KeyError(
            f"unknown handler '{name}' — registered: {sorted(_REGISTRY)}"
        )
    return _REGISTRY[name]


__all__ = ["get_handler", "Handler"]
