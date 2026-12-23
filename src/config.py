"""Config loading for the projector.

`projector_config.yaml` is the source of truth for the topic->table mapping.
This module loads it into typed objects and is re-invoked on SIGHUP.
"""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from edge_assignment import load_yaml_no_duplicate_keys

DEFAULT_CONFIG_PATH = "/app/src/config/projector_config.yaml"

# Durable records: never pruned, by code. A mapping on one of these tables
# takes no TTL from the PROJECTOR_ASSET_TTL_HOURS override, a yaml
# asset_ttl_hours on it is a load error, and build_prune_targets (main.py)
# never returns it. Why each is here:
#   failure_episodes          ADR-0051: closed episodes are history, first write wins
#   failure_episodes_withheld ADR-0051: refused records kept with their reason
#   effector_launch           running SUM must never decrease (the launch record)
#   effector_resupply         running SUM must never decrease (the resupply ledger)
#   munition_track            ADR-0049: munition track records
#   asset_declaration         ADR-0050: declare-and-expect, declared assets
#   asset_correlation         ADR-0050: declare-and-expect, correlations
#   asset_fielding            ADR-0050: declare-and-expect, fielding
#   asset_declaration_history replaced declarations (no mapping; written by
#                             the asset_declaration upsert, never pruned)
#   site_declaration          ADR-0055: site declarations, withdrawn ones too
# NOT here, on purpose: parts_availability and the region_* rollups are
# refreshed tables (each write replaces the last), not records.
NEVER_PRUNED_TABLES = frozenset({
    "failure_episodes",
    "failure_episodes_withheld",
    "effector_launch",
    "effector_resupply",
    "munition_track",
    "asset_declaration",
    "asset_correlation",
    "asset_fielding",
    "asset_declaration_history",
    "site_declaration",
})


@dataclass(frozen=True)
class Mapping:
    topic: str
    handler: str
    table: str
    consumer_group: str
    decode_as: str
    # "upsert" (compacted topic -> UPSERT by key_columns), "append" (event
    # stream -> INSERT, with retention_hours pruning), or "custom" (the
    # handler owns its own Postgres I/O — called as
    # `await handler(key, decoded, pool)` instead of returning a Write; see
    # handlers/effector_launch.py, the one user of it). "custom" mappings
    # are excluded from build_prune_targets automatically (its mode filter
    # only matches "append"/retention_hours or "upsert"/asset_ttl_hours) and
    # from _coalesce's upsert-only dedup — every message is processed.
    mode: str
    # Append-mode only: drop rows older than this many hours (the
    # tactical_events 24h rolling window). Hourly cleanup loop runs
    # the DELETE; key column is "time".
    retention_hours: int | None = None
    # Upsert-mode only: drop rows whose updated_at is older than this
    # many hours. Bounds postgres growth across long-running demos
    # where the upsert tables would otherwise accumulate every
    # asset_id ever seen across sim sessions. None = no TTL (the
    # rollup tables are aggregates and shouldn't be aged out by
    # asset turnover). Same hourly cleanup loop handles both modes.
    # float, not int: a compose run exercising ADR-0044's terminal-status
    # prune gate needs a TTL of minutes, not hours (e.g. 0.01h ~= 36s), and
    # 0 must keep meaning "disabled" for both types.
    asset_ttl_hours: float | None = None


@dataclass
class Settings:
    rate_limit_per_sec: int = 10
    postgres_retry_base_seconds: float = 0.5
    postgres_retry_max_seconds: float = 30.0


@dataclass
class Config:
    mappings: list[Mapping] = field(default_factory=list)
    settings: Settings = field(default_factory=Settings)
    # Raw `edge_assignment` block from the YAML, consumed by
    # src/edge_assignment.py's `configure_from_config`. Kept as a dict here so
    # registering a new strategy doesn't require touching this typed Config.
    edge_assignment: dict[str, Any] = field(default_factory=dict)

    def mapping_by_topic(self) -> dict[str, Mapping]:
        return {m.topic: m for m in self.mappings}


log = logging.getLogger("projector.config")

# Gate values already reported, so a config reload does not repeat the line.
_gate_warned: set[tuple[str, str]] = set()


def _gate_open(gate: str) -> bool:
    """True when the env var `gate` is exactly "1". A value that is set but
    is not "1" leaves the mapping off and logs one WARNING (naming the
    variable and the accepted value, and at most 40 characters of the
    value), so a deployment that thinks it is on can see that it is not."""
    value = os.getenv(gate, "")
    if value == "1":
        return True
    if value != "" and (gate, value) not in _gate_warned:
        _gate_warned.add((gate, value))
        log.warning("%s is set to %r, which is not recognised; the only "
                    "accepted value is '1', so the mapping stays off",
                    gate, value[:40])
    return False


def _config_path() -> Path:
    return Path(os.getenv("PROJECTOR_CONFIG", DEFAULT_CONFIG_PATH))


def load_config(path: Path | None = None) -> Config:
    """Parse projector_config.yaml into a Config. Raises on a malformed file
    (a bad config at startup IS fatal — unlike a bad Kafka message)."""
    cfg_path = path or _config_path()
    raw: dict[str, Any] = load_yaml_no_duplicate_keys(cfg_path.read_text(encoding="utf-8"))

    mappings: list[Mapping] = []
    # Single-knob override: PROJECTOR_ASSET_TTL_HOURS forces every
    # upsert mapping's asset_ttl_hours to this value (env > yaml).
    # Lets an operator dial the TTL up/down for a particular cluster
    # without editing yaml mounted from a ConfigMap. 0 disables the
    # TTL for ALL upsert mappings (escape hatch). Empty string / unset
    # = honor whatever the yaml specifies per mapping.
    env_ttl_raw = os.getenv("PROJECTOR_ASSET_TTL_HOURS", "").strip()
    env_ttl_override: float | None
    if env_ttl_raw == "":
        env_ttl_override = None
    else:
        # float, not int (see Mapping.asset_ttl_hours) — a compose run can
        # set e.g. PROJECTOR_ASSET_TTL_HOURS=0.01 to exercise the prune loop
        # in seconds instead of waiting out a real TTL_HOURS=24.
        env_ttl_override = float(env_ttl_raw)  # may be 0 (= disable)

    for entry in raw.get("mappings", []):
        mode = entry.get("mode", "upsert")
        asset_ttl = entry.get("asset_ttl_hours")
        # asset_element_telemetry's handler takes (key, decoded, pool) and
        # its element rows are pruned only through the per-asset row's TTL.
        # Under upsert it is called with two args (every snapshot raises),
        # and without a TTL the prune never runs: refuse at load.
        if entry["handler"] == "asset_element_telemetry" and not (
            mode == "custom" and asset_ttl and float(asset_ttl) > 0
        ):
            raise ValueError(
                f"mapping for topic {entry['topic']!r}: handler "
                "asset_element_telemetry requires mode: custom and a "
                f"positive asset_ttl_hours (got mode={mode!r}, "
                f"asset_ttl_hours={asset_ttl!r})"
            )
        if entry["table"] in NEVER_PRUNED_TABLES and asset_ttl is not None:
            raise ValueError(
                f"mapping for topic {entry['topic']!r}: table "
                f"{entry['table']!r} is a durable record and is never "
                f"pruned; asset_ttl_hours={asset_ttl!r} is not allowed"
            )
        # A custom mapping that declares its own asset_ttl_hours is pruned
        # like an upsert one (asset_element_telemetry); other custom
        # mappings never take a TTL from the env.
        if ((mode == "upsert" or (mode == "custom" and asset_ttl))
                and entry["table"] not in NEVER_PRUNED_TABLES
                and env_ttl_override is not None):
            # 0 disables; positive value overrides whatever yaml said.
            asset_ttl = env_ttl_override if env_ttl_override > 0 else None
        # A mapping whose topic is new can name the env var that turns it on.
        # Without "1" there it is not loaded, so nothing subscribes to a topic
        # the deployment has not created. The checks above still apply.
        gate = entry.get("enabled_by_env")
        if gate is not None and not _gate_open(gate):
            continue
        mappings.append(
            Mapping(
                topic=entry["topic"],
                handler=entry["handler"],
                table=entry["table"],
                consumer_group=entry["consumer_group"],
                decode_as=entry["decode_as"],
                mode=mode,
                retention_hours=entry.get("retention_hours"),
                asset_ttl_hours=asset_ttl,
            )
        )

    s = raw.get("settings", {}) or {}
    settings = Settings(
        rate_limit_per_sec=int(
            os.getenv("RATE_LIMIT_PER_SEC", s.get("rate_limit_per_sec", 10))
        ),
        postgres_retry_base_seconds=float(
            s.get("postgres_retry_base_seconds", 0.5)
        ),
        postgres_retry_max_seconds=float(
            s.get("postgres_retry_max_seconds", 30.0)
        ),
    )
    edge_assignment = raw.get("edge_assignment") or {}

    # Overlay-supplied edge assignment. A deployment overlay can point this
    # at a separate file (typically a ConfigMap mount) so customer-specific
    # FOB lists and asset_id mappings live OUTSIDE the OSS config. When the
    # env var is set and the file exists, its contents REPLACE the main
    # config's edge_assignment block. Both shapes are accepted: a top-level
    # `edge_assignment:` wrapper, or the block's contents at the top level.
    override_path = os.getenv("EDGE_ASSIGNMENT_CONFIG")
    if override_path:
        override_file = Path(override_path)
        if override_file.is_file():
            override_raw = (
                load_yaml_no_duplicate_keys(override_file.read_text(encoding="utf-8")) or {}
            )
            edge_assignment = override_raw.get("edge_assignment", override_raw)

    return Config(mappings=mappings, settings=settings, edge_assignment=edge_assignment)
