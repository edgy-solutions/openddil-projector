"""Count latest-state sample writes whose sample time went backwards.

The latest-state table is written by an upsert that overwrites every
non-key column, so a sample older than the one already written for an asset
silently replaces the newer one. This module only counts that. It changes no
write, logs nothing and raises nothing.

After each successful write of a sample row to the latest-state table, the
row's sample time is compared with the sample time of the last sample row
this process wrote for the same asset, and one outcome is counted:

  newer           the sample time is later than the last one written
  equal           the same instant
  older           earlier than the last one written
  nothing_stored  no earlier sample for the asset, or the stored one is none
  no_sample_time  the row carries no sample time
  table_full      the asset is new and the map is at its fixed size
  error           the write or its values could not be compared

The comparison is with the last sample written, not a high-water mark:
samples at t=10, 5, 7 count nothing_stored, older, newer.

Limits:
  - The map is in memory and is empty after a restart.
  - A message dropped by batch coalescing is never written, so never compared.
  - An asset removed from the store stays in the map.
  - Another replica's writes are not seen.
  - The counter does not say which asset.
"""
from __future__ import annotations

from datetime import datetime

from metrics import TIME_REGRESSION_SAMPLES

TABLE = "telemetry_latest_state"
MAX_ASSETS = 65536

# asset id -> last_sample_at of the last sample row this process wrote for it
_last_written: dict[str, datetime | None] = {}


def _count(outcome: str) -> None:
    TIME_REGRESSION_SAMPLES.labels(outcome=outcome).inc()


def note_written(write) -> None:
    """Compare a just-written sample row with the last one written for the
    asset and count the outcome. Never raises, never logs."""
    try:
        _note(write)
    except Exception:  # noqa: BLE001 - counting must never disturb a write
        try:
            _count("error")
        except Exception:  # noqa: BLE001
            pass


def _note(write) -> None:
    if write.table != TABLE or write.mode != "upsert":
        return
    row = write.row
    if "last_sample_at" not in row:
        return
    asset_id = row["asset_id"] if "asset_id" in row else None
    incoming = row["last_sample_at"]
    if not isinstance(asset_id, str) or not asset_id:
        _count("error")
        return
    if incoming is not None and not (
            isinstance(incoming, datetime) and incoming.utcoffset() is not None):
        _count("error")
        return

    if asset_id not in _last_written:
        if len(_last_written) >= MAX_ASSETS:
            _count("table_full")
            return
        _last_written[asset_id] = incoming
        _count("no_sample_time" if incoming is None else "nothing_stored")
        return

    stored = _last_written[asset_id]
    if incoming is None:
        outcome = "no_sample_time"
    elif stored is None:
        outcome = "nothing_stored"
    elif incoming < stored:
        outcome = "older"
    elif incoming == stored:
        outcome = "equal"
    else:
        outcome = "newer"
    _last_written[asset_id] = incoming
    _count(outcome)
