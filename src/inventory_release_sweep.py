"""Held inventory row release sweep.

With PROJECTOR_INVENTORY_LABEL_FROM_RECORD on, an inventory row whose asset's
record cannot label it is stored hidden (no nation). Once the record carries a
nation, the next envelope for the row labels it; this loop labels it without
waiting for one. Same shape as munition_track_sweep.py: an env-tunable
interval, a fixed-interval loop, and a failure only warns.
"""
from __future__ import annotations

import asyncio
import logging
import os

from metrics import INVENTORY_ROWS_RELEASED
from persistence import PostgresPool

log = logging.getLogger("projector.inventory_release_sweep")

PROJECTOR_INVENTORY_RELEASE_INTERVAL_S = float(
    os.getenv("PROJECTOR_INVENTORY_RELEASE_INTERVAL_S", "30"))

_warned: set[str] = set()


def _warn_once(key: str, fmt: str, *args: object) -> None:
    if key not in _warned:
        _warned.add(key)
        log.warning(fmt + "  (further identical warnings suppressed)", *args)


async def release_pass(pool: PostgresPool) -> int:
    """One pass. Warns on failure and never raises. Returns rows released."""
    try:
        released = await pool.release_held_inventory()
    except Exception as exc:  # noqa: BLE001 - never let the sweep crash
        _warn_once("inventory-release-failed",
                   "inventory release sweep failed: %s", exc)
        return 0
    if released:
        INVENTORY_ROWS_RELEASED.inc(released)
        log.info("inventory release sweep: %d row(s) released", released)
    return released


async def inventory_release_loop(pool: PostgresPool) -> None:
    """Release held inventory rows forever, on this instance's own interval."""
    log.info("inventory release sweep started: interval=%.0fs",
             PROJECTOR_INVENTORY_RELEASE_INTERVAL_S)
    while True:
        await asyncio.sleep(PROJECTOR_INVENTORY_RELEASE_INTERVAL_S)
        await release_pass(pool)
