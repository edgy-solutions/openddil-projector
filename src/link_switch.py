"""The link monitor's on/off switch, kept apart from `link_monitor` so the
process can read it without importing the link library (`openddil_link`)."""
from __future__ import annotations

import os


def link_monitor_enabled() -> bool:
    return os.getenv("LINK_MONITOR_ENABLED", "false").lower() == "true"
