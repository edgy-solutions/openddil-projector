"""With the link monitor's switch off, the process does not need the link
library. Each case runs in a subprocess where `openddil_link` cannot be
imported."""
from __future__ import annotations

import os
import subprocess
import sys

BLOCK = "import sys; sys.modules['openddil_link'] = None\n"


def _run(code: str, switch: str | None) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env.pop("LINK_MONITOR_ENABLED", None)
    if switch is not None:
        env["LINK_MONITOR_ENABLED"] = switch
    src = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    prelude = BLOCK + f"sys.path[:0] = {sys.path!r}\nsys.path.insert(0, {src!r})\n"
    return subprocess.run([sys.executable, "-c", prelude + code], env=env,
                          capture_output=True, text=True, timeout=120)


def test_switch_off_main_imports_without_the_library():
    r = _run("import main\nassert 'link_monitor' not in sys.modules\nprint('ok')", None)
    assert r.returncode == 0, r.stderr[-800:]
    assert "ok" in r.stdout


def test_switch_on_without_the_library_stops_with_a_clear_line():
    r = _run("import main\nmain._load_link_monitor_loop()", "true")
    assert r.returncode != 0
    for name in ("LINK_MONITOR_ENABLED", "openddil_link", "/contracts-lib"):
        assert name in r.stderr
