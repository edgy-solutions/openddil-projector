"""With the link monitor's switch off, the process does not need the link
library. Each case runs in a subprocess where `openddil_link` cannot be
imported."""
from __future__ import annotations

import os
import subprocess
import sys

BLOCK = "import sys; sys.modules['openddil_link'] = None\n"


def _run(code: str, switch: str | None, block: bool = True,
         extra_env: dict | None = None) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env.pop("LINK_MONITOR_ENABLED", None)
    if switch is not None:
        env["LINK_MONITOR_ENABLED"] = switch
    env.update(extra_env or {})
    src = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    prelude = ((BLOCK if block else "import sys\n")
               + f"sys.path[:0] = {sys.path!r}\nsys.path.insert(0, {src!r})\n")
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


def _run_with_library(code: str, extra_env: dict) -> subprocess.CompletedProcess:
    """Like _run with the switch on, but the library can be imported."""
    return _run(code, "true", block=False, extra_env=extra_env)


def test_refused_setting_does_not_end_the_process_and_sets_the_gauge():
    r = _run_with_library(
        "import main, metrics\n"
        "r = main._load_link_monitor_loop()\n"
        "assert r is None\n"
        "assert metrics.LINK_MONITOR_SETTING_REFUSED._value.get() == 1\n"
        "print('ok')",
        {"LINK_LOSS_WINDOW": "0"})
    assert r.returncode == 0, r.stderr[-800:]
    assert "ok" in r.stdout
    for name in ("LINK_LOSS_WINDOW", "LINK_MONITOR_ENABLED"):
        assert name in r.stderr
    assert "Traceback" not in r.stderr


def test_non_numeric_setting_is_named_but_not_echoed():
    r = _run_with_library(
        "import main\nassert main._load_link_monitor_loop() is None\nprint('ok')",
        {"LINK_STATUS_HEARTBEAT_S": "abcxyz"})
    assert r.returncode == 0, r.stderr[-800:]
    out = r.stdout + r.stderr
    assert "LINK_STATUS_HEARTBEAT_S" in out
    assert "a number of 0 or more" in out
    assert "abcxyz" not in out
    assert "Traceback" not in out
