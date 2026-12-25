"""The undeclared-kind count carries no record text.

An element whose layer name selects no declared deadband is skipped and
counted. The name comes from the record, so it goes nowhere: not into a
counter label, not into a log line, not into anything the module keeps. The
count is one series; the warning comes once per cached asset and gives the
name's type and length only.

Pure tests: the handler against a small fake pool, and the registry's text as
the metrics page would serve it. No container and no port.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone

import pytest
from prometheus_client import REGISTRY, generate_latest

import metrics
from edge_assignment import FallbackAssignment, configure as configure_edge
from handlers import asset_element_telemetry as h

NAME = "openddil_element_undeclared_kind_total"
LOGGER = "projector.element_state"
CFG_JSON = json.dumps({
    "deadbands": {"CHIP": {"temp_c": 2.0, "load_pct": 10.0},
                  "T/R MODULE": {"temp_c": 2.0, "load_pct": 10.0}},
    "bands": {"health": {"limits": [0.3, 0.7], "names": ["red", "amber", "green"],
                         "hysteresis": 0.05}},
    "heartbeat_s": 60,
})
MISSING = object()  # the element carries no layer_name key at all


class FakePool:
    def __init__(self):
        self.rows: list[dict] = []

    async def fetch_asset_labels(self, asset_id):
        return {"originator_nation": "ATL", "releasable_to": ["BDR"]}

    async def fetch_element_state(self, asset_id):
        return []

    async def write_element_state(self, asset_write, rows, *, restamp_labels=None):
        self.rows.extend(rows)


def element(path, layer):
    el = {"element_id": path, "health": 0.9, "temp_c": 50.0, "load_pct": 40.0,
          "tx_active": False, "rx_active": False}
    if layer is not MISSING:
        el["layer_name"] = layer
    return el


def snapshot(layers, asset="A1"):
    return {"asset_id": asset, "platform_variant": "v", "profile_name": "p",
            "observed_at_ns": 1_000_000_000, "operational": {"degraded": False},
            "elements": [element(f"E{i}", layer) for i, layer in enumerate(layers)]}


@pytest.fixture(autouse=True)
def _setup(monkeypatch):
    configure_edge(strategy=lambda ctx: None,
                   fallback=FallbackAssignment("edge-01", "region-01"))
    h.configure(CFG_JSON)
    h.reset_state()
    monkeypatch.setattr(h, "_clock", lambda: 1000.0)
    yield
    h._config = None
    h.reset_state()


async def run(pool, snap):
    await h.handle(snap["asset_id"], snap, pool)


def count() -> float:
    return REGISTRY.get_sample_value(NAME) or 0.0


def page_lines() -> list[str]:
    """The counter's sample lines, as the metrics page serves them."""
    text = generate_latest(REGISTRY).decode()
    return [ln for ln in text.splitlines() if ln.startswith(NAME)]


def warnings(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records
            if r.name == LOGGER and r.levelno == logging.WARNING]


# -- the counter ---------------------------------------------------------------

def test_the_counter_has_no_label():
    assert metrics.ELEMENT_UNDECLARED_KIND._labelnames == ()


async def test_the_metrics_page_holds_one_series_and_no_name():
    await run(FakePool(), snapshot(["CHIP", "ZQNOPE", "ZQOTHER"]))
    lines = page_lines()
    assert len(lines) == 1
    assert lines[0].startswith(NAME + " ")
    assert "{" not in lines[0] and "ZQ" not in lines[0]


async def test_five_thousand_names_in_one_record_add_one_series_and_one_line(caplog):
    before = count()
    names = [f"zq-layer-{i}" for i in range(5000)]
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await run(FakePool(), snapshot(names))
    assert count() == before + 5000
    assert len(page_lines()) == 1
    lines = warnings(caplog)
    assert len(lines) == 1
    assert "zq-layer" not in lines[0]
    assert len(lines[0]) < 400
    assert "5000 element(s) skipped" in lines[0]


async def test_a_very_long_name_reaches_neither_the_page_nor_the_line(caplog):
    before = count()
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await run(FakePool(), snapshot(["zq" * 50_000]))
    assert count() == before + 1
    assert all("zq" not in ln for ln in page_lines())
    lines = warnings(caplog)
    assert len(lines) == 1
    assert "zq" not in lines[0]
    assert len(lines[0]) < 400
    assert "str of length 100000" in lines[0]


async def test_declared_layers_are_written_and_count_nothing(caplog):
    pool = FakePool()
    before = count()
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await run(pool, snapshot(["CHIP", "T/R MODULE"]))
    assert [r["element_path"] for r in pool.rows] == ["E0", "E1"]
    assert count() == before
    assert warnings(caplog) == []


async def test_a_skipped_element_does_not_stop_its_neighbours(caplog):
    pool = FakePool()
    await run(pool, snapshot(["CHIP", "ZQNOPE", {"zq": 1}, MISSING, "T/R MODULE"]))
    assert [r["element_path"] for r in pool.rows] == ["E0", "E4"]


# -- the shape line ----------------------------------------------------------------

SHAPES = [
    (MISSING, (1, 0, 0), "NoneType"),
    (None, (1, 0, 0), "NoneType"),
    ("", (0, 0, 1), "str of length 0"),
    ("ZQNOPE", (0, 0, 1), "str of length 6"),
    ("chip", (0, 0, 1), "str of length 4"),  # the declared name in another case
    (" CHIP", (0, 0, 1), "str of length 5"),
    (7, (0, 1, 0), "int"),
    (0, (0, 1, 0), "int"),
    (1.5, (0, 1, 0), "float"),
    (True, (0, 1, 0), "bool"),
    (False, (0, 1, 0), "bool"),
    (b"CHIP", (0, 1, 0), "bytes of length 4"),
    (["CHIP"], (0, 1, 0), "list of length 1"),
    ([], (0, 1, 0), "list of length 0"),
    ({"zq": "CHIP", "zr": 2}, (0, 1, 0), "dict of length 2"),
    (("CHIP", "CHIP", "CHIP"), (0, 1, 0), "tuple of length 3"),
]
SHAPE_IDS = ["no key", "null", "empty text", "text", "other case", "leading space",
             "int", "zero", "float", "true", "false", "bytes", "list", "empty list",
             "mapping", "tuple"]


@pytest.mark.parametrize("layer, counts, shape", SHAPES, ids=SHAPE_IDS)
async def test_one_skipped_name_is_counted_once_and_told_by_shape(
        caplog, layer, counts, shape):
    before = count()
    pool = FakePool()
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await run(pool, snapshot(["CHIP", layer]))
    assert count() == before + 1
    assert [r["element_path"] for r in pool.rows] == ["E0"]
    lines = warnings(caplog)
    assert len(lines) == 1
    no_name, not_text, not_declared = counts
    assert lines[0] == (
        "asset 'A1': 1 element(s) skipped, no declared deadband for their "
        f"layer name ({no_name} with no name, {not_text} with a name that is "
        f"not text, {not_declared} with a text name that is not declared; the "
        f"first skipped name is {shape}); logged once per cached asset")


async def test_the_three_kinds_in_one_record_are_one_count_and_told_apart(caplog):
    before = count()
    layers = ([MISSING, None] + [7, ["zq"], {"zq": 1}]
              + ["ZQA", "ZQB", "ZQA", ""] + ["CHIP"])
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await run(FakePool(), snapshot(layers))
    assert count() == before + 9
    lines = warnings(caplog)
    assert len(lines) == 1
    assert "9 element(s) skipped" in lines[0]
    assert ("(2 with no name, 3 with a name that is not text, 4 with a text "
            "name that is not declared; the first skipped name is NoneType)") in lines[0]
    assert "ZQ" not in lines[0] and "zq" not in lines[0]


async def test_the_shape_given_is_the_first_skipped_name_in_record_order(caplog):
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await run(FakePool(), snapshot(["CHIP", {"zq": 1, "zr": 2, "zs": 3}, "ZQNOPE", None]))
    assert "the first skipped name is dict of length 3)" in warnings(caplog)[0]


# -- once per cached asset -------------------------------------------------------------

async def test_the_warning_comes_once_per_asset_and_the_count_goes_on(caplog):
    before = count()
    pool = FakePool()
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await run(pool, snapshot(["ZQA"]))
        await run(pool, snapshot(["ZQA"]))
        await run(pool, snapshot(["ZQB", 7, None]))  # other names: still no line
    assert count() == before + 5
    assert len(warnings(caplog)) == 1


async def test_each_asset_gets_its_own_line(caplog):
    pool = FakePool()
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await run(pool, snapshot(["ZQA"], asset="A1"))
        await run(pool, snapshot(["ZQA"], asset="A2"))
        await run(pool, snapshot(["ZQA"], asset="A1"))
        await run(pool, snapshot(["ZQA"], asset="A2"))
    lines = warnings(caplog)
    assert len(lines) == 2
    assert lines[0].startswith("asset 'A1': ") and lines[1].startswith("asset 'A2': ")


async def test_a_clean_first_record_does_not_use_up_the_asset_s_line(caplog):
    pool = FakePool()
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await run(pool, snapshot(["CHIP"]))
        assert warnings(caplog) == []
        await run(pool, snapshot(["CHIP", "ZQA"]))
    assert len(warnings(caplog)) == 1


async def test_an_evicted_asset_is_warned_about_again(caplog):
    pool = FakePool()
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await run(pool, snapshot(["ZQA"]))
        assert h.evict_assets(["A1"]) == 1
        await run(pool, snapshot(["ZQA"]))
    assert len(warnings(caplog)) == 2


async def test_nothing_is_kept_per_name():
    assert not hasattr(h, "_logged_undeclared")
    await run(FakePool(), snapshot([f"zq-layer-{i}" for i in range(500)]))
    assert list(h._assets) == ["A1"]
    held = repr(vars(h._assets["A1"]))
    assert "zq-layer" not in held


# -- the asset id in the line ----------------------------------------------------------

async def test_a_long_asset_id_is_cut_to_64_characters_and_quoted(caplog):
    asset = "zq\n" + "y" * 5000
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await run(FakePool(), snapshot(["ZQA"], asset=asset))
    lines = warnings(caplog)
    assert len(lines) == 1
    assert "\n" not in lines[0]
    assert lines[0].startswith("asset 'zq\\n" + "y" * 61 + "': 1 element(s) skipped")
    assert len(lines[0]) < 400


async def test_an_asset_id_that_is_not_text_is_given_as_text_and_cut(caplog):
    snap = snapshot(["ZQA"])
    snap["asset_id"] = 10 ** 100
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await h.handle("k", snap, FakePool())
    lines = warnings(caplog)
    assert lines[0].startswith("asset '1" + "0" * 63 + "': ")


# -- the diff's own account ------------------------------------------------------------

def test_the_diff_returns_counts_and_a_shape_never_a_name():
    cfg = h._config
    els = [element("P0", "CHIP"), element("P1", "ZQNOPE"), element("P2", ["zq"]),
           element("P3", MISSING), element("P4", "ZQNOPE")]
    rows, _classes, skipped = h.diff_snapshot(
        cfg, {}, els, datetime(2026, 1, 1, tzinfo=timezone.utc))
    assert sorted(rows) == ["P0"]
    assert (skipped.no_name, skipped.not_text, skipped.not_declared) == (1, 1, 2)
    assert skipped.total == 4
    assert skipped.first_shape == "str of length 6"
    assert "ZQ" not in repr(skipped) and "zq" not in repr(skipped)


def test_nothing_skipped_is_all_zeros_and_no_shape():
    rows, _classes, skipped = h.diff_snapshot(
        h._config, {}, [element("P0", "CHIP")], datetime(2026, 1, 1, tzinfo=timezone.utc))
    assert skipped == h.Skipped()
    assert skipped.total == 0 and skipped.first_shape == ""
