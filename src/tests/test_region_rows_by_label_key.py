"""Region rollup rows are keyed by the label key in label mode.

Covers region_fleet_summary, region_top_factors and region_wear_trends.
"""
from __future__ import annotations

import base64
import json

import pytest

from handlers import base, get_handler

HANDLERS = ["region_fleet_summary", "region_top_factors", "region_wear_trends"]
POLICY = "urn:oid:1.3.6.1.4.1.32473.2"


def _label(key: str, body: dict | str | None = None) -> dict:
    if body is None:
        body = {"v": 2, "nation": {"rollup": True, "release": ["ATL"]}}
    if isinstance(body, dict):
        body = base64.b64encode(
            json.dumps(body, separators=(",", ":"), sort_keys=True).encode()
        ).decode()
    return {"key": key, "body": body, "policy": POLICY, "v": 2}


def _decoded(label=None, releasable_to=("ATL",), **extra):
    prov = {"releasable_to": list(releasable_to)}
    if label is not None:
        prov["label"] = label
    d = {"region_id": "region-east", "observed_at": "2026-05-14T03:00:00Z",
         "provenance": prov}
    d.update(extra)
    return d


def _write(handler, decoded):
    return get_handler(handler)("region-east", decoded)


@pytest.fixture(autouse=True)
def _clean_refused():
    base._refused.clear()
    yield
    base._refused.clear()


@pytest.mark.parametrize("handler", HANDLERS)
def test_nation_mode_unchanged(handler):
    w = _write(handler, _decoded(releasable_to=("USA", "ATL")))
    assert w.key_columns == ["region_id", "releasability_class"]
    assert w.row["releasability_class"] == "ATL,USA"
    assert w.row["originator_nation"] is None
    assert w.row["releasable_to"] == ["USA", "ATL"]
    assert "label_key" not in w.row and "label" not in w.row


@pytest.mark.parametrize("handler", HANDLERS)
def test_label_mode_distinct_classes_per_key(handler):
    a = _write(handler, _decoded(_label("lk2:aaa", {"v": 2, "h": "none"})))
    b = _write(handler, _decoded(_label("lk2:bbb", {"v": 2, "h": "H1"})))
    assert a.row["releasability_class"] == "lk2:aaa"
    assert b.row["releasability_class"] == "lk2:bbb"
    assert a.row["label_key"] == "lk2:aaa" and b.row["label_key"] == "lk2:bbb"
    assert a.row["label"] == {"v": 2, "h": "none"}
    assert b.row["label"] == {"v": 2, "h": "H1"}
    for w in (a, b):
        assert w.row["originator_nation"] is None
        assert w.row["releasable_to"] == ["ATL"]
        assert w.key_columns == ["region_id", "releasability_class"]


@pytest.mark.parametrize("handler", HANDLERS)
@pytest.mark.parametrize("key,reason", [
    ("refused:dimension_missing", "rollup_label_refused"),
    ("lk1:abc", "rollup_label_not_lk2"),
])
def test_refused_and_non_lk2_keys_give_no_row(handler, key, reason):
    assert _write(handler, _decoded(_label(key))) is None
    assert base.refused_rows() == {f"{handler}:{reason}": 1}


@pytest.mark.parametrize("handler", HANDLERS)
def test_undecodable_body_written_with_sentinel(handler):
    w = _write(handler, _decoded(_label("lk2:aaa", "!!!not base64!!!")))
    assert w.row["releasability_class"] == "lk2:aaa"
    assert w.row["label_key"] == "lk2:aaa"
    assert w.row["label"] == {"undecodable": "base64"}


@pytest.mark.parametrize("handler", HANDLERS)
def test_retirement_row_overwrites_its_live_row(handler):
    lab = _label("lk2:aaa")
    live = _write(handler, _decoded(lab, nominal=5, asset_count=5))
    gone = _write(handler, _decoded(lab, nominal=0, asset_count=0))
    assert live.row["releasability_class"] == gone.row["releasability_class"]
    assert live.row["region_id"] == gone.row["region_id"]
    assert gone.row["label"] == live.row["label"]


@pytest.mark.parametrize("handler", HANDLERS)
@pytest.mark.parametrize("key,reason", [
    ("refused:dimension_missing", "rollup_label_refused"),
    ("lk1:abc", "rollup_label_not_lk2"),
])
def test_refused_and_non_lk2_rows_are_counted_once_per_row(handler, key, reason):
    # Not also under label_from: the key is judged before label_from runs.
    for n in (1, 2):
        assert _write(handler, _decoded(_label(key))) is None
        assert base.refused_rows() == {f"{handler}:{reason}": n}
    assert not any(k.startswith("label_from:") for k in base.refused_rows())


@pytest.mark.parametrize("handler", HANDLERS)
@pytest.mark.parametrize("label", [
    {"key": "", "body": "e30="},
    {"body": "e30="},
    {"key": None, "body": "e30="},
    {"key": 7, "body": "e30="},
])
def test_label_without_a_usable_key_falls_back_to_nation_mode(handler, label):
    w = _write(handler, _decoded(label, releasable_to=("USA", "ATL")))
    assert w.row["releasability_class"] == "ATL,USA"
    assert "label_key" not in w.row and "label" not in w.row
    assert base.refused_rows() == {}


@pytest.mark.parametrize("handler", HANDLERS)
@pytest.mark.parametrize("label", ["lk2:aaa", ["lk2:aaa"], 5, True])
def test_non_dict_label_falls_back_to_nation_mode(handler, label):
    w = _write(handler, _decoded(label, releasable_to=("USA", "ATL")))
    assert w.row["releasability_class"] == "ATL,USA"
    assert "label_key" not in w.row and "label" not in w.row
    assert base.refused_rows() == {}


@pytest.mark.parametrize("handler", HANDLERS)
def test_retirement_under_a_policy_change_label_still_overwrites(handler):
    # The retirement carries the OLD policy's label (older version, different
    # body) under the same key; the projector does not compare policies, so
    # the row lands on its live row and carries the old label as sent.
    live = _write(handler, _decoded(_label("lk2:aaa"), nominal=5, asset_count=5))
    old = {"v": 1, "nation": {"rollup": True, "release": ["BDR"]}}
    retire = _label("lk2:aaa", old)
    retire["policy"] = "urn:oid:1.3.6.1.4.1.32473.1"
    retire["v"] = 1
    gone = _write(handler, _decoded(retire, nominal=0, asset_count=0))
    assert gone.key_columns == live.key_columns
    assert gone.row["region_id"] == live.row["region_id"]
    assert gone.row["releasability_class"] == live.row["releasability_class"]
    assert gone.row["label_key"] == "lk2:aaa"
    assert gone.row["label"] == old
    assert base.refused_rows() == {}
