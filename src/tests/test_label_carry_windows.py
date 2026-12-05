"""C-3 (ruled 5 December): asset_telemetry_windows carries the label body.

The handler already splats releasability_from, which carries Provenance.label
into label_key / label (projector #7). These tests pin that for this table, so
a later edit of the handler cannot drop it unnoticed.
"""
from __future__ import annotations

import base64
import json

from handlers import telemetry_windows

_BODY = {"policy": "urn:oid:1.3.6.1.4.1.32473.1", "v": 1,
         "dims": {"nation": {"author": "ATL", "release": []},
                  "data_rights_holder": ["H1"]}}
_LABEL = {"policy": "urn:oid:1.3.6.1.4.1.32473.1", "v": 1, "key": "lk2:" + "ab" * 32,
          "body": base64.b64encode(json.dumps(_BODY, sort_keys=True,
                                              separators=(",", ":")).encode()).decode()}


def _window(prov: dict) -> dict:
    return {"asset_id": "asset-t-0001", "window": {"sample_count": 3},
            "provenance": {"edge_id": "edge-a", **prov}}


def test_a_labelled_window_writes_label_key_and_body():
    w = telemetry_windows.handle("asset-t-0001", _window(
        {"originator_nation": "ATL", "releasable_to": [], "label": _LABEL}))
    assert w.table == "asset_telemetry_windows"
    assert w.row["originator_nation"] == "ATL"
    assert w.row["label_key"] == _LABEL["key"]
    assert w.row["label"] == _BODY


def test_an_unlabelled_window_has_no_label_columns():
    w = telemetry_windows.handle("asset-t-0001", _window(
        {"originator_nation": "ATL", "releasable_to": []}))
    assert "label_key" not in w.row and "label" not in w.row


def test_a_refused_stamp_on_a_window_is_a_refused_key_with_no_body():
    refused = {"policy": _LABEL["policy"], "v": 1, "key": "refused:value_out_of_vocabulary"}
    w = telemetry_windows.handle("asset-t-0001", _window(
        {"originator_nation": "ATL", "releasable_to": [], "label": refused}))
    assert w.row["label_key"] == "refused:value_out_of_vocabulary"
    assert w.row["label"] is None
