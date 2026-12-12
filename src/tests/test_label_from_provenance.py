"""Provenance.label (field 11) is carried into label_key / label."""
from __future__ import annotations

import base64
import json
from pathlib import Path

import pytest

from handlers.base import label_from, refused_rows, releasability_from

_VECTORS = Path(__file__).resolve().parent / "fixtures" / "labels" / "first_dimension_chain.json"
_CASES = [c for c in json.loads(_VECTORS.read_text())["cases"]
          if "label_key" in c["expect"]]


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode()


def _prov(body: dict, key: str, policy: str = "urn:oid:1.3.6.1.4.1.32473.2") -> dict:
    canon = json.dumps(body, sort_keys=True, separators=(",", ":"))
    return {"label": {"policy": policy, "v": body.get("v", 2), "key": key,
                      "body": _b64(canon.encode())}}


def _undecodable() -> int:
    return refused_rows().get("label_from:label_body_undecodable", 0)


def test_vectors_have_keyed_cases():
    assert len(_CASES) >= 2


@pytest.mark.parametrize("case", _CASES, ids=lambda c: c["name"])
def test_keyed_vector_cases(case):
    exp = case["expect"]
    got = label_from(_prov(exp["body"], exp["label_key"]))
    assert got == {"label_key": exp["label_key"], "label": exp["body"]}


@pytest.mark.parametrize("prov", [
    None, {}, {"label": None}, {"label": "x"}, {"label": []},
    {"label": {"policy": "p", "v": 2, "body": "e30="}},
    {"label": {"key": "", "body": "e30="}},
], ids=["none", "empty", "null", "str", "list", "nokey", "emptykey"])
def test_no_usable_label_is_empty(prov):
    assert label_from(prov) == {}


@pytest.mark.parametrize("body,step", [
    ("!!!not base64!!!", "base64"),
    (_b64(b"\xff\xfe"), "utf8"),
    (_b64(b"{nope"), "json"),
    (_b64(b"[1,2]"), "not_object"),
    (_b64(b"7"), "not_object"),
    (5, "base64"),
])
def test_undecodable_step_sentinel_and_one_count(body, step):
    before = _undecodable()
    got = label_from({"label": {"key": "lk2:x", "body": body}})
    assert got == {"label_key": "lk2:x", "label": {"undecodable": step}}
    assert _undecodable() == before + 1


def test_decodable_label_is_not_counted():
    before = _undecodable()
    label_from(_prov({"v": 2}, "lk2:y"))
    assert _undecodable() == before


@pytest.mark.parametrize("label", [
    {"key": "refused:dimension_missing", "body": ""},
    {"key": "refused:dimension_missing"},
    # A body beside a refusal is not a label.
    {"key": "refused:dimension_missing", "body": _b64(b'{"v":2}')},
], ids=["empty", "absent", "with-body"])
def test_a_refused_stamp_is_a_refused_key_with_no_body(label):
    before = refused_rows()
    got = releasability_from({"originator_nation": "ATL", "releasable_to": ["BDR"], "label": label})
    # `label` is present and None: an update of a labelled row clears its body.
    assert got == {"originator_nation": "ATL", "releasable_to": ["BDR"],
                   "label_key": "refused:dimension_missing", "label": None}
    after = refused_rows()
    name = "label_from:stamp_dimension_missing"
    assert after[name] == before.get(name, 0) + 1
    assert {k: v for k, v in after.items() if k != name} == {k: v for k, v in before.items() if k != name}


def test_a_refused_stamp_with_no_nation_keeps_the_refusal():
    assert releasability_from({"label": {"key": "refused:dimension_missing", "body": ""}}) == {
        "label_key": "refused:dimension_missing", "label": None}


@pytest.mark.parametrize("reason", ["", "H1 H2", "Dimension", "x" * 64, "a\nb", "a\n", "{}"])
def test_a_malformed_reason_stays_refused_and_is_not_written(reason, caplog):
    got = label_from({"label": {"key": "refused:" + reason, "body": ""}})
    assert got == {"label_key": "refused:reason_malformed", "label": None}
    assert len(reason) < 4 or reason not in caplog.text


def test_releasability_without_label_is_exactly_todays_dict():
    prov = {"originator_nation": "ATL", "releasable_to": ["BDR"]}
    assert releasability_from(prov) == {
        "originator_nation": "ATL", "releasable_to": ["BDR"]}
    assert releasability_from({"originator_nation": "ATL"}) == {
        "originator_nation": "ATL", "releasable_to": []}
    assert releasability_from({}) == {}
    assert releasability_from(None) == {}


def test_releasability_with_label_carries_it():
    body = {"v": 2, "policy": "urn:oid:1.3.6.1.4.1.32473.2"}
    prov = {"originator_nation": "ATL", "releasable_to": ["BDR"],
            **_prov(body, "lk2:z")}
    assert releasability_from(prov) == {
        "originator_nation": "ATL", "releasable_to": ["BDR"],
        "label_key": "lk2:z", "label": body}


def test_releasability_label_without_nation_is_not_dropped():
    # The store refuses this (label_columns_mismatch); dropping it here would
    # make it a silent unlabelled row.
    got = releasability_from(_prov({"v": 2}, "lk2:z"))
    assert got == {"label_key": "lk2:z", "label": {"v": 2}}


def test_real_messagetodict_round_trip():
    pb = pytest.importorskip("openddil.telemetry.v1.telemetry_pb2")
    if "label" not in pb.Provenance.DESCRIPTOR.fields_by_name:
        pytest.skip("bindings predate contracts #71")
    from google.protobuf.json_format import MessageToDict
    body = {"v": 2, "policy": "urn:oid:1.3.6.1.4.1.32473.2"}
    canon = json.dumps(body, sort_keys=True, separators=(",", ":")).encode()
    msg = pb.Provenance(originator_nation="ATL")
    msg.label.policy = "urn:oid:1.3.6.1.4.1.32473.2"
    msg.label.v = 2
    msg.label.key = "lk2:rt"
    msg.label.body = canon
    d = MessageToDict(msg, preserving_proto_field_name=True,
                      use_integers_for_enums=False)
    assert label_from(d) == {"label_key": "lk2:rt", "label": body}
