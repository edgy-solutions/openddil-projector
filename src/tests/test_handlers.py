"""Unit tests for handlers — pure field mapping, no live infra.

Each handler takes (kafka_key, decoded_dict) and returns a Write. The
decoded dicts below mirror what MessageToDict(preserving_proto_field_name=
True) produces from each topic's proto (or the CloudEvents JSON envelope).
"""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from handlers import get_handler
from persistence import Revive
from handlers.base import (
    duration_to_seconds,
    parse_ns_timestamp,
    parse_timestamp,
)


# -- base helpers -------------------------------------------------------------

def test_parse_timestamp_rfc3339_z():
    dt = parse_timestamp("2026-05-14T03:00:00Z")
    assert isinstance(dt, datetime)
    assert dt.year == 2026 and dt.tzinfo is not None


def test_parse_timestamp_handles_missing():
    assert parse_timestamp(None) is None
    assert parse_timestamp("") is None
    assert parse_timestamp("not-a-date") is None


def test_parse_ns_timestamp():
    # 1778738710276935936 ns -> 2026-05-14T...
    dt = parse_ns_timestamp(1778738710276935936)
    assert isinstance(dt, datetime)
    assert dt.year == 2026 and dt.tzinfo is not None
    # 0 / None / negative are 'unset'
    assert parse_ns_timestamp(0) is None
    assert parse_ns_timestamp(None) is None
    assert parse_ns_timestamp("not-a-number") is None


def test_duration_to_seconds():
    assert duration_to_seconds("120s") == 120
    assert duration_to_seconds("3.5s") == 3
    assert duration_to_seconds("90") == 90
    assert duration_to_seconds(None) is None
    assert duration_to_seconds("") is None


# -- cm_state -----------------------------------------------------------------
# cm-service emits asset-cm-state as JSON with integer enum values and *_ns
# integer timestamps (not protobuf). These fixtures mirror that real shape.

def test_cm_state_maps_json_shape_with_integer_enums():
    decoded = {
        "asset_id": "dis:1:1:4773",
        "baseline_id": "M1A2-SEPv3-Baseline-2024.2",
        "lifecycle": 2,                 # LIFECYCLE_ACTIVE
        "overall_status": 4,            # CONFIG_STATUS_NOT_MISSION_CAPABLE
        "last_alerted_status": 4,
        "as_of_ns": 1778738710276935936,
        "last_observed_at_ns": 1778738710276935936,
        "discrepancies": [{"discrepancy_id": "D1", "type": 5, "severity": 3}],
        "manual_discrepancies": [],
        "mod_status": [{"mod_id": "MWO-2024-117", "state": 2}],
        "installed": [{"slot_id": "engine", "ci_id": ""}],
    }
    write = get_handler("cm_state")("dis:1:1:4773", decoded)
    assert write is not None
    assert write.table == "asset_cm_state"
    assert write.mode == "upsert"
    assert write.key_columns == ["asset_id"]
    # integer enums mapped back to proto names
    assert write.row["lifecycle"] == "LIFECYCLE_ACTIVE"
    assert write.row["overall_status"] == "CONFIG_STATUS_NOT_MISSION_CAPABLE"
    assert write.row["last_alerted_status"] == "CONFIG_STATUS_NOT_MISSION_CAPABLE"
    # *_ns integer timestamps parsed to datetime
    assert isinstance(write.row["as_of"], datetime)
    assert write.row["last_observed_at"] is None
    # both discrepancy lists preserved
    assert write.row["discrepancies"] == [
        {"discrepancy_id": "D1", "type": 5, "severity": 3}
    ]
    assert write.row["manual_discrepancies"] == []
    assert {"installed", "mod_status", "discrepancies",
            "manual_discrepancies"} <= write.jsonb_columns


def test_cm_state_already_string_enum_passes_through():
    # Defensive: if a producer ever emits string enums, don't double-map.
    decoded = {"asset_id": "A1", "lifecycle": "LIFECYCLE_STALE",
               "overall_status": "CONFIG_STATUS_IN_COMPLIANCE"}
    write = get_handler("cm_state")("A1", decoded)
    assert write is not None
    assert write.row["lifecycle"] == "LIFECYCLE_STALE"
    assert write.row["overall_status"] == "CONFIG_STATUS_IN_COMPLIANCE"


def test_cm_state_falls_back_to_kafka_key_for_asset_id():
    write = get_handler("cm_state")("KEY-ASSET", {"lifecycle": 2})
    assert write is not None
    assert write.row["asset_id"] == "KEY-ASSET"


def test_cm_state_skips_when_no_asset_id_anywhere():
    assert get_handler("cm_state")("", {"lifecycle": 2}) is None


# -- logistics_status ---------------------------------------------------------

def test_logistics_status_unwraps_envelope():
    decoded = {
        "status": {
            "asset_id": "USA-ARMY-1HBCT-M1A2-4773",
            "platform_variant": "M1A2-SEPv3",
            "overall_severity": "LOGISTICS_SEVERITY_CRITICAL",
            "constraining_factors": [{"factor_id": "fuel"}],
            "projected_mission_capable_remaining": "3600s",
            "status_revision": 4,
            "computed_at": "2026-05-14T03:00:00Z",
        },
        "previous_severity": "LOGISTICS_SEVERITY_DEGRADED",
        "is_transition": True,
        "is_initial": False,
    }
    write = get_handler("logistics_status")("USA-ARMY-1HBCT-M1A2-4773", decoded)
    assert write is not None
    assert write.table == "asset_logistics_status"
    assert write.row["overall_severity"] == "LOGISTICS_SEVERITY_CRITICAL"
    assert write.row["previous_severity"] == "LOGISTICS_SEVERITY_DEGRADED"
    assert write.row["is_transition"] is True
    assert write.row["projected_mission_capable_remaining_seconds"] == 3600
    assert write.row["status_revision"] == 4
    assert write.row["constraining_factors"] == [{"factor_id": "fuel"}]


def test_logistics_status_skips_when_no_asset_id():
    assert get_handler("logistics_status")("", {"status": {}}) is None


# -- telemetry_latest ---------------------------------------------------------

def test_telemetry_latest_flattens_identity_keeps_blobs():
    decoded = {
        "asset": {
            "asset_id": "USA-ARMY-1HBCT-M1A2-4773",
            "callsign": "IRON-6",
            "platform_variant": "M1A2-SEPv3",
            "force": "FORCE_FRIENDLY",
        },
        "kinematics": {"position": {"ecef": {"x": {"value": 1.0, "unit": "m"}}}},
        "sustainment": {"thermal": {"component_temperature":
                                    {"value": 92.0, "unit": "Cel"}}},
        "provenance": {"producer_id": "dis-sim-01",
                       "source_protocol": "DIS/IEEE-1278.1",
                       "sample_time": "2026-05-14T03:00:00Z"},
        "schema_revision": 1,
    }
    write = get_handler("telemetry_latest")("USA-ARMY-1HBCT-M1A2-4773", decoded)
    assert write is not None
    assert write.table == "telemetry_latest_state"
    assert write.row["callsign"] == "IRON-6"
    assert write.row["platform_variant"] == "M1A2-SEPv3"
    assert write.row["force_id"] == "FORCE_FRIENDLY"
    # nested blocks kept verbatim as jsonb
    assert write.row["kinematics"]["position"]["ecef"]["x"]["unit"] == "m"
    assert isinstance(write.row["last_sample_at"], datetime)
    assert {"kinematics", "sustainment", "provenance"} <= write.jsonb_columns
    # Phase 5: operational_state absent in this DIS-shape decoded message —
    # all five op_state columns should be None so postgres stores NULLs.
    assert write.row["power_state"] is None
    assert write.row["functional_mode"] is None
    assert write.row["health_state"] is None
    assert write.row["actively_receiving"] is None
    assert write.row["actively_transmitting"] is None


def test_telemetry_latest_writes_declared_subsystem():
    decoded = {
        "asset": {"asset_id": "dis:1:1:1099", "subsystem": "ASSET_SUBSYSTEM_SENSOR"},
        "kinematics": {"position": {"ecef": {"x": {"value": 1.0, "unit": "m"}}}},
        "provenance": {"sample_time": "2026-05-14T03:00:00Z"},
    }
    write = get_handler("telemetry_latest")("dis:1:1:1099", decoded)
    assert write.row["subsystem"] == "ASSET_SUBSYSTEM_SENSOR"


def test_telemetry_latest_undeclared_subsystem_is_null():
    decoded = {
        "asset": {"asset_id": "dis:1:1:1099"},
        "kinematics": {"position": {"ecef": {"x": {"value": 1.0, "unit": "m"}}}},
        "provenance": {"sample_time": "2026-05-14T03:00:00Z"},
    }
    write = get_handler("telemetry_latest")("dis:1:1:1099", decoded)
    assert write.row["subsystem"] is None


def test_telemetry_latest_extracts_operational_state():
    """Phase 5: when EntityTelemetryEvent carries operational_state (the
    customer-overlay sensor branch is the first producer; future DIS / AFSim /
    co-located simulator adapters too), the 3 enum axes + 2 activity booleans land
    in their own columns for direct SQL filtering and SPA rendering."""
    decoded = {
        "asset": {
            "asset_id": "demo:***_***_MRAD2_radar_MRAD_Sensor",
            "platform_variant": "MRAD_Sensor",
            "force": "FORCE_FRIENDLY",
        },
        "kinematics": {"position": {"wgs84": {
            "lat": {"value": 51.17, "unit": "deg"},
            "lon": {"value": 4.21, "unit": "deg"},
        }}},
        "operational_state": {
            "power_state":           "POWER_STATE_OPERATE",
            "functional_mode":       "FUNCTIONAL_MODE_ACTIVE",
            "health_state":          "HEALTH_STATE_DEGRADED",
            "actively_receiving":    True,
            "actively_transmitting": False,
        },
        "provenance": {"producer_id": "proprietary-amqp",
                       "source_protocol": "proprietary-v1",
                       "sample_time": "2026-05-29T00:00:00Z"},
        "schema_revision": 2,
    }
    write = get_handler("telemetry_latest")(
        "demo:***_***_MRAD2_radar_MRAD_Sensor", decoded)
    assert write is not None
    assert write.row["power_state"] == "POWER_STATE_OPERATE"
    assert write.row["functional_mode"] == "FUNCTIONAL_MODE_ACTIVE"
    assert write.row["health_state"] == "HEALTH_STATE_DEGRADED"
    assert write.row["actively_receiving"] is True
    assert write.row["actively_transmitting"] is False
    # op_state columns are NOT in jsonb_columns — they're scalar text/bool.
    assert "power_state" not in write.jsonb_columns
    assert "actively_receiving" not in write.jsonb_columns


# -- ADR-0052 section 4: emitting and launcher_raised, stored as observed ----

_OBSERVED_STATES = ("emitting", "launcher_raised")
_OBSERVED_SAMPLE_TIME = "2026-12-24T01:02:03Z"


def _observed_state_write(op_state, *, sample_time=_OBSERVED_SAMPLE_TIME,
                          kinematics=True):
    decoded = {
        "asset": {"asset_id": "A1"},
        "operational_state": op_state,
        "provenance": {"edge_id": "edge-01", "region_id": "region-01"},
    }
    if kinematics:
        decoded["kinematics"] = {"position": {"wgs84": {
            "lat": {"value": 51.17, "unit": "deg"},
            "lon": {"value": 4.21, "unit": "deg"},
        }}}
    if sample_time is not None:
        decoded["provenance"]["sample_time"] = sample_time
    return get_handler("telemetry_latest")("A1", decoded)


@pytest.mark.parametrize("name", _OBSERVED_STATES)
@pytest.mark.parametrize("value", [True, False])
def test_telemetry_latest_stores_an_observed_state_with_the_sample_time(
        name, value):
    """A real boolean is stored as reported, false as false, and its `_at`
    is the leaf's sample time, not this reader's clock."""
    write = _observed_state_write({name: value})
    assert write.row[name] is value
    assert write.row[name + "_at"] == datetime(
        2026, 12, 24, 1, 2, 3, tzinfo=timezone.utc)
    assert write.row[name + "_at"] != write.row["updated_at"]
    assert name not in write.jsonb_columns
    assert name + "_at" not in write.jsonb_columns


@pytest.mark.parametrize("name", _OBSERVED_STATES)
def test_telemetry_latest_omits_a_state_the_record_does_not_carry(name):
    """Null means not observed. A record without the state omits both keys,
    so the upsert leaves the last observed value and its time alone, and
    never writes a false or a null over them."""
    other = next(n for n in _OBSERVED_STATES if n != name)
    write = _observed_state_write({other: True})
    assert name not in write.row
    assert name + "_at" not in write.row
    assert write.row[other] is True


def test_telemetry_latest_omits_both_states_with_no_operational_state():
    decoded = {
        "asset": {"asset_id": "A1"},
        "kinematics": {"position": {"wgs84": {
            "lat": {"value": 51.17, "unit": "deg"},
            "lon": {"value": 4.21, "unit": "deg"},
        }}},
        "provenance": {"sample_time": _OBSERVED_SAMPLE_TIME},
    }
    write = get_handler("telemetry_latest")("A1", decoded)
    for name in _OBSERVED_STATES:
        assert name not in write.row
        assert name + "_at" not in write.row


@pytest.mark.parametrize("name", _OBSERVED_STATES)
@pytest.mark.parametrize("bad", [None, "true", "false", 1, 0, [], {}])
def test_telemetry_latest_leaves_a_state_alone_on_a_value_that_is_no_boolean(
        name, bad):
    """A value that is not a real boolean is not an observation: nothing is
    coerced, and neither the state nor its time is written."""
    write = _observed_state_write({name: bad})
    assert name not in write.row
    assert name + "_at" not in write.row


@pytest.mark.parametrize("name", _OBSERVED_STATES)
@pytest.mark.parametrize("value", [True, False])
def test_telemetry_latest_stores_an_observed_state_with_no_sample_time(
        name, value):
    """With no sample time the value is still stored, and its `_at` is
    null: the reader's clock is not put in its place."""
    write = _observed_state_write({name: value}, sample_time=None)
    assert write.row[name] is value
    assert name + "_at" in write.row
    assert write.row[name + "_at"] is None


def test_telemetry_latest_status_only_record_omits_the_observed_states():
    """A status-only record is not the asset reporting, so it must not
    touch either state or its time."""
    write = _observed_state_write(
        {"operational_status": "OPERATIONAL_STATUS_REMOVED",
         "emitting": True, "launcher_raised": False},
        kinematics=False)
    for name in _OBSERVED_STATES:
        assert name not in write.row
        assert name + "_at" not in write.row


def test_telemetry_latest_observed_states_leave_posture_status_alone():
    """Neither state feeds posture_status: the decided value is stored
    unchanged whatever they say."""
    with_states = _observed_state_write(
        {"posture_status": "POSTURE_STATUS_MOVING",
         "emitting": True, "launcher_raised": True})
    without = _observed_state_write({"posture_status": "POSTURE_STATUS_MOVING"})
    assert with_states.row["posture_status"] == without.row["posture_status"]


# -- ADR-0044 amendment: "posture, a third column" ---------------------------

def test_telemetry_latest_posture_status_maps_full_enum_to_lowercase_short_name():
    decoded = {
        "asset": {"asset_id": "A1"},
        "operational_state": {
            "posture_status": "POSTURE_STATUS_MOVING",
            "posture_since": "2026-10-06T00:01:10Z",
        },
        "provenance": {"sample_time": "2026-10-06T00:01:10Z"},
    }
    write = get_handler("telemetry_latest")("A1", decoded)
    assert write.row["posture_status"] == "moving"
    assert write.row["posture_since"] is not None
    assert "posture_status" not in write.jsonb_columns


def test_telemetry_latest_posture_status_absent_defaults_to_unspecified():
    # including_default_value_fields is off (decoders/proto.py) -- an
    # edge that decided POSTURE_STATUS_UNSPECIFIED and one that never set
    # the field at all are both absent here, and both must land on the
    # column's own default, not NULL.
    decoded = {
        "asset": {"asset_id": "A1"},
        "operational_state": {},
        "provenance": {"sample_time": "2026-10-06T00:00:00Z"},
    }
    write = get_handler("telemetry_latest")("A1", decoded)
    assert write.row["posture_status"] == "unspecified"
    assert write.row["posture_since"] is None


def test_telemetry_latest_posture_status_absent_operational_state_block():
    # Mobile-asset feeds that leave operational_state nil entirely (most
    # DIS/sim-a traffic today) must still get the default, not a KeyError.
    decoded = {
        "asset": {"asset_id": "A1"},
        "provenance": {"sample_time": "2026-10-06T00:00:00Z"},
    }
    write = get_handler("telemetry_latest")("A1", decoded)
    assert write.row["posture_status"] == "unspecified"
    assert write.row["posture_since"] is None


def test_telemetry_latest_posture_status_every_enum_value_maps():
    for full, short in [
        ("POSTURE_STATUS_UNSPECIFIED", "unspecified"),
        ("POSTURE_STATUS_EMPLACED", "emplaced"),
        ("POSTURE_STATUS_MARCH_ORDERED", "march_ordered"),
        ("POSTURE_STATUS_MOVING", "moving"),
        ("POSTURE_STATUS_EMPLACING", "emplacing"),
    ]:
        decoded = {
            "asset": {"asset_id": "A1"},
            "operational_state": {"posture_status": full},
            "provenance": {},
        }
        write = get_handler("telemetry_latest")("A1", decoded)
        assert write.row["posture_status"] == short, full


def test_telemetry_latest_status_only_record_omits_posture_fields():
    # Same discipline as the other operational_state axes: a status-only
    # (Remove-Entity-shaped) record must not touch posture either.
    decoded = {
        "asset": {"asset_id": "dis:1:1:1099"},
        "operational_state": {
            "operational_status": "OPERATIONAL_STATUS_REMOVED",
            "posture_status": "POSTURE_STATUS_MOVING",
        },
        "provenance": {"edge_id": "edge-01", "region_id": "region-01"},
    }
    write = get_handler("telemetry_latest")("dis:1:1:1099", decoded)
    assert "posture_status" not in write.row
    assert "posture_since" not in write.row


# -- ADR-0044 lifecycle slice "A": status-only records -----------------------

_STATUS_ONLY_ALLOWED_KEYS = {
    "asset_id", "edge_id", "region_id",
    "operational_status", "operational_status_at", "updated_at",
    "originator_nation", "releasable_to",
}


def test_telemetry_latest_status_only_record_has_exactly_the_allowed_keys():
    """No kinematics + a genuine operational_status field claim (the shape a
    Remove Entity / appearance-only signal from a simulation manager takes,
    per ADR-0044 §Alignment) must NOT write reporting_status/_at,
    last_sample_at, kinematics, sustainment, provenance, identity columns,
    or the operational_state axes — a Remove Entity isn't the entity
    reporting, so this branch must not blank a living row's last known
    position or labels."""
    decoded = {
        "asset": {"asset_id": "dis:1:1:1099", "callsign": "SHOULD-NOT-APPEAR"},
        "operational_state": {"operational_status": "OPERATIONAL_STATUS_REMOVED"},
        "provenance": {"edge_id": "edge-01", "region_id": "region-01"},
    }
    write = get_handler("telemetry_latest")("dis:1:1:1099", decoded)
    assert write is not None
    assert set(write.row.keys()) <= _STATUS_ONLY_ALLOWED_KEYS
    assert "reporting_status" not in write.row
    assert "reporting_status_at" not in write.row
    assert "last_sample_at" not in write.row
    assert "kinematics" not in write.row
    assert "sustainment" not in write.row
    assert "provenance" not in write.row
    assert "callsign" not in write.row
    assert "platform_variant" not in write.row
    assert "force_id" not in write.row
    assert "power_state" not in write.row
    assert write.row["operational_status"] == "removed"
    # No None-valued key survives in this path.
    assert all(v is not None for v in write.row.values())


def test_telemetry_latest_status_only_record_carries_origin_and_asset_id():
    decoded = {
        "asset": {"asset_id": "dis:1:1:1099"},
        "operational_state": {"operational_status": "OPERATIONAL_STATUS_DEACTIVATED"},
        "provenance": {"edge_id": "edge-02", "region_id": "region-02"},
    }
    write = get_handler("telemetry_latest")("dis:1:1:1099", decoded)
    assert write.row["asset_id"] == "dis:1:1:1099"
    assert write.row["edge_id"] == "edge-02"
    assert write.row["region_id"] == "region-02"
    assert write.row["operational_status"] == "deactivated"


def test_telemetry_latest_status_only_removed_uses_update_not_upsert():
    """A Remove Entity claim must never INSERT a brand-new row for an
    asset_id this projector has no prior record of — the upstream kind gate
    is stateless and admits every removal by PDU type regardless of prior
    knowledge of the asset, so resolution against existing asset ids must
    happen here, at write time, via a mode that can only touch a row that
    already exists."""
    decoded = {
        "asset": {"asset_id": "dis:1:1:1099"},
        "operational_state": {"operational_status": "OPERATIONAL_STATUS_REMOVED"},
        "provenance": {"edge_id": "edge-01", "region_id": "region-01"},
    }
    write = get_handler("telemetry_latest")("dis:1:1:1099", decoded)
    assert write.mode == "update"


def test_telemetry_latest_status_only_non_removal_still_uses_upsert():
    """Every other status-only claim (deactivated, destroyed) is unchanged —
    only OPERATIONAL_STATUS_REMOVED switches to mode='update'."""
    decoded = {
        "asset": {"asset_id": "dis:1:1:1099"},
        "operational_state": {"operational_status": "OPERATIONAL_STATUS_DEACTIVATED"},
        "provenance": {"edge_id": "edge-02", "region_id": "region-02"},
    }
    write = get_handler("telemetry_latest")("dis:1:1:1099", decoded)
    assert write.mode == "upsert"


def test_telemetry_latest_status_only_record_omits_absent_releasability():
    """releasability_from already omits unlabelled keys rather than nulling
    them (ADR-0029 §3); the status-only path must not reintroduce a None."""
    decoded = {
        "asset": {"asset_id": "dis:1:1:1099"},
        "operational_state": {"operational_status": "OPERATIONAL_STATUS_REMOVED"},
        "provenance": {"edge_id": "edge-01", "region_id": "region-01"},
    }
    write = get_handler("telemetry_latest")("dis:1:1:1099", decoded)
    assert "originator_nation" not in write.row
    assert "releasable_to" not in write.row
    # And the row is still status-only shaped, not the full-row shape the
    # pre-slice-"A" fallback path would have produced for this fixture.
    assert "reporting_status" not in write.row
    assert "kinematics" not in write.row


def test_telemetry_latest_status_only_record_includes_releasability_when_present():
    decoded = {
        "asset": {"asset_id": "dis:1:1:1099"},
        "operational_state": {"operational_status": "OPERATIONAL_STATUS_REMOVED"},
        "provenance": {"edge_id": "edge-01", "region_id": "region-01",
                       "originator_nation": "ATL", "releasable_to": ["BDR"]},
    }
    write = get_handler("telemetry_latest")("dis:1:1:1099", decoded)
    assert write.row["originator_nation"] == "ATL"
    assert write.row["releasable_to"] == ["BDR"]
    assert "reporting_status" not in write.row
    assert "kinematics" not in write.row


def test_telemetry_latest_field_claim_with_kinematics_stays_on_ordinary_path():
    """A genuine operational_status claim ALONGSIDE kinematics (an ordinary
    entity report that also happens to assert its own destruction) is not
    the status-only shape — the entity IS reporting its position, so the
    ordinary full-row path applies and reporting_status/kinematics/etc. are
    written exactly as any other message would."""
    decoded = {
        "asset": {"asset_id": "dis:1:1:1005"},
        "kinematics": {"position": {"ecef": {"x": {"value": 1.0, "unit": "m"}}}},
        "operational_state": {"operational_status": "OPERATIONAL_STATUS_DESTROYED"},
        "provenance": {"producer_id": "dis-ingestor-binary",
                       "source_protocol": "DIS/IEEE-1278.1-binary",
                       "sample_time": "2026-05-14T03:00:00Z"},
    }
    write = get_handler("telemetry_latest")("dis:1:1:1005", decoded)
    assert write.row["operational_status"] == "destroyed"
    assert write.row["reporting_status"] == "reporting"
    assert "kinematics" in write.row
    assert write.jsonb_columns == {"kinematics", "sustainment", "provenance"}


def test_telemetry_latest_no_kinematics_no_field_claim_uses_dis_fallback_not_status_only():
    """No kinematics AND no operational_status field claim, but the slice-1
    DIS fallback fires (health_state=FAILED off a DIS wire): §3b's trigger is
    "(2) returns a claim", i.e. the FIELD, not the fallback boolean — so this
    stays on the full-row path (matching slice 1's pre-existing behavior
    exactly, unchanged by this slice)."""
    decoded = {
        "asset": {"asset_id": "dis:1:1:1005"},
        "operational_state": {"health_state": "HEALTH_STATE_FAILED"},
        "provenance": {"producer_id": "dis-ingestor-binary",
                       "source_protocol": "DIS/IEEE-1278.1-binary",
                       "sample_time": "2026-05-14T03:00:00Z"},
    }
    write = get_handler("telemetry_latest")("dis:1:1:1005", decoded)
    assert write.row["operational_status"] == "destroyed"
    assert write.row["reporting_status"] == "reporting"
    assert "kinematics" in write.row  # present (None) — full-row shape


# -- tactical_events ----------------------------------------------------------

def test_tactical_events_maps_cloudevent_and_extracts_severity():
    # cm-service config alerts express status under `current_status`.
    envelope = {
        "id": "ce-42",
        "source": "/openddil/cm-service",
        "type": "openddil.configuration.discrepancy.detected",
        "subject": "dis:1:1:4773",
        "time": "2026-05-14T03:00:00Z",
        "data": {"current_status": "CONFIG_STATUS_NOT_MISSION_CAPABLE"},
    }
    write = get_handler("tactical_events")("dis:1:1:4773", envelope)
    assert write is not None
    assert write.table == "tactical_events"
    assert write.mode == "append"
    assert write.key_columns == ["id"]
    assert write.row["id"] == "ce-42"
    # severity pulled best-effort from data.current_status
    assert write.row["severity"] == "CONFIG_STATUS_NOT_MISSION_CAPABLE"
    assert write.jsonb_columns == {"data"}


def test_tactical_events_extracts_logistics_severity():
    # logistics alerts use `overall_severity` instead.
    envelope = {
        "id": "ce-99", "source": "/openddil/logistics-fusion",
        "type": "openddil.logistics.severity.transition",
        "subject": "dis:1:1:4773", "time": "2026-05-14T03:00:00Z",
        "data": {"overall_severity": "LOGISTICS_SEVERITY_CRITICAL"},
    }
    write = get_handler("tactical_events")("dis:1:1:4773", envelope)
    assert write is not None
    assert write.row["severity"] == "LOGISTICS_SEVERITY_CRITICAL"


def test_tactical_events_subject_falls_back_to_key():
    envelope = {"id": "ce-1", "source": "x", "type": "y",
                "time": "2026-05-14T03:00:00Z"}
    write = get_handler("tactical_events")("FALLBACK-ASSET", envelope)
    assert write is not None
    assert write.row["subject"] == "FALLBACK-ASSET"


def test_tactical_events_refuses_empty_subject():
    """THE 2026-09-08 RESIDUE, pinned.

    A relay producing null-keyed messages met `subject or key or ""` and every
    one landed as a row with subject = "" and a fresh uuid id -- so ON CONFLICT
    (id) DO NOTHING deduped nothing. 18,562 rows in one region store from a
    single burst, unseen for ten days because the read path had never carried
    real data; the first client to load that screen made its PEP buffer 10 MiB
    and get OOMKilled.

    The relay bug was fixed, and that is NOT the same as fixing this: a
    fallback that answers where it cannot name the class it answers for
    (AUDIT-2026-08-11) will turn the next null-key defect anywhere in the
    chain into the same rows. An empty subject is not a subject.
    """
    from handlers.base import refused_rows

    before = refused_rows().get("tactical_events:empty subject", 0)
    envelope = {"id": "ce-null-key", "source": "x", "type": "y",
                "time": "2026-05-14T03:00:00Z"}
    write = get_handler("tactical_events")("", envelope)

    assert write is None, "a row with no resolvable subject must be REFUSED"
    after = refused_rows().get("tactical_events:empty subject", 0)
    assert after == before + 1, (
        "the refusal must be COUNTED -- a refusal nobody counts is a silent "
        "drop, which is the failure mode this replaced, not an improvement "
        "on it")


def test_tactical_events_still_writes_when_subject_is_resolvable():
    """The must-NOT-fire half.

    The refusal must reject ONLY the unanswerable case. Without this, the fix
    could be written to drop anything without an explicit `subject` attribute
    and still pass the test above -- silently discarding every producer that
    relies on the Kafka key, which is the documented convention.
    """
    envelope = {"id": "ce-2", "source": "x", "type": "y",
                "time": "2026-05-14T03:00:00Z"}
    write = get_handler("tactical_events")("REAL-ASSET", envelope)
    assert write is not None
    assert write.row["subject"] == "REAL-ASSET"

    envelope_with_subject = dict(envelope, id="ce-3", subject="SUBJ-ASSET")
    write = get_handler("tactical_events")("", envelope_with_subject)
    assert write is not None
    assert write.row["subject"] == "SUBJ-ASSET"


def _labelled_event(event_type):
    return {"id": f"ce-{event_type}", "source": "/openddil/faust-edge",
            "type": event_type, "subject": "asset-a",
            "time": "2026-11-07T03:00:00Z",
            "data": {"originator_nation": "ATL", "releasable_to": ["BDR"],
                     "edge_id": "edge-a", "region_id": "region-a"}}


def test_tactical_events_band_types_take_labels_from_the_tier_record():
    # A nation in `data` is ignored: the tier's record labels the row.
    for event_type in ("openddil.element.band", "openddil.element.bandcount"):
        write = get_handler("tactical_events")("asset-a", _labelled_event(event_type))
        assert write is not None
        assert write.labels_from_record == "asset-a"
        assert "originator_nation" not in write.row
        assert "releasable_to" not in write.row


def test_tactical_events_other_types_keep_the_carried_label():
    event = _labelled_event("openddil.logistics.v1.severity-transition")
    write = get_handler("tactical_events")("asset-a", event)
    assert write is not None
    assert write.labels_from_record is None
    assert write.row["originator_nation"] == "ATL"
    assert write.row["releasable_to"] == ["BDR"]


# -- telemetry_windows --------------------------------------------------------

def test_telemetry_windows_renames_wear_trends_column():
    decoded = {
        "asset_id": "USA-ARMY-1HBCT-M1A2-4773",
        "platform_variant": "M1A2-SEPv3",
        "fluid_trends": {"fuel_remaining": {"slope": -1.2}},
        "consumable_trends": [{"slot": "main_gun"}],
        "wear_trends": [{"component": "transmission"}],
        "window": {"sample_count": 30, "duration": "900s"},
        "computed_at": "2026-05-14T03:00:00Z",
    }
    write = get_handler("telemetry_windows")("USA-ARMY-1HBCT-M1A2-4773", decoded)
    assert write is not None
    assert write.table == "asset_telemetry_windows"
    # proto field `wear_trends` -> column `component_wear_trends`
    assert write.row["component_wear_trends"] == [{"component": "transmission"}]
    assert write.row["fluid_trends"] == {"fuel_remaining": {"slope": -1.2}}
    assert write.row["window_duration_seconds"] == 900
    assert write.row["sample_count"] == 30


def test_telemetry_windows_element_rollup_stored_verbatim():
    rollup = {
        "profile_name": "profile-x",
        "element_count": 23000,
        "critical_count": 12,
        "degraded_count": 340,
        "avg_temp_c": 41.5,
        "avg_load_pct": 62.25,
        "observed_at": "2026-05-14T03:00:00Z",
        "core_temp_c": 55.0,
    }
    decoded = {"asset_id": "A1", "element_rollup": rollup}
    write = get_handler("telemetry_windows")("A1", decoded)
    assert write.row["element_rollup"] == rollup
    assert "element_rollup" in write.jsonb_columns


def test_telemetry_windows_without_element_rollup_is_none():
    write = get_handler("telemetry_windows")("A1", {"asset_id": "A1"})
    assert write.row["element_rollup"] is None


# -- origin-node provenance (ADR-0022) ----------------------------------------
# Every per-asset projection row carries edge_id / region_id. Single-tier
# today (constant defaults), but the handler output is shaped for the
# edge->regional->HQ hierarchy from the start. If a handler stops emitting
# these, a flat-topology assumption has hardened — that is what this guards.

def test_every_per_asset_handler_emits_origin_provenance():
    # Configure the resolver explicitly. This test predates edge_assignment —
    # its comment above still says "constant defaults" — and when constants
    # became a configured strategy it kept asserting edge-01 while depending
    # on whatever the last test to touch the module singleton had installed.
    # Run after test_edge_assignment.py it inherited that file's no-op
    # (edge-unspecified); run alone it hit "configure() not called" instead.
    # Two different failures from one missing setup, neither of which is what
    # the test is about.
    #
    # What it IS about is the line in the comment above: every per-asset
    # handler emits edge_id/region_id. Pinning the resolver to a known
    # fallback keeps that assertion exact and removes the cross-file
    # dependency — the values below are the resolver's answer, not a
    # constant the handler invented.
    # configure() rather than configure_from_config(): the latter requires a
    # `strategy:` block, and this test wants the FALLBACK path specifically —
    # no asset here carries a position or a prefix to strategise on.
    from edge_assignment import FallbackAssignment, configure
    configure(strategy=lambda ctx: None,
              fallback=FallbackAssignment("edge-01", "region-01"))

    cases = [
        ("cm_state", "A1", {"asset_id": "A1", "lifecycle": 2}),
        ("logistics_status", "A1", {"status": {"asset_id": "A1"}}),
        ("telemetry_latest", "A1", {"asset": {"asset_id": "A1"}}),
        ("telemetry_windows", "A1", {"asset_id": "A1"}),
        ("tactical_events", "A1", {
            "id": "ce-1", "source": "x", "type": "y",
            "subject": "A1", "time": "2026-05-14T03:00:00Z",
        }),
    ]
    for handler_name, key, decoded in cases:
        write = get_handler(handler_name)(key, decoded)
        assert write is not None, handler_name
        assert write.row["edge_id"] == "edge-01", handler_name
        assert write.row["region_id"] == "region-01", handler_name


# -- releasability labels (ADR-0029 §3) ---------------------------------------
#
# The projector CARRIES labels; it never derives them. These tests pin both
# halves of that, and the absence half is the one that matters: a handler that
# quietly substituted "" or "UNKNOWN" would produce rows that look labelled,
# that no policy could ever release, and that the §7 completeness gate would
# count as DONE. Every one of these absence assertions is the red-check for a
# defect that would otherwise be invisible in the database.

def _labelled_prov(**extra):
    return {"producer_id": "dis-ingestor-binary",
            "originator_nation": "ATL",
            "releasable_to": ["BDR"], **extra}


def test_telemetry_latest_carries_releasability_labels():
    decoded = {"asset": {"asset_id": "dis:1:1:1000"},
               "provenance": _labelled_prov()}
    write = get_handler("telemetry_latest")("dis:1:1:1000", decoded)
    assert write.row["originator_nation"] == "ATL"
    assert write.row["releasable_to"] == ["BDR"]


def test_telemetry_latest_absent_labels_stay_absent():
    """No labels on the wire -> no label columns in the row -> NULL in
    Postgres -> the §7 gate counts the row. This is the whole mechanism."""
    decoded = {"asset": {"asset_id": "dis:9:9:9999"},
               "provenance": {"producer_id": "dis-ingestor-binary"}}
    write = get_handler("telemetry_latest")("dis:9:9:9999", decoded)
    assert "originator_nation" not in write.row
    assert "releasable_to" not in write.row


def test_empty_string_nation_is_unlabelled_not_labelled_empty():
    """proto3 cannot distinguish "said nothing" from "said empty", so the
    consumer must not pretend it can. Both read as UNLABELLED — the safe
    direction under deny-unlabeled."""
    decoded = {"asset": {"asset_id": "a"},
               "provenance": {"originator_nation": "", "releasable_to": []}}
    write = get_handler("telemetry_latest")("a", decoded)
    assert "originator_nation" not in write.row


def test_declared_nation_with_no_further_release_is_still_labelled():
    """The common coalition posture: an asset released to nobody else. Both
    columns must be written, so the row is LABELLED rather than half-labelled
    — otherwise the gate cannot tell it from an asset nobody declared."""
    decoded = {"asset": {"asset_id": "a"},
               "provenance": {"originator_nation": "ATL", "releasable_to": []}}
    write = get_handler("telemetry_latest")("a", decoded)
    assert write.row["originator_nation"] == "ATL"
    assert write.row["releasable_to"] == []


def test_logistics_status_propagates_labels_onto_derived_row():
    """A derived row without labels is a leak by omission. Fusion propagates
    the source asset's labels; this pins that the projector persists them."""
    decoded = {"status": {"asset_id": "dis:1:1:1000",
                          "overall_severity": "LOGISTICS_SEVERITY_OK"},
               "provenance": _labelled_prov(edge_id="edge-01",
                                            region_id="region-east")}
    write = get_handler("logistics_status")("dis:1:1:1000", decoded)
    assert write.row["originator_nation"] == "ATL"
    assert write.row["releasable_to"] == ["BDR"]


def test_cm_state_reads_labels_from_the_top_level_envelope():
    """asset-cm-state is JSON, not proto (ADR-0018), and cm-service stamps
    origin at the top level rather than in a nested provenance block. The
    labels follow the same shape — but the ABSENCE semantics must be
    identical to every other table, which is why one helper serves both."""
    decoded = {"asset_id": "dis:1:1:1000", "edge_id": "edge-01",
               "region_id": "region-east",
               "originator_nation": "BDR", "releasable_to": []}
    write = get_handler("cm_state")("dis:1:1:1000", decoded)
    assert write.row["originator_nation"] == "BDR"
    assert write.row["releasable_to"] == []


def test_cm_state_absent_labels_stay_absent():
    decoded = {"asset_id": "x", "edge_id": "edge-01", "region_id": "region-east"}
    write = get_handler("cm_state")("x", decoded)
    assert "originator_nation" not in write.row


def test_label_columns_are_never_jsonb():
    """releasable_to is text[], not jsonb. If it were json.dumps'd the GIN
    array-containment index the read-path filter depends on would never
    match, and the failure would look like "user sees nothing" rather than
    like a type error — indistinguishable from correct denial."""
    decoded = {"asset": {"asset_id": "a"}, "provenance": _labelled_prov()}
    write = get_handler("telemetry_latest")("a", decoded)
    assert "releasable_to" not in write.jsonb_columns
    assert "originator_nation" not in write.jsonb_columns


# -- releasability labels on element and window rows ---------------------------
# The read filter refuses rows with both labels NULL, so the labels the
# producer sends must reach the row.

# (asset_element_telemetry is a custom handler now; its label tests live in
# test_element_state.py.)


def test_telemetry_windows_provenance_labels_reach_row():
    decoded = {"asset_id": "A1",
               "provenance": {"edge_id": "e1", "region_id": "r1",
                              "originator_nation": "ATL"}}
    write = get_handler("telemetry_windows")("A1", decoded)
    assert write.row["originator_nation"] == "ATL"
    assert write.row["releasable_to"] == []


def test_telemetry_windows_provenance_without_nation_omits_labels():
    decoded = {"asset_id": "A1",
               "provenance": {"edge_id": "e1", "region_id": "r1"}}
    write = get_handler("telemetry_windows")("A1", decoded)
    assert "originator_nation" not in write.row
    assert "releasable_to" not in write.row


# -- releasability labels on element inventory rows ----------------------------
# inventory_items is a labelled table at the row filter, so the labels the
# producer sends must reach the row.

def _inventory(**extra):
    decoded = {"asset_id": "A1", "layer_name": "L1", **extra}
    return get_handler("asset_element_inventory")("A1", decoded)


def test_element_inventory_top_level_labels_reach_row():
    write = _inventory(originator_nation="ATL", releasable_to=[])
    assert write.row["originator_nation"] == "ATL"
    assert write.row["releasable_to"] == []


def test_element_inventory_top_level_releasable_to_carried():
    write = _inventory(originator_nation="ATL", releasable_to=["BDR"])
    assert write.row["releasable_to"] == ["BDR"]


def test_element_inventory_unlabelled_omits_both_keys():
    write = _inventory()
    assert "originator_nation" not in write.row
    assert "releasable_to" not in write.row


def test_element_inventory_nested_provenance_labels_carried():
    write = _inventory(provenance={"originator_nation": "ATL",
                                   "releasable_to": ["BDR"]})
    assert write.row["originator_nation"] == "ATL"
    assert write.row["releasable_to"] == ["BDR"]


# -- telemetry_latest: a deactivated asset returns when it reappears ----------

_KIN = {"position": {"ecef": {"x": {"value": 1.0, "unit": "m"}}}}
_DIS_PROV = {"producer_id": "dis-ingestor-binary",
             "source_protocol": "DIS/IEEE-1278.1-binary",
             "sample_time": "2026-05-14T03:00:00Z"}


def test_telemetry_latest_kinematics_without_claim_sets_revive():
    decoded = {
        "asset": {"asset_id": "dis:1:1:1007"},
        "kinematics": _KIN,
        "operational_state": {"health_state": "HEALTH_STATE_NOMINAL"},
        "provenance": _DIS_PROV,
    }
    write = get_handler("telemetry_latest")("dis:1:1:1007", decoded)
    assert write.revive == Revive(
        column="operational_status",
        from_values=("deactivated",),
        to_value="operational",
        at_column="operational_status_at",
        at_from="updated_at",
    )
    # the CASE must be the only assignment to these columns
    assert "operational_status" not in write.row
    assert "operational_status_at" not in write.row
    assert "updated_at" in write.row


def test_telemetry_latest_deactivated_claim_with_kinematics_has_no_revive():
    decoded = {
        "asset": {"asset_id": "dis:1:1:1007"},
        "kinematics": _KIN,
        "operational_state": {"operational_status": "OPERATIONAL_STATUS_DEACTIVATED"},
        "provenance": _DIS_PROV,
    }
    write = get_handler("telemetry_latest")("dis:1:1:1007", decoded)
    assert write.revive is None
    assert write.row["operational_status"] == "deactivated"


def test_telemetry_latest_dis_destroyed_fallback_has_no_revive():
    decoded = {
        "asset": {"asset_id": "dis:1:1:1005"},
        "kinematics": _KIN,
        "operational_state": {"health_state": "HEALTH_STATE_FAILED"},
        "provenance": _DIS_PROV,
    }
    write = get_handler("telemetry_latest")("dis:1:1:1005", decoded)
    assert write.revive is None
    assert write.row["operational_status"] == "destroyed"


def test_telemetry_latest_status_only_record_has_no_revive():
    decoded = {
        "asset": {"asset_id": "dis:1:1:1007"},
        "operational_state": {"operational_status": "OPERATIONAL_STATUS_DEACTIVATED"},
        "provenance": _DIS_PROV,
    }
    write = get_handler("telemetry_latest")("dis:1:1:1007", decoded)
    assert write.revive is None


def test_telemetry_latest_no_kinematics_and_no_claim_has_no_revive():
    decoded = {
        "asset": {"asset_id": "dis:1:1:1007"},
        "operational_state": {"health_state": "HEALTH_STATE_NOMINAL"},
        "provenance": _DIS_PROV,
    }
    write = get_handler("telemetry_latest")("dis:1:1:1007", decoded)
    assert write.revive is None


def test_cm_state_last_observed_at_is_null_with_or_without_the_input():
    h = get_handler("cm_state")
    with_clock = h("A1", {"lifecycle": 2, "last_observed_at_ns": 1778738710276935936})
    without = h("A1", {"lifecycle": 2})
    assert with_clock.row["last_observed_at"] is None
    assert without.row["last_observed_at"] is None
    assert "last_observed_at" in without.row
