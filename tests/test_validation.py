"""Normalisation, contrat de données (JSON Schema), règles métier, déduplication."""
import copy

from connectors.fault_injection import CORRUPTIONS, corrupt_messages
from validation.normalize import compute_event_id, flatten_raw_message, normalize_price, to_utc_iso
from validation.validator import validate_observation


def test_flatten_one_observation_per_available_fuel(raw_message):
    obs = flatten_raw_message(raw_message)
    expected = {c.upper() for c in ("gazole", "sp95", "sp98", "e10", "e85", "gplc")
                if raw_message["payload"].get(f"{c}_prix") is not None}
    assert {o["fuel_type"] for o in obs} == expected
    assert all(o["correlation_id"] == raw_message["correlation_id"] for o in obs)


def test_real_data_is_valid(raw_message):
    for obs in flatten_raw_message(raw_message):
        assert validate_observation(obs) == [], obs


def test_normalization_rules():
    assert normalize_price("1859") == 1.859          # millièmes -> euros
    assert normalize_price(1.8594) == 1.859
    assert to_utc_iso("2026-11-27 08:31:00") == "2026-11-27T08:31:00Z"
    assert to_utc_iso("2026-11-27T08:31:00+01:00") == "2026-11-27T07:31:00Z"


def test_text_and_postal_code_normalization(raw_message):
    raw = copy.deepcopy(raw_message)
    raw["payload"].update(cp="6000", ville="  NICE  ", code_departement="6", id="6000001")
    obs = flatten_raw_message(raw)[0]
    assert obs["postal_code"] == "06000"
    assert obs["city"] == "Nice"
    assert obs["department_code"] == "06"
    assert obs["station_id"] == 6000001


def test_event_id_is_deterministic(raw_message):
    a = flatten_raw_message(raw_message)
    b = flatten_raw_message(copy.deepcopy(raw_message) | {"correlation_id": "other"})
    assert [o["event_id"] for o in a] == [o["event_id"] for o in b]
    assert compute_event_id(1, "E10", "t", 1.5) != compute_event_id(1, "E10", "t", 1.6)


def test_each_corruption_is_rejected(raw_message):
    for corrupt in CORRUPTIONS:
        raw = copy.deepcopy(raw_message)
        name = corrupt(raw["payload"])
        errors = [e for o in flatten_raw_message(raw) for e in validate_observation(o)]
        assert errors, f"la corruption {name} n'a pas été détectée"


def test_corrupt_messages_ratio(raw_message):
    msgs = [copy.deepcopy(raw_message) for _ in range(20)]
    out, n = corrupt_messages(msgs, 0.25)
    assert n == 5 and sum("_fault" in m for m in out) == 5
    assert all("_fault" not in m for m in msgs)  # les originaux ne sont pas modifiés


def test_error_metadata_is_explicit(raw_message):
    raw = copy.deepcopy(raw_message)
    raw["payload"]["cp"] = "ABC"
    errors = validate_observation(flatten_raw_message(raw)[0])
    assert {"field": "postal_code", "rule": "pattern"} == {k: errors[0][k] for k in ("field", "rule")}
