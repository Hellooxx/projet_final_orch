"""
Tests unitaires – Producer Vélib'
Vérifie la logique de parsing et de construction des messages Kafka.
Source API : opendata.paris.fr (champs : stationcode, numbikesavailable, …)
"""

import sys
import time
from pathlib import Path
from unittest.mock import MagicMock

import pytest

# Ajout du répertoire producer au path Python
sys.path.insert(0, str(Path(__file__).parent.parent / "producer"))

# Mock prometheus_client avant l'import du module
prometheus_mock = MagicMock()
prometheus_mock.Counter.return_value = MagicMock(inc=MagicMock())
prometheus_mock.Gauge.return_value = MagicMock(set=MagicMock())
prometheus_mock.Histogram.return_value = MagicMock(
    time=MagicMock(return_value=MagicMock(
        __enter__=MagicMock(return_value=None),
        __exit__=MagicMock(return_value=False),
    ))
)
sys.modules["prometheus_client"] = prometheus_mock

import producer  # noqa: E402


# ── Helpers ────────────────────────────────────────────────────────────────────

def _paris_record(**kwargs):
    """Construit un enregistrement au format API opendata Paris."""
    defaults = {
        "stationcode": "12109",
        "name": "Opéra",
        "numbikesavailable": 5,
        "mechanical": 3,
        "ebike": 2,
        "numdocksavailable": 20,
        "capacity": 25,
        "is_installed": "OUI",
        "is_returning": "OUI",
        "is_renting": "OUI",
        "duedate": "2026-04-10T12:00:00+00:00",
    }
    defaults.update(kwargs)
    return defaults


# ── Tests iso_to_unix ──────────────────────────────────────────────────────────

class TestIsoToUnix:
    def test_valid_iso_string(self):
        ts = producer.iso_to_unix("2026-04-10T12:00:00+00:00")
        assert isinstance(ts, int)
        assert ts > 0

    def test_empty_string_returns_zero(self):
        assert producer.iso_to_unix("") == 0

    def test_none_returns_zero(self):
        assert producer.iso_to_unix(None) == 0

    def test_invalid_string_returns_zero(self):
        assert producer.iso_to_unix("not-a-date") == 0

    def test_known_timestamp(self):
        # 2024-01-01T00:00:00+00:00 → 1704067200
        ts = producer.iso_to_unix("2024-01-01T00:00:00+00:00")
        assert ts == 1704067200


# ── Tests build_message ────────────────────────────────────────────────────────

class TestBuildMessage:
    def test_station_id_mapped_from_stationcode(self):
        msg = producer.build_message(_paris_record(stationcode="99001"), timestamp=0)
        assert msg["station_id"] == "99001"

    def test_bikes_available(self):
        msg = producer.build_message(_paris_record(numbikesavailable=7), timestamp=0)
        assert msg["num_bikes_available"] == 7

    def test_docks_available(self):
        msg = producer.build_message(_paris_record(numdocksavailable=12), timestamp=0)
        assert msg["num_docks_available"] == 12

    def test_bike_types_contain_mechanical_and_ebike(self):
        msg = producer.build_message(_paris_record(mechanical=4, ebike=1), timestamp=0)
        types = msg["num_bikes_available_types"]
        mechanical = sum(t.get("mechanical", 0) for t in types)
        ebike = sum(t.get("ebike", 0) for t in types)
        assert mechanical == 4
        assert ebike == 1

    def test_is_installed_oui_maps_to_1(self):
        msg = producer.build_message(_paris_record(is_installed="OUI"), timestamp=0)
        assert msg["is_installed"] == 1

    def test_is_installed_non_maps_to_0(self):
        msg = producer.build_message(_paris_record(is_installed="NON"), timestamp=0)
        assert msg["is_installed"] == 0

    def test_is_renting_and_returning(self):
        msg = producer.build_message(
            _paris_record(is_renting="OUI", is_returning="NON"), timestamp=0
        )
        assert msg["is_renting"] == 1
        assert msg["is_returning"] == 0

    def test_duedate_converted_to_unix(self):
        msg = producer.build_message(
            _paris_record(duedate="2024-01-01T00:00:00+00:00"), timestamp=0
        )
        assert msg["last_reported"] == 1704067200

    def test_fetched_at_is_timestamp_arg(self):
        msg = producer.build_message(_paris_record(), timestamp=99999)
        assert msg["fetched_at"] == 99999

    def test_missing_fields_have_defaults(self):
        msg = producer.build_message({}, timestamp=0)
        assert msg["station_id"] is None
        assert msg["num_bikes_available"] == 0
        assert msg["num_docks_available"] == 0
        assert msg["is_installed"] == 0


# ── Tests parse_station_data ───────────────────────────────────────────────────

class TestParseStationData:
    def test_returns_all_records(self):
        data = {
            "total_count": 3,
            "results": [
                _paris_record(stationcode="A"),
                _paris_record(stationcode="B"),
                _paris_record(stationcode="C"),
            ],
        }
        messages, ts = producer.parse_station_data(data)
        assert len(messages) == 3

    def test_timestamp_is_close_to_now(self):
        before = int(time.time())
        _, ts = producer.parse_station_data({"results": []})
        after = int(time.time())
        assert before <= ts <= after + 1

    def test_empty_results_returns_empty_list(self):
        messages, _ = producer.parse_station_data({"results": []})
        assert messages == []

    def test_empty_dict_returns_empty_list(self):
        messages, _ = producer.parse_station_data({})
        assert messages == []

    def test_station_ids_preserved(self):
        data = {
            "results": [
                _paris_record(stationcode="X1"),
                _paris_record(stationcode="X2"),
            ]
        }
        messages, _ = producer.parse_station_data(data)
        assert [m["station_id"] for m in messages] == ["X1", "X2"]

    def test_all_messages_share_same_timestamp(self):
        data = {"results": [_paris_record(), _paris_record()]}
        messages, ts = producer.parse_station_data(data)
        assert all(m["fetched_at"] == ts for m in messages)
