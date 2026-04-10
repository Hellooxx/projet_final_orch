"""
Tests unitaires – Consumer Vélib'
Vérifie la logique de désérialisation et de construction des records DB.
Les dépendances externes (Kafka, PostgreSQL, Prometheus) sont mockées.
"""

import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

# Ajout du répertoire consumer au path Python
sys.path.insert(0, str(Path(__file__).parent.parent / "consumer"))

# Mock des dépendances externes avant l'import du module
prometheus_mock = MagicMock()
prometheus_mock.Counter.return_value = MagicMock(inc=MagicMock())
prometheus_mock.Histogram.return_value = MagicMock(
    time=MagicMock(return_value=MagicMock(__enter__=MagicMock(return_value=None),
                                          __exit__=MagicMock(return_value=False)))
)
sys.modules["prometheus_client"] = prometheus_mock
sys.modules["psycopg2"] = MagicMock()
sys.modules["psycopg2.extras"] = MagicMock()
sys.modules["kafka"] = MagicMock()
sys.modules["kafka.errors"] = MagicMock()

import consumer  # noqa: E402


# ── Tests parse_bike_types ─────────────────────────────────────────────────────

class TestParseBikeTypes:
    def test_standard_format_two_dicts(self):
        """Format courant : une clé par dict."""
        types = [{"mechanical": 3}, {"ebike": 2}]
        mech, ebike = consumer.parse_bike_types(types)
        assert mech == 3
        assert ebike == 2

    def test_single_dict_format(self):
        """Format alternatif : un seul dict avec les deux clés."""
        types = [{"mechanical": 5, "ebike": 1}]
        mech, ebike = consumer.parse_bike_types(types)
        assert mech == 5
        assert ebike == 1

    def test_only_mechanical(self):
        types = [{"mechanical": 7}]
        mech, ebike = consumer.parse_bike_types(types)
        assert mech == 7
        assert ebike == 0

    def test_only_ebike(self):
        types = [{"ebike": 4}]
        mech, ebike = consumer.parse_bike_types(types)
        assert mech == 0
        assert ebike == 4

    def test_empty_list(self):
        mech, ebike = consumer.parse_bike_types([])
        assert mech == 0
        assert ebike == 0

    def test_none_input(self):
        mech, ebike = consumer.parse_bike_types(None)
        assert mech == 0
        assert ebike == 0

    def test_non_list_input(self):
        mech, ebike = consumer.parse_bike_types("invalid")
        assert mech == 0
        assert ebike == 0

    def test_multiple_entries_accumulate(self):
        """Les valeurs doivent s'additionner si plusieurs dicts."""
        types = [{"mechanical": 2}, {"mechanical": 1}, {"ebike": 3}]
        mech, ebike = consumer.parse_bike_types(types)
        assert mech == 3
        assert ebike == 3

    def test_zero_values(self):
        types = [{"mechanical": 0, "ebike": 0}]
        mech, ebike = consumer.parse_bike_types(types)
        assert mech == 0
        assert ebike == 0


# ── Tests build_record ─────────────────────────────────────────────────────────

class TestBuildRecord:
    def _full_message(self):
        return {
            "station_id": "12109",
            "num_bikes_available": 5,
            "num_bikes_available_types": [{"mechanical": 3}, {"ebike": 2}],
            "num_docks_available": 20,
            "is_installed": 1,
            "is_returning": 1,
            "is_renting": 1,
            "last_reported": 1700000000,
            "fetched_at": 1700000100,
        }

    def test_record_length(self):
        """Le tuple doit contenir exactement 10 champs (colonnes DB)."""
        record = consumer.build_record(self._full_message())
        assert len(record) == 10

    def test_station_id_is_string(self):
        record = consumer.build_record(self._full_message())
        assert isinstance(record[0], str)
        assert record[0] == "12109"

    def test_bike_counts_are_correct(self):
        record = consumer.build_record(self._full_message())
        # (station_id, num_bikes, mechanical, ebike, docks, ...)
        assert record[1] == 5    # num_bikes_available
        assert record[2] == 3    # mechanical
        assert record[3] == 2    # ebike
        assert record[4] == 20   # docks

    def test_boolean_fields(self):
        record = consumer.build_record(self._full_message())
        assert record[5] is True   # is_installed
        assert record[6] is True   # is_returning
        assert record[7] is True   # is_renting

    def test_boolean_conversion_from_int(self):
        """Les entiers 0 et 1 doivent être convertis en bool."""
        msg = self._full_message()
        msg["is_installed"] = 0
        msg["is_returning"] = 0
        record = consumer.build_record(msg)
        assert record[5] is False
        assert record[6] is False

    def test_timestamps(self):
        record = consumer.build_record(self._full_message())
        assert record[8] == 1700000000   # last_reported
        assert record[9] == 1700000100   # fetched_at

    def test_missing_fields_default_to_zero(self):
        record = consumer.build_record({})
        assert record[0] == ""   # station_id vide
        assert record[1] == 0
        assert record[2] == 0
        assert record[3] == 0
        assert record[4] == 0

    def test_station_id_int_is_cast_to_str(self):
        """Un station_id numérique doit être converti en str."""
        record = consumer.build_record({"station_id": 999})
        assert record[0] == "999"

    def test_no_bike_types_defaults_to_zero(self):
        msg = {"station_id": "X", "num_bikes_available_types": []}
        record = consumer.build_record(msg)
        assert record[2] == 0   # mechanical
        assert record[3] == 0   # ebike
