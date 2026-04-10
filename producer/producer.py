"""
Producer Vélib' – lit l'API open data Paris et publie dans Kafka.
Source : https://opendata.paris.fr (API vélib-disponibilite-en-temps-reel)
Expose des métriques Prometheus sur le port 8000.
"""

import datetime
import json
import logging
import os
import time

import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError
from prometheus_client import Counter, Gauge, Histogram, start_http_server

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

# ── Configuration ──────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "velib-stations")
FETCH_INTERVAL = int(os.getenv("FETCH_INTERVAL_SECONDS", "60"))
METRICS_PORT = int(os.getenv("METRICS_PORT", "8000"))

# API opendata Paris (HTTPS accessible depuis Docker)
API_BASE_URL = (
    "https://opendata.paris.fr/api/explore/v2.1/catalog/datasets"
    "/velib-disponibilite-en-temps-reel/records"
)
API_PAGE_SIZE = 100   # max autorisé par l'API

# ── Métriques Prometheus ───────────────────────────────────────────────────────
messages_produced = Counter(
    "velib_messages_produced_total",
    "Nombre total de messages publiés dans Kafka",
)
api_errors = Counter(
    "velib_api_errors_total",
    "Nombre total d'erreurs lors de l'appel à l'API Vélib'",
)
kafka_errors = Counter(
    "velib_kafka_errors_total",
    "Nombre total d'erreurs lors de la publication Kafka",
)
api_request_duration = Histogram(
    "velib_api_request_duration_seconds",
    "Durée des requêtes vers l'API Vélib' (secondes)",
    buckets=[0.1, 0.25, 0.5, 1.0, 2.0, 5.0],
)
stations_fetched = Gauge(
    "velib_stations_fetched",
    "Nombre de stations récupérées lors du dernier appel",
)


# ── Fonctions pures (testables) ────────────────────────────────────────────────

def iso_to_unix(iso_str) -> int:
    """Convertit une chaîne ISO 8601 en timestamp Unix (int)."""
    if not iso_str:
        return 0
    try:
        dt = datetime.datetime.fromisoformat(str(iso_str))
        return int(dt.timestamp())
    except (ValueError, TypeError):
        return 0


def build_message(record: dict, timestamp: int) -> dict:
    """
    Construit un message Kafka normalisé à partir d'un enregistrement
    de l'API opendata Paris.

    Champs source (API Paris) :
      stationcode, numbikesavailable, mechanical, ebike,
      numdocksavailable, is_installed, is_returning, is_renting, duedate
    """
    return {
        "station_id": record.get("stationcode"),
        "name": record.get("name", ""),
        "num_bikes_available": record.get("numbikesavailable", 0),
        "num_bikes_available_types": [
            {"mechanical": record.get("mechanical", 0)},
            {"ebike": record.get("ebike", 0)},
        ],
        "num_docks_available": record.get("numdocksavailable", 0),
        "capacity": record.get("capacity", 0),
        "is_installed": 1 if record.get("is_installed") == "OUI" else 0,
        "is_returning": 1 if record.get("is_returning") == "OUI" else 0,
        "is_renting": 1 if record.get("is_renting") == "OUI" else 0,
        "last_reported": iso_to_unix(record.get("duedate")),
        "fetched_at": timestamp,
    }


def parse_station_data(data: dict) -> tuple:
    """
    Parse la réponse paginée de l'API opendata Paris.
    Retourne (messages, timestamp).
    """
    records = data.get("results", [])
    timestamp = int(time.time())
    messages = [build_message(r, timestamp) for r in records]
    return messages, timestamp


# ── Appel API paginé ───────────────────────────────────────────────────────────

def fetch_all_stations() -> list:
    """
    Récupère toutes les stations via pagination (max 100 par page).
    Retourne la liste complète des records bruts.
    """
    all_records = []
    offset = 0

    with api_request_duration.time():
        # Premier appel pour connaître le total
        resp = requests.get(
            API_BASE_URL,
            params={"limit": API_PAGE_SIZE, "offset": 0},
            timeout=15,
        )
        resp.raise_for_status()
        first_page = resp.json()
        total = first_page.get("total_count", 0)
        all_records.extend(first_page.get("results", []))
        offset = API_PAGE_SIZE

        # Pages suivantes
        while offset < total:
            resp = requests.get(
                API_BASE_URL,
                params={"limit": API_PAGE_SIZE, "offset": offset},
                timeout=15,
            )
            resp.raise_for_status()
            page = resp.json()
            all_records.extend(page.get("results", []))
            offset += API_PAGE_SIZE

    return all_records


# ── Connexion Kafka ────────────────────────────────────────────────────────────

def create_kafka_producer() -> KafkaProducer:
    """Crée un KafkaProducer avec retry illimité."""
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                retries=5,
                acks="all",
            )
            logger.info("Connecté à Kafka sur %s", KAFKA_BOOTSTRAP)
            return producer
        except KafkaError as exc:
            logger.error("Kafka indisponible : %s. Retry dans 5s…", exc)
            time.sleep(5)


# ── Boucle principale ──────────────────────────────────────────────────────────

def run() -> None:
    start_http_server(METRICS_PORT)
    logger.info("Serveur de métriques démarré sur le port %d", METRICS_PORT)

    producer = create_kafka_producer()

    while True:
        try:
            records = fetch_all_stations()
            timestamp = int(time.time())
            msgs = [build_message(r, timestamp) for r in records]

            stations_fetched.set(len(msgs))
            logger.info("Fetched %d stations depuis l'API Paris opendata", len(msgs))

            for msg in msgs:
                producer.send(
                    KAFKA_TOPIC,
                    key=str(msg["station_id"]),
                    value=msg,
                )
                messages_produced.inc()

            producer.flush()
            logger.info("Publié %d messages dans le topic '%s'", len(msgs), KAFKA_TOPIC)

        except requests.RequestException as exc:
            api_errors.inc()
            logger.error("Erreur API : %s", exc)
        except KafkaError as exc:
            kafka_errors.inc()
            logger.error("Erreur Kafka : %s", exc)
        except Exception as exc:  # noqa: BLE001
            logger.error("Erreur inattendue : %s", exc)

        time.sleep(FETCH_INTERVAL)


if __name__ == "__main__":
    run()
