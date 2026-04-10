"""
Consumer Vélib' – lit le topic Kafka et insère dans PostgreSQL.
Expose des métriques Prometheus sur le port 8001.
"""

import json
import logging
import os
import time

import psycopg2
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from prometheus_client import Counter, Histogram, start_http_server
from psycopg2.extras import execute_values

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

# ── Configuration ──────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "velib-stations")
KAFKA_GROUP = os.getenv("KAFKA_GROUP_ID", "velib-consumer-group")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://velib:velib@postgres:5432/velib")
METRICS_PORT = int(os.getenv("METRICS_PORT", "8001"))
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "100"))

# ── Métriques Prometheus ───────────────────────────────────────────────────────
messages_consumed = Counter(
    "velib_messages_consumed_total",
    "Nombre total de messages consommés depuis Kafka",
)
rows_inserted = Counter(
    "velib_rows_inserted_total",
    "Nombre total de lignes insérées en base de données",
)
consumer_errors = Counter(
    "velib_consumer_errors_total",
    "Nombre total d'erreurs de désérialisation / traitement",
)
db_errors = Counter(
    "velib_db_errors_total",
    "Nombre total d'erreurs lors de l'insertion en base",
)
processing_duration = Histogram(
    "velib_processing_duration_seconds",
    "Durée de traitement d'un lot de messages (secondes)",
    buckets=[0.01, 0.05, 0.1, 0.5, 1.0, 5.0],
)

# ── DDL ────────────────────────────────────────────────────────────────────────
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS raw_station_status (
    id              SERIAL PRIMARY KEY,
    station_id      VARCHAR(50)  NOT NULL,
    num_bikes_available     INTEGER      DEFAULT 0,
    num_bikes_mechanical    INTEGER      DEFAULT 0,
    num_bikes_ebike         INTEGER      DEFAULT 0,
    num_docks_available     INTEGER      DEFAULT 0,
    is_installed    BOOLEAN      DEFAULT TRUE,
    is_returning    BOOLEAN      DEFAULT TRUE,
    is_renting      BOOLEAN      DEFAULT TRUE,
    last_reported   BIGINT,
    fetched_at      BIGINT,
    inserted_at     TIMESTAMP    DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_raw_station_inserted
    ON raw_station_status (inserted_at);
CREATE INDEX IF NOT EXISTS idx_raw_station_id
    ON raw_station_status (station_id);
"""

INSERT_SQL = """
INSERT INTO raw_station_status (
    station_id, num_bikes_available, num_bikes_mechanical, num_bikes_ebike,
    num_docks_available, is_installed, is_returning, is_renting,
    last_reported, fetched_at
) VALUES %s
"""


# ── Fonctions pures (testables) ────────────────────────────────────────────────

def parse_bike_types(types_list: list) -> tuple:
    """
    Extrait le nombre de vélos mécaniques et électriques.

    Exemples de format API :
      [{"mechanical": 3}, {"ebike": 2}]
      [{"mechanical": 3, "ebike": 2}]
    """
    mechanical = 0
    ebike = 0
    if isinstance(types_list, list):
        for item in types_list:
            if isinstance(item, dict):
                mechanical += item.get("mechanical", 0)
                ebike += item.get("ebike", 0)
    return mechanical, ebike


def build_record(data: dict) -> tuple:
    """Construit un tuple prêt à être inséré en base."""
    mechanical, ebike = parse_bike_types(data.get("num_bikes_available_types", []))
    return (
        str(data.get("station_id", "")),
        data.get("num_bikes_available", 0),
        mechanical,
        ebike,
        data.get("num_docks_available", 0),
        bool(data.get("is_installed", 1)),
        bool(data.get("is_returning", 1)),
        bool(data.get("is_renting", 1)),
        data.get("last_reported", 0),
        data.get("fetched_at", 0),
    )


# ── Connexions ─────────────────────────────────────────────────────────────────

def get_db_connection():
    """Ouvre une connexion PostgreSQL avec retry."""
    while True:
        try:
            conn = psycopg2.connect(DATABASE_URL)
            logger.info("Connecté à PostgreSQL")
            return conn
        except psycopg2.OperationalError as exc:
            logger.error("PostgreSQL indisponible : %s. Retry dans 5s…", exc)
            time.sleep(5)


def create_kafka_consumer() -> KafkaConsumer:
    """Crée un KafkaConsumer avec retry."""
    while True:
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id=KAFKA_GROUP,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                session_timeout_ms=30000,
            )
            logger.info("Connecté à Kafka, topic '%s'", KAFKA_TOPIC)
            return consumer
        except KafkaError as exc:
            logger.error("Kafka indisponible : %s. Retry dans 5s…", exc)
            time.sleep(5)


def flush_batch(conn, batch: list) -> None:
    """Insère un lot de records en base."""
    with conn.cursor() as cur:
        execute_values(cur, INSERT_SQL, batch)
    conn.commit()


# ── Boucle principale ──────────────────────────────────────────────────────────

def run() -> None:
    start_http_server(METRICS_PORT)
    logger.info("Serveur de métriques démarré sur le port %d", METRICS_PORT)

    conn = get_db_connection()
    with conn.cursor() as cur:
        cur.execute(CREATE_TABLE_SQL)
    conn.commit()
    logger.info("Tables initialisées")

    consumer = create_kafka_consumer()
    batch = []

    for message in consumer:
        try:
            with processing_duration.time():
                data = message.value
                messages_consumed.inc()
                batch.append(build_record(data))

                if len(batch) >= BATCH_SIZE:
                    flush_batch(conn, batch)
                    rows_inserted.inc(len(batch))
                    logger.info("Lot de %d records inséré", len(batch))
                    batch = []

        except psycopg2.Error as exc:
            db_errors.inc()
            logger.error("Erreur DB lors de l'insertion : %s", exc)
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001
                pass
            conn = get_db_connection()
            batch = []

        except (json.JSONDecodeError, KeyError, TypeError) as exc:
            consumer_errors.inc()
            logger.error("Erreur de désérialisation : %s", exc)

        except Exception as exc:  # noqa: BLE001
            consumer_errors.inc()
            logger.error("Erreur inattendue : %s", exc)


if __name__ == "__main__":
    run()
