"""
DAG Airflow – Pipeline Vélib'
Orchestration : agrégation horaire + contrôle qualité des données.
Planification : toutes les 5 minutes.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator

# ── Paramètres par défaut ──────────────────────────────────────────────────────
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

dag = DAG(
    "velib_pipeline",
    default_args=default_args,
    description="Pipeline Vélib' : agrégation et contrôle qualité",
    schedule_interval="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["velib", "pipeline", "production"],
)

# ── SQL ────────────────────────────────────────────────────────────────────────

CREATE_AGG_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS hourly_station_stats (
    id                  SERIAL PRIMARY KEY,
    station_id          VARCHAR(50) NOT NULL,
    hour                TIMESTAMP   NOT NULL,
    avg_bikes_available FLOAT,
    avg_docks_available FLOAT,
    avg_mechanical      FLOAT,
    avg_ebike           FLOAT,
    min_bikes           INTEGER,
    max_bikes           INTEGER,
    record_count        INTEGER,
    created_at          TIMESTAMP DEFAULT NOW(),
    UNIQUE (station_id, hour)
);
"""

AGGREGATE_HOURLY_SQL = """
INSERT INTO hourly_station_stats (
    station_id, hour,
    avg_bikes_available, avg_docks_available,
    avg_mechanical, avg_ebike,
    min_bikes, max_bikes, record_count
)
SELECT
    station_id,
    date_trunc('hour', to_timestamp(fetched_at))        AS hour,
    AVG(num_bikes_available)::FLOAT                     AS avg_bikes_available,
    AVG(num_docks_available)::FLOAT                     AS avg_docks_available,
    AVG(num_bikes_mechanical)::FLOAT                    AS avg_mechanical,
    AVG(num_bikes_ebike)::FLOAT                         AS avg_ebike,
    MIN(num_bikes_available)                            AS min_bikes,
    MAX(num_bikes_available)                            AS max_bikes,
    COUNT(*)                                            AS record_count
FROM raw_station_status
WHERE inserted_at >= NOW() - INTERVAL '2 hours'
GROUP BY station_id, date_trunc('hour', to_timestamp(fetched_at))
ON CONFLICT (station_id, hour) DO UPDATE SET
    avg_bikes_available = EXCLUDED.avg_bikes_available,
    avg_docks_available = EXCLUDED.avg_docks_available,
    avg_mechanical      = EXCLUDED.avg_mechanical,
    avg_ebike           = EXCLUDED.avg_ebike,
    min_bikes           = EXCLUDED.min_bikes,
    max_bikes           = EXCLUDED.max_bikes,
    record_count        = EXCLUDED.record_count;
"""


# ── Fonctions Python ───────────────────────────────────────────────────────────

def check_data_freshness(**context) -> None:
    """
    Vérifie qu'au moins un record a été inséré dans les 10 dernières minutes.
    Fait échouer le DAG si la pipeline est silencieuse (alerte opérationnelle).
    """
    hook = PostgresHook(postgres_conn_id="velib_postgres")

    result = hook.get_first(
        """
        SELECT COUNT(*), MAX(inserted_at)
        FROM   raw_station_status
        WHERE  inserted_at >= NOW() - INTERVAL '10 minutes'
        """
    )
    count, last_insert = result if result else (0, None)

    if count == 0:
        raise ValueError(
            f"ALERTE : aucune donnée reçue depuis 10 minutes ! "
            f"Dernier insert connu : {last_insert}"
        )

    context["task_instance"].xcom_push(key="fresh_records", value=count)
    print(f"[OK] Fraîcheur des données : {count} records dans les 10 dernières minutes")


def log_pipeline_stats(**context) -> None:
    """
    Calcule et journalise les statistiques globales de la pipeline :
    - volume total ingéré
    - stations saturées (0 vélo ou 0 borne)
    - stations les plus actives
    """
    hook = PostgresHook(postgres_conn_id="velib_postgres")

    # Volume total
    total = hook.get_first("SELECT COUNT(*) FROM raw_station_status")[0]
    print(f"Volume total en base : {total:,} lignes")

    # Stations avec 0 vélo disponible (saturées)
    saturated = hook.get_records(
        """
        SELECT station_id, ROUND(AVG(num_bikes_available)::NUMERIC, 2) AS avg_bikes
        FROM   raw_station_status
        WHERE  inserted_at >= NOW() - INTERVAL '1 hour'
        GROUP  BY station_id
        HAVING AVG(num_bikes_available) = 0
        ORDER  BY station_id
        LIMIT  20
        """
    )
    if saturated:
        print(f"Stations sans vélo disponible ({len(saturated)}) :")
        for row in saturated:
            print(f"  - station {row[0]} : avg_bikes={row[1]}")
    else:
        print("Aucune station saturée détectée sur la dernière heure.")

    # Top 5 stations les plus chargées
    top = hook.get_records(
        """
        SELECT station_id, ROUND(AVG(num_bikes_available)::NUMERIC, 1) AS avg_bikes
        FROM   raw_station_status
        WHERE  inserted_at >= NOW() - INTERVAL '1 hour'
        GROUP  BY station_id
        ORDER  BY avg_bikes DESC
        LIMIT  5
        """
    )
    print("Top 5 stations (plus de vélos disponibles) :")
    for row in top:
        print(f"  + station {row[0]} : avg_bikes={row[1]}")


# ── Tâches ─────────────────────────────────────────────────────────────────────

init_agg_table = PostgresOperator(
    task_id="init_aggregation_table",
    postgres_conn_id="velib_postgres",
    sql=CREATE_AGG_TABLE_SQL,
    dag=dag,
)

check_freshness = PythonOperator(
    task_id="check_data_freshness",
    python_callable=check_data_freshness,
    dag=dag,
)

aggregate_hourly = PostgresOperator(
    task_id="aggregate_hourly_stats",
    postgres_conn_id="velib_postgres",
    sql=AGGREGATE_HOURLY_SQL,
    dag=dag,
)

pipeline_stats = PythonOperator(
    task_id="log_pipeline_stats",
    python_callable=log_pipeline_stats,
    dag=dag,
)

# ── Dépendances ────────────────────────────────────────────────────────────────
init_agg_table >> check_freshness >> aggregate_hourly >> pipeline_stats
