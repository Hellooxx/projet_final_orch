# Pipeline Vélib' Métropole – Kafka → Airflow → PostgreSQL

![CI](https://github.com/Hellooxx/projet_final_orch_donnees/actions/workflows/ci.yml/badge.svg)

Pipeline de données temps réel pour l'exploitation des données open data **Vélib' Métropole**.  
Architecture complète : ingestion, streaming, orchestration, entrepôt analytique, monitoring et alerting.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                        API Vélib' (open data)                       │
│          https://velib-metropole-opendata.smovengo.com              │
└───────────────────────────┬─────────────────────────────────────────┘
                            │ HTTP (toutes les 60s)
                            ▼
┌───────────────────────────────────────────────────────┐
│                      Producer (Python)                │
│  • Appel API Vélib'                                   │
│  • Publication dans Kafka (topic : velib-stations)    │
│  • Métriques Prometheus sur :8000                     │
└───────────────────────────┬───────────────────────────┘
                            │ Kafka (topic velib-stations)
                            ▼
┌───────────────────────────────────────────────────────┐
│                      Consumer (Python)                │
│  • Lecture depuis Kafka                               │
│  • Insertion batch dans PostgreSQL                    │
│  • Métriques Prometheus sur :8001                     │
└───────────────────────────┬───────────────────────────┘
                            │ SQL
                            ▼
┌───────────────────────────────────────────────────────┐
│               PostgreSQL – Data Warehouse             │
│  • raw_station_status   (données brutes)              │
│  • hourly_station_stats (agrégats horaires)           │
└───────────────────────────┬───────────────────────────┘
                            │ PostgresOperator
                            ▼
┌───────────────────────────────────────────────────────┐
│                  Airflow (orchestration)               │
│  • Contrôle de fraîcheur des données (10 min)         │
│  • Agrégation horaire par station                     │
│  • Détection des stations saturées                    │
│  • Planification : */5 * * * *                        │
└───────────────────────────────────────────────────────┘

Monitoring
┌──────────────┐     scrape      ┌──────────────┐    datasource   ┌──────────────┐
│  Prometheus  │◄────────────────│   Producer   │                 │    Grafana   │
│  :9090       │◄────────────────│   Consumer   │────────────────►│    :3000     │
│              │                 └──────────────┘                 └──────────────┘
│              │  alerting
│              │────────────────► Alertmanager :9093
└──────────────┘
```

---

## Démarrage rapide

### Prérequis

| Outil | Version minimale |
|---|---|
| Docker | 24.x |
| Docker Compose | v2.x |
| Git | 2.x |

### 1. Cloner le dépôt

```bash
git clone https://github.com/<VOTRE_USERNAME>/<VOTRE_REPO>.git
cd <VOTRE_REPO>
```

### 2. Lancer la stack complète

```bash
docker compose up -d
```

> Le premier démarrage télécharge les images (~3 Go) et initialise Airflow.
> Attendre ~2 minutes avant que tous les services soient opérationnels.

### 3. Vérifier que tout est démarré

```bash
docker compose ps
```

Tous les services doivent afficher l'état `running` (ou `healthy`).

---

## Accès aux interfaces

| Service | URL | Identifiants |
|---|---|---|
| **Airflow** | http://localhost:8088 | `admin` / `admin` |
| **Grafana** | http://localhost:3001 | `admin` / `admin` |
| **Prometheus** | http://localhost:9090 | — |
| **Alertmanager** | http://localhost:9093 | — |
| **Métriques Producer** | http://localhost:8000/metrics | — |
| **Métriques Consumer** | http://localhost:8001/metrics | — |

---

## Dashboard Grafana

Le dashboard **Vélib' Pipeline – Monitoring** est provisionné automatiquement au démarrage.

Accès direct : http://localhost:3001/d/velib-pipeline-01

### Panels disponibles

| Panel | Description |
|---|---|
| Messages produits / consommés (par minute) | Volume de données traitées par Kafka |
| Lignes insérées en base (par minute) | Débit d'écriture PostgreSQL |
| Stations actives (jauge) | Nombre de stations dans le dernier fetch |
| Erreurs API / Consumer / DB | Totaux cumulés par composant |
| Durée requête API (p50 / p95 / p99) | Latence vers l'API Vélib' |
| Activité des erreurs dans le temps | Histogramme des erreurs (barres) |
| Totaux cumulés | Stat panels résumés |

---

## Métriques exposées

### Producer (`localhost:8000/metrics`)

| Métrique | Type | Description |
|---|---|---|
| `velib_messages_produced_total` | Counter | Messages publiés dans Kafka |
| `velib_api_errors_total` | Counter | Erreurs lors de l'appel API |
| `velib_kafka_errors_total` | Counter | Erreurs lors de la publication Kafka |
| `velib_api_request_duration_seconds` | Histogram | Durée des appels à l'API (buckets) |
| `velib_stations_fetched` | Gauge | Nombre de stations dans le dernier appel |

### Consumer (`localhost:8001/metrics`)

| Métrique | Type | Description |
|---|---|---|
| `velib_messages_consumed_total` | Counter | Messages lus depuis Kafka |
| `velib_rows_inserted_total` | Counter | Lignes insérées en base |
| `velib_consumer_errors_total` | Counter | Erreurs de traitement / désérialisation |
| `velib_db_errors_total` | Counter | Erreurs d'insertion PostgreSQL |
| `velib_processing_duration_seconds` | Histogram | Durée de traitement par lot |

---

## Alertes configurées

Les règles sont définies dans [monitoring/prometheus/alert_rules.yml](monitoring/prometheus/alert_rules.yml).

| Alerte | Condition | Sévérité | Délai |
|---|---|---|---|
| `NoDataProduced` | Aucun message produit depuis 5 min | critical | 5 min |
| `HighApiErrorRate` | Plus d'1 erreur API / 2 min | warning | 3 min |
| `NoDataConsumed` | Aucun message consommé depuis 5 min | critical | 5 min |
| `DatabaseErrors` | Erreurs d'insertion DB détectées | warning | 2 min |
| `ConsumerLag` | Consumer ≥ 50 msg/s de retard sur le producer | warning | 5 min |
| `SlowApiResponse` | p95 durée API > 3 s | warning | 5 min |

---

## Description détaillée des étapes de traitement

### Étape 1 — Ingestion (Producer)

Le **producer** est un service Python qui tourne en continu et s'exécute selon le cycle suivant toutes les **60 secondes** :

1. Appel HTTP GET paginé vers l'API open data Paris (`opendata.paris.fr`), avec pages de 100 stations jusqu'à épuisement du total (~1 509 stations, 16 pages).
2. Pour chaque station : construction d'un message normalisé (champs renommés, timestamp ISO converti en Unix, booléens "OUI/NON" convertis en 0/1).
3. Publication de chaque message dans le topic Kafka `velib-stations` avec la clé `station_id` pour garantir l'ordre par station.
4. Gestion des erreurs : en cas d'indisponibilité de l'API, le producer incrémente le compteur `velib_api_errors_total` et attend le prochain cycle sans interrompre le service.

**Fréquence :** 60 secondes | **Volume :** ~1 509 messages/cycle | **Format :** JSON

---

### Étape 2 — Diffusion (Kafka)

Kafka agit comme **tampon découplant** le producer du consumer :

- Le topic `velib-stations` est partitionné en 3 partitions (distribution par `station_id`).
- Le consumer group `velib-consumer-group` permet de scaler horizontalement si nécessaire.
- La rétention des messages garantit la relecture en cas de redémarrage du consumer.
- Mode **KRaft** (sans Zookeeper) pour simplifier le déploiement.

**Intérêt du découplage :** si le consumer est temporairement indisponible, les messages s'accumulent dans Kafka et sont traités au redémarrage sans perte de données.

---

### Étape 3 — Consommation et stockage brut (Consumer)

Le **consumer** lit le topic Kafka en continu et insère les données dans PostgreSQL :

1. Désérialisation du message JSON.
2. Extraction des compteurs mécaniques / électriques depuis le champ `num_bikes_available_types`.
3. Construction d'un tuple de 10 champs correspondant à la table `raw_station_status`.
4. Accumulation en mémoire jusqu'à atteindre **100 records** (batch), puis insertion groupée via `execute_values` (optimisation des round-trips DB).
5. En cas d'erreur DB, rollback de la transaction et reconnexion automatique.

**Table cible :** `raw_station_status` | **Batch size :** 100 | **Latence estimée :** < 1 s

---

### Étape 4 — Transformation et agrégation (Airflow)

Le DAG `velib_pipeline` s'exécute toutes les **5 minutes** et enchaîne 4 tâches :

```
init_aggregation_table
        │
        ▼
check_data_freshness    ← échoue si aucune donnée dans les 10 dernières min
        │
        ▼
aggregate_hourly_stats  ← INSERT … ON CONFLICT vers hourly_station_stats
        │
        ▼
log_pipeline_stats      ← volume total + stations saturées + top 5
```

| Tâche | Rôle | Opérateur Airflow |
|---|---|---|
| `init_aggregation_table` | Crée la table `hourly_station_stats` si absente (idempotent) | `PostgresOperator` |
| `check_data_freshness` | Vérifie qu'au moins 1 record a été inséré dans les 10 dernières minutes — lève une exception sinon | `PythonOperator` |
| `aggregate_hourly_stats` | Calcule moyenne, min, max des vélos disponibles par station et par heure via `INSERT … ON CONFLICT DO UPDATE` | `PostgresOperator` |
| `log_pipeline_stats` | Journalise le volume total en base, les stations saturées (0 vélo) et le top 5 des stations les mieux fournies | `PythonOperator` |

La connexion PostgreSQL est configurée via la variable d'environnement :

```
AIRFLOW_CONN_VELIB_POSTGRES=postgresql://velib:velib@postgres:5432/velib
```

**Gestion des dépendances :** chaque tâche ne s'exécute que si la précédente a réussi. Un échec de `check_data_freshness` (pipeline silencieuse) bloque l'agrégation et génère une alerte visible dans l'interface Airflow.

---

## Indicateurs retenus

Les indicateurs suivants sont calculés à partir des données collectées et permettent d'analyser l'utilisation du réseau Vélib'.

### 1. Taux de disponibilité par station

**Définition :** pourcentage du temps où une station dispose d'au moins un vélo.

```sql
SELECT
    station_id,
    ROUND(100.0 * AVG(CASE WHEN num_bikes_available > 0 THEN 1 ELSE 0 END), 1) AS taux_dispo_pct
FROM raw_station_status
WHERE inserted_at >= NOW() - INTERVAL '24 hours'
GROUP BY station_id
ORDER BY taux_dispo_pct ASC;
```

**Intérêt :** identifier les stations chroniquement vides qui nécessitent un rééquilibrage.

---

### 2. Stations fréquemment saturées

**Définition :** stations pour lesquelles la moyenne de vélos disponibles est nulle sur la dernière heure (aucun vélo) ou la moyenne de bornes libres est nulle (aucune borne pour déposer).

```sql
-- Stations sans vélo disponible
SELECT station_id, ROUND(AVG(num_bikes_available)::NUMERIC, 2) AS avg_bikes
FROM raw_station_status
WHERE inserted_at >= NOW() - INTERVAL '1 hour'
GROUP BY station_id
HAVING AVG(num_bikes_available) = 0
ORDER BY station_id;

-- Stations sans borne libre
SELECT station_id, ROUND(AVG(num_docks_available)::NUMERIC, 2) AS avg_docks
FROM raw_station_status
WHERE inserted_at >= NOW() - INTERVAL '1 hour'
GROUP BY station_id
HAVING AVG(num_docks_available) = 0;
```

**Intérêt :** détecter les points de tension du réseau en temps quasi-réel.

---

### 3. Variations temporelles de l'utilisation

**Définition :** évolution de la disponibilité moyenne du réseau entier heure par heure.

```sql
SELECT
    hour,
    ROUND(AVG(avg_bikes_available)::NUMERIC, 1) AS avg_reseau,
    SUM(record_count)                            AS nb_mesures
FROM hourly_station_stats
WHERE hour >= NOW() - INTERVAL '48 hours'
GROUP BY hour
ORDER BY hour;
```

**Intérêt :** révéler les patterns d'usage (pics matin/soir, creux la nuit, différences week-end/semaine).

---

### 4. Comparaison vélos mécaniques vs électriques

**Définition :** répartition de la flotte disponible entre les deux types de vélos.

```sql
SELECT
    date_trunc('hour', to_timestamp(fetched_at)) AS heure,
    ROUND(AVG(num_bikes_mechanical)::NUMERIC, 1) AS avg_mecanique,
    ROUND(AVG(num_bikes_ebike)::NUMERIC, 1)      AS avg_electrique,
    ROUND(
        100.0 * AVG(num_bikes_ebike)
        / NULLIF(AVG(num_bikes_available), 0),
        1
    )                                            AS pct_electrique
FROM raw_station_status
WHERE inserted_at >= NOW() - INTERVAL '24 hours'
GROUP BY heure
ORDER BY heure;
```

**Intérêt :** observer si les vélos électriques (plus demandés) se vident plus vite que les mécaniques, et adapter la stratégie de rééquilibrage.

---

### 5. Volume de données ingéré (indicateur pipeline)

**Définition :** nombre de mesures enregistrées par tranche horaire — indicateur de santé de la pipeline autant que d'activité métier.

```sql
SELECT
    date_trunc('hour', inserted_at) AS heure,
    COUNT(*)                        AS nb_mesures,
    COUNT(DISTINCT station_id)      AS nb_stations_actives
FROM raw_station_status
GROUP BY heure
ORDER BY heure DESC
LIMIT 48;
```

**Intérêt :** vérifier que ~1 509 stations sont bien remontées à chaque cycle et détecter toute chute du volume (panne API, réseau, etc.).

---

## DAG Airflow

Le DAG `velib_pipeline` s'exécute toutes les **5 minutes** (voir [Description des étapes](#description-détaillée-des-étapes-de-traitement) pour le détail).

La connexion PostgreSQL est configurée via la variable d'environnement :

```
AIRFLOW_CONN_VELIB_POSTGRES=postgresql://velib:velib@postgres:5432/velib
```

---

## Intégration Continue (CI)

Le workflow GitHub Actions (`.github/workflows/ci.yml`) se déclenche à chaque **push** et **pull request**.

### Étapes

| Étape | Outil | Détail |
|---|---|---|
| Installation des dépendances | pip | `requirements-dev.txt` |
| Lint | flake8 | `producer/`, `consumer/`, `dags/`, `tests/` |
| Tests unitaires | pytest | couverture de code incluse |
| Build Docker | docker/build-push-action | vérifie que les images se construisent |
| Publication Docker Hub | docker/build-push-action | sur création d'un tag `v*.*.*` (bonus CD) |

### Activer le badge CI

Le badge pointe vers `Hellooxx/projet_final_orch_donnees` — il s'activera dès le premier push sur `main`.

---

## Structure du projet

```
.
├── .github/
│   └── workflows/
│       └── ci.yml                    ← Workflow CI/CD GitHub Actions
├── dags/
│   └── velib_pipeline.py             ← DAG Airflow
├── producer/
│   ├── producer.py                   ← Producteur Kafka + métriques Prometheus
│   ├── requirements.txt
│   └── Dockerfile
├── consumer/
│   ├── consumer.py                   ← Consommateur Kafka + insertion DB + métriques
│   ├── requirements.txt
│   └── Dockerfile
├── monitoring/
│   ├── prometheus/
│   │   ├── prometheus.yml            ← Configuration Prometheus
│   │   └── alert_rules.yml          ← Règles d'alerte (6 alertes)
│   ├── alertmanager/
│   │   └── alertmanager.yml         ← Configuration Alertmanager
│   └── grafana/
│       ├── provisioning/
│       │   ├── datasources/          ← Datasource Prometheus (auto-provisionné)
│       │   └── dashboards/           ← Provider de dashboards
│       └── dashboards/
│           └── velib_dashboard.json  ← Dashboard Grafana (15 panels)
├── tests/
│   ├── test_producer.py              ← Tests unitaires producer (6 tests)
│   └── test_consumer.py             ← Tests unitaires consumer (9 + 9 tests)
├── docker-compose.yml               ← Stack complète (9 services)
├── init-db.sql                      ← Initialisation PostgreSQL (2 bases)
├── requirements-dev.txt             ← Dépendances CI / tests
├── .flake8                          ← Configuration linter
└── README.md
```

---

## Commandes utiles

```bash
# Voir les logs d'un service en temps réel
docker compose logs -f producer
docker compose logs -f consumer

# Redémarrer un service
docker compose restart producer

# Accéder à PostgreSQL
docker compose exec postgres psql -U velib -d velib

# Compter les lignes insérées
docker compose exec postgres psql -U velib -d velib \
  -c "SELECT COUNT(*) FROM raw_station_status;"

# Vérifier les métriques exposées
curl http://localhost:8000/metrics | grep velib_
curl http://localhost:8001/metrics | grep velib_

# Recharger la configuration Prometheus sans redémarrage
curl -X POST http://localhost:9090/-/reload

# Arrêter et supprimer tous les conteneurs + volumes
docker compose down -v

# Lancer les tests localement
pip install -r requirements-dev.txt
pytest tests/ -v --tb=short

# Lancer le linter
flake8 producer/ consumer/ dags/ tests/
```

---

## Modèle de données

### `raw_station_status` (données brutes)

| Colonne | Type | Description |
|---|---|---|
| `id` | SERIAL PK | Identifiant auto-incrémenté |
| `station_id` | VARCHAR(50) | Identifiant Vélib' de la station |
| `num_bikes_available` | INTEGER | Vélos disponibles total |
| `num_bikes_mechanical` | INTEGER | Vélos mécaniques disponibles |
| `num_bikes_ebike` | INTEGER | Vélos électriques disponibles |
| `num_docks_available` | INTEGER | Bornes libres |
| `is_installed` | BOOLEAN | Station physiquement installée |
| `is_returning` | BOOLEAN | Retour de vélos accepté |
| `is_renting` | BOOLEAN | Location acceptée |
| `last_reported` | BIGINT | Timestamp de la dernière mise à jour (Unix) |
| `fetched_at` | BIGINT | Timestamp du fetch par le producer (Unix) |
| `inserted_at` | TIMESTAMP | Horodatage d'insertion en base |

### `hourly_station_stats` (agrégats – générés par Airflow)

| Colonne | Type | Description |
|---|---|---|
| `station_id` | VARCHAR(50) | Identifiant Vélib' |
| `hour` | TIMESTAMP | Heure tronquée (clé unique avec station_id) |
| `avg_bikes_available` | FLOAT | Moyenne de vélos disponibles sur l'heure |
| `avg_docks_available` | FLOAT | Moyenne de bornes libres |
| `avg_mechanical` | FLOAT | Moyenne vélos mécaniques |
| `avg_ebike` | FLOAT | Moyenne vélos électriques |
| `min_bikes` / `max_bikes` | INTEGER | Minimum / Maximum de vélos sur l'heure |
| `record_count` | INTEGER | Nombre de mesures agrégées |
