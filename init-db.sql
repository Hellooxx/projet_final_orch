-- Initialisation de la base de données au démarrage du conteneur PostgreSQL.
-- Ce script est exécuté une seule fois par docker-entrypoint-initdb.d.

-- Base de données pour l'entrepôt de données Vélib'
CREATE DATABASE velib;
CREATE USER velib WITH PASSWORD 'velib';
GRANT ALL PRIVILEGES ON DATABASE velib TO velib;

-- Base de données pour les métadonnées Airflow
CREATE DATABASE airflow;
CREATE USER airflow WITH PASSWORD 'airflow';
GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow;

-- PostgreSQL 15+ : grant explicite sur le schema public (la policy par défaut a changé)
\connect airflow
GRANT ALL ON SCHEMA public TO airflow;
ALTER SCHEMA public OWNER TO airflow;

\connect velib
GRANT ALL ON SCHEMA public TO velib;
ALTER SCHEMA public OWNER TO velib;
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
