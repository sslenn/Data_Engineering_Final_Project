-- Creates a dedicated metadata database for Apache Airflow
-- so Airflow tables never mix with the PayPulse Data Warehouse tables.
SELECT 'CREATE DATABASE airflow_meta'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow_meta')\gexec
