-- Runs first (alphabetical order): a separate database for Airflow's own metadata
-- (DAG runs, task states...). Our data stays in the "warehouse" database.
CREATE DATABASE airflow;
