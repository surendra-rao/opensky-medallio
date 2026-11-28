-- Separate database for Airflow's own metadata (DAG runs, task state, users).
-- Not used until Day 4, but created now because init scripts only run once,
-- on the first start of an empty volume.
CREATE DATABASE airflow;
