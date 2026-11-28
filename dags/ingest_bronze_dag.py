"""Bronze ingestion: OpenSky /states/all -> MinIO, every 5 minutes.

One task, which calls the same `ingest_once()` used by `run_ingest.py`.
Airflow adds what the --loop mode never had: a schedule that survives
restarts, retries, run history, task logs and a UI.

How each outcome shows up in Airflow:
    success -> task green
    skipped -> task pink (rate limit; nothing to retry)
    failed  -> task retried twice, then red
Every attempt also writes its own row to audit.pipeline_runs.
"""
from datetime import datetime, timedelta

from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowSkipException


@dag(
    dag_id="ingest_bronze_dag",
    description="OpenSky India states -> Bronze (MinIO) every 5 minutes",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,       # the API only returns "now"; past intervals can't be backfilled
    max_active_runs=1,   # never two ingestions at the same time
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=4),  # finish before the next run is due
    },
    tags=["bronze", "opensky", "ingestion"],
)
def ingest_bronze_dag():

    @task
    def ingest_states() -> str:
        # Imported inside the task, not at the top of the file: the DAG processor
        # re-parses this file every ~30s, and should not load boto3/psycopg each time.
        from src.common.audit import make_audit
        from src.common.config import get_settings
        from src.ingestion.opensky_client import OpenSkyClient
        from src.ingestion.run_ingest import PIPELINE, ingest_once
        from src.ingestion.writer import make_writer

        settings = get_settings()
        status = ingest_once(OpenSkyClient(settings), make_writer(settings),
                             make_audit(settings, PIPELINE))

        if status == "skipped":
            raise AirflowSkipException("OpenSky rate limit exhausted - see audit.pipeline_runs")
        if status == "failed":
            raise RuntimeError("OpenSky API call failed - see task log and audit.pipeline_runs")
        return status

    ingest_states()


ingest_bronze_dag()
