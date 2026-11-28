"""Run audit: one row per pipeline run in Postgres audit.pipeline_runs.

    start()  -> inserts the row with status 'running'
    finish() -> sets status, counts, object_key, error and finished_at

Two writes on purpose: if the process is killed mid-run, the row stays
'running' with no finished_at, so crashed runs are visible instead of missing.

Audit problems are logged but never raised: the Bronze data is what matters,
and a down Postgres must not stop us from collecting it.
"""
from datetime import datetime, timezone

from src.common.config import Settings
from src.common.logger import get_logger

log = get_logger(__name__)


class PipelineRunAudit:
    def __init__(self, settings: Settings, pipeline: str):
        self.settings = settings
        self.pipeline = pipeline

    def _connect(self):
        import psycopg  # only needed when auditing is enabled

        s = self.settings
        return psycopg.connect(host=s.postgres_host, port=s.postgres_port, dbname=s.postgres_db,
                               user=s.postgres_user, password=s.postgres_password,
                               connect_timeout=5, autocommit=True)

    def _execute(self, sql: str, params: dict) -> None:
        try:
            with self._connect() as conn:
                conn.execute(sql, params)
        except Exception as exc:  # noqa: BLE001 - audit must never break ingestion
            log.error("Audit write failed for run %s: %s", params.get("run_id"), exc)

    def start(self, run_id: str, started_at: datetime) -> None:
        self._execute(
            """INSERT INTO audit.pipeline_runs (run_id, pipeline, started_at, status)
               VALUES (%(run_id)s, %(pipeline)s, %(started_at)s, 'running')""",
            {"run_id": run_id, "pipeline": self.pipeline, "started_at": started_at},
        )

    def finish(self, run_id: str, status: str, record_count: int | None = None,
               credits_left: int | None = None, object_key: str | None = None,
               error: str | None = None) -> None:
        self._execute(
            """UPDATE audit.pipeline_runs
               SET status = %(status)s, finished_at = %(finished_at)s,
                   record_count = %(record_count)s, credits_left = %(credits_left)s,
                   object_key = %(object_key)s, error = %(error)s
               WHERE run_id = %(run_id)s""",
            {"run_id": run_id, "status": status, "finished_at": datetime.now(timezone.utc),
             "record_count": record_count, "credits_left": credits_left,
             "object_key": object_key, "error": error},
        )


class NoAudit:
    """Used when Postgres isn't configured, so the runner needs no if-checks."""
    def start(self, run_id: str, started_at: datetime) -> None:
        pass

    def finish(self, run_id: str, status: str, **kwargs) -> None:
        pass


def make_audit(settings: Settings, pipeline: str) -> PipelineRunAudit | NoAudit:
    if settings.has_postgres:
        return PipelineRunAudit(settings, pipeline)
    log.warning("POSTGRES_USER/PASSWORD not set - run audit disabled")
    return NoAudit()
