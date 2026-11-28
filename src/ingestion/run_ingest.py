"""Entry point for Bronze ingestion.

    python -m src.ingestion.run_ingest            # one run
    python -m src.ingestion.run_ingest --loop     # every POLL_INTERVAL_SECONDS until Ctrl+C

In Week 2 Airflow calls `ingest_once()` directly, so the --loop mode is
only for local testing this week.

Every run is recorded in audit.pipeline_runs (when Postgres is configured):
    success -> file written
    skipped -> rate limit exhausted, run skipped on purpose
    failed  -> API unreachable / bad request, or the Bronze write failed
"""
import argparse
import time
from datetime import datetime, timezone

from src.common.audit import NoAudit, PipelineRunAudit, make_audit
from src.common.config import get_settings
from src.common.logger import get_logger
from src.ingestion.opensky_client import OpenSkyClient, OpenSkyError, RateLimitedError
from src.ingestion.writer import LocalBronzeWriter, MinioBronzeWriter, make_writer, new_run_id

log = get_logger("ingest")

PIPELINE = "bronze_ingest"


def ingest_once(client: OpenSkyClient, writer: LocalBronzeWriter | MinioBronzeWriter,
                audit: PipelineRunAudit | NoAudit | None = None) -> str:
    """Run one ingestion and return its status: 'success', 'skipped' or 'failed'.

    API problems are returned as a status. A failed Bronze write is re-raised
    after it is audited, because it means our own infrastructure is broken.
    """
    audit = audit or NoAudit()
    run_id = new_run_id()
    audit.start(run_id, datetime.now(timezone.utc))

    try:
        resp = client.get_states()
    except RateLimitedError as exc:
        log.warning("Run %s skipped: %s", run_id, exc)
        audit.finish(run_id, "skipped", error=str(exc))
        return "skipped"
    except OpenSkyError as exc:
        log.error("Run %s failed: %s", run_id, exc)
        audit.finish(run_id, "failed", error=str(exc))
        return "failed"

    count = len(resp.body.get("states") or [])
    try:
        path = writer.write(resp, run_id=run_id)
    except Exception as exc:
        audit.finish(run_id, "failed", record_count=count,
                     credits_left=resp.rate_limit_remaining, error=f"Bronze write: {exc}")
        raise

    audit.finish(run_id, "success", record_count=count,
                 credits_left=resp.rate_limit_remaining, object_key=str(path))
    log.info("Run %s saved %s aircraft -> %s (credits left: %s, %sms)",
             run_id, count, path, resp.rate_limit_remaining, resp.elapsed_ms)
    return "success"


def main() -> None:
    parser = argparse.ArgumentParser(description="OpenSky -> Bronze ingestion")
    parser.add_argument("--loop", action="store_true", help="keep polling on an interval")
    args = parser.parse_args()

    settings = get_settings()
    if not settings.has_credentials:
        log.warning("No OPENSKY_CLIENT_ID/SECRET found - running anonymously (400 credits/day)")

    client = OpenSkyClient(settings)
    writer = make_writer(settings)
    audit = make_audit(settings, PIPELINE)
    log.info("Bronze backend: %s", settings.bronze_backend)

    if not args.loop:
        ingest_once(client, writer, audit)
        return

    log.info("Polling every %ss. Press Ctrl+C to stop.", settings.poll_interval_seconds)
    try:
        while True:
            started = time.monotonic()
            try:
                ingest_once(client, writer, audit)
            except Exception:  # keep polling; the failure is already audited
                log.exception("Run crashed")
            time.sleep(max(0, settings.poll_interval_seconds - (time.monotonic() - started)))
    except KeyboardInterrupt:
        log.info("Stopped.")


if __name__ == "__main__":
    main()
