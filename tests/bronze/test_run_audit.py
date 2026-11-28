"""ingest_once() audit behaviour with fakes - no API, MinIO or Postgres needed."""
import pytest

from src.common.audit import NoAudit, make_audit
from src.common.config import Settings
from src.ingestion.opensky_client import ApiResponse, OpenSkyError, RateLimitedError
from src.ingestion.run_ingest import ingest_once

BODY = {"time": 1, "states": [["800a1b"] + [None] * 16, ["800c2d"] + [None] * 16]}


class FakeClient:
    def __init__(self, result):
        self.result = result

    def get_states(self):
        if isinstance(self.result, Exception):
            raise self.result
        return self.result


class FakeWriter:
    def __init__(self, error=None):
        self.error = error
        self.run_ids = []

    def write(self, resp, ingested_at=None, run_id=None):
        if self.error:
            raise self.error
        self.run_ids.append(run_id)
        return f"s3://bronze/run_{run_id}.json"


class FakeAudit:
    def __init__(self):
        self.started, self.finished = [], []

    def start(self, run_id, started_at):
        self.started.append(run_id)

    def finish(self, run_id, status, **fields):
        self.finished.append({"run_id": run_id, "status": status, **fields})


def ok_response():
    return ApiResponse(body=BODY, status_code=200, rate_limit_remaining=3990, elapsed_ms=80)


def test_success_is_audited_with_same_run_id_as_file():
    writer, audit = FakeWriter(), FakeAudit()

    assert ingest_once(FakeClient(ok_response()), writer, audit) == "success"

    [row] = audit.finished
    assert row["status"] == "success"
    assert row["record_count"] == 2 and row["credits_left"] == 3990
    assert audit.started == [row["run_id"]] == writer.run_ids  # lineage
    assert row["object_key"] == f"s3://bronze/run_{row['run_id']}.json"


def test_rate_limit_is_skipped_not_failed():
    audit = FakeAudit()
    status = ingest_once(FakeClient(RateLimitedError("retry after 3600s")), FakeWriter(), audit)
    assert status == "skipped"
    assert audit.finished[0]["status"] == "skipped"
    assert "3600" in audit.finished[0]["error"]


def test_api_error_is_failed_and_nothing_written():
    writer, audit = FakeWriter(), FakeAudit()
    status = ingest_once(FakeClient(OpenSkyError("Failed after 3 attempts")), writer, audit)
    assert status == "failed"
    assert audit.finished[0]["status"] == "failed"
    assert writer.run_ids == []


def test_write_error_is_audited_then_raised():
    audit = FakeAudit()
    with pytest.raises(ConnectionError):
        ingest_once(FakeClient(ok_response()), FakeWriter(ConnectionError("minio down")), audit)
    [row] = audit.finished
    assert row["status"] == "failed"
    assert "minio down" in row["error"]
    assert row["record_count"] == 2  # we know what we lost


def test_audit_disabled_without_postgres_settings():
    assert isinstance(make_audit(Settings(postgres_user="", postgres_password=""), "x"), NoAudit)
