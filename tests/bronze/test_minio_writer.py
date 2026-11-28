"""MinioBronzeWriter tests with a fake S3 client - no MinIO or network needed."""
import json
from datetime import datetime, timezone

import pytest

from src.common.config import Settings
from src.ingestion.opensky_client import ApiResponse
from src.ingestion.writer import (LocalBronzeWriter, MinioBronzeWriter,
                                  make_writer)

SAMPLE_BODY = {
    "time": 1793200000,
    "states": [
        ["800a1b", "AIC101  ", "India", 1793199995, 1793199999, 78.43, 17.24,
         10668.0, False, 230.5, 45.0, 0.0, None, 10900.0, "1234", False, 0],
    ],
}


class FakeS3:
    """Records put_object calls instead of uploading."""
    def __init__(self):
        self.puts = []

    def put_object(self, **kwargs):
        self.puts.append(kwargs)


def sample_response(body=SAMPLE_BODY):
    return ApiResponse(body=body, status_code=200, rate_limit_remaining=3990, elapsed_ms=120)


def test_writes_partitioned_key_with_envelope():
    s3 = FakeS3()
    when = datetime(2026, 11, 6, 9, 30, tzinfo=timezone.utc)

    uri = MinioBronzeWriter(s3, "bronze").write(sample_response(), ingested_at=when)

    [put] = s3.puts
    assert put["Bucket"] == "bronze"
    assert put["Key"].startswith("opensky/states/date=2026-11-06/hour=09/run_")
    assert put["Key"].endswith(".json")
    assert put["ContentType"] == "application/json"
    assert uri == f"s3://bronze/{put['Key']}"

    saved = json.loads(put["Body"])
    assert saved["metadata"]["record_count"] == 1
    assert saved["metadata"]["source"] == "opensky/states/all"
    assert saved["metadata"]["ingested_at"] == when.isoformat()
    assert saved["metadata"]["run_id"] in put["Key"]  # lineage: file <-> run
    assert saved["payload"] == SAMPLE_BODY  # raw payload untouched


def test_same_key_layout_as_local_writer(tmp_path):
    """Week 3 Spark jobs must read either backend with the same paths."""
    s3 = FakeS3()
    when = datetime(2026, 11, 6, 9, 30, tzinfo=timezone.utc)

    MinioBronzeWriter(s3, "bronze").write(sample_response(), ingested_at=when)
    local_path = LocalBronzeWriter(tmp_path).write(sample_response(), ingested_at=when)

    minio_folder = s3.puts[0]["Key"].rsplit("/", 1)[0]
    local_folder = local_path.parent.relative_to(tmp_path).as_posix()
    assert minio_folder == local_folder


def test_null_states_counts_zero():
    s3 = FakeS3()
    MinioBronzeWriter(s3, "bronze").write(sample_response({"time": 1, "states": None}))
    assert json.loads(s3.puts[0]["Body"])["metadata"]["record_count"] == 0


def test_make_writer_picks_backend(tmp_path):
    assert isinstance(make_writer(Settings(bronze_backend="local", bronze_root=tmp_path)),
                      LocalBronzeWriter)
    minio = make_writer(Settings(bronze_backend="minio", minio_access_key="k",
                                 minio_secret_key="s", minio_bucket="bronze"))
    assert isinstance(minio, MinioBronzeWriter) and minio.bucket == "bronze"


def test_make_writer_rejects_unknown_backend():
    with pytest.raises(ValueError, match="BRONZE_BACKEND"):
        make_writer(Settings(bronze_backend="ftp"))
