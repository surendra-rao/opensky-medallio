"""Bronze writers: store the raw API payload, untouched, inside a metadata envelope.

Layout (Hive-style partitions, so Spark can read it directly in Week 3):
    opensky/states/date=YYYY-MM-DD/hour=HH/run_<epoch>_<runid>.json

Two backends with the same `write()` method, so the runner doesn't care
which one it gets:
    LocalBronzeWriter  -> a folder on disk (Week 1)
    MinioBronzeWriter  -> an S3 bucket on MinIO (Week 2; same code works on AWS S3)
Pick one with BRONZE_BACKEND=local|minio, via `make_writer()`.
"""
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path

from src.common.config import Settings
from src.ingestion.opensky_client import ApiResponse


def build_envelope(resp: ApiResponse, run_id: str, ingested_at: datetime) -> dict:
    states = resp.body.get("states") or []  # API returns null when no aircraft
    return {
        "metadata": {
            "run_id": run_id,
            "source": "opensky/states/all",
            "ingested_at": ingested_at.isoformat(),
            "api_time": resp.body.get("time"),
            "http_status": resp.status_code,
            "record_count": len(states),
            "rate_limit_remaining": resp.rate_limit_remaining,
            "elapsed_ms": resp.elapsed_ms,
        },
        "payload": resp.body,  # exactly as received
    }


def new_run_id() -> str:
    """Short id that ties a Bronze file to its pipeline_runs audit row."""
    return uuid.uuid4().hex[:8]


def partition_prefix(ingested_at: datetime) -> str:
    return f"opensky/states/date={ingested_at:%Y-%m-%d}/hour={ingested_at:%H}"


def file_name(ingested_at: datetime, run_id: str) -> str:
    return f"run_{int(ingested_at.timestamp())}_{run_id}.json"


class LocalBronzeWriter:
    def __init__(self, root: Path):
        self.root = Path(root)

    def partition_path(self, ingested_at: datetime) -> Path:
        return self.root / partition_prefix(ingested_at)

    def write(self, resp: ApiResponse, ingested_at: datetime | None = None,
              run_id: str | None = None) -> Path:
        ingested_at = ingested_at or datetime.now(timezone.utc)
        run_id = run_id or new_run_id()
        folder = self.partition_path(ingested_at)
        folder.mkdir(parents=True, exist_ok=True)

        target = folder / file_name(ingested_at, run_id)
        tmp = target.with_suffix(".json.tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(build_envelope(resp, run_id, ingested_at), f)
        os.replace(tmp, target)  # atomic: readers never see half-written files
        return target


class MinioBronzeWriter:
    """Writes one object per run. An S3 PUT is atomic - the object appears
    complete or not at all - so no .tmp + rename step is needed here."""

    def __init__(self, s3_client, bucket: str):
        self.s3 = s3_client  # injectable so tests don't need a running MinIO
        self.bucket = bucket

    def write(self, resp: ApiResponse, ingested_at: datetime | None = None,
              run_id: str | None = None) -> str:
        ingested_at = ingested_at or datetime.now(timezone.utc)
        run_id = run_id or new_run_id()
        key = f"{partition_prefix(ingested_at)}/{file_name(ingested_at, run_id)}"

        body = json.dumps(build_envelope(resp, run_id, ingested_at)).encode("utf-8")
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=body,
                           ContentType="application/json")
        return f"s3://{self.bucket}/{key}"


def make_writer(settings: Settings) -> LocalBronzeWriter | MinioBronzeWriter:
    if settings.bronze_backend == "local":
        return LocalBronzeWriter(settings.bronze_root)
    if settings.bronze_backend == "minio":
        import boto3  # only needed for this backend
        from botocore.config import Config

        s3 = boto3.client(
            "s3",
            endpoint_url=settings.minio_endpoint,
            aws_access_key_id=settings.minio_access_key,
            aws_secret_access_key=settings.minio_secret_key,
            region_name="us-east-1",  # MinIO ignores it, boto3 requires one
            config=Config(s3={"addressing_style": "path"},  # localhost:9000/bucket/key
                          retries={"max_attempts": 3, "mode": "standard"}),
        )
        return MinioBronzeWriter(s3, settings.minio_bucket)
    raise ValueError(f"Unknown BRONZE_BACKEND={settings.bronze_backend!r} (use local or minio)")
