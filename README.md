# OpenSky Medallion – Live Flight Data Pipeline

End-to-end data engineering project: live aircraft positions over India from the
OpenSky Network API, processed through **Bronze → Silver → Gold** layers.

**Current stage: Week 2 complete – scheduled Bronze pipeline on Airflow + MinIO (Docker)**

```
                       ┌──────────────────── docker compose ─────────────────────┐
                       │                                                         │
OpenSky API            │  Airflow 3.3.2 (LocalExecutor)                          │
/states/all  ◄─────────┼── ingest_bronze_dag  (*/5 min, 2 retries, catchup=off)  │
India bbox             │      └─ ingest_once()                                   │
   │                   │           ├─ OAuth2 token cache + auto-refresh          │
   │ raw JSON          │           ├─ retries: 5xx backoff, 429 wait, 401 re-auth│
   └──────────────────►│           │                                             │
                       │           ├─► MinIO  s3://bronze/opensky/states/        │
                       │           │          date=…/hour=…/run_<epoch>_<id>.json│
                       │           │          (raw payload + metadata envelope)  │
                       │           │                                             │
                       │           └─► Postgres  audit.pipeline_runs             │
                       │                 one row per attempt: running → success │
                       │                 / skipped / failed, same run_id as file │
                       └─────────────────────────────────────────────────────────┘
```

## Quick start

```bash
cp .env.example .env               # fill in OpenSky client + generate the secrets listed inside
docker compose up -d --build       # MinIO, Postgres, Airflow
```

| Service | URL | Login |
|---|---|---|
| Airflow UI | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Postgres | `localhost:5432`, db `opensky` | `POSTGRES_USER` / `POSTGRES_PASSWORD` |

Create the `bronze` bucket in MinIO once, then turn on `ingest_bronze_dag` in Airflow.
Check pipeline health at any time:

```bash
docker exec -i opensky-postgres psql -U opensky -d opensky < sql/checks/pipeline_health.sql
```

Run the tests (no network, MinIO or Postgres needed): `pytest -q`

## Project structure

```
opensky-medallion/
├── docker-compose.yml         # MinIO, Postgres, Airflow (init, api-server, scheduler, dag-processor)
├── airflow/
│   ├── Dockerfile             # apache/airflow:3.3.2 + our runtime packages
│   └── requirements.txt
├── dags/
│   └── ingest_bronze_dag.py   # */5 min → ingest_once()
├── sql/
│   ├── init/                  # run once on an empty Postgres volume
│   │   ├── 01_pipeline_runs.sql   # audit.pipeline_runs
│   │   └── 02_airflow_db.sql      # Airflow metadata DB
│   └── checks/
│       └── pipeline_health.sql    # freshness, outcomes, gaps, credits, failures, stuck runs
├── src/
│   ├── common/
│   │   ├── config.py          # settings from .env, India bounding box
│   │   ├── audit.py           # pipeline_runs writer (never breaks ingestion)
│   │   └── logger.py
│   └── ingestion/
│       ├── auth.py            # OAuth2 client-credentials token manager
│       ├── opensky_client.py  # /states/all with retry + rate-limit handling
│       ├── writer.py          # Local + MinIO Bronze writers, same write()
│       ├── run_ingest.py      # ingest_once(); CLI: once or --loop
│       └── inspect_bronze.py  # see what landed (local backend)
├── tests/
│   ├── test_ingestion.py      # client + local writer
│   └── bronze/                # MinIO writer + run audit
├── .env.example
└── requirements.txt
```

---

## Week 1 plan (Oct 29 – Nov 4, 1–2 hrs/day)

### Day 1 – Thu Oct 29: Tools and repo
1. Install **Python 3.11+**, **Git**, **VS Code**, and **Docker Desktop** (Docker is needed from Week 2; install now so it's ready).
2. Create an empty GitHub repo named `opensky-medallion` (public – it's your portfolio).
3. Unzip this project, then:
   ```bash
   cd opensky-medallion
   git init && git add . && git commit -m "Week 1 starter"
   git branch -M main
   git remote add origin https://github.com/<your-username>/opensky-medallion.git
   git push -u origin main
   ```
4. Create a virtual environment and install packages:
   ```bash
   python -m venv .venv
   # Windows:      .venv\Scripts\activate
   # Mac / Linux:  source .venv/bin/activate
   pip install -r requirements.txt
   ```
5. Run the tests – they use fake responses, so they pass without an account:
   ```bash
   pytest -v
   ```
   ✅ Done when: 7 tests pass and the code is on GitHub.

### Day 2 – Fri Oct 30: OpenSky account and token
1. Register at opensky-network.org, then open your **Account** page and create an **API client**. Copy the client ID and secret.
2. `cp .env.example .env` (Windows: `copy .env.example .env`) and paste both values in. `.env` is git-ignored.
3. Get a token by hand once, so you understand OAuth2 client credentials (use Git Bash on Windows):
   ```bash
   curl -s -X POST "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token" \
     -d "grant_type=client_credentials" -d "client_id=YOUR_ID" -d "client_secret=YOUR_SECRET"
   ```
   Note `access_token` and `expires_in` in the reply.
4. Read `src/ingestion/auth.py` and match it to what you just did.
   ✅ Done when: you get a token back, and can explain why we refresh 60s before expiry.

### Day 3 – Sat Oct 31: First real API call
1. Run one ingestion:
   ```bash
   python -m src.ingestion.run_ingest
   ```
2. Open the JSON file it created under `data/bronze/…` and look at `metadata` and `payload.states`.
3. Read `opensky_client.py`. Understand the four cases: 200, 401, 429, 5xx.
   ✅ Done when: a Bronze file exists with a few hundred aircraft in it.

### Day 4 – Sun Nov 1: Understand the Bronze design
1. Read `writer.py`. Write answers in your own notes (interview prep):
   - Why store the payload **untouched**? (replay, audit, schema changes)
   - Why partition by `date=/hour=`? (Spark partition pruning in Week 3)
   - Why write to `.tmp` then rename? (atomic writes – no half-read files)
   - Why a metadata envelope? (lineage: run_id, record_count, credits left)
2. Run `python -m src.ingestion.inspect_bronze` to see the 17 state-vector fields decoded.
   ✅ Done when: you can explain each Bronze design choice in one sentence.

### Day 5 – Mon Nov 2: Failure handling
1. Read the tests in `tests/test_ingestion.py`, one per failure case.
2. Break things on purpose and watch the logs:
   - Put a wrong secret in `.env` → token request fails with a clear error.
   - Set `OPENSKY_API_BASE_URL=https://opensky-network.org/apix` → 404, not retried.
3. Restore `.env`. Add one test of your own (idea: 401 → token refresh → 200).
   ✅ Done when: your new test passes.

### Day 6 – Tue Nov 3: Collect real data
1. Start the loop and leave the laptop on for a few hours:
   ```bash
   python -m src.ingestion.run_ingest --loop
   ```
2. Run `python -m src.ingestion.inspect_bronze`. Check:
   - runs are ~5 minutes apart
   - aircraft count changes by time of day
   - `credits_left` drops by a few per call (you have ~4,000/day)
   ✅ Done when: you have 20+ runs of data saved.

### Day 7 – Wed Nov 4: Document and push
1. Add to this README: one paragraph "What I learned in Week 1" and a screenshot of the logs.
2. Commit and push:
   ```bash
   git add . && git commit -m "Week 1: Bronze ingestion complete" && git push
   ```
   ✅ Done when: the repo on GitHub shows the code, tests and your notes.

---

### What I learned in Week 1

1. **Project setup:** created the GitHub repo and a Python virtual environment, and ran
   the test suite with `pytest`. The tests use mocked API responses, so they pass without
   network access.
2. **OAuth2 client credentials:** created an API client in my OpenSky account and swapped
   its client ID and secret for a short-lived access token. `auth.py` caches the token
   and refreshes it 60 seconds before it expires, so no request is sent with an expired token.
3. **First live API call:** ran the ingestion job against `/states/all` with the India
   bounding box and checked that the raw JSON landed in the Bronze folder.
4. **Bronze layer design:**
   - The API response is stored untouched, so it can be replayed and audited.
   - Files are partitioned by `date=/hour=`, so later jobs read only the folders they need.
   - Each file is written to a `.tmp` name and then renamed, so no reader sees a half-written file.
   - A metadata envelope records `run_id`, record count and credits left, for lineage.
5. **Failure handling and tests:** went through how the client handles each response type:
   - 5xx: retry with exponential backoff
   - 429: wait for the `Retry-After` time
   - 401: get a new token and retry
   - Other 4xx: fail without retrying

   Each case has a matching unit test.
6. **Scheduled collection:** ran the job in `--loop` mode every 5 minutes and collected
   28 Bronze files, saved in date/hour partitions.

![Ingestion loop logs, one run every 5 minutes](image.png)
![Bronze files stored in date/hour partition folders](image-1.png)

## Interview talking points from Week 1
- OAuth2 client-credentials flow with proactive token refresh
- Rate-limit handling (credit budget, `429` + `Retry-After`)
- Idempotent, immutable raw layer with lineage metadata
- Hive-style partitioning and atomic file writes
- Testable design: HTTP session and `sleep` injected, so tests run without network

---

## Week 2 plan (Nov 5 – Nov 11, 1–2 hrs/day): MinIO + Airflow

Goal: move the Week 1 job out of your terminal and into a scheduled, monitored pipeline.

```
Airflow (ingest_bronze_dag, */5 min)
   └─ task: ingest_once()
        ├─ OpenSkyClient.get_states()          (unchanged from Week 1)
        ├─ MinioBronzeWriter.write()   ──►  s3://bronze/opensky/states/date=…/hour=…/run_*.json
        └─ audit row               ──►  Postgres: pipeline_runs
```

All services run in one `docker-compose.yml`: **MinIO**, **Postgres** (holds the audit table
and Airflow's own metadata DB), and the **Airflow** scheduler and web UI.

> Windows: Docker Desktop needs the WSL2 backend and **at least 4 GB of RAM** for Airflow
> (Settings → Resources). Check this before Day 1.

### Day 1 – Thu Nov 5: Docker and MinIO
1. Learn the core Docker ideas: image, container, volume, port mapping, `docker compose up -d / down / logs`.
2. Create `docker-compose.yml` with **only MinIO** for now: ports `9000` (API) and `9001` (web console), and a named volume so data survives restarts.
3. Open http://localhost:9001, log in, and create a bucket called `bronze`.
4. Upload one Week 1 JSON file by hand and find it in the console.
   ✅ Done when: MinIO runs in Docker and the `bronze` bucket exists.

### Day 2 – Fri Nov 6: MinIO writer
1. Add `boto3` to `requirements.txt`. MinIO speaks the S3 API, so the same code later works on AWS S3. ADLS Gen2 in Week 5 needs its own SDK, but the design stays the same.
2. In `writer.py`, add `MinioBronzeWriter` with the **same `write()` signature** as `LocalBronzeWriter`, and the same object key layout: `opensky/states/date=…/hour=…/run_<epoch>_<runid>.json`.
3. Add settings to `config.py` and `.env.example`: `BRONZE_BACKEND=local|minio`, `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, `MINIO_BUCKET`. `run_ingest.py` picks the writer from `BRONZE_BACKEND`.
4. Add `tests/bronze/test_minio_writer.py` with a mocked S3 client to check the key and the envelope.
5. Run `python -m src.ingestion.run_ingest` with `BRONZE_BACKEND=minio` and find the object in the console.
   ✅ Done when: one live run lands in MinIO and the new test passes.
   💡 Interview note: an S3 `PUT` is atomic, so this writer doesn't need the `.tmp` + rename step from Week 1.

### Day 3 – Sat Nov 7: Postgres and the audit table
1. Add **Postgres** to `docker-compose.yml`.
2. Create `sql/init/01_pipeline_runs.sql` (runs automatically on first start via `/docker-entrypoint-initdb.d`), with these columns:

   | column | meaning |
   |---|---|
   | `run_id` (PK) | same id as in the Bronze envelope, for lineage |
   | `started_at`, `finished_at` | UTC timestamps |
   | `status` | `success` / `skipped` / `failed` |
   | `record_count` | aircraft in the snapshot |
   | `credits_left` | from `X-Rate-Limit-Remaining` |
   | `object_key` | where the file landed |
   | `error` | message when not `success` |

3. Make `ingest_once()` insert one row per run, **including failed and skipped runs**. Those rows matter most.
   ✅ Done when: `SELECT * FROM audit.pipeline_runs ORDER BY started_at DESC;` shows your runs.

### Day 4 – Sun Nov 8: Airflow in Docker
1. Add Airflow from the official `apache/airflow` image, using **LocalExecutor**. Skip the Celery/Redis setup from the official example because it's too heavy for a laptop.
2. Use a separate `airflow` database on the same Postgres container for Airflow's metadata.
3. Mount `./dags` and `./src` into the containers, and pass the OpenSky and MinIO settings in from `.env`.
4. Open the Airflow UI at http://localhost:8080 and log in.
   ✅ Done when: `docker compose ps` shows every service as healthy, and you can explain why Airflow needs its own database.

### Day 5 – Mon Nov 9: The Bronze DAG
1. Create `dags/ingest_bronze_dag.py` with these settings:
   - `schedule="*/5 * * * *"`
   - `catchup=False`: the API only returns the current snapshot, so there's nothing to backfill.
   - `max_active_runs=1`: two runs never overlap.
   - `retries=2`, `retry_delay=1 min`
2. The single task builds the client and writer, then calls `ingest_once()`.
   - On a skipped run (rate-limited), raise `AirflowSkipException` so the task shows as *skipped*, not green.
   - On a real failure, raise so Airflow retries it.
3. Turn the DAG on and watch the first runs in the Grid view, then open the task logs.
   ✅ Done when: a new MinIO object and a new `pipeline_runs` row appear every 5 minutes with no manual steps.

### Day 6 – Tue Nov 10: Run it and break it
1. Leave the stack running for a few hours.
2. Check health with SQL:
   ```sql
   -- success rate and credits used today
   SELECT status, count(*), min(credits_left) FROM audit.pipeline_runs
   WHERE started_at::date = current_date GROUP BY status;

   -- gaps longer than 6 minutes between runs
   SELECT started_at, started_at - lag(started_at) OVER (ORDER BY started_at) AS gap
   FROM audit.pipeline_runs ORDER BY gap DESC NULLS LAST LIMIT 5;
   ```
3. Break things on purpose:
   - `docker compose stop minio` → the task retries, then fails, and the audit row shows `failed`. Start MinIO again.
   - Put a wrong secret in `.env` → you get a clear auth error in the task log.
   ✅ Done when: you can explain what Airflow and `pipeline_runs` showed for each failure.

### Day 7 – Wed Nov 11: Document and push
1. Update the architecture diagram at the top of this README, and add "What I learned in Week 2" with screenshots of the Airflow Grid view, the MinIO console and the `pipeline_runs` query.
2. Make sure `.env` is still ignored, and that no MinIO or Postgres passwords are hard-coded in `docker-compose.yml` (read them from `.env`).
3. Commit and push: `git commit -m "Week 2: Airflow + MinIO Bronze pipeline"`.
   ✅ Done when: someone can clone the repo, fill in `.env`, run `docker compose up -d`, and see data arrive.

---

### What I learned in Week 2

1. **Docker Compose stack:** ran MinIO, Postgres and Airflow as one local stack.
   - Every service has a health check and reads its credentials from `.env`.
   - Ports are bound to localhost only.
   - Named volumes keep the data when containers are recreated.
   - When the `minio/minio` image disappeared from Docker Hub, I switched to a frozen
     Bitnami build of the same release. A dependency you rely on can vanish, so pin versions.
2. **Object storage:** wrote Bronze files to MinIO through the S3 API with `boto3`.
   - A `PUT` is atomic, so the `.tmp` + rename step from Week 1 isn't needed.
   - The local and MinIO writers share one `write()` method and one folder layout, so the
     runner and the Week 3 Spark jobs don't care which backend is used.
3. **Audit table:** every attempt writes a row to `audit.pipeline_runs` with the same
   `run_id` as its Bronze file. That traces any file back to its run, and any run to its file.
   - The row is inserted as `running` and updated at the end, so a run killed mid-way stays
     visible as stuck instead of disappearing.
   - Audit errors are logged but never stop ingestion, because collecting data comes first.
4. **Airflow 3:** set up the `api-server`, `scheduler` and `dag-processor` with LocalExecutor,
   and a separate metadata database. The DAG settings:
   - `catchup=False`, because the API only returns the current snapshot.
   - `max_active_runs=1`, so two runs never overlap.
   - 2 retries, and a 4-minute timeout so a run finishes before the next one is due.
   - Running out of credits ends the task as **skipped**, not failed, because retrying can't fix it.
5. **Failure tests on the running pipeline:**
   - **MinIO stopped:** the 18:50 run failed all 3 attempts, and the audit table showed
     `Bronze write: Could not connect…`. After I restarted MinIO, the next run's retry
     succeeded on its own. Those 3 API calls were still paid for (4 credits each) but their
     data was lost. A retry can cost money, and a down storage layer loses data unless it's buffered.
   - **Wrong OpenSky secret:** the task failed with `Failed after 3 attempts`. That message
     doesn't say the password was wrong, and the code retries a wrong password 9 times
     (3 in the client × 3 Airflow attempts). Errors that retrying can't fix should fail
     at once with a clear message. That's a fix for later.
6. **Monitoring with SQL:** `sql/checks/pipeline_health.sql` checks freshness against a
   15-minute SLA, success and failure counts, gaps between runs (with `LAG`), credit usage and stuck runs.
   - My first credit query (`max − min` of credits left) was wrong: OpenSky tops credits
     up during the day, and failed runs also use credits. Comparing each run with the
     previous one and adding up only the drops gives the real figure: **4 credits per call**.
7. **Windows networking:** AVG antivirus intercepts HTTPS on the host. Python rejected AVG's
   certificate, while traffic from Docker containers wasn't intercepted. The fix is an
   antivirus exception, never `verify=False`.

![Airflow grid view: green runs, plus the red run from the MinIO test](docs/images/week2-airflow-grid.png)
![MinIO console: Bronze files in date/hour partitions](docs/images/week2-minio-bronze.png)
![Health check output from pipeline_health.sql](docs/images/week2-health-checks.png)

### Interview talking points from Week 2
- Orchestration vs scheduling: retries, `catchup`, `max_active_runs`, and task states
- Object storage and the S3 API; why atomic `PUT` replaces tmp + rename
- Pipeline observability: an audit table that logs failed runs too, not just successes
- Swappable writer design: same `write()` for local, MinIO, and (Week 5) ADLS
- Containerised local stack that maps to Azure: MinIO → ADLS Gen2, Airflow → ADF

---

## Week 3 plan (Nov 30 – Dec 6, 1–2 hrs/day): Silver layer with PySpark + Delta Lake

Goal: turn raw Bronze JSON into a clean, typed, deduplicated table that you can query,
and that loads only new data and can be re-run safely.

```
MinIO  s3://bronze/opensky/states/…/run_*.json          (raw, never changed)
   │  read only files newer than the watermark
   ▼
PySpark job  src/silver/flight_positions_silver.py
   ├─ explode the states array → one row per aircraft per snapshot
   ├─ map the 17 positional fields to named, typed columns (explicit schema)
   ├─ clean: trim callsign, convert units, add lineage columns
   ├─ run_quality_checks()  ──► bad rows ──► silver.flight_positions_quarantine
   └─ MERGE good rows on (icao24, time_position)
   ▼
MinIO  s3://silver/flight_positions/   (Delta table, partitioned by date)
       s3://silver/dim_airports/ , s3://silver/dim_aircraft/  (reference data)
Postgres  audit.watermarks   (last Bronze file processed)
          audit.pipeline_runs (pipeline = 'silver_positions')
```

**Project rules for Silver** (from `.claude/skills/medallion-pipeline`):
- File names follow `src/<layer>/<entity>_<layer>.py`.
- Silver and Gold schemas are always written out explicitly, never inferred.
- Every Silver job calls `run_quality_checks()` from `src/common/dq.py` before writing.
- The dedup key is documented at the top of the module.
- Every transform has a test in `tests/silver/`.
- Use `logging`, never `print`.

> Memory: Spark runs alongside Airflow, so keep Docker Desktop at **8 GB** and run Spark
> in local mode with a 2 GB driver. If the laptop struggles, pause the DAG while you
> develop and turn it back on at the end of the day.

### Day 1 – Mon Nov 30: Spark + Delta in Docker
1. Learn the core ideas: DataFrame, lazy evaluation (transformations vs actions), partitions, and what Delta adds on top of Parquet (a transaction log → ACID writes, `MERGE`, time travel).
2. Add a `spark` service to `docker-compose.yml`, built from `spark/Dockerfile`: Python, Java, PySpark, `delta-spark`, the `hadoop-aws` jars for MinIO (`s3a://`), and JupyterLab for exploring. Pin all versions so they're known to work together.
3. Create a `silver` bucket in MinIO.
4. Add `src/common/spark.py` with `get_spark()`: one place that sets up Delta and the MinIO connection, using the same `.env` settings as Week 2.
5. In a notebook, read one Bronze file from `s3a://bronze/…` and run `printSchema()` and `show()`.
   ✅ Done when: Spark reads Bronze from MinIO, and you can explain lazy evaluation in one sentence.

### Day 2 – Tue Dec 1: Bronze → Silver transform
1. Create `src/silver/flight_positions_silver.py`. Write the Bronze envelope schema **explicitly** (`StructType`). `states` is an array of arrays with mixed types, so read it as strings and cast each field.
2. `explode` the states, then map the 17 positions to named columns: `icao24`, `callsign`, `origin_country`, `time_position`, `last_contact`, `longitude`, `latitude`, `baro_altitude`, `on_ground`, `velocity`, `true_track`, `vertical_rate`, `geo_altitude`, `squawk`, `spi`, `position_source` (drop `sensors`, which is always null for `/states/all`).
3. Clean the data:
   - `trim(callsign)`, and turn empty strings into `NULL`
   - turn epoch seconds into `TIMESTAMP` (UTC)
   - add `altitude_ft` (× 3.28084) and `velocity_kmh` (× 3.6), and keep the original columns
   - add lineage columns: `bronze_run_id`, `ingested_at`, `source_file`
4. Add `tests/silver/test_flight_positions_silver.py` that uses a small local SparkSession and 2–3 hand-written state rows, including a null callsign and a null position.
   ✅ Done when: the test passes and `df.show()` displays readable, typed rows.
   💡 Interview note: why keep the original units *and* the converted ones? Silver must not lose information.

### Day 3 – Wed Dec 2: Data quality and quarantine
1. Create `src/common/dq.py` with `run_quality_checks(df, rules) -> (good_df, bad_df)`. Each rule has a name and a condition. A bad row gets a `failed_rules` column listing every rule it broke.
2. Rules for flight positions:

   | rule | check |
   |---|---|
   | `icao24_valid` | not null, 6 hex characters |
   | `position_present` | latitude and longitude not null |
   | `in_bbox` | inside the India box (lat 6–37, lon 68–98) |
   | `altitude_sane` | `baro_altitude` null or between -500 and 20,000 m |
   | `velocity_sane` | `velocity` null or between 0 and 400 m/s |

3. Write bad rows to a `flight_positions_quarantine` Delta table. **Never silently drop data.**
4. Log a summary per batch: rows in, good, quarantined, and the count for each rule.
5. Add tests in `tests/silver/test_dq.py`.
   ✅ Done when: you can show which real Bronze rows failed and why, e.g. aircraft on the ground with no position.

### Day 4 – Thu Dec 3: Incremental loads and idempotent MERGE
1. Add an `audit.watermarks` table (`pipeline`, `last_value`, `updated_at`) in a new `sql/init/03_watermarks.sql`. Because init scripts only run on an empty volume, run it by hand this time with `psql`.
2. The job lists Bronze objects whose `run_<epoch>` is newer than the watermark, processes only those, and moves the watermark forward **only after** the write succeeds.
3. Write with Delta `MERGE` on the dedup key `(icao24, time_position)`: update the row if it exists, insert it if it doesn't. Partition the table by `date(time_position)`.
4. Prove that re-running is safe:
   - Run the job twice → the second run finds 0 new files.
   - Reset the watermark and run again → the row count **doesn't change**.
5. Log every run to `audit.pipeline_runs` with `pipeline = 'silver_positions'`, reusing `PipelineRunAudit`.
   ✅ Done when: a re-run after resetting the watermark gives the same row count.
   💡 Interview note: why `(icao24, time_position)` and not `run_id`? The same position report can appear in two snapshots if the aircraft hasn't sent a new one, so the key must describe the event, not the file it came from.

### Day 5 – Fri Dec 4: Reference data (dimensions) and SCD Type 2
1. Download two free CSVs into a new `reference/` bucket in MinIO:
   - **OurAirports** `airports.csv`: airport codes, names and locations
   - **OpenSky aircraft database**: `icao24` → registration, model, operator
2. `src/silver/airports_silver.py` → `dim_airports`: filter to India and nearby airports, and overwrite on each load (**SCD Type 1**, because history doesn't matter here).
3. `src/silver/aircraft_silver.py` → `dim_aircraft` with **SCD Type 2**: `valid_from`, `valid_to`, `is_current`. When an aircraft's operator or registration changes, close the old row and insert a new one.
4. Test SCD2 by loading the file, editing one aircraft's operator in a copy, then loading again. You should see 2 rows for that aircraft, with only one `is_current = true`.
5. Add tests for the SCD2 logic.
   ✅ Done when: you can draw the before and after rows of an SCD2 change and explain when to use Type 1 vs Type 2.

### Day 6 – Sat Dec 5: Orchestrate Silver in Airflow
1. Add Java + PySpark to `airflow/Dockerfile` so tasks can run Spark in local mode, then rebuild with `docker compose up -d --build`.
2. Create `dags/silver_dag.py`. Instead of a fixed schedule, use **Airflow Assets** (data-aware scheduling): the Bronze task declares an `outlet` Asset for the Bronze data, and the Silver DAG runs when that Asset is updated, with a batch of new files per run.
   - Or, simpler: a `*/15` cron schedule. Pick one, and be ready to explain the trade-off.
3. Make `max_active_runs=1` and add retries. MERGE + watermark make retries safe.
4. Add Silver checks to `sql/checks/pipeline_health.sql`: Silver freshness, the quarantine rate, and Bronze runs not yet processed.
5. *(Optional)* Upload a few Bronze files to **Databricks Free Edition** and run the same transform in a notebook. Note what changes (paths, Spark setup) and what doesn't (the transform code).
   ✅ Done when: new Bronze files reach Silver automatically, with no manual steps.

### Day 7 – Sun Dec 6: Explore, document and push
1. Query Silver in a notebook:
   - How many unique aircraft today?
   - What are the top 10 callsign prefixes (airlines)?
   - What share of rows is `on_ground`?
   - What's the quarantine rate per rule?
2. Look at the Delta history with `DESCRIBE HISTORY`, and read an older version (time travel).
3. Update the architecture diagram and project structure at the top of this README, and add "What I learned in Week 3" with screenshots of the notebook queries, the Airflow DAG and the Delta files in MinIO.
4. Commit and push: `git commit -m "Week 3: Silver layer with PySpark, Delta MERGE and data quality"`.
   ✅ Done when: Bronze → Silver runs on its own, re-runs are safe, and every rejected row can be explained.

### Interview talking points from Week 3
- Explicit schemas vs schema inference: why Silver must never guess types
- Incremental processing: the watermark moves only after a successful write
- Idempotency: `MERGE` on a business key makes retries and backfills safe
- Data quality with quarantine instead of silent drops; per-rule failure counts
- SCD Type 1 vs Type 2, and how to implement Type 2 with `MERGE`
- Delta Lake: ACID writes on object storage, time travel, partitioning by date
- Data-aware scheduling with Airflow Assets vs a cron schedule

## Next: Week 4
Gold layer with dbt: flight sessions (gaps-and-islands with `LAG`), hourly traffic,
airspace density grid, airline activity, and a Superset dashboard.
