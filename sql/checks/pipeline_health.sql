-- Pipeline health checks for audit.pipeline_runs (Week 2 Day 6).
--
-- Run all of them:
--   docker exec -i opensky-postgres psql -U opensky -d opensky < sql/checks/pipeline_health.sql
-- Or open psql and paste one query at a time:
--   docker exec -it opensky-postgres psql -U opensky -d opensky

\echo '== 1. Freshness: is data still arriving? (SLA: a success in the last 15 minutes)'
SELECT max(started_at)                                   AS last_success,
       round(EXTRACT(EPOCH FROM now() - max(started_at)) / 60, 1) AS minutes_ago,
       CASE WHEN now() - max(started_at) <= interval '15 minutes'
            THEN 'OK' ELSE 'STALE' END                   AS freshness
FROM audit.pipeline_runs
WHERE pipeline = 'bronze_ingest' AND status = 'success';

\echo '== 2. Outcomes in the last 24 hours'
SELECT status,
       count(*)                       AS runs,
       round(avg(record_count))       AS avg_aircraft,
       round(avg(duration_ms))        AS avg_ms,
       min(credits_left)              AS lowest_credits_left
FROM audit.pipeline_runs
WHERE pipeline = 'bronze_ingest' AND started_at > now() - interval '24 hours'
GROUP BY status
ORDER BY runs DESC;

\echo '== 3. Gaps: consecutive runs more than 6 minutes apart (laptop asleep, Docker stopped, DAG paused...)'
SELECT prev_started_at, started_at, gap
FROM (
    SELECT lag(started_at) OVER (ORDER BY started_at) AS prev_started_at,
           started_at,
           started_at - lag(started_at) OVER (ORDER BY started_at) AS gap
    FROM audit.pipeline_runs
    WHERE pipeline = 'bronze_ingest' AND started_at > now() - interval '24 hours'
) runs
WHERE gap > interval '6 minutes'
ORDER BY gap DESC
LIMIT 10;

\echo '== 4. Credit usage per UTC day (OpenSky resets credits daily)'
SELECT started_at::date                           AS day_utc,
       count(*)                                   AS successful_calls,
       max(credits_left) - min(credits_left)      AS credits_used,
       round((max(credits_left) - min(credits_left))::numeric
             / NULLIF(count(*) - 1, 0), 1)        AS credits_per_call,
       min(credits_left)                          AS credits_left_at_end
FROM audit.pipeline_runs
WHERE pipeline = 'bronze_ingest' AND status = 'success'
GROUP BY 1
ORDER BY 1 DESC
LIMIT 7;

\echo '== 5. Recent problems (failed / skipped), newest first'
SELECT run_id, started_at, status, duration_ms, left(error, 80) AS error
FROM audit.pipeline_runs
WHERE pipeline = 'bronze_ingest' AND status IN ('failed', 'skipped')
ORDER BY started_at DESC
LIMIT 10;

\echo '== 6. Stuck runs: still "running" after 10 minutes (process was killed mid-run)'
SELECT run_id, started_at, now() - started_at AS running_for
FROM audit.pipeline_runs
WHERE status = 'running' AND started_at < now() - interval '10 minutes'
ORDER BY started_at;
