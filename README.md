# durable-job-queue

[![CI](https://github.com/mayuresh-surve/durable-job-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/mayuresh-surve/durable-job-queue/actions/workflows/ci.yml)

A durable job queue on PostgreSQL: `FOR UPDATE SKIP LOCKED` claims, leases with heartbeats, fencing tokens and retries with backoff. Java 21, Spring Boot.

- Design: [docs/design.md](docs/design.md)
- Decisions: [docs/decisions.md](docs/decisions.md)

## Tests and coverage

`mvn verify` runs all tests (Docker must be running, for Testcontainers) and fails if line coverage drops under 80%. The report is in `target/site/jacoco/index.html`; CI uploads it as the `coverage-report` artifact.

## Run locally

```bash
docker compose up --build
curl localhost:8080/actuator/health
```

If ports 8080 or 5432 are taken, override them: `APP_PORT=8081 PG_PORT=5433 docker compose up --build`.

The app logs one JSON object per line. Every line about a job, its handler's included, carries `jobId`, `jobType` and `attempt`, so a job's whole history is one filter away:

```bash
docker compose logs --no-log-prefix app | grep '^{' | jq -c 'select(.jobId == "<job id>") | {"@timestamp", level, attempt, message}'
```

Queue metrics are at `http://localhost:8080/actuator/prometheus`:

| Metric | Meaning |
|---|---|
| `jobqueue_queue_depth` | queued jobs that are due now |
| `jobqueue_oldest_job_age_seconds` | how long the longest-waiting due job has been due |
| `jobqueue_dead_jobs` | jobs in the dead-letter state |
| `jobqueue_retries_total{reason}` | requeues for another attempt: `handler_failure` or `lease_expired` |

The three gauges are read from the database every 10 s and describe the whole queue, so every instance reports the same value: aggregate them with `max()`, not `sum()`. The retry counter is per instance: use `sum(rate(...))`.
