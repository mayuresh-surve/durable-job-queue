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
