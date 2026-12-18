# durable-job-queue

[![CI](https://github.com/mayuresh-surve/durable-job-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/mayuresh-surve/durable-job-queue/actions/workflows/ci.yml)

A durable job queue on PostgreSQL: `FOR UPDATE SKIP LOCKED` claims, leases with heartbeats, fencing tokens and retries with backoff. Java 21, Spring Boot.

- Design: [docs/design.md](docs/design.md)
- Decisions: [docs/decisions.md](docs/decisions.md)

## Run locally

```bash
docker compose up --build
curl localhost:8080/actuator/health
```

If ports 8080 or 5432 are taken, override them: `APP_PORT=8081 PG_PORT=5433 docker compose up --build`.
