# durable-job-queue

[![CI](https://github.com/mayuresh-surve/durable-job-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/mayuresh-surve/durable-job-queue/actions/workflows/ci.yml)

A job queue that keeps every job in PostgreSQL, so jobs survive a crash of a worker or of the database. Java 21, Spring Boot.

**Tested by breaking it:** 2,000,000 jobs over 20 runs, with 200 `kill -9`s of workers and 64 of Postgres: no job lost, and no job's effect applied twice. One instance accepts about 12,000 jobs/s and completes about 6,000 no-op jobs/s on a laptop. [How this was measured, and what it doesn't cover](docs/results.md).

## The problem

An app often has to do something *after* a request: send an email, charge a card, build a report. Doing it in a background thread loses the work when the process dies. Handing it to a separate broker leaves a gap: the order commits but the message is never sent, or the message goes out for an order that rolled back.

Here a job is a row in the same Postgres as your data:

- **Enqueue inside your transaction.** `jobQueue.enqueue(...)` joins the caller's Spring transaction, so the order and its job commit together or not at all. Callers without that database use `POST /jobs`, which does not give this guarantee.
- **Crashes are recovered.** A worker holds a job on a 30 s lease that it keeps renewing. If it dies, the job goes back in the queue, within about 60 s by default.
- **At-least-once delivery.** A job can run more than once, so handlers must be idempotent. `SideEffects.once` does that for writes to the same database.

It also has retries with backoff, a dead-letter list with replay, scheduled jobs, priorities and idempotency keys. If you need event replay, fan-out to many consumers or strict ordering, use Kafka or similar instead ([why Postgres here](docs/decisions.md)).

## How it works

```mermaid
flowchart TB
    client["HTTP client"] -->|"POST /jobs"| api
    subgraph app["App instance (run as many as you like)"]
        api["REST API"]
        workers["Workers<br/>50 threads"]
        handler["Your JobHandler"]
        reaper["Reaper<br/>every 30 s"]
        workers -->|"run"| handler
    end
    service["Service on the<br/>same database"]
    api -->|"insert"| jobs
    service -->|"insert in its<br/>own transaction"| jobs
    workers <-->|"claim, heartbeat,<br/>finish"| jobs
    reaper -->|"requeue<br/>expired leases"| jobs
    jobs[("PostgreSQL<br/>jobs table")]
```

1. **Claim.** A worker takes one due job with `FOR UPDATE SKIP LOCKED`, so workers never block each other or take the same row. It marks the job `running` with a lease and a new random claim token, and commits.
2. **Run.** The handler runs with no transaction open, while a heartbeat renews the lease every 5 s.
3. **Finish.** The worker marks the job `completed`, or `queued` again after a backoff, or `dead` once 4 attempts are used. Every one of these writes checks the claim token, so a stalled worker that lost its job cannot overwrite the new owner's result (fencing).

`NOTIFY` only wakes idle workers sooner; they also poll every 5 s, so a missed one costs time, not jobs.

More detail: [design](docs/design.md) · [decisions and trade-offs](docs/decisions.md) · [results](docs/results.md) · [what happens when things fail](docs/failure-modes.md) · [what fencing does and doesn't protect](docs/break-it-fencing.md)

## Run it

You need Git, `curl` and Docker with Compose, running; no Java. The first build downloads images and libraries.

```bash
git clone https://github.com/mayuresh-surve/durable-job-queue.git
cd durable-job-queue
docker compose up -d --build
curl -s --retry 60 --retry-delay 1 --retry-all-errors localhost:8080/actuator/health   # waits for the app: "status":"UP"
```

If ports 8080, 5432, 9090 or 3000 are taken, choose others: `APP_PORT=8081 PG_PORT=5433 PROM_PORT=9091 GRAFANA_PORT=3001 docker compose up -d --build`, and use them below too.

**Run a job.** `sleep` is a sample handler that sleeps for the given seconds:

```bash
job=$(curl -s localhost:8080/jobs -H 'Content-Type: application/json' \
  -d '{"type": "sleep", "payload": {"seconds": 10}}' | sed 's/.*"id":"\([^"]*\)".*/\1/')
curl -s localhost:8080/jobs/$job   # "status":"running","attempts":1
```

**Now kill the worker while it runs one.** Start another job the same way, kill the app with SIGKILL, and bring it back:

```bash
job=$(curl -s localhost:8080/jobs -H 'Content-Type: application/json' \
  -d '{"type": "sleep", "payload": {"seconds": 10}}' | sed 's/.*"id":"\([^"]*\)".*/\1/')
sleep 1
docker compose kill app
docker compose up -d app
until curl -s localhost:8080/jobs/$job | grep '"status":"completed"'; do sleep 2; done   # up to about 75 s
```

The job ends `completed` with `"attempts":2`: the first run died with the worker, its lease ran out, the reaper requeued it, and it ran again.

Then open the [Grafana dashboard](http://localhost:3000) (no login). To stop everything and delete its data: `docker compose down -v`.

### API

| Request | What it does |
|---|---|
| `POST /jobs` | enqueue: `type` and `payload` (a JSON object), optional `runAt` (ISO-8601 with an offset) and `priority` (-100 to 100, higher first). With an `Idempotency-Key` header, repeating a request returns the same job, and a different payload under that key gets a 409 |
| `GET /jobs/{id}` | status, attempts and last error; 404 once the job has been cleaned up |
| `GET /jobs/dead` | dead-letter list, latest first (`?limit=`, default 50) |
| `POST /jobs/{id}/replay` | put a dead job back in the queue with fresh attempts |

Completed jobs are deleted after 1 day and dead jobs after 7 ([cleanup](docs/design.md#10-cleanup)). After that, their idempotency key can create a new job.

To add a job type, make a Spring bean that implements [`JobHandler`](src/main/java/com/jobqueue/JobHandler.java); the samples are [`echo`](src/main/java/com/jobqueue/EchoHandler.java) and [`sleep`](src/main/java/com/jobqueue/SleepHandler.java).

### Not production-ready yet

- No endpoint has authentication, including replay.

## Tests and coverage

`mvn verify` runs all tests (Docker must be running, for Testcontainers) and fails if line coverage drops under 80%. The report is in `target/site/jacoco/index.html`; CI uploads it as the `coverage-report` artifact.

## Logs, metrics and alerts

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
| `jobqueue_fenced_total` | outcomes dropped because the job was no longer this worker's: it was reaped or claimed by another worker |
| `jobqueue_claim_latency_seconds{type}` | histogram: from when a job became due until a worker claimed it |
| `jobqueue_claim_query_seconds{result}` | histogram: how long a claim took, including the wait for a pooled connection; `result` is `claimed`, `empty` or `error` |
| `jobqueue_processing_latency_seconds{type,outcome}` | histogram: how long the handler ran; `outcome` is `success` or `failure` |

The three gauges are read from the database every 10 s and describe the whole queue, so every instance reports the same value: aggregate them with `max()`, not `sum()`. The two counters are per instance: use `sum(rate(...))`.

**Dashboard:** open `http://localhost:3000`. Grafana starts with the Prometheus data source and the *Job queue* dashboard already set up (queue depth, oldest job age, dead jobs, throughput, and processing, claim and claim-query latency), and shows it as the home page, read-only, with no login. The dashboard lives in `ops/grafana/dashboards/jobqueue.json`: edit it there, since changes made in the UI are not saved.

![Job queue dashboard in Grafana during a dummy load: two backlogs of sleep jobs drain at about 50 jobs/s while claim latency rises and falls](docs/images/grafana-dashboard.png)

*A dummy load on one instance with 50 workers: 300 echo jobs, then about 900 sleep jobs of 1–3 s with 10 jobs that have no handler, then 1,500 sleep jobs of 1 s, then 300 echo jobs.*

Compose also runs Prometheus at `http://localhost:9090`, scraping the app every 5 s. Percentiles come from the histogram buckets, so they add up across instances:

```promql
histogram_quantile(0.99, sum by (le) (rate(jobqueue_processing_latency_seconds_bucket{type="sleep"}[1m])))
```

Only job types with a registered handler become a `type` label; anything else is `unknown`, so clients cannot create unbounded time series.

**Alerts** (`ops/prometheus/alerts.yml`, firing ones at `http://localhost:9090/alerts`):

| Alert | Fires when |
|---|---|
| `JobQueueOldestJobTooOld` | a due job has waited over 2 minutes, for 1 minute: workers are stopped, stuck or far behind |
| `JobQueueMetricsMissing` | Prometheus cannot scrape the app for 1 minute, which is when the age alert cannot see anything |

`promtool` unit tests in `ops/prometheus/alerts.test.yml` run in CI. To see the age alert fire, run the API without workers: `JOBQUEUE_WORKER_ENABLED=false docker compose up -d app`, enqueue a job, and wait about 3 minutes. Alerts show in Prometheus only; nothing sends notifications (no Alertmanager).

## Enqueue benchmark

```bash
ops/bench/enqueue.sh                                   # 1, 10, 50, 100 and 200 concurrent clients, 30 s each
VUS_STEPS="10 100" DURATION_SECONDS=60 ops/bench/enqueue.sh
```

Measures how many jobs per second `POST /jobs` accepts. It starts its own Compose project (`jobqueue-bench`, ports 28080 and 25432) with workers off, warms up for 15 s, then runs [k6](https://k6.io) in Docker (pinned to 2.4.0) at each concurrency level. Each step reports jobs/s, p50, p95 and p99 latency, errors and CPU at the midpoint. A step is marked INVALID, and the script exits non-zero, if the new database rows don't match k6's count of 201 responses, or if k6's measured run time differs from the host's clock by more than 2 s, which happens if the Mac sleeps mid-run. Keep the machine awake while it runs (`caffeinate -is` on a Mac). k6 runs on the same machine, so it competes for CPU with the app and Postgres.

## Claim benchmark

```bash
ops/bench/claim.sh                                     # 1, 5, 10, 25, 50 and 100 workers, 20 s each
WORKER_STEPS="10 50" WINDOW_SECONDS=30 ops/bench/claim.sh
```

Measures how many jobs per second one app instance claims and completes, and how long a claim takes, by worker count. It inserts a backlog of 2 million `echo` jobs (`BACKLOG`) into its own Compose project, then for each worker count restarts the app with that many worker threads (`JOBQUEUE_WORKER_THREADS`), waits 5 s, and counts the jobs completed in the next 20 s by the host's clock. Claim latency is the claim call as the worker sees it, waiting for a pooled connection plus the query, taken from the app's `jobqueue_claim_query_seconds` histogram for that window only. The run is marked INVALID if the backlog runs out. The jobs do no work, so this measures the queue's own overhead; real jobs hold a worker longer, so more workers pay off.

## Chaos harness

```bash
ops/chaos/run.sh                                      # 100,000 jobs with chaos
RUNS=20 ops/chaos/run.sh                              # 20 runs in a row, stopping at the first failure
KILL_EVERY=0 DB_CHAOS_EVERY=0 ops/chaos/run.sh 5000   # a quick drain without chaos
```

One command: it starts a separate Compose project (`jobqueue-chaos`, ports 18080 and 15432, its own volume), enqueues N `chaos` jobs, waits for them to drain, checks the counts, then removes the stack (`KEEP=1` keeps its database and logs). Each `chaos` job writes one row to `chaos_effects` through `SideEffects.once`, and that table has no unique constraint, so a duplicate effect would show up as two rows. The report separates jobs *run* more than once (allowed: at-least-once) from jobs whose *effect* happened more than once (never allowed).

It runs 3 app instances (`APPS`) and, while jobs drain, SIGKILLs a random one every ~10 s (`KILL_EVERY`, 0 disables) with `docker kill`, then starts it again 3 s later (`RESTART_DELAY`). A SIGKILL skips the shutdown hook, so that instance's claimed jobs are released only when their lease expires and the reaper requeues them. Each job works for 100 ms (`WORK_MILLIS`), so kills land mid-job.

It also hits the database every ~20 s (`DB_CHAOS_EVERY`, 0 disables), taking turns between two faults: SIGKILL Postgres, which stays down for 5 s (`DB_DOWN`) and then runs crash recovery, and terminate every open connection. Nothing in the harness helps the app recover: the pool, the listener and the worker loops reconnect on their own, and jobs whose outcome could not be saved run again after their lease expires. The app cannot start while Postgres is down (it exits), so `compose.yaml` restarts it on failure.

![Grafana dashboard during one chaos run with a dashed line at each fault: throughput falls after faults and recovers, the queue drains from 100,000 to 0, and dead jobs stay at 0](docs/images/chaos-run.png)

*One real run: 100,000 jobs on 3 instances. Dashed lines mark 9 worker kills (red), 3 Postgres kills (purple) and 3 dropped-connection faults (orange), added afterwards from the harness log. All jobs completed with exactly one effect each; 409 of them ran more than once.*

**Pass or fail.** The script exits 0 only if every requested job completed with exactly one effect, and the chaos really interrupted work: each enabled fault hit at least once and at least one job ran more than once. So a chaos run too short to be hit fails. Jobs that used up their attempts during faults are replayed through the API and must then complete; the report says how many. Counting starts only after the workers are stopped, so no late write can slip in. A failed run keeps its stack for inspection.

[docs/break-it-fencing.md](docs/break-it-fencing.md) records what happens with fencing switched off: the targeted fencing tests fail, but the chaos run still passes, and why.
