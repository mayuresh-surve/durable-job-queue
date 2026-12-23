# Results

Every number here comes from runs of the scripts in `ops/`, all on commit `cc6e7f5`, on 2026-12-22 between 22:01 and 23:11 MST, one after another on one machine. No step was marked INVALID, every script exited 0, and the Mac did not sleep during the window (`pmset -g log`).

## Environment

```
host      Apple M2, 16 GB, macOS 26.7.3
docker    29.10.2, 8 CPUs and 7.7 GB for containers (no per-container limits)
postgres  17.12 (Debian 17.12-1.pgdg13+1)
java      openjdk 21.0.13.1
app       pool of 10 connections per instance; other settings as in src/main/resources/application.yml
```

The load generator, the app and Postgres all share those 8 CPUs, so these are numbers for one laptop, not for a server.

## Correctness under chaos

`RUNS=20 ops/chaos/run.sh`: 20 runs of 100,000 jobs each, 3 app instances, 100 ms of work per job, a worker instance SIGKILLed every ~10 s, and a database fault every ~20 s (Postgres SIGKILLed, or every connection dropped, for 5 s).

| | Total over 20 runs |
|---|---|
| Runs passed | 20 of 20 |
| Jobs | 2,000,000 |
| Worker kill -9s | 200 |
| Postgres kill -9s | 64 |
| Times all connections were dropped | 49 |
| Jobs run more than once (allowed: at-least-once) | 8,709 |
| Jobs whose effect was lost | 0 |
| Jobs whose effect happened more than once | 0 |
| Dead jobs | 0 |

Drain time per run: median 135 s (about 740 jobs/s), from 124 s to 185 s. Throughput here is limited by the 100 ms of work and the faults, not by the queue.

## Enqueue

`ops/bench/enqueue.sh`: one app instance with workers off, k6 2.4.0 sending `POST /jobs`, 30 s per step after a 15 s warm-up. Median of 3 runs; each column's median is taken on its own.

| Clients | Jobs/s | p50 | p95 | p99 | Errors |
|---|---|---|---|---|---|
| 1 | 2,981 | 0.3 ms | 0.4 ms | 0.6 ms | 0 |
| 10 | 12,159 | 0.7 ms | 1.2 ms | 1.8 ms | 0 |
| 50 | 13,432 | 3.3 ms | 8.6 ms | 13.3 ms | 0 |
| 100 | 12,146 | 7.2 ms | 21.4 ms | 33.8 ms | 0 |
| 200 | 11,323 | 15.5 ms | 47.1 ms | 73.1 ms | 0 |

Throughput levels off at about 10 clients, the size of the connection pool; more clients only queue for a connection, so latency grows and throughput does not.

**Before JQ-36's fix** (commit `ac8f39e`, one run, same machine): with a `NOTIFY` inside every enqueue transaction, enqueue topped out at 5,588–6,110 jobs/s from 10 clients up, and Postgres sat at about 100% CPU. Postgres lets only one transaction that has sent a `NOTIFY` commit at a time. Sending at most one `NOTIFY` every 10 ms, after commit, removed that limit.

## Claim

`ops/bench/claim.sh`: one app instance, a backlog of 2,000,000 `echo` jobs (they do no work), 20 s per step after a 5 s warm-up. Median of 3 runs; each column's median is taken on its own. Claim latency is what the worker sees: waiting for a pooled connection plus the query.

| Workers | Jobs/s | Claim p50 | Claim p99 |
|---|---|---|---|
| 1 | 1,959 | 0.3 ms | 0.5 ms |
| 5 | 4,883 | 0.6 ms | 1.3 ms |
| 10 | 6,194 | 0.7 ms | 2.3 ms |
| 25 | 6,277 | 1.2 ms | 8.1 ms |
| 50 | 6,200 | 1.1 ms | 21.6 ms |
| 100 | 6,047 | 1.2 ms | 47.8 ms |

Throughput levels off at 10 workers, again the pool size; past that, workers wait for a connection and p99 grows with them. Real jobs hold a worker much longer than an `echo` job, so for them more workers do pay off.

## How much runs vary

Across the 3 runs, the fastest run of a step was up to 14% faster than the slowest (enqueue, 10 clients: 10,815 to 12,317 jobs/s), and up to 9% for claim (5 workers: 4,478 to 4,899); most steps were within 6%. An earlier set of claim runs on the same machine varied by about 20%. Treat a difference smaller than that as noise.

## Rerun and compare

Keep the machine awake and leave other heavy work off it, then run:

```bash
caffeinate -is ops/bench/enqueue.sh
caffeinate -is ops/bench/claim.sh
caffeinate -is env RUNS=20 ops/chaos/run.sh
```

(`caffeinate` is macOS only; elsewhere, just run the scripts.) Each script prints an `environment` block first: the commit (marked `+ uncommitted changes` if the tree is dirty), date, CPU, memory, Docker, Postgres and Java versions, pool size and its own settings. Compare that block with the one above before you compare numbers. A step marked INVALID, or a non-zero exit, means that run doesn't count.

## What these numbers don't cover

- One machine, with the load generator on it. No network between client, app and database.
- One app instance for the benchmarks. Several instances share Postgres, and the pool sizes add up.
- Default Postgres settings in Docker, on a laptop SSD.
- Jobs with tiny payloads.
- No long-running test: the longest run here is about 3 minutes, and the chaos set is about 50 minutes in all.
