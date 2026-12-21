#!/usr/bin/env bash
# Chaos harness (JQ-31): enqueue N "chaos" jobs, let the workers drain them, report what happened.
#
#   ops/chaos/run.sh                 # 100,000 jobs
#   ops/chaos/run.sh 5000            # fewer jobs
#   KEEP=1 ops/chaos/run.sh          # leave the chaos stack running afterwards (for inspection)
#   KILL_EVERY=0 ops/chaos/run.sh    # no worker kills; add DB_CHAOS_EVERY=0 for a plain drain
#
# While jobs drain, a chaos loop (JQ-32) picks a random app instance every ~KILL_EVERY seconds,
# SIGKILLs its JVM (docker kill: no shutdown hook, no lease release) and starts it again after
# RESTART_DELAY seconds. Its claimed jobs come back only through lease expiry and the reaper.
#
# A second loop (JQ-33) hits the database every ~DB_CHAOS_EVERY seconds, alternating between SIGKILLing
# Postgres (down for DB_DOWN seconds, then crash recovery) and terminating every client connection.
#
# Runs in its own Compose project (jobqueue-chaos) with its own volume and ports, so it never touches
# the dev stack's data. Each run starts from an empty database. Exits non-zero only if the run itself
# fails (stack does not start, jobs do not drain in time); judging the counts is JQ-34's assertion.
set -euo pipefail

JOBS=${1:-100000}
WORK_MILLIS=${WORK_MILLIS:-0}            # per-job work before the effect (ChaosHandler payload.workMillis)
TIMEOUT_SECONDS=${TIMEOUT_SECONDS:-1800} # give up if jobs have not drained by then
KEEP=${KEEP:-0}
APPS=${APPS:-3}                          # app instances (each runs the full worker pool)
KILL_EVERY=${KILL_EVERY:-10}             # mean seconds between kills, randomised to 0.5x-1.5x; 0 = no kills
RESTART_DELAY=${RESTART_DELAY:-3}        # seconds a killed instance stays down
DB_CHAOS_EVERY=${DB_CHAOS_EVERY:-20}     # mean seconds between database faults, randomised like KILL_EVERY; 0 = none
DB_DOWN=${DB_DOWN:-5}                    # seconds a killed Postgres stays down

cd "$(dirname "$0")/../.."
export COMPOSE_PROJECT_NAME=jobqueue-chaos
APP_BASE_PORT=${CHAOS_APP_PORT:-18080}
# A host port range lets Compose scale the app: instance i gets one port from it.
export APP_PORT="$APP_BASE_PORT-$(( APP_BASE_PORT + APPS - 1 ))" PG_PORT=${CHAOS_PG_PORT:-15432}

compose() { docker compose "$@"; }
sql() { compose exec -T postgres psql -U jobqueue -d jobqueue -v ON_ERROR_STOP=1 -tAc "$1"; }
log() { echo "$(date +%H:%M:%S)  $*"; }

CHAOS_LOG=$(mktemp)
chaos_pids=()
stop_chaos() {
  local p
  for p in ${chaos_pids[@]+"${chaos_pids[@]}"}; do kill "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; done
  chaos_pids=()
}
teardown() {
  stop_chaos
  rm -f "$CHAOS_LOG"
  if [[ "$KEEP" != 1 ]]; then compose down -v >/dev/null 2>&1 || true; fi
}
trap teardown EXIT

log "fresh chaos stack (project $COMPOSE_PROJECT_NAME, app :$APP_PORT, postgres :$PG_PORT)"
compose down -v >/dev/null 2>&1 || true
compose up -d --build --scale app="$APPS" postgres app >/dev/null 2>&1
all_healthy() {
  local p
  for (( p = APP_BASE_PORT; p < APP_BASE_PORT + APPS; p++ )); do
    curl -sf "localhost:$p/actuator/health" >/dev/null || return 1
  done
}
for _ in $(seq 1 90); do all_healthy && break; sleep 1; done
all_healthy || { log "app instances did not all become healthy"; compose logs app | tail -30; exit 1; }
log "$APPS app instances healthy"

# Sleeps 0.5x-1.5x of $1 seconds.
jittered_sleep() { sleep "$(awk -v m="$1" -v r="$RANDOM" 'BEGIN { printf "%.1f", m * (0.5 + r / 32767) }')"; }

# Both loops run in the background until stop_chaos; each fault is one line in $CHAOS_LOG.
kill_workers_loop() {
  local victims victim
  while :; do
    jittered_sleep "$KILL_EVERY"
    victims=($(compose ps -q --status running app))
    (( ${#victims[@]} )) || continue
    victim=${victims[RANDOM % ${#victims[@]}]}
    docker kill --signal KILL "$victim" >/dev/null 2>&1 || continue
    log "chaos: kill -9 app ${victim:0:12}" | tee -a "$CHAOS_LOG"
    sleep "$RESTART_DELAY"
    docker start "$victim" >/dev/null && log "chaos: restarted app ${victim:0:12}"
  done
}

database_loop() {
  local postgres dropped
  postgres=$(compose ps -q postgres)
  while :; do
    jittered_sleep "$DB_CHAOS_EVERY"
    docker kill --signal KILL "$postgres" >/dev/null 2>&1 || continue
    log "chaos: kill -9 postgres" | tee -a "$CHAOS_LOG"
    sleep "$DB_DOWN"
    docker start "$postgres" >/dev/null && log "chaos: restarted postgres"

    jittered_sleep "$DB_CHAOS_EVERY"
    dropped=$(sql "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
                   WHERE datname = 'jobqueue' AND pid <> pg_backend_pid()" 2>/dev/null) || continue
    log "chaos: dropped $dropped connections" | tee -a "$CHAOS_LOG"
  done
}

log "enqueueing $JOBS chaos jobs (workMillis=$WORK_MILLIS)"
# Straight into the table: the harness tests processing, not the HTTP API (JQ-36 benchmarks enqueue).
sql "INSERT INTO jobs (type, payload) SELECT 'chaos', jsonb_build_object('workMillis', $WORK_MILLIS, 'n', n)
     FROM generate_series(1, $JOBS) AS n; NOTIFY jobs;" >/dev/null
started=$(date +%s)
if (( KILL_EVERY > 0 )); then kill_workers_loop & chaos_pids+=($!); fi
if (( DB_CHAOS_EVERY > 0 )); then database_loop & chaos_pids+=($!); fi

while :; do
  # A failed query means the database is down, not that no jobs are left.
  if counts=$(sql "SELECT
      count(*) FILTER (WHERE status = 'queued'), count(*) FILTER (WHERE status = 'running'),
      count(*) FILTER (WHERE status = 'completed'), count(*) FILTER (WHERE status = 'dead')
      FROM jobs WHERE type = 'chaos'" 2>/dev/null); then
    IFS='|' read -r queued running completed dead <<<"$counts"
    log "queued $queued  running $running  completed $completed  dead $dead"
    (( queued + running == 0 )) && break
  else
    log "database unavailable"
  fi
  if (( $(date +%s) - started > TIMEOUT_SECONDS )); then log "not drained after ${TIMEOUT_SECONDS}s"; exit 1; fi
  sleep 5
done
elapsed=$(( $(date +%s) - started ))
stop_chaos
count_faults() { grep -c "$1" "$CHAOS_LOG" || true; }
kills=$(count_faults 'kill -9 app') db_kills=$(count_faults 'kill -9 postgres') db_drops=$(count_faults 'dropped')

# The loop may have been stopped while Postgres was down; the report needs it back.
compose start postgres >/dev/null 2>&1
for _ in $(seq 1 30); do sql "SELECT 1" >/dev/null 2>&1 && break; sleep 1; done

log "report"
sql "WITH per_job AS (
       SELECT j.id, j.status, j.attempts, count(e.id) AS effects
       FROM jobs j LEFT JOIN chaos_effects e ON e.job_id = j.id
       WHERE j.type = 'chaos'
       GROUP BY j.id, j.status, j.attempts)
     SELECT
       count(*)                                                      AS enqueued,
       count(*) FILTER (WHERE status = 'completed')                  AS completed,
       count(*) FILTER (WHERE status = 'dead')                       AS dead,
       count(*) FILTER (WHERE status NOT IN ('completed', 'dead'))   AS unfinished,
       sum(effects)                                                  AS effect_rows,
       count(*) FILTER (WHERE effects = 1)                           AS jobs_with_one_effect,
       count(*) FILTER (WHERE effects = 0)                           AS jobs_with_no_effect,
       count(*) FILTER (WHERE effects > 1)                           AS jobs_with_duplicate_effects,
       count(*) FILTER (WHERE attempts > 1)                          AS jobs_run_more_than_once,
       sum(attempts)                                                 AS total_attempts
     FROM per_job" \
  | awk -F'|' -v elapsed="$elapsed" -v kills="$kills" -v db_kills="$db_kills" -v db_drops="$db_drops" -v apps="$APPS" '{
      printf "  %-30s %s\n", "app instances", apps
      printf "  %-30s %s\n", "worker kill -9s", kills
      printf "  %-30s %s\n", "postgres kill -9s", db_kills
      printf "  %-30s %s\n", "times connections dropped", db_drops
      printf "  %-30s %s\n", "enqueued", $1
      printf "  %-30s %s\n", "completed", $2
      printf "  %-30s %s\n", "dead", $3
      printf "  %-30s %s\n", "unfinished", $4
      printf "  %-30s %s\n", "effect rows", $5
      printf "  %-30s %s\n", "jobs with exactly 1 effect", $6
      printf "  %-30s %s\n", "jobs with no effect (lost)", $7
      printf "  %-30s %s\n", "jobs with >1 effect (dup)", $8
      printf "  %-30s %s\n", "jobs run more than once", $9
      printf "  %-30s %s\n", "total attempts", $10
      printf "  %-30s %s s (%.0f jobs/s)\n", "drain time", elapsed, (elapsed > 0 ? $1 / elapsed : $1)
    }'
