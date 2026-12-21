#!/usr/bin/env bash
# Chaos harness (JQ-31): enqueue N "chaos" jobs, let the workers drain them, report what happened.
#
#   ops/chaos/run.sh                 # 100,000 jobs
#   ops/chaos/run.sh 5000            # fewer jobs
#   KEEP=1 ops/chaos/run.sh          # leave the chaos stack running afterwards (for inspection)
#   KILL_EVERY=0 ops/chaos/run.sh    # no kills: a plain drain
#
# While jobs drain, a chaos loop (JQ-32) picks a random app instance every ~KILL_EVERY seconds,
# SIGKILLs its JVM (docker kill: no shutdown hook, no lease release) and starts it again after
# RESTART_DELAY seconds. Its claimed jobs come back only through lease expiry and the reaper.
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

cd "$(dirname "$0")/../.."
export COMPOSE_PROJECT_NAME=jobqueue-chaos
APP_BASE_PORT=${CHAOS_APP_PORT:-18080}
# A host port range lets Compose scale the app: instance i gets one port from it.
export APP_PORT="$APP_BASE_PORT-$(( APP_BASE_PORT + APPS - 1 ))" PG_PORT=${CHAOS_PG_PORT:-15432}

compose() { docker compose "$@"; }
sql() { compose exec -T postgres psql -U jobqueue -d jobqueue -v ON_ERROR_STOP=1 -tAc "$1"; }
log() { echo "$(date +%H:%M:%S)  $*"; }

KILL_LOG=$(mktemp)
teardown() {
  [[ -n "${chaos_pid:-}" ]] && kill "$chaos_pid" 2>/dev/null && wait "$chaos_pid" 2>/dev/null || true
  rm -f "$KILL_LOG"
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

# Runs in the background until teardown kills it; appends one line per kill to $KILL_LOG.
chaos_loop() {
  local victims victim
  while :; do
    sleep "$(awk -v m="$KILL_EVERY" -v r="$RANDOM" 'BEGIN { printf "%.1f", m * (0.5 + r / 32767) }')"
    victims=($(compose ps -q --status running app))
    (( ${#victims[@]} )) || continue
    victim=${victims[RANDOM % ${#victims[@]}]}
    docker kill --signal KILL "$victim" >/dev/null 2>&1 || continue
    log "chaos: kill -9 app ${victim:0:12}" | tee -a "$KILL_LOG"
    sleep "$RESTART_DELAY"
    docker start "$victim" >/dev/null && log "chaos: restarted app ${victim:0:12}"
  done
}

log "enqueueing $JOBS chaos jobs (workMillis=$WORK_MILLIS)"
# Straight into the table: the harness tests processing, not the HTTP API (JQ-36 benchmarks enqueue).
sql "INSERT INTO jobs (type, payload) SELECT 'chaos', jsonb_build_object('workMillis', $WORK_MILLIS, 'n', n)
     FROM generate_series(1, $JOBS) AS n; NOTIFY jobs;" >/dev/null
started=$(date +%s)
if (( KILL_EVERY > 0 )); then chaos_loop & chaos_pid=$!; fi

while :; do
  read -r queued running completed dead <<<"$(sql "SELECT
      count(*) FILTER (WHERE status = 'queued'), count(*) FILTER (WHERE status = 'running'),
      count(*) FILTER (WHERE status = 'completed'), count(*) FILTER (WHERE status = 'dead')
      FROM jobs WHERE type = 'chaos'" | tr '|' ' ')"
  log "queued $queued  running $running  completed $completed  dead $dead"
  (( queued + running == 0 )) && break
  if (( $(date +%s) - started > TIMEOUT_SECONDS )); then log "not drained after ${TIMEOUT_SECONDS}s"; exit 1; fi
  sleep 5
done
elapsed=$(( $(date +%s) - started ))
if [[ -n "${chaos_pid:-}" ]]; then kill "$chaos_pid" 2>/dev/null || true; wait "$chaos_pid" 2>/dev/null || true; chaos_pid=; fi
kills=$(wc -l <"$KILL_LOG" | tr -d ' ')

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
  | awk -F'|' -v elapsed="$elapsed" -v kills="$kills" -v apps="$APPS" '{
      printf "  %-30s %s\n", "app instances", apps
      printf "  %-30s %s\n", "kill -9s", kills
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
