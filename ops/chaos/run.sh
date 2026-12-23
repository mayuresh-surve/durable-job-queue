#!/usr/bin/env bash
# Chaos harness (JQ-31): enqueue N "chaos" jobs, let the workers drain them, check that every job was done once.
#
#   ops/chaos/run.sh                 # 100,000 jobs
#   RUNS=20 ops/chaos/run.sh         # 20 runs in a row, stopping at the first that fails
#   KEEP=1 ops/chaos/run.sh          # keep the database and logs afterwards (the app itself is stopped)
#   KILL_EVERY=0 DB_CHAOS_EVERY=0 ops/chaos/run.sh 5000   # a quick plain drain, no chaos
#
# While jobs drain, a chaos loop (JQ-32) picks a random app instance every ~KILL_EVERY seconds,
# SIGKILLs its JVM (docker kill: no shutdown hook, no lease release) and starts it again after
# RESTART_DELAY seconds. Its claimed jobs come back only through lease expiry and the reaper.
#
# A second loop (JQ-33) hits the database every ~DB_CHAOS_EVERY seconds, alternating between SIGKILLing
# Postgres (down for DB_DOWN seconds, then crash recovery) and terminating every client connection.
#
# Runs in its own Compose project (jobqueue-chaos) with its own volume and ports, so it never touches
# the dev stack's data. Each run starts from an empty database.
#
# Exits 0 only if every requested job completed with exactly one effect, and the chaos really interrupted
# work (JQ-34). A failed run keeps its stack, so the job that went wrong can be found.
set -euo pipefail

JOBS=${1:-100000}
WORK_MILLIS=${WORK_MILLIS:-100}            # per-job work before the effect (ChaosHandler payload.workMillis)
TIMEOUT_SECONDS=${TIMEOUT_SECONDS:-1800} # give up if jobs have not drained by then
KEEP=${KEEP:-0}
RUNS=${RUNS:-1}
APPS=${APPS:-3}                          # app instances (each runs the full worker pool)
KILL_EVERY=${KILL_EVERY:-10}             # mean seconds between kills, randomised to 0.5x-1.5x; 0 = no kills
RESTART_DELAY=${RESTART_DELAY:-3}        # seconds a killed instance stays down
DB_CHAOS_EVERY=${DB_CHAOS_EVERY:-20}     # mean seconds between database faults, randomised like KILL_EVERY; 0 = none
DB_DOWN=${DB_DOWN:-5}                    # seconds a killed Postgres stays down

if (( RUNS > 1 )); then
  for (( run = 1; run <= RUNS; run++ )); do
    echo "=== run $run of $RUNS"
    RUNS=1 "$0" "$@" || { echo "=== stopped: run $run of $RUNS failed"; exit 1; }
  done
  echo "=== all $RUNS runs passed"
  exit 0
fi

cd "$(dirname "$0")/../.."
export COMPOSE_PROJECT_NAME=jobqueue-chaos
APP_BASE_PORT=${CHAOS_APP_PORT:-18080}
# A host port range lets Compose scale the app: instance i gets one port from it.
export APP_PORT="$APP_BASE_PORT-$(( APP_BASE_PORT + APPS - 1 ))" PG_PORT=${CHAOS_PG_PORT:-15432}

compose() { docker compose "$@"; }
sql() { compose exec -T postgres psql -U jobqueue -d jobqueue -v ON_ERROR_STOP=1 -tAc "$1"; }
log() { echo "$(date +%H:%M:%S)  $*"; }
source ops/env.sh
fail() { # the stack stays up: its database is the evidence
  KEEP=1
  log "FAIL: $*"
  log "stack kept; remove it with: COMPOSE_PROJECT_NAME=$COMPOSE_PROJECT_NAME docker compose down -v"
  exit 1
}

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
print_env "jobs $JOBS, $APPS app instances, work $WORK_MILLIS ms per job, worker kill every ~${KILL_EVERY} s, database fault every ~${DB_CHAOS_EVERY} s (down ${DB_DOWN} s)"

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

# Waits until no job is queued or running; leaves the last counts in queued, running, completed and dead.
wait_drained() {
  local waiting_since counts
  waiting_since=$(date +%s)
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
    if (( $(date +%s) - waiting_since > TIMEOUT_SECONDS )); then fail "not drained after ${TIMEOUT_SECONDS}s"; fi
    sleep 5
  done
}

wait_drained
elapsed=$(( $(date +%s) - started ))
stop_chaos
count_faults() { grep -c "$1" "$CHAOS_LOG" || true; }
kills=$(count_faults 'kill -9 app') db_kills=$(count_faults 'kill -9 postgres') db_drops=$(count_faults 'dropped [1-9]')

# Chaos is over. It may have been stopped while a container was down, so bring everything back.
compose start postgres app >/dev/null 2>&1 || true # checked below
for _ in $(seq 1 30); do sql "SELECT 1" >/dev/null 2>&1 && break; sleep 1; done

# Faults can use up all of a job's attempts. An operator would replay it, so the harness does too, then it must complete.
replayed=$dead
if (( dead > 0 )); then
  for _ in $(seq 1 90); do all_healthy && break; sleep 1; done
  log "replaying $dead dead jobs"
  for id in $(sql "SELECT id FROM jobs WHERE type = 'chaos' AND status = 'dead'"); do
    curl -sf -X POST "localhost:$APP_BASE_PORT/jobs/$id/replay" >/dev/null || fail "could not replay job $id"
  done
  wait_drained
fi

# Stop the workers before counting: a slow handler could still write a duplicate after the count.
compose stop app >/dev/null 2>&1

# missing_effects compares with the number requested, so a job row that vanished counts as lost too.
IFS='|' read -r rows completed dead unfinished effect_rows one_effect dup_effects reruns attempts <<<"$(sql "WITH per_job AS (
       SELECT j.id, j.status, j.attempts, count(e.id) AS effects
       FROM jobs j LEFT JOIN chaos_effects e ON e.job_id = j.id
       WHERE j.type = 'chaos'
       GROUP BY j.id, j.status, j.attempts)
     SELECT
       count(*),
       count(*) FILTER (WHERE status = 'completed'),
       count(*) FILTER (WHERE status = 'dead'),
       count(*) FILTER (WHERE status NOT IN ('completed', 'dead')),
       (SELECT count(*) FROM chaos_effects),
       count(*) FILTER (WHERE effects = 1),
       count(*) FILTER (WHERE effects > 1),
       count(*) FILTER (WHERE attempts > 1),
       sum(attempts)
     FROM per_job")"
lost=$(( JOBS - one_effect - dup_effects ))

log "report"
line() { printf '  %-30s %s\n' "$1" "$2"; }
line "app instances" "$APPS"
line "worker kill -9s" "$kills"
line "postgres kill -9s" "$db_kills"
line "times connections dropped" "$db_drops"
line "jobs requested" "$JOBS"
line "job rows" "$rows"
line "completed" "$completed"
line "dead" "$dead"
line "unfinished" "$unfinished"
line "went dead, then replayed" "$replayed"
line "effect rows" "$effect_rows"
line "jobs with exactly 1 effect" "$one_effect"
line "jobs with no effect (lost)" "$lost"
line "jobs with >1 effect (dup)" "$dup_effects"
line "jobs run more than once" "$reruns"
line "total attempts" "$attempts"
line "drain time" "$elapsed s ($(( JOBS / (elapsed > 0 ? elapsed : 1) )) jobs/s)"

problems=()
(( rows == JOBS ))        || problems+=("$rows job rows for $JOBS jobs")
(( completed == JOBS ))   || problems+=("only $completed of $JOBS completed")
(( lost == 0 ))           || problems+=("$lost lost")
(( dup_effects == 0 ))    || problems+=("$dup_effects with duplicate effects")
(( effect_rows == JOBS )) || problems+=("$effect_rows effect rows for $JOBS jobs")
# A pass means nothing if the chaos never interrupted a job.
(( KILL_EVERY == 0 || kills > 0 ))        || problems+=("no worker was killed")
(( DB_CHAOS_EVERY == 0 || db_kills > 0 )) || problems+=("Postgres was never killed")
(( DB_CHAOS_EVERY == 0 || db_drops > 0 )) || problems+=("connections were never dropped")
(( (KILL_EVERY == 0 && DB_CHAOS_EVERY == 0) || reruns + replayed > 0 )) || problems+=("no job was interrupted")
if (( ${#problems[@]} > 0 )); then fail "$(printf '%s; ' "${problems[@]}")"; fi
log "PASS: all $JOBS jobs completed, each with exactly one effect"
