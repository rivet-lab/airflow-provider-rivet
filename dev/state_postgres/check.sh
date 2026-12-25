#!/usr/bin/env bash
# The state lives in PostgreSQL and survives a restart: run from the repository root; needs Docker with Compose 2.20+.
set -euo pipefail
export RIVET_STATE_PASSWORD="${RIVET_STATE_PASSWORD:-$(openssl rand -hex 16)}"
DC="docker compose -f dev/state_postgres/compose.yaml"
trap '$DC down -v >/dev/null 2>&1 || true' EXIT
fail() { echo "FAIL: $*" >&2; $DC logs --tail 80 >&2 || true; exit 1; }
airflow() { $DC exec -T airflow "$@"; }
sql() { $DC exec -T rivet-state psql -U rivet -d "$1" -Atc "$2"; }
files() { airflow bash -c 'find /opt/airflow/rivet-state/check -name "*.parquet" | wc -l'; }
run() { airflow bash -o pipefail -c 'airflow dags test check 2>&1 | tail -n 25'; }

$DC up -d --build --wait
$DC exec -T -u 0 airflow bash -c 'mkdir -p /opt/airflow/rivet-state/check /opt/airflow/rivet-state/pre && chown -R 50000:0 /opt/airflow/rivet-state'
airflow airflow db migrate >/dev/null

pre="$(airflow bash -c 'airflow dags test pre 2>&1' || true)"
grep -q "the first task creates it" <<<"$pre" || { echo "$pre" | tail -n 60; fail "the preflight did not say a task creates the missing state database"; }
[ "$(sql rivet "SELECT count(*) FROM pg_database WHERE datname = 'rivet_state_pre'")" = 0 ] || fail "the preflight created a database"
[ "$(sql rivet "SELECT count(*) FROM pg_database WHERE datname = 'rivet_state_check'")" = 0 ] || fail "the database existed before the first run"
run
[ "$(sql rivet "SELECT count(*) FROM pg_database WHERE datname = 'rivet_state_check'")" = 1 ] || fail "the first task did not create rivet_state_check"
[ "$(sql rivet_state_check "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public'")" -gt 0 ] || fail "rivet wrote no state tables"
[ "$(airflow bash -c 'find /opt/airflow/rivet-state/check -name ".rivet_state.db*" | wc -l')" = 0 ] || fail "a SQLite state file exists"
first="$(files)"; [ "$first" -ge 1 ] || fail "no Parquet after the first run"

run
[ "$(files)" = "$first" ] || fail "the second run read rows again: the cursor is not in PostgreSQL state"

$DC restart
$DC up -d --wait
run
[ "$(files)" = "$first" ] || fail "after the restart the export read from the start: the state did not survive"

$DC exec -T source psql -U postgres -d shop -c "UPDATE customers SET tier = 'pro' WHERE id <= 5" >/dev/null
run
[ "$(files)" -gt "$first" ] || fail "a changed row after the restart was not exported: the cursor moved wrongly"
echo "OK: state in PostgreSQL, created by the first task, kept across a restart"
