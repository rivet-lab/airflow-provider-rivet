#!/usr/bin/env bash
# Live Kubernetes check: kind + the official Airflow chart (KubernetesExecutor), provider and rivet baked in the image.
set -euo pipefail
cd "$(dirname "$0")/.."
NS=airflow
CHART_VERSION="${AIRFLOW_CHART_VERSION:-1.18.0}"
K="kubectl -n $NS"
SCHED="$K exec deploy/airflow-scheduler -c scheduler --"
PF=""

want() { [ -z "${SCENARIOS:-}" ] || [[ ",$SCENARIOS," == *",$1,"* ]]; }
step() { echo "::group::$*"; }
endstep() { echo "::endgroup::"; }

dump() {
  $K get pods -o wide || true
  for p in $($K get pods -o name | grep -E 'rivet-k8s|scheduler|dag-processor|api-server' || true); do
    echo "--- $p"; $K logs "$p" --all-containers --tail=80 || true
  done
}
finish() { rc=$?; [ -z "$PF" ] || kill "$PF" 2>/dev/null || true; [ $rc -eq 0 ] || dump; exit $rc; }
trap finish EXIT

step "cluster and images"
kind get clusters | grep -qx rivet-k8s || kind create cluster --name rivet-k8s --config k8s/kind.yaml
docker build -f quickstart/Dockerfile --build-arg AIRFLOW_VERSION=3.3.2 --build-arg PROVIDER=local \
  ${RIVET_VERSION:+--build-arg RIVET_VERSION=$RIVET_VERSION} -t rivet-k8s-base:test .
docker build -f k8s/Dockerfile -t rivet-k8s:test .
kind load docker-image rivet-k8s:test --name rivet-k8s
endstep

step "data services"
kubectl apply -f k8s/namespace.yaml
$K create configmap mysql-init --from-file=shop.sql=quickstart/demo/mysql.sql --dry-run=client -o yaml | $K apply -f -
$K create configmap data-postgres-init --from-file=00-state.sql=k8s/init-state.sql \
  --from-file=10-shop.sql=quickstart/demo/postgres.sql --dry-run=client -o yaml | $K apply -f -
kubectl apply -f k8s/infra.yaml
$K rollout status deploy/data-postgres --timeout=180s
$K rollout status deploy/minio --timeout=180s
$K rollout status deploy/clickhouse --timeout=240s
$K rollout status deploy/mysql --timeout=180s || { $K describe pod -l app=mysql | tail -30; $K logs deploy/mysql --tail=60; exit 1; }
$K run mc --rm -i --restart=Never --image=cgr.dev/chainguard/minio@sha256:bd014394a80898e68c149f2311fdf8d5a2c2f3bb2c33b9327ae6d02b4b065ae1 \
  --env=MC_HOST_k=http://rivet:rivet_minio_demo@minio:9000 --command -- mc mb --ignore-existing k/k8s-batch k/k8s-mysql k/k8s-big k/k8s-cdc k/k8s-cdcch
endstep

step "airflow chart $CHART_VERSION"
helm repo add apache-airflow https://airflow.apache.org
helm repo update
helm upgrade --install airflow apache-airflow/airflow --version "$CHART_VERSION" -n $NS -f k8s/values.yaml \
  --timeout 8m --wait
endstep

dag_state() {
  $SCHED airflow dags list-runs "$1" -o json 2>/dev/null | python3 -c '
import json, sys
runs = json.loads(sys.stdin.read() or "[]")
print(runs[0]["state"] if runs else "none")'
}

run_dag() {
  local dag=$1 want=$2 state=none
  $SCHED airflow dags unpause "$dag" >/dev/null
  $SCHED airflow dags trigger "$dag" >/dev/null
  for _ in $(seq 1 90); do
    sleep 10
    state=$(dag_state "$dag")
    if [ "$state" = success ] || [ "$state" = failed ]; then break; fi
  done
  echo "$dag -> $state (want $want)"
  [ "$state" = "$want" ]
}

step "wait for the DAGs to parse"
for _ in $(seq 1 40); do
  n=$($SCHED airflow dags list 2>/dev/null | grep -c rivet_k8s || true)
  [ "$n" -ge 2 ] && break
  sleep 10
done
$SCHED airflow dags list-import-errors || true
endstep

$K port-forward svc/minio 19000:9000 >/dev/null 2>&1 &
PF=$!
sleep 3
count() { python3 k8s/verify.py http://127.0.0.1:19000 "$@"; }

if want batch; then
step "batch run 1"
run_dag rivet_k8s_pg_batch success
count k8s-batch exports/customers/ | tee /tmp/c1
count k8s-batch exports/orders/ | tee /tmp/o1
grep -q ' 1000$' /tmp/c1 && grep -q ' 5000$' /tmp/o1
endstep
fi

if want batch; then
step "batch run 2 after changes (incremental, state in Postgres across pods)"
$K exec deploy/data-postgres -- psql -U postgres -d shop -c \
  "UPDATE orders SET status='paid' WHERE id <= 50; INSERT INTO customers (name, tier) VALUES ('late 1','pro'),('late 2','free');"
run_dag rivet_k8s_pg_batch success
count k8s-batch exports/customers/ | tee /tmp/c2
count k8s-batch exports/orders/ | tee /tmp/o2
grep -q ' 1002$' /tmp/c2 && grep -q ' 5050$' /tmp/o2
$K get pods
endstep
fi

kill_pod_when() {
  local pattern=$1 pause=$2 skip=${3:-} name=""
  for _ in $(seq 1 600); do
    name=$($K get pods --field-selector=status.phase=Running -o name 2>/dev/null | grep -- "$pattern" | grep -vxF -- "$skip" | head -1 || true)
    [ -n "$name" ] && break
    sleep 0.5
  done
  [ -n "$name" ] || { echo "no running pod matches $pattern"; return 1; }
  sleep "$pause"
  echo "killing $name"
  $K delete "$name" --grace-period=0 --force --wait=false
  KILLED=$name
}

ch() { $K exec deploy/clickhouse -- clickhouse-client --user loader --password rivet_clickhouse_demo -q "$1"; }

if want big; then
step "large load with a warehouse, a pod killed in the middle of the extract and of the load"
$K exec deploy/data-postgres -- psql -U postgres -d shop -c \
  "CREATE TABLE big AS SELECT g AS id, md5(g::text) || md5((g*7)::text) AS payload, now() AS created_at FROM generate_series(1, 4000000) g; ALTER TABLE big ADD PRIMARY KEY (id); GRANT SELECT ON big TO rivet;"
$SCHED airflow dags unpause rivet_k8s_pg_big >/dev/null
$SCHED airflow dags trigger rivet_k8s_pg_big >/dev/null
kill_pod_when 'pg-big-apply' 2
first=$KILLED
kill_pod_when 'pg-big-load' 1 "$first" || echo "the load finished before it could be killed"
for _ in $(seq 1 120); do
  sleep 10
  state=$(dag_state rivet_k8s_pg_big)
  if [ "$state" = success ] || [ "$state" = failed ]; then break; fi
done
echo "rivet_k8s_pg_big -> $state"
[ "$state" = success ]
ch "SELECT count(), uniqExact(id) FROM k8s.big" | tee /tmp/big
grep -qP '^4000000\t4000000$' /tmp/big
$K get pods | grep pg-big || true
endstep
fi

if want mysql-lost; then
step "MySQL CDC on a pod with no volume: what the run after the checkpoint file died with its pod does"
ch "CREATE DATABASE IF NOT EXISTS k8s_mysql"
my() { $K exec deploy/mysql -- mysql -h127.0.0.1 -uroot -proot_demo shop -N -B -e "$1" 2>&1 | { grep -v "Using a password" || true; }; }
mysame() {
  local src dst
  src=$(my "SELECT count(*), sum(id), sum(length(tier)), sum(tier='team') FROM customers" || true)
  dst=$(ch "SELECT count(), sum(id), sum(length(tier)), sum(tier = 'team') FROM k8s_mysql.customers WHERE NOT __is_deleted" || true)
  echo "mysql $src / warehouse $dst"
  [ "$src" = "$dst" ]
}
run_dag rivet_k8s_mysql_cdc success
echo "clickhouse k8s_mysql: $(ch "SHOW TABLES FROM k8s_mysql" | tr '\n' ' ')"
for p in $($K get pods -o name | grep rivet-k8s-mysql-cdc-run || true); do $K logs "$p" 2>&1 | grep -m1 -o "keeps its CDC position in a checkpoint file[^\"]*" || true; done
mysame || true
my "UPDATE customers SET tier='team' WHERE id <= 50; INSERT INTO customers (name, tier) SELECT CONCAT('late ', n), 'pro' FROM (SELECT 1 AS n UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5) t; DELETE FROM customers WHERE id BETWEEN 900 AND 909;"
$SCHED airflow dags trigger rivet_k8s_mysql_cdc >/dev/null
for _ in $(seq 1 90); do
  sleep 10
  state=$(dag_state rivet_k8s_mysql_cdc)
  if [ "$state" = success ] || [ "$state" = failed ]; then break; fi
done
echo "EXPERIMENT second run in a new pod, no checkpoint file: $state"
for p in $($K get pods -o name | grep rivet-k8s-mysql-cdc-run || true); do echo "--- $p"; $K logs "$p" 2>&1 | grep -iE "checkpoint|baseline|anchor|first run|re-anchor|snapshot|gap" | cut -c1-300 | head -8; done
refused=0
for p in $($K get pods -o name | grep rivet-k8s-mysql-cdc-run || true); do refused=$((refused + $($K logs "$p" 2>&1 | grep -c RIVET_SOURCE_CDC_CHECKPOINT_INVALID || true))); done
echo "EXPERIMENT the run after the lost file refused with RIVET_SOURCE_CDC_CHECKPOINT_INVALID in $refused log lines"
[ "$state" = failed ] && [ "$refused" -ge 1 ]
if mysame; then echo "EXPERIMENT result: the warehouse equals the source"; else echo "EXPERIMENT result: the warehouse DIFFERS from the source"; fi
endstep
fi

pvc_sh() {
  local spec
  spec=$(python3 -c 'import json, sys
print(json.dumps({"spec": {"volumes": [{"name": "s", "persistentVolumeClaim": {"claimName": "rivet-state"}}],
  "containers": [{"name": "c", "image": "busybox", "command": ["sh", "-c", sys.argv[1]],
  "volumeMounts": [{"name": "s", "mountPath": "/rivet-state"}]}]}}))' "$1")
  $K run "pvc-sh-$RANDOM" --rm -i --restart=Never --image=busybox --overrides="$spec"
}
psql_src() { $K exec deploy/data-postgres -- psql -U postgres -d shop -qAt -c "$1"; }
cdc_rows() { count k8s-cdc pvc/cdc/ | awk '{print $3}'; }

if want cdc-pvc; then
step "CDC on a persistent volume (deployment=local): the checkpoint survives the pods"
run_dag rivet_k8s_pg_cdc_pvc success
base=$(cdc_rows); echo "cdc rows after run 1: $base"
psql_src "UPDATE customers SET tier='team' WHERE id <= 20; INSERT INTO customers (name, tier) SELECT 'cdc ' || n, 'pro' FROM generate_series(1, 10) n; DELETE FROM customers WHERE id BETWEEN 900 AND 904;"
run_dag rivet_k8s_pg_cdc_pvc success
after=$(cdc_rows); echo "cdc rows after run 2: $after (delta $((after - base)), expected 35)"
pvc_sh 'find /rivet-state -type f | head -30; du -sh /rivet-state'
[ $((after - base)) -eq 35 ]
endstep
fi

if want cdc-eph; then
step "experiment: Postgres CDC with the state directory on the pod's own disk (/tmp), every task in a new pod"
cdc_eph() { count k8s-cdc eph/cdc/ | awk '{print $3}'; }
run_dag rivet_k8s_pg_cdc_eph success
e1=$(cdc_eph)
psql_src "UPDATE customers SET tier='free' WHERE id BETWEEN 100 AND 149; INSERT INTO customers (name, tier) SELECT 'eph ' || n, 'pro' FROM generate_series(1, 20) n; DELETE FROM customers WHERE id BETWEEN 800 AND 809;"
run_dag rivet_k8s_pg_cdc_eph success
e2=$(cdc_eph)
psql_src "UPDATE customers SET tier='team' WHERE id BETWEEN 200 AND 219;"
run_dag rivet_k8s_pg_cdc_eph success
e3=$(cdc_eph)
echo "EXPERIMENT ephemeral state dir: run1 $e1 rows, run2 +$((e2 - e1)) (expected 80), run3 +$((e3 - e2)) (expected 20)"
psql_src "SELECT slot_name, active FROM pg_replication_slots"
[ $((e2 - e1)) -eq 80 ] && [ $((e3 - e2)) -eq 20 ]
endstep
fi

if want cdc-kill; then
step "Postgres CDC on a pod (no state_dir) into ClickHouse, a pod killed in the middle of the drain and of the load"
ch "CREATE DATABASE IF NOT EXISTS k8s_cdc"
psql_src "CREATE TABLE evt AS SELECT g AS id, 0 AS v, 'n' || g AS name FROM generate_series(1, 600000) g; ALTER TABLE evt ADD PRIMARY KEY (id); GRANT SELECT ON evt TO rivet;"
same_as_source() {
  local src dst
  src=$(psql_src "SELECT count(*), sum(id), sum(v), sum(length(name)) FROM evt" | tr '|' '\t')
  dst=$(ch "SELECT count(), sum(id), sum(v), sum(length(name)) FROM k8s_cdc.evt WHERE NOT __is_deleted")
  echo "source $src / warehouse $dst"
  [ "$src" = "$dst" ]
}
run_dag rivet_k8s_pg_cdc_ch success
same_as_source
psql_src "UPDATE evt SET v = v + 1; DELETE FROM evt WHERE id % 10 = 0; INSERT INTO evt SELECT g, 5, 'x' || g FROM generate_series(600001, 700000) g;"
$SCHED airflow dags trigger rivet_k8s_pg_cdc_ch >/dev/null
for _ in $(seq 1 400); do
  pod=$($K get pods --field-selector=status.phase=Running -o name 2>/dev/null | grep -E 'pg-cdc-ch-(.*-)?run' | tail -1 || true)
  if [ -n "$pod" ] && [ "$(count k8s-cdcch cdc/ | awk '{print $2}')" -gt 0 ]; then break; fi
  sleep 0.5
done
[ -n "$pod" ] || { echo "no CDC run pod was seen"; exit 1; }
echo "killing $pod with $(count k8s-cdcch cdc/) written"
$K delete "$pod" --grace-period=0 --force --wait=false
kill_pod_when 'pg-cdc-ch-.*load' 1 "" || echo "the load finished before it could be killed"
for _ in $(seq 1 120); do
  sleep 10
  state=$(dag_state rivet_k8s_pg_cdc_ch)
  if [ "$state" = success ] || [ "$state" = failed ]; then break; fi
done
echo "rivet_k8s_pg_cdc_ch -> $state"
[ "$state" = success ]
same_as_source
$K get pods | grep pg-cdc-ch || true
endstep
fi

echo "k8s live check: all green"
