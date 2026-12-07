#!/usr/bin/env bash
# End-to-end evaluation: builds the cluster, runs every scenario, injects
# faults during active workloads, and writes results to results/<timestamp>/.
#
#   bash eval/run_eval.sh            full suite
#   QUICK=1 bash eval/run_eval.sh    shorter plumbing check; may be inconclusive
#   KV_DEPLOYMENT=base NODES=5 SCENARIOS="baseline scaling" bash eval/run_eval.sh
#   SCENARIOS="baseline failover" eval/run_eval.sh   subset
#
# Scenarios: baseline scaling failover partition delay linearizability bank router
# "router" uses the separate base-mode HTTP router overlay. Transaction mode
# already includes metadata; use its gRPC scenarios and recovery suite instead.
set -euo pipefail
# Git Bash otherwise rewrites /results/... for native docker.exe into a host
# Windows path. Exclude only this container prefix so Compose's host -f paths
# still receive their normal Windows conversion. Preserve caller exclusions.
if [[ "${MSYS2_ARG_CONV_EXCL:-}" != "*" ]]; then
  export MSYS2_ARG_CONV_EXCL="${MSYS2_ARG_CONV_EXCL:+${MSYS2_ARG_CONV_EXCL};}/results/"
fi
export KV_DEPLOYMENT="${KV_DEPLOYMENT:-transactions}"
source "$(dirname "$0")/../faults/lib.sh"

if [[ "$KV_DEPLOYMENT" != "transactions" && "$KV_DEPLOYMENT" != "base" ]]; then
  log "KV_DEPLOYMENT must be transactions or base"; exit 2
fi
if [[ "$KV_DEPLOYMENT" == "transactions" && ( "$NODES" != "3" || "${KV_SPLITS:-m}" != "m" ) ]]; then
  log "Transaction evaluation requires NODES=3 and KV_SPLITS=m"; exit 2
fi

if [[ "$NODES" == "5" ]]; then
  export KV_PEERS="1=kv1:7000,2=kv2:7000,3=kv3:7000,4=kv4:7000,5=kv5:7000"
  export KV_ADDRS="kv1:7000,kv2:7000,kv3:7000,kv4:7000,kv5:7000"
fi
D="${DURATION:-30}"; [[ -n "${QUICK:-}" ]] && D=15
FAILOVER_TRIALS="${FAILOVER_TRIALS:-5}"; [[ -n "${QUICK:-}" ]] && FAILOVER_TRIALS=3
SCENARIOS="${SCENARIOS:-baseline scaling failover partition delay linearizability bank}"
export NODES DURATION="$D" FAILOVER_TRIALS SCENARIOS
export KV_ATTEMPT_TIMEOUT="${KV_ATTEMPT_TIMEOUT:-1s}"
for scenario in $SCENARIOS; do
  case "$scenario" in
    baseline|scaling|failover|partition|delay|linearizability) ;;
    bank) [[ "$KV_DEPLOYMENT" == "transactions" ]] || { log "bank requires transactions"; exit 2; } ;;
    router) [[ "$KV_DEPLOYMENT" == "base" ]] || { log "router requires base deployment"; exit 2; } ;;
    *) log "unknown scenario $scenario"; exit 2 ;;
  esac
done
STAMP="$(date +%Y%m%d-%H%M%S)"
OUT="$ROOT/results/$STAMP"; mkdir -p "$OUT"
mkdir -p "$ROOT/.local-tests"
eval_lock="$ROOT/.local-tests/active.lock"
if ! ( set -o noclobber; echo "evaluation $$" > "$eval_lock" ) 2>/dev/null; then
  log "Another validation/evaluation run is active"; exit 2
fi
SUMMARY="/results/$STAMP/summary.md"   # path inside the tools container
fault_jobs=()
faults_started=0
cleanup() {
  local result=$?
  trap - EXIT INT TERM
  for pid in "${fault_jobs[@]}"; do kill "$pid" 2>/dev/null || true; done
  if [[ "$faults_started" == "1" ]]; then
    "$FAULTS_DIR/heal.sh" >>"$OUT/cleanup.log" 2>&1 || true
    compose start $(all_nodes) >>"$OUT/cleanup.log" 2>&1 || true
  fi
  rm -f "$eval_lock"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
if [[ -e "$ROOT/.local-tests/maintenance.lock" ]]; then
  log "A maintenance migration is active"; exit 2
fi
now_ms() { python3 -c 'import time; print(int(time.time()*1000))'; }
wait_faults() {
  local result=0
  for pid in "${fault_jobs[@]}"; do
    wait "$pid" || result=1
  done
  fault_jobs=()
  return "$result"
}

bench() { # label, extra kvbench args...
  local label="$1"; shift
  compose run --rm -T tools kvbench --label "$label" --out "/results/$STAMP/$label.json" \
    --summary-md "$SUMMARY" --op-timeout 10s --attempt-timeout "$KV_ATTEMPT_TIMEOUT" "$@" 2>&1 | grep -v -E "Container .* (Creating|Created)" | tee "$OUT/$label.log"
  if ! python3 "$ROOT/eval/check_result.py" "$OUT/$label.json"; then
    if [[ "$KV_DEPLOYMENT" == "transactions" ]]; then
      log "saving read-only diagnostics for failed benchmark $label"
      python3 "$ROOT/eval/diagnose_stall.py" --out "$OUT/diagnostics-$label" >"$OUT/diagnostics-$label.log" 2>&1 || true
    fi
    return 1
  fi
}

# Recreate containers to clear injected faults. Transaction volumes and history
# are retained: scenarios run sequentially against a growing persistent dataset.
# Run only on an experiment cluster with no other workloads.
reset_cluster() {
  local services
  services="$(all_nodes)"
  if [[ "$KV_DEPLOYMENT" == "transactions" ]]; then
    services="$services metadata metadata2 metadata3"
  fi
  compose up -d --force-recreate --no-build $services >/dev/null 2>&1
  if [[ "$KV_DEPLOYMENT" == "transactions" ]]; then
    local registered=0
    for _ in $(seq 1 60); do
      if compose exec -T metadata python -m backend.cmd.ranges register --node-url http://kv1:8080 --range-ids 1,2 --metadata-url http://metadata:8080 >"$OUT/registration.log" 2>&1; then
        registered=1; break
      fi
      sleep 1
    done
    [[ "$registered" == "1" ]] || { cat "$OUT/registration.log" >&2; return 1; }
  fi
  compose run --rm -T tools kvctl --timeout 30s wait-ready >/dev/null 2>&1
}

log "building and starting $NODES-node cluster"
python3 "$ROOT/eval/provenance.py" "$OUT/provenance.json" "$KV_DEPLOYMENT"
compose build -q >/dev/null 2>&1
reset_cluster
# Compose's project-wide image listing can try to inspect obsolete image
# objects referenced by retained containers. Record the actual running services
# directly; container inspection does not require the old image object to exist.
image_services="$(all_nodes)"
if [[ "$KV_DEPLOYMENT" == "transactions" ]]; then
  image_services="$image_services metadata metadata2 metadata3"
fi
container_ids="$(compose ps -q $image_services)"
image_service_csv="$(echo "$image_services" | tr ' \n' ',' | sed 's/,$//')"
python3 "$ROOT/eval/container_images.py" --out "$OUT/image-ids.txt" --services "$image_service_csv" $container_ids
# Check the actual container path and bind mount before a long benchmark. The
# probe touches only this new results directory and never database volumes.
log "checking results volume and container paths"
compose run --rm -T --entrypoint sh tools -c 'printf "ok\n" > "$1"' _ "/results/$STAMP/.write-probe"
if [[ ! -f "$OUT/.write-probe" ]] || [[ "$(cat "$OUT/.write-probe")" != "ok" ]]; then
  log "Container results path did not map to $OUT; benchmark not started"
  exit 2
fi
{
  echo "# Evaluation results ($STAMP)"
  echo
  echo "- Nodes: $NODES, ranges: split at '${KV_SPLITS:-m}', replication factor $NODES"
  echo "- Deployment: $KV_DEPLOYMENT; transaction mode retains persistent history between scenarios"
  echo "- Bank throughput counts completed attempts, including aborts/no-ops; it is not committed transfers/s"
  echo "- Run duration per scenario: ${D}s"
  echo "- Host: $(uname -sm), Docker $(docker version --format '{{.Server.Version}}')"
  echo
  echo "## Workload results"
  echo
  echo "| Scenario | Workload | Ops/s | OK | Errors | Read p50 / p99 (ms) | Write p50 / p99 (ms) | Max unavailability (ms) | Correctness |"
  echo "|---|---|---:|---:|---:|---:|---:|---:|---|"
} > "$OUT/summary.md"

for s in $SCENARIOS; do
  case "$s" in
  baseline)
    log "scenario: baseline (read-heavy, mixed, write-heavy)"
    reset_cluster
    bench baseline-read95  --workload kv --duration "${D}s" --concurrency 16 --read-ratio 0.95
    reset_cluster
    bench baseline-mixed50 --workload kv --duration "${D}s" --concurrency 16 --read-ratio 0.5
    reset_cluster
    bench baseline-write95 --workload kv --duration "${D}s" --concurrency 16 --read-ratio 0.05
    ;;
  scaling)
    log "scenario: throughput vs concurrency"
    for c in 1 4 16 64; do
      reset_cluster
      bench "scaling-c$c" --workload kv --duration "$(( D / 2 ))s" --concurrency "$c" --read-ratio 0.5
    done
    ;;
  failover)
    faults_started=1
    log "scenario: leader crash during active workload"
    reset_cluster
    ( sleep $(( D / 3 )); "$FAULTS_DIR/crash.sh" leader 1 >/dev/null
      sleep $(( D / 3 )); "$FAULTS_DIR/restart.sh" all ) &
    fault_jobs+=("$!")
    bench failover-leader-crash --workload kv --duration "${D}s" --concurrency 16 --read-ratio 0.5
    wait_faults
    reset_cluster
    log "scenario: follower crash during active workload"
    ( sleep $(( D / 3 )); leader="$(leader_of 1)"
      for n in $(all_nodes); do [[ "$n" != "$leader" ]] && { "$FAULTS_DIR/crash.sh" "$n" >/dev/null; break; }; done
      sleep $(( D / 3 )); "$FAULTS_DIR/restart.sh" all ) &
    fault_jobs+=("$!")
    bench failover-follower-crash --workload kv --duration "${D}s" --concurrency 16 --read-ratio 0.5
    wait_faults
    log "measuring leader failover time over $FAILOVER_TRIALS trials"
    echo "trial,fault,old_leader,new_leader,detect_to_leader_ms,fault_to_leader_ms,fault_to_first_write_ms" > "$OUT/failover.csv"
    for t in $(seq 1 "$FAILOVER_TRIALS"); do
      for fault in crash isolate; do
        reset_cluster
        compose run --rm -T tools kvctl --timeout 30s failover-probe 1 > "$OUT/probe.json" 2>/dev/null &
        probe=$!
        fault_jobs+=("$probe")
        sleep 2
        t_fault="$(now_ms)"
        if [[ "$fault" == crash ]]; then "$FAULTS_DIR/crash.sh" leader 1 >/dev/null
        else "$FAULTS_DIR/partition.sh" isolate leader 1 >/dev/null; fi
        wait "$probe"
        fault_jobs=()
        python3 - "$OUT/probe.json" "$t_fault" "$t" "$fault" >> "$OUT/failover.csv" <<'PY'
import json, sys
line = [l for l in open(sys.argv[1]) if l.startswith("{")][-1]
p = json.loads(line); tf = int(sys.argv[2])
print(f'{sys.argv[3]},{sys.argv[4]},{p["old_leader"]},{p["new_leader"]},{p["election_ms"]},{p["t_leader_unix_ms"]-tf},{p["t_write_unix_ms"]-tf}')
PY
        tail -1 "$OUT/failover.csv"
      done
    done
    rm -f "$OUT/probe.json"
    ;;
  partition)
    faults_started=1
    log "scenario: leader isolated by network partition during workload"
    reset_cluster
    ( sleep $(( D / 3 )); "$FAULTS_DIR/partition.sh" isolate leader 1 >/dev/null
      sleep $(( D / 3 )); "$FAULTS_DIR/heal.sh" >/dev/null ) &
    fault_jobs+=("$!")
    bench partition-leader-isolated --workload kv --duration "${D}s" --concurrency 16 --read-ratio 0.5
    wait_faults
    reset_cluster
    log "scenario: minority/majority split during workload"
    ( sleep $(( D / 3 )); "$FAULTS_DIR/partition.sh" split "kv1" "$(all_nodes | grep -v '^kv1$' | tr '\n' ' ')" >/dev/null
      sleep $(( D / 3 )); "$FAULTS_DIR/heal.sh" >/dev/null ) &
    fault_jobs+=("$!")
    bench partition-split-kv1 --workload kv --duration "${D}s" --concurrency 16 --read-ratio 0.5
    wait_faults
    ;;
  delay)
    faults_started=1
    for spec in "lan:all 2ms 1ms" "wan:wan" "lossy:all 10ms 5ms 2%"; do
      name="${spec%%:*}"; args="${spec#*:}"
      reset_cluster
      log "scenario: network profile $name ($args)"
      # shellcheck disable=SC2086
      "$FAULTS_DIR/delay.sh" $args >/dev/null
      bench "delay-$name" --workload kv --duration "${D}s" --concurrency 16 --read-ratio 0.5
      "$FAULTS_DIR/heal.sh" >/dev/null
    done
    ;;
  linearizability)
    reset_cluster
    log "scenario: linearizability (no faults)"
    bench linearizability-clean --workload linear --duration "${D}s" --concurrency 8 --keys 8 --read-ratio 0.5 \
      --visualize "/results/$STAMP/linearizability-clean.html"
    reset_cluster
    log "scenario: linearizability under random crashes / partitions / delays"
    ( DURATION=$(( D * 2 - 5 )) INTERVAL=6 "$FAULTS_DIR/chaos.sh" > "$OUT/chaos.log" 2>&1 ) &
    faults_started=1
    fault_jobs+=("$!")
    bench linearizability-chaos --workload linear --duration "$(( D * 2 ))s" --concurrency 8 --keys 8 --read-ratio 0.5 \
      --visualize "/results/$STAMP/linearizability-chaos.html"
    wait_faults
    ;;
  bank)
    [[ "$KV_DEPLOYMENT" == "transactions" ]] || { log "bank requires KV_DEPLOYMENT=transactions"; exit 2; }
    reset_cluster
    log "scenario: cross-range bank transfers (transaction atomicity)"
    bench txn-bank-clean --workload bank --duration "${D}s" --concurrency 8 --accounts 10
    reset_cluster
    ( DURATION=$(( D - 5 )) INTERVAL=6 "$FAULTS_DIR/chaos.sh" > "$OUT/chaos-bank.log" 2>&1 ) &
    faults_started=1
    fault_jobs+=("$!")
    bench txn-bank-chaos --workload bank --duration "${D}s" --concurrency 8 --accounts 10
    wait_faults
    ;;
  router)
    [[ "$KV_DEPLOYMENT" == "base" ]] || { log "The separate router overlay requires KV_DEPLOYMENT=base; the transaction deployment already includes metadata"; exit 2; }
    reset_router() { reset_cluster; "$ROOT/deploy/router.sh" up >/dev/null; }
    R="--http-url http://metadata:8080"
    reset_router
    log "scenario: mixed workload through the metadata router"
    # shellcheck disable=SC2086
    bench router-mixed50 $R --workload kv --duration "${D}s" --concurrency 16 --read-ratio 0.5
    reset_router
    log "scenario: leader crash through the metadata router"
    ( sleep $(( D / 3 )); "$FAULTS_DIR/crash.sh" leader 1 >/dev/null
      sleep $(( D / 3 )); "$FAULTS_DIR/restart.sh" all ) &
    faults_started=1
    fault_jobs+=("$!")
    # shellcheck disable=SC2086
    bench router-failover-leader-crash $R --workload kv --duration "${D}s" --concurrency 16 --read-ratio 0.5 --op-timeout 8s
    wait_faults
    reset_router
    log "scenario: linearizability through the router under random faults"
    ( DURATION=$(( D * 2 - 5 )) INTERVAL=6 "$FAULTS_DIR/chaos.sh" > "$OUT/chaos-router.log" 2>&1 ) &
    fault_jobs+=("$!")
    # shellcheck disable=SC2086
    bench router-linearizability-chaos $R --workload linear --duration "$(( D * 2 ))s" --concurrency 8 --keys 8 --read-ratio 0.5 --op-timeout 8s
    wait_faults
    "$ROOT/deploy/router.sh" down >/dev/null
    ;;
  *) log "unknown scenario $s"; exit 2 ;;
  esac
done

reset_cluster
if [[ -f "$OUT/failover.csv" ]]; then
  {
    echo
    echo "## Leader failover time (range 1)"
    echo
    python3 - "$OUT/failover.csv" <<'PY'
import csv, sys, statistics as st
rows = list(csv.DictReader(open(sys.argv[1])))
print("| Fault | Trials | Fault → new leader, mean (min–max) ms | Fault → first write, mean (min–max) ms |")
print("|---|---:|---:|---:|")
for f in ("crash", "isolate"):
    r = [x for x in rows if x["fault"] == f]
    if not r: continue
    a = [int(x["fault_to_leader_ms"]) for x in r]; b = [int(x["fault_to_first_write_ms"]) for x in r]
    print(f"| leader {f} | {len(r)} | {st.mean(a):.0f} ({min(a)}–{max(a)}) | {st.mean(b):.0f} ({min(b)}–{max(b)}) |")
PY
  } >> "$OUT/summary.md"
fi
python3 "$ROOT/eval/report.py" "$OUT" >/dev/null && log "HTML report: results/$STAMP/report.html"
log "done — results in results/$STAMP/"
cat "$OUT/summary.md"
