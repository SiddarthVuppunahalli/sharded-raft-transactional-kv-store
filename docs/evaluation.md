# Evaluation and reproducible validation

Run against a dedicated local experiment cluster with no competing writers.
Bank workloads reset the ten `b-acct-*` / `x-acct-*` accounts. Evaluation recreates
containers and injects faults; transaction volumes and history are retained.
Do not use `down -v` to reset a deployment you want to keep.

## Start the transaction deployment

From the repository root:

```powershell
docker compose -f docker-compose.yml -f deploy/docker-compose.transactions.yml up -d --build
docker compose -f docker-compose.yml -f deploy/docker-compose.transactions.yml exec metadata python -m backend.cmd.ranges register --node-url http://kv1:8080 --range-ids 1,2 --metadata-url http://metadata:8080
```

Wait for KV and metadata elections before registration; retry transient readiness
errors. Follow `transaction-deployment.md` for the deployment boundary.

## Performance and single-key correctness

Use Bash with Docker and Python 3 available (for example Git Bash on Windows):

```bash
SCENARIOS="baseline scaling failover partition delay linearizability bank" DURATION=60 bash eval/run_eval.sh
```

From PowerShell, invoke Git Bash with PowerShell environment syntax:

```powershell
$env:KV_DEPLOYMENT = "transactions"
$env:NODES = "3"
$env:SCENARIOS = "baseline scaling failover partition delay linearizability bank"
$env:DURATION = "60"
& "C:\Program Files\Git\bin\bash.exe" ./eval/run_eval.sh
```

The runner excludes container `/results/` arguments from Git Bash's automatic
Windows path conversion while retaining conversion for host Compose paths. It
checks the results bind mount with a small write before starting benchmarks.

The gRPC client, `kvbench`, `kvctl`, and visualizer default to five-second
operation attempts. `kvbench --op-timeout` and `kvctl --timeout` default to ten
seconds including retries. The evaluation runner uses `KV_ATTEMPT_TIMEOUT=5s`
unless explicitly overridden; it records the value in provenance and passes it
to benchmarks, readiness writes and failover probes. A shorter caller deadline
still wins. Go API users must supply their own operation context/deadline.

The December 7 baseline and bank/failover evidence used five-second attempts;
one-second attempts caused repeated timeouts at 16 workers. Increasing an attempt
budget is not a throughput or recovery guarantee: isolation trials needed up to
17.6 seconds from fault injection to a successful probe write. Readiness/probe
write budgets are ten seconds within their longer overall command deadlines.
HTTP router requests retain their separate six-second timeout because the router
can wait five seconds upstream. Raft commit, metadata replica and health/status
timeouts serve different stages and are not set to the public operation budget.

The default deployment is `transactions`: three KV nodes, three metadata replicas,
two ranges split at `m`, transaction recovery and topology fencing enabled. The
runner registers the map before readiness writes. Metadata and KV state persist
between scenarios; increasing history size may affect later measurements. Record
scenario order and repeat trials before drawing performance conclusions.

For a shorter plumbing check, use `QUICK=1`; a short run may be inconclusive if it
does not contain sufficient completed/audited work. It is not a final measurement.
Five-node base-mode experiments require an explicit scenario list without bank:

```bash
KV_DEPLOYMENT=base NODES=5 SCENARIOS="baseline scaling failover partition delay linearizability" bash eval/run_eval.sh
```

Results are written under `results/<timestamp>/`: workload JSON/logs, `summary.md`,
`provenance.json`, failover CSV when selected, and `report.html`. Provenance includes
revision, working-tree status, source hashes and experiment settings. Retain Docker
image IDs and machine CPU/RAM details with the final report as well.

`check_result.py` rejects zero activity, invalid measurements, failed or skipped
correctness checks, and bank results without audits or transfer activity. Request
errors during injected faults are reported separately from correctness violations.
Cleanup attempts to heal faults and restart KV nodes after interruption; inspect
containers if Docker itself fails. Bash fault timing is scheduled, not instrumented
proof of a protocol crash window; use the suite below for observed fault evidence.

## Transaction recovery and storage gates

The runner and Go probes are checked in; no source from `.local-tests/` is needed:

```powershell
python scripts/validation/run_docker_tests.py --plan --tests all
python scripts/validation/run_docker_tests.py --check-go --check-metadata --rebuild --tests all
```

The suite expects the registered six-container cluster and existing bank accounts.
Initialize them with the bank command in `transaction-deployment.md` before a first
run. Its scenarios cover baseline, KV leader failure, network isolation, metadata
peer/front failure, owned abandonment, topology audit, restart persistence, cold
backup/restore and four public-coordinator crash windows.

Evidence stays in ignored `.local-tests/runs/<id>/`; outputs and backups are not
validation source code. Runs use a lock and stop at first failure, recording later
cases as `NOT_RUN`. Backup/crash cases retain isolated clone resources for inspection
and stop clone containers afterward. They briefly pause the source for capture.
See `transaction-backup.md` and `transaction-crash-validation.md` for boundaries.

## Local checks

```powershell
go test ./... -timeout=120s
go vet ./...
go test -race ./... -timeout=180s
python -m unittest discover -s scripts/validation -p test_runner.py
python -m unittest discover -s eval -p "test_*.py"
node --test cmd/kvvisualizer/benchmark_test.cjs cmd/kvvisualizer/frontend_test.cjs
```

Run metadata tests from `2-SharingAndMetadata`:

```powershell
python -m unittest discover -s tests -p "test_transaction*.py"
```

The race detector needs CGO and a supported C toolchain. A Linux Go Docker image
with a C compiler is an alternative when Docker access is available. Socket or
Docker permission failures in the assistant environment are incomplete checks.

## Report and presentation evidence

Keep measured runs separate from the historical extract in `validation-evidence.json`.
For the final build, report workload, concurrency, data/value sizes, duration,
commit/image identity, repetitions, throughput, read/write p50/p95/p99 latency,
errors, aborts, audits, violations, observed recovery and election measurements.

Bank throughput counts completed attempts, including aborts/no-ops. Zero audit
violations support the sampled invariant; they are not an exhaustive isolation
proof. A maximum completion gap is not election time. The HTML report does not
invent fault windows from scenario labels. Record the actual scope and validation
limitations beside the results.

## Maintenance gate and final report

After the source validation/performance runs, pause clients and run the
[maintenance gate](maintenance-migration.md) with `--verify-bank`. It retains and
stops the source, so run it last. Then assemble the report from the three current
evidence directories:

```powershell
python eval/final_report.py --evaluation results/EVAL_RUN --validation .local-tests/runs/VALIDATION_RUN/summary.json --maintenance .local-tests/migrations/MIGRATION_RUN/report.json --out docs/final-evaluation.md
```

Replace the run directory names with actual completed runs. The generator rejects
missing scenarios, failed/skipped gates, absent audits, non-rebuilt validation and
different database, fault-tooling or validation-code fingerprints. Evaluation-only
harness fixes are recorded independently and do not invalidate earlier database
gates; full per-run fingerprints remain in provenance. Complete database and
validation edits before these runs so they identify the same implementation. It
reports an unrecorded race gate as NOT_RUN; neither the
report nor standard tests imply race-detector success. Historical evidence cannot
be substituted for final-build measurements.

The image recorder inspects only the selected running containers, using their
`.Image` fields. It does not depend on Compose's project-wide image listing,
which can fail when older container references point at removed image objects.
