# Passing source validation

This December 6 run predates later metadata and maintenance changes. It is
historical evidence for its recorded implementation, not a full validation
of the current checkout.

Run: `20261206-225933-ebc3d7`, completed December 6, 2026 (Pacific time).
Raw evidence: `.local-tests/runs/20261206-225933-ebc3d7/`.

The packaged version-12 runner reports PASS for all 11 selected scenarios. Full
Go tests/vet, all 23 metadata tests, tagged coordinator barrier tests/vet and the
source image rebuild passed. The run recorded 150 source fingerprints, which
matched the checkout when reviewed. A later evaluation-only image-collection fix
does not change the validated database, fault or validation code. Full per-run
fingerprints remain available for distinguishing the harness versions. Changes were uncommitted during the run;
the base commit alone does not identify the tested implementation.

| Bank scenario | Audits | Violations | Request errors |
|---|---:|---:|---:|
| Baseline | 37 | 0 | 0 |
| KV leader crash | 21 | 0 | 1 |
| Metadata front endpoint crash | 13 | 0 | 6 |
| KV network isolation | 11 | 0 | 11 |
| Metadata peer crash | 13 | 0 | 7 |
| Total | 95 | 0 | 25 |

Each bank scenario ended with a total balance of 1000. Fault scenarios permitted
transient request errors and verified recovery. While the front metadata service
was down, the runner observed 12 newly begun, fully acknowledged commits above
timestamp barrier 5884; these can include read-only transactions.

The baseline measured 1.47 completed transfer attempts/s over 62.59 seconds with
four workers. Its 92 completed attempts include 40 aborts; this is not a committed
transfer rate. Transfer-attempt p50/p99 latency was 2587.63/5402.97 ms. These smoke
measurements do not replace the final performance scenario set.

## Recovery and storage evidence

- Abandoned owned transactions after 0/1/2 prepares reached explicit ABORTED
  records with acknowledgments [1,2]. Late operations were fenced and new writes
  succeeded.
- The read-only topology audit passed. It did not perform physical migration.
- Cold restore preserved all balances and the committed journal record; the next
  restored timestamp was 6101 versus 6089 before capture. Clone-only writes left
  the source unchanged, and clone containers were stopped.
- All four public-coordinator crash boundaries were observed before SIGKILL;
  killed coordinators exited 137. The first two cases recovered to ABORTED, the
  latter two to COMMITTED, with both acknowledgments. Retry/payload checks,
  cleared intents, coordinator restart and subsequent writes passed.
- All-KV restart preserved every account value. All-metadata restart preserved
  the selected journal record and advanced timestamps from 6515 to 6528.

## Coverage limits

This source run did not establish current-build high-load performance,
race-detector success or online migration. The later bounded maintenance
result is recorded separately in [maintenance evidence](maintenance-validation.json).
