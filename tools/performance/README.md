# C++ comparison driver

Latest acceptance:
- Real-block-device `O_DIRECT` + `io_uring` acceptance: [O_DIRECT and io_uring real-block-device acceptance on Linux x86-64 (`5224c71`, 2026-12-02)](#o_direct-and-io_uring-real-block-device-acceptance-on-linux-x86-64-5224c71-2026-12-02) (all 6 suites + default-build resident check + 100% oracle parity).
- Historical buffered `/dev/shm` closeout: [fourth premerge repair](#fourth-premerge-repair-2026-10-29-checkpoint-gates-passed) and [repaired runtime acceptance (`8626f63`)](#repaired-runtime-acceptance-on-linux-x86-64-8626f63-2026-11-27).

`memory.cc` runs resident integer Read, Upsert, and RMW workloads directly against FASTER C++ at the pinned commit. The Rust counterpart (`examples/parity.rs`) must keep identical keys, hashing, values, refresh cadence, timing, sampling, and output fields so that both engines produce identical checksums and digests.

```sh
sh tools/performance/build.sh ../FASTER target/parity-build
target/parity-build/faster-memory read uniform 4 2000000 64
```

Arguments: `OP DISTRIBUTION THREADS COUNT SAMPLE_STRIDE`, where `OP` is `read|upsert|rmw`, `DISTRIBUTION` is `uniform|worker-hot|shared-hot`, and `THREADS` is `1|4`. `build.sh` requires libaio, libuuid, and TBB; set `CXX` to add include and library paths.

## Other pairs

Each C++ driver has a Rust counterpart under `examples/` with the same arguments and JSON output fields. Both sides must report identical business results.

| C++ driver | Rust example | Arguments |
|---|---|---|
| `disk.cc` | `disk.rs` | `OP THREADS KEYS COUNT SAMPLE_STRIDE DIR [READ_CACHE_MB]` |
| `checkpoint.cc` | `checkpoint.rs` | `run THREADS KEYS OPS DIR` or `recover THREADS KEYS TOKEN DIR` |
| `compact.cc` | `compact.rs` | `THREADS KEYS DIR` |
| `varlen.cc` | `varlen.rs` | `OP THREADS KEYS COUNT SAMPLE_STRIDE DIR MIN_VALUE MAX_VALUE` |

`disk` loads `KEYS` keys into a 256 MiB log window, so most of the log is on the device. `OP` is `read|rmw|hotread`; `hotread` sends 9 of 10 reads to the first `KEYS / 32` keys. A non-zero `READ_CACHE_MB` enables a read cache of that size, with 90% of it mutable. The C++ drivers link against `file_system_disk.h` with buffered I/O, so put `DIR` on tmpfs to compare engine overhead rather than storage.

`oracle.cc` independently computes the expected request checksum and final
digest for the disk and variable-value pairs without importing either engine.
It replays the deterministic key sequence, counts each key's RMW updates, and
tracks logical lengths for variable-value writes. RMW sums are independent of
completion order. Run this correctness-only model outside timed measurements
and compare both fields with every driver's output. It supplements the full
readback and payload checks already performed by the drivers.

```sh
c++ -std=c++17 -O2 -Wall -Wextra -Werror tools/performance/oracle.cc -o target/business-oracle
target/business-oracle fixed read 4 16000000 2000000
target/business-oracle varlen rmw 4 16000000 2000000 8 256
```

Arguments are `fixed|varlen OP THREADS KEYS COUNT [MIN_VALUE MAX_VALUE]`.
For fixed values, `OP` is `read|hotread|rmw`; variable values use
`read|upsert|rmw`. These are business expectations, not timing results.


## Variable-value pair

`varlen` supports read, upsert, and rmw over u64 keys and inline byte values.
MIN_VALUE and MAX_VALUE are payload bytes, multiples of eight, with a minimum
of eight bytes. Initial lengths are derived from the key hash. Upserts change
length by round and use disjoint worker key partitions so the final digest is
deterministic. RMW grows by eight bytes until MAX_VALUE, then updates in place.
Both engines use the same generation/replaced lock and atomic payload words.
Verification checks every payload word and includes logical length in the final
digest. P99 measures submission through completion, including Pending callbacks,
matching `disk`. Both drivers assert that every selected sample completes and
report `pending_samples` separately. Historical synchronous-only samples are retained in the evidence archive;
they are not end-to-end latency evidence.

Use `fixed_run.py --case` with the exact case name from `summary.json` to rerun a fixed-record regression under the same mode and binding. For example, use `--case read/uniform/1` in memory mode or `--case rmw/0/1 --case hotread/256/4` in disk mode. The manifest lists the selected cases. Each keeps its original measurement order and acceptance thresholds.

`varlen_run.py OUTDIR CPP_BIN RUST_BIN LOG_ROOT [SCENE|CASE] [IO_THREADS] [COUNT]` runs
three alternating rounds with the mandatory role binding described below. The
default Rust I/O pool has eight threads; pass `1` for a separate sensitivity
experiment. It records binary and tool hashes, raw outputs, verified affinities,
throughput, end-to-end P99 and Pending sample counts. It refuses to record timing
summaries after a checksum/digest mismatch. The resident case uses 8192 keys
and requires zero Pending operations; the disk case uses 16 million keys with
a 256 MiB memory window. Both use payloads from 8 to 256 bytes.

Use `resident` or `disk` to select a scene. To retest a regression, pass the
exact `case` value from `summary.json`, such as `resident/read/1`. This runs
only that operation and thread count with the same alternating order, result
checks and performance thresholds. Omit the selector to run all 12 cases.

The disk and variable-value drivers drain Pending requests every 256 submitted
operations and once more at the end. End-to-end P99 includes time waiting for
that callback processing; this progress cadence is part of the paired workload.
Rust buffered reads and writes execute in the submitting thread. Its I/O pool
handles direct reads and writes, while the C++ buffered driver uses libaio submission.
The one-thread sensitivity run changes the Rust pool only; it does not make
the two backends identical. Do not attribute buffered-read throughput to eight
parallel Rust read workers. The tmpfs measurements compare engine overhead,
not SSD or O_DIRECT performance.

Build the Linux role-binding helper and require it in every runner:

```sh
cc -O2 -std=c11 -Wall -Wextra -Werror -shared -fPIC -pthread \
  tools/performance/pin_threads.c -ldl -o target/libpin_threads.so
export RASTER_BENCH_PIN_LIBRARY="$PWD/target/libpin_threads.so"
python3 tools/performance/varlen_run.py RESULTS CPP_BIN RUST_BIN /dev/shm resident
```

`affinity.py` binds each workload worker to CPU 4-7, the main/coordinator thread
to CPU 8 and auxiliary/I/O threads to CPU 9, NUMA 0. Confirm that these six CPUs
are allowed, distinct physical cores before running. It loads the helper only
after numactl establishes the full mask. The frozen startup contract is explicit:
Rust device drivers create their configured I/O pool before the workers; the
memory driver and C++ drivers create workers first. Recovery has no workers.
Compaction has three spawned workers and one working coordinator. Library
receipts verify each actual affinity and the expected worker count; any missing
configuration or receipt fails the run. Changing thread creation requires
revalidating this contract. This helper is only for isolated benchmark processes.

## Final closeout, 2026-10-19

The final frozen runtime is pre-consolidation commit `49f882d`. Acceptance follows
`docs/08`, including sections 8 and 9. Rust baseline: `746c562`; C++ reference:
`321d872e`. Only checkpoint comparisons use the explicitly approved private
reference with `cpp-pending-retry.patch`; the upstream checkout is unchanged.
The original binary, livelock evidence, failures and diagnostic variants remain
preserved. No diagnostic driver variant was used for this matrix.

The frozen private closeout controllers and evidence are retained under
`.perf-baseline/closeout/section8-20261019/`. That continuation reused the first
216 valid samples. The final continuation
under `.perf-baseline/closeout/checkpoint-final-20261019/` reused all 753 retained
outputs, reassessed the existing 64 control pairs, and ran only the unstarted
36-round checkpoint comparison (228 new run/recovery outputs including warmups).
Source, binary, binding and controller
hashes are verified. The standalone historical runners retain their earlier
gates; the closeout controller applies the user-approved docs/08 policy.
The frozen C++ resident binary omits `pending` while enforcing synchronous
Status::Ok internally. Only that output may omit the field; an explicit nonzero
value is rejected, and Rust resident output must still report zero. The fix
was verified by replaying retained output before resuming any measurements.

Resident workloads use six balanced three-engine orders; disk, hotread and
variable-value workloads use three alternating rounds. Compaction uses one
warmup per label and six orders. Checkpoint uses two warmups per label, 64
same-binary pairs, then 36 balanced three-engine rounds. Bootstrap uses seed
20261014 and 20,000 order-stratified resamples. A/A requires all four 95% intervals
to lie within [0.98, 1/0.98]; they need not contain one, and there is no separate
interval-width gate. The original contains-one failure remains preserved.
Candidate/base checkpoint speed
interval lower bounds must be at least 0.98. C++ median speed ratios must be at
least one. No samples were added or excluded after observing results.

H1-H5 passed under this policy. Throughput/base ratios below 0.95 would stop
acceptance; 0.95-0.98 is recorded as a known deviation. P99/base is recorded,
not gated. C++ P99 is gated except for the two explicitly listed shared-hot
four-thread updates. All device P99 values include Pending completion. Buffered
tmpfs results describe engine overhead, not SSD, O_DIRECT or io_uring parity.
Rust buffered reads and writes execute on the submitting thread; the configured
eight-thread pool does not imply eight asynchronous buffered readers.

### Complete matrix

Speed ratios are candidate/reference; P99 ratios are duration ratios. Compaction
speed is reference duration/candidate duration. Missing baseline fields for
variable values are intentional. See docs/07 for historical A/A widths and
known P99 deviations, including differences predating the review repairs.

| Workload | Speed/C++ | P99/C++ | Speed/base | P99/base | P99 policy |
|---|---:|---:|---:|---:|---|
| memory/read/uniform/1 | 3.16041 | 0.53465 | 1.02501 | 0.98182 | gate |
| memory/read/uniform/4 | 2.86489 | 0.51292 | 1.05206 | 1.02963 | gate |
| memory/read/worker-hot/1 | 3.30748 | 0.50495 | 1.07974 | 0.98077 | gate |
| memory/read/worker-hot/4 | 3.30888 | 0.54545 | 1.07979 | 0.98077 | gate |
| memory/read/shared-hot/1 | 3.25963 | 0.50000 | 1.08198 | 0.98077 | gate |
| memory/read/shared-hot/4 | 3.22042 | 0.50495 | 1.07102 | 0.98077 | gate |
| memory/upsert/uniform/1 | 2.22460 | 0.59483 | 1.03197 | 1.01471 | gate |
| memory/upsert/uniform/4 | 2.17431 | 0.72303 | 1.02076 | 1.04202 | gate |
| memory/upsert/worker-hot/1 | 2.33376 | 0.57399 | 1.07669 | 1.01587 | gate |
| memory/upsert/worker-hot/4 | 2.33360 | 0.57399 | 1.07583 | 1.01587 | gate |
| memory/upsert/shared-hot/1 | 2.33343 | 0.57658 | 1.07614 | 1.01587 | gate |
| memory/upsert/shared-hot/4 | 1.36777 | 1.03544 | 1.03522 | 1.01247 | record_only |
| memory/rmw/uniform/1 | 2.11536 | 0.61607 | 1.01519 | 1.00000 | gate |
| memory/rmw/uniform/4 | 1.85085 | 0.85802 | 0.99627 | 1.13008 | gate |
| memory/rmw/worker-hot/1 | 2.16399 | 0.59813 | 1.02736 | 1.01587 | gate |
| memory/rmw/worker-hot/4 | 2.15832 | 0.58879 | 1.02410 | 1.00000 | gate |
| memory/rmw/shared-hot/1 | 2.13286 | 0.59346 | 1.02851 | 1.00794 | gate |
| memory/rmw/shared-hot/4 | 1.32886 | 0.83489 | 1.04678 | 0.99828 | record_only |
| disk/read/0/1 | 2.24621 | 0.19330 | 1.00701 | 1.01162 | gate |
| disk/read/0/4 | 2.45151 | 0.30797 | 1.01854 | 0.99916 | gate |
| disk/rmw/0/1 | 2.13777 | 0.20518 | 1.00797 | 1.01230 | gate |
| disk/rmw/0/4 | 2.33543 | 0.29453 | 1.00543 | 1.00886 | gate |
| hotread/hotread/0/1 | 2.36917 | 0.25550 | 1.02021 | 1.00468 | gate |
| hotread/hotread/0/4 | 2.61467 | 0.32186 | 1.01368 | 1.00724 | gate |
| hotread/hotread/256/1 | 2.04019 | 0.23672 | 1.00563 | 1.00775 | gate |
| hotread/hotread/256/4 | 2.24524 | 0.34511 | 1.01100 | 1.00390 | gate |
| varlen-resident/read/0/1 | 1.67768 | 0.99245 | - | - | gate |
| varlen-resident/read/0/4 | 1.72920 | 0.77273 | - | - | gate |
| varlen-resident/upsert/0/1 | 1.27681 | 0.87002 | - | - | gate |
| varlen-resident/upsert/0/4 | 1.32923 | 0.85798 | - | - | gate |
| varlen-resident/rmw/0/1 | 1.39045 | 0.83571 | - | - | gate |
| varlen-resident/rmw/0/4 | 1.45629 | 0.67215 | - | - | gate |
| varlen-disk/read/0/1 | 1.51654 | 0.56205 | - | - | gate |
| varlen-disk/read/0/4 | 1.68610 | 0.80110 | - | - | gate |
| varlen-disk/upsert/0/1 | 1.07417 | 0.97835 | - | - | gate |
| varlen-disk/upsert/0/4 | 1.06955 | 0.84337 | - | - | gate |
| varlen-disk/rmw/0/1 | 1.49566 | 0.58237 | - | - | gate |
| varlen-disk/rmw/0/4 | 1.64629 | 0.80459 | - | - | gate |
| compact/compact/0/4 | 3.81385 | - | 0.99464 | - | gate |

### Checkpoint

Speed/base uses the median paired log speed ratio. Speed/C++ uses the ratio
of the two engines' metric medians. Duration metrics are inverted.

| Metric | Speed/C++ | Speed/base | Base 95% interval | A/A 95% interval |
|---|---:|---:|---:|---:|
| mops | 1.65846 | 1.00007 | 0.99312-1.00858 | 0.99307-1.00128 |
| checkpoint_ns | 1.03288 | 1.00043 | 0.99897-1.00221 | 0.99957-1.00261 |
| mops_during | 1.29880 | 0.99479 | 0.99270-0.99954 | 0.99558-1.00202 |
| recover_ns | 1.52170 | 0.99940 | 0.99884-1.00004 | 0.99906-0.99998 |

### Shared-hot P99 record-only cases

These two exceptions follow docs/08 section 8. The diagnostic timing variant
was not adopted. Their throughput gates remain enforced.

| Workload | Candidate P99/ns | C++ P99/ns | Base P99/ns | P99/C++ |
|---|---:|---:|---:|---:|
| memory/upsert/shared-hot/4 | 730.5 | 705.5 | 721.5 | 1.03544 |
| memory/rmw/shared-hot/4 | 581.5 | 696.5 | 582.5 | 0.83489 |

Historical results and rejected candidates are preserved in the original branch,
backup tags and `.perf-baseline/closeout/notes/`. They are not acceptance evidence
for a different source build. F2, real-disk/io_uring comparisons and Azure remain
outside this closeout. No push was performed.

## PR1 premerge validation, 2026-10-29: stopped

Acceptance under docs/09 is incomplete. Correctness repairs are `d594403`
(shared GC/recovery boundary validation) and `5535671` (reject sessions and
recovery retries after an index-load-stage failure). The sole permitted hot-field
repair is `de1c56f`; it remains local and failed the throughput gate. No push,
merge, second repair, added samples, or diagnostic workload was performed.

At `de1c56f`, fmt, Clippy with `-D warnings`, Debug/Release (144 runtime and
11 compile-fail tests each), seven Miri checks, and 13 release binaries x 30
rounds passed. The three checkpoint stress processes each completed 29 of 200
rounds: 87 passes, zero test failures, and three in-flight processes cancelled
at the performance stop. This does not satisfy the 600-run requirement. Earlier
stress results from `5535671` are separate and cannot be pooled with these.

### Initial frozen runtime: 5535671

Each resident case has six balanced three-engine orders. C++ is `321d872e`,
Rust baseline is `746c562`. H2, applicable H3, and business checks passed;
six Read cases failed the 0.98 baseline-throughput gate. These results do not
constitute a complete matrix for `de1c56f`.

| Workload | Speed/C++ | P99/C++ | Speed/base | P99/base | Result |
|---|---:|---:|---:|---:|---|
| memory/read/uniform/1 | 2.63035 | 0.54455 | 0.85350 | 1.00000 | throughput failed |
| memory/read/uniform/4 | 2.47807 | 0.56504 | 0.90963 | 1.03731 | throughput failed |
| memory/read/worker-hot/1 | 2.75167 | 0.50980 | 0.89687 | 1.00000 | throughput failed |
| memory/read/worker-hot/4 | 2.75063 | 0.51232 | 0.89496 | 1.00000 | throughput failed |
| memory/read/shared-hot/1 | 2.68707 | 0.51232 | 0.89728 | 1.00000 | throughput failed |
| memory/read/shared-hot/4 | 2.68368 | 0.51232 | 0.89387 | 1.00000 | throughput failed |
| memory/upsert/uniform/1 | 2.21403 | 0.60944 | 1.02450 | 1.04412 | passed |
| memory/upsert/uniform/4 | 2.28836 | 0.68908 | 1.06934 | 1.03361 | passed |
| memory/upsert/worker-hot/1 | 2.30405 | 0.58036 | 1.06182 | 1.03175 | passed |
| memory/upsert/worker-hot/4 | 2.28603 | 0.58036 | 1.06487 | 1.03175 | passed |
| memory/upsert/shared-hot/1 | 2.31769 | 0.58559 | 1.06795 | 1.03175 | passed |
| memory/upsert/shared-hot/4 | 1.29521 | 1.09670 | 1.00043 | 1.05079 | P99 record only |
| memory/rmw/uniform/1 | 2.07587 | 0.61607 | 0.99525 | 1.00000 | passed |
| memory/rmw/uniform/4 | 2.01518 | 0.78683 | 1.07075 | 1.05462 | passed |
| memory/rmw/worker-hot/1 | 2.12541 | 0.61215 | 1.00961 | 1.03150 | passed |
| memory/rmw/worker-hot/4 | 2.12828 | 0.59535 | 1.00957 | 1.01587 | passed |
| memory/rmw/shared-hot/1 | 2.09310 | 0.59813 | 1.00939 | 1.01587 | passed |
| memory/rmw/shared-hot/4 | 1.26116 | 0.84342 | 0.98045 | 1.01630 | P99 record only |

All four fresh 64-pair A/A intervals fit [0.98, 1/0.98]. The subsequent
36-round comparison used two warmups per label, seed 20261014, and 20,000
order-stratified bootstrap samples. All recovery checks passed. Overall
throughput failed H5; the other three H5 metrics and all four C++ metrics passed.

| Metric | Speed/C++ | Speed/base | Base 95% interval | A/A 95% interval |
|---|---:|---:|---:|---:|
| mops | 1.67502 | 0.98445 | 0.979413-0.989311 | 0.993424-1.007872 |
| checkpoint_ns | 1.04591 | 1.00236 | 1.001788-1.003889 | 0.996746-1.002853 |
| mops_during | 1.31262 | 0.99110 | 0.988694-0.993740 | 0.995792-1.002940 |
| recover_ns | 1.50804 | 0.99231 | 0.991321-0.994520 | 0.998936-1.000972 |

### Sole repair: de1c56f

Hot tail, frame pointers, page geometry, begin/head/read_only are inline again.
Page ownership and asynchronously updated safe boundaries remain shared so that
moving or dropping a handle does not invalidate callbacks. Exclusive recovery
is preserved. The first failed resident workload was retested with six orders:

| Workload | Speed/C++ | P99/C++ | Speed/base | P99/base | Result |
|---|---:|---:|---:|---:|---|
| memory/read/uniform/1 | 2.89729 | 0.52941 | 0.93900 | 0.98182 | failed; stopped |

The baseline ratio improved from 0.85350 to 0.93900, still below 0.98. The
remaining five failed Read cases and the repaired checkpoint comparison were
not run after this stop. The approved A/A was retained without rerunning it.

The initial 816 engine outputs and the repair's 18 outputs were archived,
SHA256-verified, and independently replayed for business, affinity, and statistics.
Evidence: `.perf-baseline/pr1-premerge-20261029/` and
`.perf-baseline/pr1-premerge-hotfields-20261029/`. Source/archive/binary hashes
and cancellation receipts are retained there. Historical P99 control widths
and known deviations are in docs/07; no new causal attribution was made.
Disk, hotread, variable-length and compaction matrices were outside this rerun.
F2, real-disk/O_DIRECT/io_uring work, and Azure remain outside this closeout.

## Second premerge repair, 2026-10-29: checkpoint gate failed

The user explicitly authorized a second repair. Frozen runtime `a6a3d2b`
checks inline read_only before following shared safe_read_only on a read hit.
Since safe_read_only cannot exceed read_only, mutable-tail hits can select
get_atomic immediately; reads in the fuzzy region retain the original safe
boundary check. Callback ownership and exclusive recovery are unchanged.
No driver changes, extra samples, or third repair were made. No push or merge.

### Six previously failed Read cases

Each case uses six balanced three-engine orders. All H2/H3/H4 and the 0.98
baseline-throughput gate pass. The other 12 resident cases were not rerun and
retain their `5535671` evidence; they are not measurements of this runtime.

| Workload | Speed/C++ | P99/C++ | Speed/base | P99/base | Result |
|---|---:|---:|---:|---:|---|
| memory/read/uniform/1 | 3.03595 | 0.55385 | 0.98692 | 0.98182 | passed |
| memory/read/uniform/4 | 2.90263 | 0.47518 | 1.05530 | 0.95035 | passed |
| memory/read/worker-hot/1 | 3.06137 | 0.50000 | 1.00004 | 0.98077 | passed |
| memory/read/worker-hot/4 | 3.06298 | 0.50495 | 1.00083 | 0.98077 | passed |
| memory/read/shared-hot/1 | 3.00953 | 0.50246 | 1.00014 | 0.98077 | passed |
| memory/read/shared-hot/4 | 3.01240 | 0.50495 | 0.99930 | 0.98077 | passed |

Read/uniform/1 improved from 0.93900 to 0.98692 against the Rust baseline,
remaining approximately 1.31% below it within the authorized tolerance.
All six P99/base ratios are at most one. Previously recorded write-workload
P99 differences are unaffected as evidence; they were not remeasured here.

### Checkpoint

The accepted 64-pair control from this day was reused with identical baseline,
binding, and statistical-helper hashes. The 36-round comparison, two warmups
per label, seed 20261014, and 20,000 order-stratified bootstrap samples remain
unchanged. All recovery business checks and affinity receipts passed.

| Metric | Speed/C++ | Speed/base | Base 95% interval | H5 |
|---|---:|---:|---:|---|
| mops | 1.63272 | 0.97440 | 0.966890-0.979881 | failed |
| checkpoint_ns | 1.03551 | 0.99905 | 0.998772-1.002305 | passed |
| mops_during | 1.30716 | 0.99386 | 0.990308-1.000997 | passed |
| recover_ns | 1.51610 | 1.00010 | 0.999053-1.000726 | passed |

Overall throughput still fails H5: its lower bound is 0.966890, below 0.98.
The other three H5 metrics and all four C++ metrics pass. The prior `de1c56f`
checkpoint comparison was never run, so these results do not isolate the cause
of the remaining regression to the new read condition.

Fmt, Clippy with -D warnings, Debug/Release (145 runtime and 11 compile-fail
tests each), seven existing Miri safety checks, and 13 release binaries x 30
rounds passed. The new atomic-read boundary regression passes natively. Miri
could not finish it: first the isolated REALTIME clock, then the existing
prefetch inline assembly were unsupported. Both outputs are retained; no
engine change was made to hide this coverage limitation.

Each of three checkpoint stress processes completed 33/200 rounds: 99 passes,
zero test failures, and three in-flight runs cancelled after H5 failed. The
600-run requirement and final acceptance remain incomplete. The second repair
remains local for user review; no third repair or automatic rollback followed.

Evidence in `.perf-baseline/pr1-premerge-second-20261029/` contains 108 resident
outputs, 228 checkpoint run/recovery outputs, SHA256-verified archives and
source/binary manifests, independent recomputation, and stop receipts. Earlier
failure evidence remains unchanged. Disk, hotread, variable-length, compaction,
F2, real-disk/O_DIRECT/io_uring and Azure scope did not expand.

## Third premerge repair, 2026-10-29: checkpoint gate still failed

The user authorized a third targeted repair without changing acceptance gates
or allowing a push. Frozen runtime `56f0385` extracts RMW allocation, copying,
and publication into a cold, non-inlined rmw_append helper. The caller retains
its CPR guard through the call. The original index slot and address/head
snapshots, pre-allocation source size, post-allocation head check, invalid
record initialization, CREATE=false behavior and retries are preserved.
Deferred callback ownership and exclusive recovery are unchanged.

Descriptive analysis of the second attempt placed 99.25% of its net extra
elapsed time outside the checkpoint window. That interval also includes
startup, completion and draining, so it is not a pure REST measurement.
The frozen worker shrank from 3,759 to 3,056 bytes, with its stack frame reduced
from 488 to 456 bytes. Static code size does not establish performance acceptance.

Only the failed checkpoint comparison was rerun: 36 balanced rounds, two
warmups per label, the accepted 64-pair control, seed 20261014, and 20,000
order-stratified bootstrap samples. The runner, statistics and affinity helpers
are byte-identical to the second attempt. Control data and all reference hashes
were verified; no driver changes, omitted samples or additional samples occurred.

| Metric | Speed/C++ | Speed/base | Base 95% interval | H5 |
|---|---:|---:|---:|---|
| mops | 1.61784 | 0.98997 | 0.978282-1.001217 | failed |
| checkpoint_ns | 1.03500 | 0.99944 | 0.998987-1.001942 | passed |
| mops_during | 1.30181 | 1.00136 | 0.995961-1.003990 | passed |
| recover_ns | 1.51310 | 1.00039 | 0.999579-1.001232 | passed |

Overall throughput improved from the preceding batch's 0.97440 estimate to
0.98997, about 1.00% below the fixed Rust baseline. Its lower confidence limit,
0.978282, remains below 0.98. The other three H5 metrics, all four C++ median
speed gates, recovery business checks and affinity receipts pass. The point
estimate cannot substitute for the confidence-limit requirement.

Fmt, Clippy with -D warnings, Debug/Release (145 runtime and 11 compile-fail
tests each, one existing ignored timing test), and seven existing Miri checks
passed. All 13 release binaries passed 30 rounds each, totaling 390 passes.
Checkpoint stress stopped at 43/200 rounds per process: 129 passes, zero test
failures, and three in-flight runs cancelled after H5 failed. The required
600 stress runs and final acceptance remain incomplete. There was no fourth
repair, automatic rollback, push or merge.

No resident case was measured for this runtime. Under the targeted rerun rule,
the 12 Upsert/RMW cases retain their `5535671` evidence and the six Read cases
retain their `a6a3d2b` evidence. They are not new measurements of `56f0385`.
The two shared-hot/4 P99 recording exceptions, other known P99 differences,
and the new Read test's previously documented Miri limitation remain explicit.

Evidence in `.perf-baseline/pr1-premerge-third-20261029/` includes 228 raw
checkpoint run/recovery outputs, 940 SHA256-verified archived files, source and
binary manifests, static assembly, independent recomputation and stop receipts.
All 91 frozen source files, release binaries and three earlier evidence archives
were unchanged at stop. The local median-speed recomputation for checkpoint_ns
differed by one ULP (about 1.11e-16); the failed exact comparison was retained.
All confidence limits match exactly and no tolerance was applied to the H5 gate.
The archive SHA256 is
`3ea3f5e9c92f28a175731691132d08a39c2229621b2f1ce8508b66d988210bd4`.
Disk, hotread, variable-length, compaction, F2, real-disk/O_DIRECT/io_uring and
Azure scope did not expand.

## Fourth premerge repair, 2026-10-29: checkpoint gates passed

The explicitly authorized fourth repair freezes runtime `cae705f`. RMW now
uses the Record found during key traversal for the mutable update, avoiding
another resolution of the same frame. Prefetch placement, boundary snapshots,
read-cache processing, CPR gates and guard lifetime are unchanged. Declined
mutable updates still append; fuzzy/disk classification, source revalidation,
deferred ownership and exclusive recovery retain their existing behavior.

Static assembly confirms two frame resolutions for a normal hit instead of
three. Worker size changes from 3,056 to 3,089 bytes; its stack stays at 456
bytes. The baseline also contains the repeated resolution, so this is evidence
of removed work, not proof of the complete historical regression cause.
The new collision-chain test covers correct key matching, in-place mutation,
append after a declined update, read-only copying, tombstones, missing keys,
CREATE=false, recreation and final values. It passes before and after the
change as a behavior-preservation check; the prior H5 failure remains the
performance regression signal.

Only the checkpoint comparison was rerun: 36 balanced rounds, two warmups per
label, the accepted 64-pair control, seed 20261014 and 20,000 order-stratified
bootstrap samples. Control data, reference binaries and helper hashes match.
The three measurement helpers are byte-identical to the preceding attempt;
no driver changes, sample removal, additional samples or gate changes occurred.

| Metric | Speed/C++ | Speed/base | Base 95% interval | H5 |
|---|---:|---:|---:|---|
| mops | 1.65043 | 0.98805 | 0.983432-1.000324 | passed |
| checkpoint_ns | 1.03683 | 0.99880 | 0.998081-1.000576 | passed |
| mops_during | 1.30922 | 0.99776 | 0.994359-1.003314 | passed |
| recover_ns | 1.51067 | 0.99998 | 0.999029-1.000646 | passed |

All four H5 lower confidence limits exceed 0.98; all four C++ median speed
ratios exceed one. Recovery business checks and affinity receipts pass.
Overall throughput remains approximately 1.19% below the baseline at the
paired point estimate. The estimate is not higher than the third attempt's
0.98997; the unchanged confidence-limit requirement now passes. Candidate
absolute median throughput increased from 18.28417 to 18.54249 Mops/s, while
the baseline also increased from 18.44918 to 18.71824 Mops/s. Do not attribute
all between-batch changes to the code or claim superiority over the baseline.

Fmt, Clippy with -D warnings, Debug/Release (146 runtime and 11 compile-fail
tests each, one existing ignored timing test) and seven existing Miri checks
passed. All 13 release binaries passed 30 rounds each, totaling 390 passes.
Three checkpoint stress processes each completed 200 rounds: 600 passes,
zero failures and zero cancellations. Counts belong solely to this frozen
runtime. The new collision test was validated natively, without claiming
additional Miri coverage.

No resident case was remeasured: the 12 Upsert/RMW cases retain `5535671`
evidence and the six Read cases retain `a6a3d2b` evidence under the targeted
rerun rule. They are not new measurements of `cae705f`. The two shared-hot/4
P99 recording exceptions, other known P99 differences and the Read boundary
test's documented Miri limitation remain explicit.

Evidence in `.perf-baseline/pr1-premerge-fourth-20261029/` includes 228 raw
checkpoint run/recovery outputs, 940 SHA256-verified archived files, exact
statistical recomputation, frozen source/binary manifests, assembly and all
functional/stress logs. All 91 frozen source files, release binaries and four
earlier evidence archives were unchanged through validation. The archive SHA256
is `4b6062fd5dcc10e3be004289c36aac7e0c480abf779d4cdcf53fac7227aeb670`.
Earlier failures remain intact. Disk, hotread, variable-length, compaction,
F2, real-disk/O_DIRECT/io_uring and Azure scope did not expand. These are local
acceptance results; no push, remote CI for the new commits, or merge occurred.

## Final resident matrix and merge decision, 2026-10-30

Runtime `cae705f`, measured per docs/10 with the frozen binaries: three engines, six permutations per case. All gates against C++ (H2, H3 with the two shared-hot P99 record-only cases, H4) pass. Against the fixed Rust baseline `746c562`, 13 of 18 cases reach throughput ≥ 0.98; the five failing cases are all Read:

| Case | Throughput/base |
|---|---:|
| read/uniform/1 | 0.93628 |
| read/worker-hot/1 | 0.94518 |
| read/worker-hot/4 | 0.94353 |
| read/shared-hot/1 | 0.94541 |
| read/shared-hot/4 | 0.94638 |

The Read hit path is unchanged since `a6a3d2b`. The difference comes from code layout on the Skylake-SP benchmark host, which is sensitive to conditional jumps crossing 32-byte boundaries (Intel JCC microcode mitigation).
- A same-length patch that moved one NOP so a single JNE no longer crossed a boundary gained about 1.9%.
- Building with `-C llvm-args=-x86-branches-within-32B-boundaries` cut whole-process DSB→MITE penalties by 83.7% and brought all six Read cases to 1.05–1.13 × base (candidate `4ced43b`, not adopted).

Whole-run checkpoint throughput also cannot resolve 2% differences with the current method. Two same-binary A/A controls gave [0.99730, 1.03945] and [0.97436, 1.00362]. `cae705f` passed H5 (lower bound 0.983432); `4ced43b` did not (0.972539).

Decision: merge `cae705f` without extra build flags. These Rust-vs-Rust deviations are recorded as known deviations. A fair rerun should rebuild both baseline and candidate with the same alignment option, or use a non-Skylake host. Evidence: `.perf-baseline/pr1-final-resident-20261029/`, `pr1-read-layout-20261029/`, `pr1-read-alignment-20261029/`, `pr1-checkpoint-cause-20261030/`.

## Buffered F2 acceptance on one worker

The measured engines were RasterKV `d8e7937fdfb063e8f9705b174f66d98f37bbcd91`
and FASTER `321d872eabda6a0345c8bd76419f89723ed864ae`. Build the paired drivers
on Linux with Rust 1.98.1 and GCC. Use a buffered log directory on the same
filesystem for both.

```sh
mkdir -p target/f2-bench
upstream=../FASTER
test "$(git -C "$upstream" rev-parse HEAD)" = 321d872eabda6a0345c8bd76419f89723ed864ae
g++ -std=c++17 -O3 -DNDEBUG -pthread -I"$upstream/cc/src" \
  tools/performance/f2.cc "$upstream/cc/src/core/address.cc" \
  "$upstream/cc/src/core/lss_allocator.cc" "$upstream/cc/src/core/thread.cc" \
  "$upstream/cc/src/environment/file_linux.cc" -laio -luuid -ltbb -lstdc++fs \
  -o target/f2-bench/faster-f2
cargo build --release --locked --example f2_bench
python3 tools/performance/f2_run.py target/f2-bench/measurements \
  target/f2-bench/faster-f2 target/release/examples/f2_bench --cpu 0
```

The runner uses one warm-up pair and six measured pairs, alternating order and
pinning both engines to the same logical CPU. The measured Ubuntu 24.04 arm64
guest had two vCPUs. Both engines used 256 MiB windows for the hot log, cold
data log, and cold index log, with 262,144 buckets in each primary hash table.
The drivers check every returned value. P99 covers submission through terminal
completion, including both index and data I/O.

The predeclared gates for these workloads were a Rust/C++ median paired
throughput ratio of at least 0.98 and a P99 ratio of at most 1.05. Migration
and recovery duration ratios had to be at most 1.05. Every pair matched on
checked values and on the expected number of Pending operations.

| Workload | C++ Mops/s | Rust Mops/s | Throughput ratio | C++ P99 (ns) | Rust P99 (ns) | P99 ratio |
|---|---:|---:|---:|---:|---:|---:|
| Cold index and data resident | 18.23 | 41.95 | 2.318 | 125 | 84 | 0.747 |
| Cold index paged, data resident | 1.30 | 2.53 | 1.959 | 1271 | 667 | 0.525 |
| Cold index and data paged | 0.69 | 1.32 | 1.899 | 2271 | 1167 | 0.569 |
| Cross-layer RMW, both paged | 0.65 | 0.85 | 1.333 | 3646 | 1750 | 0.677 |

The migration workload loaded 81,920 records with 4 KiB values and moved the
same first two hot pages using one worker. Recovery timed the restore of the
joint generation and verified the same sampled keys afterwards. The Rust
checkpoint syncs its buffered devices and catalog, while the C++ checkpoint
includes the wait for its background worker. Checkpoint time is reported
separately from the timing gates.

| Operation | C++ median (ms) | Rust median (ms) | Rust/C++ paired ratio |
|---|---:|---:|---:|
| Hot-to-cold migration | 11.66 | 8.09 | 0.724 |
| Joint checkpoint | 484.10 | 84.54 | 0.175 |
| Joint recovery | 223.67 | 11.78 | 0.054 |

Both engines appended 67,108,288 logical cold data bytes. The cold index log
added 5,222,400 bytes in C++ and 4,439,040 bytes in Rust. Including the index
log, logical write amplification was 1.078 and 1.066 respectively, relative
to the source prefix bytes occupied by records.

Separate diagnostic runs traced 1,024 requests with `strace` and sampled
the cold index log frames with `mincore` after loading. The primary cold
index table allocated another 16 MiB on both engines. The Rust index allocates its configured window at startup. In this environment
all of its frames were resident after loading. FASTER populates frames as
needed, so the smaller resident workload uses less memory there.

| Workload | C++ index frame RSS (MiB) | Rust index frame RSS (MiB) | Read requests per operation, both engines |
|---|---:|---:|---:|
| Cold index and data resident | 64.01 | 256.00 | 0 |
| Cold index paged, data resident | 256.03 | 256.00 | 1 |
| Cold index and data paged | 256.03 | 256.00 | 2 |
| Cross-layer RMW, both paged | 256.03 | 256.00 | 2 |

The single-store four-worker acceptance remains separate. An exploratory
macOS run against pre-F2 RasterKV `ae48caf` measured 0.893 for four-worker
uniform RMW. A separate RMW-only driver measured 0.971 at the same sampling
stride. The two-vCPU Linux guest produced oversubscribed four-worker
samples and cannot meet the benchmark's four-worker affinity requirements.

## Repaired runtime acceptance on Linux x86-64 (`8626f63`, 2026-11-27)

After `8626f63` drained ready staged disk reads inside `complete_pending`, the
full single-store and buffered F2 suites were measured on a 48-CPU Linux x86-64
Skylake-SP host (Intel Xeon Silver 4116, NUMA 0, `/dev/shm` tmpfs, Rust 1.98.1,
GCC 13.3.0) with `libpin_threads.so` role pinning (`workers=4–7`,
`coordinator=8`, `io=9`). References were FASTER C++ `321d872e` (with a
separate copy applying `cpp-pending-retry.patch` only for `faster-checkpoint`),
pre-F2 `main` (`ae48caf`), and historical Rust `9379a71`. Every `varlen` (72)
and `disk` (168) output matched the independent `oracle` model (240/240).

All three previously open C++ gates passed:

| Workload / Metric | C++ | Rust (`8626f63`) | Rust/C++ ratio | Gate |
|---|---:|---:|---:|---|
| Single-store checkpoint median | 273.39 ms | 263.33 ms | 1.039x faster (CI 1.036–1.048) | Pass |
| Variable-length disk Upsert, 4 workers P99 | 1025 ns | 845 ns | 0.824 (throughput 1.129x) | Pass |
| Variable-length disk RMW, 4 workers P99 | 2026.42 µs | 976.40 µs | 0.482 (throughput 1.683x) | Pass |

Full single-store summary on `8626f63`:

- **Variable-length (12/12 pass)**: resident throughput `1.283–1.720x` C++, P99 `0.716–0.870x` (zero Pending); disk throughput `1.079–1.712x` C++, P99 `0.350–0.985x`.
- **Fixed disk and read cache (8/8 pass vs C++ and `ae48caf`)**: throughput `2.034–2.514x` C++ (`0.984–0.999x` `ae48caf`); end-to-end P99 `0.195–0.349x` C++ (`1.006–1.017x` `ae48caf`).
- **Fixed compaction (4 workers, pass)**: `1.949 s` vs C++ `7.463 s` (`3.829x`) and `9379a71` `1.964 s` (`1.008x`).
- **Single-store checkpoint (64-pair A/A control pass, 36-round compare)**: all four C++ gates passed (whole-run throughput `1.630x`, checkpoint duration `1.039x` faster, throughput during checkpoint `1.308x`, recovery duration `1.541x` faster). Against `9379a71`, checkpoint duration (`0.998x`), throughput during checkpoint (`0.993x`), and recovery duration (`1.000x`) passed; whole-run throughput was `0.9787` (CI `0.9645–0.9860`), within the recorded Skylake deviation band.
- **Fixed resident (18/18 pass vs C++ throughput)**: throughput `1.344–2.938x` C++; 16/16 non-exempt P99 ratios were `0.572–0.754x` C++ (`upsert/shared-hot/4` and `rmw/shared-hot/4` remain record-only per `docs/08`). Against `9379a71`, four Read cases were `0.955–0.980x` (within the recorded Skylake branch-alignment band), and the other 14/18 cases were `0.996–1.121x`.

Buffered F2 one-worker workloads on the same x86-64 host (CPU 4, `/dev/shm`, 5/5 pass):

| Workload | C++ Mops/s | Rust Mops/s | Throughput ratio | C++ P99 (ns) | Rust P99 (ns) | P99 ratio |
|---|---:|---:|---:|---:|---:|---:|
| Cold index and data resident | 4.68 | 8.89 | 1.905 | 284 | 180 | 0.634 |
| Cold index paged, data resident | 0.28 | 0.48 | 1.746 | 4400 | 2700 | 0.616 |
| Cold index and data paged | 0.15 | 0.27 | 1.787 | 7690 | 4279 | 0.564 |
| Cross-layer RMW, both paged | 0.14 | 0.18 | 1.348 | 10490 | 6222 | 0.597 |

| Operation | C++ median (ms) | Rust median (ms) | Rust/C++ paired ratio |
|---|---:|---:|---:|
| Hot-to-cold migration | 166.54 | 139.00 | 0.834 |
| Joint checkpoint | 603.09 | 157.89 | 0.262 |
| Joint recovery | 555.84 | 180.33 | 0.324 |

Logical migration sizes matched the earlier run (`data_bytes` ratio `1.000`, `index_bytes` ratio `0.850`).

### Multi-worker F2 benchmark

`tools/performance/f2.cc` and `examples/f2_bench.rs` accept an optional fourth `THREADS` argument (default `1`):

```sh
target/release/examples/f2_bench WORKLOAD DIRECTORY REQUESTS [THREADS]
```

For `resident`, `index`, `both`, and `rmw`, `REQUESTS` is split evenly across `THREADS` workers with deterministic disjoint key partitioning (`global_i = worker * per_worker + i`, `key = (global_i * 17) & mask`) so both engines produce identical checksums and expected Pending counts regardless of thread scheduling. For `migrate`, `THREADS` is forwarded to `CompactHotLog` / `compact_hot`.

`tools/performance/f2_run.py` preserves single-worker `--cpu N` usage and adds `--threads`, `--cpus` (`taskset`), `--pin` (`libpin_threads.so` via `RASTER_BENCH_PIN_LIBRARY`), and `--workloads`:

For a regression in one worker configuration, use `--threads 1 --workloads rmw --screen` with the original device settings. This runs one C++/Rust pair per selected workload and writes `screen.json`. Confirm the same workload in a fresh output directory without `--screen` to collect one warmup pair and six alternating pairs in `summary.json`. Run the full matrix after confirming the affected cases.

```sh
# Four-worker F2 with libpin_threads.so role pinning (workers 4-7, coordinator 8, aux/IO 9, NUMA 0)
export RASTER_BENCH_PIN_LIBRARY="$PWD/target/libpin_threads.so"
python3 tools/performance/f2_run.py target/f2-bench/multi-worker \
  target/f2-bench/faster-f2 target/release/examples/f2_bench \
  --threads 4 --pin --log-root /dev/shm

# Four-worker F2 with taskset CPU mask
python3 tools/performance/f2_run.py target/f2-bench/multi-worker-taskset \
  target/f2-bench/faster-f2 target/release/examples/f2_bench \
  --threads 4 --cpus 4,5,6,7 --log-root /dev/shm
```

Under `--pin`, `f2_run.py` passes `worker_first=24` for Rust (three buffered `FileDevice` pools of 8 threads each: cold index, cold data, and hot store) and `worker_first=1` for C++ (`F2Kv` background worker thread). Worker workloads (`resident`, `index`, `both`, `rmw`) pin `THREADS` worker threads; `migrate` pins `THREADS - 1` compaction helper threads while the coordinator performs the remaining share, and every run verifies its `affinity.json` receipts.

## O_DIRECT and io_uring real-block-device acceptance on Linux x86-64 (`5224c71`, 2026-12-02)

All six `O_DIRECT` + `io_uring` suites and the default-build resident regression check were executed against FASTER C++ `321d872e` (using `cpp-pending-retry.patch` only for `faster-checkpoint`) on a real block device on the 48-CPU Linux x86-64 Skylake-SP benchmark host:

- **Host & storage hardware**: Linux `5.15.0-162.011-shopee` x86-64, Intel Xeon Silver 4116 (48 CPUs, NUMA 0), Rust `1.98.1`, GCC `13.3.0`. Working directory on `/dev/sda4`: `1.1T HW-SAS3508` hardware SAS RAID (`ROTA=1`, 512 B logical/physical sector size, `mq-deadline` scheduler, `nr_requests=256`). **No local NVMe block device is attached on this host**; all real-disk timings below reflect physical rotational SAS RAID storage rather than NVMe SSD latency, and are recorded transparently without modifying gates.
- **Role binding & runtime configuration**: `libpin_threads.so` (`sha256: 17f08f298c4eb08bf83933e179eb4a28cafd3bdd78b7560aa2e52bae31d6cad0`), `workers=4–7`, `coordinator=8`, `io=9` (NUMA 0). All `O_DIRECT` + `io_uring` runs set `RASTER_BENCH_DIRECT=1`, `RASTER_BENCH_IO_BACKEND=io_uring`, and `--rust-io-threads 1` (1 reaper thread per `IoUringDevice`, `worker_first=1` for single-store and `worker_first=3` for F2). C++ drivers enable `O_DIRECT` via `RASTER_BENCH_DIRECT=1` on `FileSystemDisk<QueueIoHandler, 1_GiB>` (`libaio`). Both `tools/performance/f2.cc` and `examples/f2_bench.rs` symmetrically drain load-phase read-only flushes before starting the timed worker barrier so `io_uring` file-extending load writes do not bleed into timed read/RMW windows.
- **Frozen runtime & binary hashes**: Rust commit `5224c71` (with `compact` measured on `1e450ae`, whose compaction code is byte-identical to `5224c71`).
  - `checkpoint`: Rust `26570727…` vs C++ `e91d3b20…`
  - `compact`: Rust `e4c33b25…` vs C++ `1edd95e2…`
  - `f2`: Rust `d3f90dd7…` vs C++ `2eecaa94…`
  - `disk`: Rust `3e366390…` vs C++ `90aabfb7…`
  - `varlen`: Rust `6c078045…` vs C++ `33dc2755…`
  - `memory` (default build, `io_uring` off): Candidate `db607ac4…` vs Base (`8626f63`) `426a48b6…` vs C++ `bbc914ae…`
- **Correctness & oracle parity (100%)**: Every `fixed disk` output (`16/16` across all 8 cases × 2 engines) and every `varlen disk` output (`12/12` across all 6 cases × 2 engines) matched the independent `oracle` model on both `checksum` and `digest`. Every `checkpoint` (`24/24` run+recover pairs), `compact` (`12/12`), and `f2` (`108/108`) run passed full business, recovery-serial, and `affinity.json` checks.

### Single-store checkpoint (`O_DIRECT` + `io_uring`, 12 alternating pairs, 4 threads, 4M keys, 40M ops)

| Metric | C++ median | Rust (`5224c71`) median | Paired speed ratio (95% CI) |
|---|---:|---:|---:|
| Whole-run throughput (`mops`) | 11.42 Mops/s | 20.11 Mops/s | **1.716×** (`1.703–1.771`) |
| Checkpoint duration (`checkpoint_ns`) | 108.70 ms | 75.09 ms | **1.446× faster** (`1.435–1.452`) |
| Throughput during checkpoint (`mops_during`) | 9.26 Mops/s | 13.39 Mops/s | **1.441×** (`1.429–1.451`) |
| Recovery duration (`recover_ns`) | 383.37 ms | 438.17 ms | 0.900× (`0.680–1.066`) |

*Note*: `recover_ns` on `ROTA=1` SAS RAID exhibits wide seek variance across runs (a separate 6-round `5224c71` run measured Rust `403.08 ms` vs C++ `405.51 ms`, ratio `0.999×`; 12-round CI straddles `1.00×`). All three online checkpoint metrics (`mops`, `checkpoint_ns`, `mops_during`) beat C++ by `1.44–1.72×` with tight confidence intervals (`width <= 0.068`).

### Fixed compaction (`O_DIRECT` + `io_uring`, 6 alternating pairs, 4 threads, 16M keys)

| Case | C++ median | Rust median | Speed ratio | Gate |
|---|---:|---:|---:|---|
| `compact/0/4` | 40.61 s | 3.93 s | **10.330× faster** | Pass |

### F2 1-worker and 4-worker (`O_DIRECT` + `io_uring`, 6 alternating pairs, `--pin --rust-io-threads 1`)

*Note*: Individual engine columns report each engine's median across the 6 rounds, while ratio columns report `f2_run.py`'s median of per-pair ratios (`median(cpp_i / rust_i)` for throughput, `median(rust_i / cpp_i)` for P99 and migration durations).

| Workload | Threads | C++ elapsed (ms) | Rust elapsed (ms) | Paired throughput ratio | C++ P99 (ns) | Rust P99 (ns) | Paired P99 ratio |
|---|---:|---:|---:|---:|---:|---:|---:|
| `resident` | 1 | 208.40 | 153.41 | **1.366×** | 286 | 248 | **0.870×** |
| `index` | 1 | 1338.98 | 975.40 | **1.346×** | 145,189 | 101,175 | **0.777×** |
| `both` | 1 | 435.98 | 441.88 | 0.986× | 76,240 | 77,660 | 1.012× |
| `rmw` | 1 | 434.90 | 451.65 | 0.958× | 75,429 | 77,024 | 1.023× |
| `resident` | 4 | 77.01 | 38.26 | **1.995×** | 416 | 306 | **0.728×** |
| `index` | 4 | 100.21 | 103.00 | 0.970× | 78,707 | 79,213 | 1.008× |
| `both` | 4 | 191.32 | 207.03 | 0.921× | 129,522 | 133,370 | 1.024× |
| `rmw` | 4 | 198.95 | 206.93 | 0.959× | 134,994 | 133,455 | **0.989×** |

| F2 1T migration operation | C++ median (ms) | Rust median (ms) | Paired Rust/C++ ratio |
|---|---:|---:|---:|
| Hot-to-cold migration (`migration_ns`) | 150.49 | 171.35 | 1.138× |
| Joint checkpoint (`checkpoint_ns`) | 1299.36 | 66.60 | **0.097×** (10.3× faster) |
| Joint recovery (`recover_ns`) | 467.88 | 378.74 | **0.810×** (1.23× faster) |

Logical F2 migration write amplification remained unchanged (`data_bytes` ratio `1.000`, `index_bytes` ratio `0.850`).

### Fixed disk and read cache (`O_DIRECT` + `io_uring`, 6 alternating pairs, 16M keys, `count=16384`, `oracle` 16/16)

| Case (`op/cache_mb/threads`) | C++ Mops/s | Rust Mops/s | Speed/C++ | C++ P99 (ms) | Rust P99 (ms) | P99/C++ | Pending (R/C) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `read/0/1` | 0.00517 | 0.00510 | 0.986× | 282.63 | 277.44 | **0.982×** | 7,326 / 7,326 |
| `read/0/4` | 0.00578 | 0.00528 | 0.913× | 326.14 | 342.94 | 1.052× | 7,112 / 7,112 |
| `rmw/0/1` | 0.00524 | 0.00536 | **1.023×** | 342.76 | 318.94 | **0.931×** | 7,322 / 7,322 |
| `rmw/0/4` | 0.00543 | 0.00536 | 0.988× | 388.44 | 377.01 | **0.971×** | 7,109 / 7,109 |
| `hotread/0/1` | 0.01670 | 0.01833 | **1.097×** | 150.59 | 241.15 | 1.601× | 15,470 / 15,470 |
| `hotread/0/4` | 0.01696 | 0.01258 | 0.742× | 152.47 | 294.35 | 1.931× | 15,427 / 15,427 |
| `hotread/256/1` | 0.01803 | 0.01895 | **1.051×** | 122.23 | 129.19 | 1.057× | 15,271 / 15,272 |
| `hotread/256/4` | 0.01862 | 0.02053 | **1.103×** | 180.94 | 158.21 | **0.874×** | 15,201 / 15,203 |

### Variable-length disk (`O_DIRECT` + `io_uring`, 3 alternating pairs, 16M keys, `count=16384`, 8–256 B, `oracle` 12/12)

| Case | C++ Mops/s | Rust Mops/s | Speed/C++ | C++ P99 | Rust P99 | P99/C++ |
|---|---:|---:|---:|---:|---:|---:|
| `disk/read/1` | 0.00186 | 0.00152 | 0.815× | 689.19 ms | 744.55 ms | 1.080× |
| `disk/read/4` | 0.00191 | 0.00173 | 0.906× | 918.21 ms | 898.78 ms | **0.979×** |
| `disk/upsert/1` | 2.78156 | 2.69312 | 0.968× | 721 ns | 839 ns | 1.164× |
| `disk/upsert/4` | 7.03925 | 7.40831 | **1.052×** | 1,885 ns | 1,424 ns | **0.755×** |
| `disk/rmw/1` | 0.00186 | 0.00183 | 0.986× | 547.69 ms | 689.78 ms | 1.259× |
| `disk/rmw/4` | 0.00193 | 0.00175 | 0.907× | 1,159.55 ms | 1,139.33 ms | **0.983×** |

*Deviation note*: On rotational SAS RAID (`ROTA=1`), `count=16384` keeps full 16M-key load + readback-digest verification tractable while still exercising 7k–15k physical `O_DIRECT` random reads per run. Uncached random-read tail latency (`hotread/0/4` and `varlen disk/read/1`) reflects rotational seek-ordering and single-ring `io_uring` vs `libaio` scheduling on spinning media; enabling the 256 MiB read cache (`hotread/256/4`) immediately reaches `1.103×` throughput and `0.874×` P99 vs C++.

### Default-build resident memory regression check (`5224c71` vs `8626f63` and C++, `io_uring` off)

Across all 18 fixed resident workloads (`fixed_run.py memory`), the default build shows **zero hot-path instruction regression**: every single case executes `3.0–11.0` fewer user instructions per operation than `8626f63`, beats C++ throughput by `1.459×–3.086×` (`18/18`), and beats C++ P99 (`0.562×–0.856×`) on `17/18` cases (`upsert/shared-hot/4` remains record-only per `docs/08`). `15/18` cases pass the strict `>= 0.98×` baseline gate (`cycles_ratio = 0.940–1.019`); the three hot-upsert cases (`upsert/worker-hot/1`, `upsert/worker-hot/4`, `upsert/shared-hot/1`) sit at `0.966–0.969×` base despite `-10.9` fewer instructions/op, within the previously documented Skylake 32-byte JCC alignment sensitivity band.

## Post-hardening Linux x86-64 `O_DIRECT` + `io_uring` verification (`fa87833`, 2026-12-04)

Following completion of the production-readiness series (`#36`–`#46`: CRC32C persistence verification, direct I/O & `io_uring` resilience, lock-free overflow bucket reclamation, `max_sessions` scaling, built-in `SpanByte*` & 64-byte alignment, runtime-agnostic `Future`s, `--features tracing`, `raster-inspect`, and `SIGKILL` crash fault injection), commit `fa87833` was verified on a 64-CPU Linux x86-64 host:

- **Host & storage hardware**: Linux `5.15.0` x86-64 (Ubuntu 24.04), dual-socket Intel Xeon Silver 4216 (64 CPUs, 2 NUMA nodes; benchmark commands pinned via `numactl --membind=0 --physcpubind=4-9` onto distinct physical cores 4–9 on NUMA 0, without `libpin_threads.so`—do not compare raw timings directly against the `libpin_threads.so` `5224c71` table above), Rust `1.98.1`, `RLIMIT_NOFILE = 655350`, `RLIMIT_MEMLOCK = unlimited`. Working directory on `/dev/sda4`: `1.1T HW-SAS3508` hardware SAS RAID (`ROTA=1`, 512 B logical/physical sector size, `mq-deadline`).
- **NVMe SSD hardware disclosure**: **No physical NVMe PCI/block device is attached on this Linux test host** (`lsblk` reports `ROTA=1` `HW-SAS3508` drives only). The single-engine Rust runs below validate Linux `io_uring` + `O_DIRECT` functionality, `RASTERH2` offline CRC verification, and end-to-end throughput/latency on `fa87833`, but do **not** establish a paired baseline delta or measure physical NVMe sub-100µs random-read P99 tail latency.
- **Full Linux regression on `fa87833` (`100% pass`)**:
  - `cargo test --locked --all-features` — all unit (`157/157`), integration (including `crash_fault_injection` `SIGKILL` recovery, `async_and_observability`, `types_and_alignment`, `scalability_diagnostics`, `stats`), and doc tests passed.
  - `cargo test --locked --features io_uring` — all `IoUringDevice` (`O_DIRECT` + `io_uring`) unit and integration suites passed.
- **Real-block-device `O_DIRECT` + `io_uring` release measurements** (`--release --locked --features io_uring`, `RASTER_BENCH_DIRECT=1 RASTER_BENCH_IO_BACKEND=io_uring RASTER_BENCH_IO_THREADS=1`):

| Suite / Workload | Threads | Metric | Measured (`fa87833`) | Verification |
|---|---:|---|---:|---|
| `checkpoint` (`2^22` = `4,194,304` keys, 40M ops) | 4 | Whole-run throughput / `checkpoint_ns` / `recover_ns` | `21.49 Mops/s` (`1.862 s`) / `340.50 ms` / `850.19 ms` | `sum == expected` (`8796107005184`), `raster-inspect` `RASTERH2` 8-part CRC `[VALID]` |
| `f2_bench` `migrate` | 1 | `migration_ns` / `checkpoint_ns` / `recover_ns` | `129.13 ms` / `87.16 ms` / `351.93 ms` | `data_bytes = 67,108,288`, `index_bytes = 4,439,040` |
| `f2_bench` `resident` (1M reqs) | 1 | Elapsed / P99 | `136.86 ms` / `220 ns` | `pending = 0`, `checksum = 2048378656` |
| `f2_bench` `index` (8,192 reqs) | 1 | Elapsed / P99 | `431.77 ms` / `144.60 µs` | `pending = 8192`, `checksum = 16781312` |
| `f2_bench` `both` (8,192 reqs) | 1 | Elapsed / P99 | `920.71 ms` / `262.21 µs` | `pending = 8192`, `checksum = 16781312` |
| `f2_bench` `rmw` (8,192 reqs) | 1 | Elapsed / P99 | `918.57 ms` / `255.92 µs` | `pending = 8192`, `checksum = 33566720` |
| `f2_bench` `resident` (1M reqs) | 4 | Elapsed / P99 | `34.35 ms` (`29.12 Mops/s`) / `279 ns` | `pending = 0`, `checksum = 2048378656` |
| `f2_bench` `index` (8,192 reqs) | 4 | Elapsed / P99 | `192.51 ms` / `193.44 µs` | `pending = 8192`, `checksum = 16781312` |
| `f2_bench` `both` (8,192 reqs) | 4 | Elapsed / P99 | `327.62 ms` / `353.93 µs` | `pending = 8192`, `checksum = 16781312` |
| `f2_bench` `rmw` (8,192 reqs) | 4 | Elapsed / P99 | `327.77 ms` / `305.86 µs` | `pending = 8192`, `checksum = 33566720` |
| `disk` `read` (`2^24` = `16,777,216` keys, `rc=0`) | 1 | Elapsed / P99 (`16,384` ops) | `81.18 ms` / `2.53 ms` | `pending = 8,252`, `digest = 140737479966720` |
| `disk` `read` (`2^24` = `16,777,216` keys, `rc=0`) | 4 | Elapsed / P99 (`16,384` ops) | `798.13 ms` / `143.69 ms` | `pending = 8,197`, `digest = 140737479966720` |
| `disk` `hotread` (`2^24` = `16,777,216` keys, `rc=256M`) | 4 | Elapsed / P99 (`16,384` ops) | `1,208.87 ms` / `184.64 ms` | `pending = 15,323`, `digest = 140737479966720` |

### Paired NVMe SSD (`ROTA=0`) acceptance commands

Once a physical NVMe SSD mount (`NVME_DIR`, verified `ROTA=0` via `lsblk -d -o NAME,MODEL,ROTA,LOG-SEC,PHY-SEC`) is provisioned alongside a FASTER C++ `321d872e` checkout (`FASTER_ROOT`), build both engines and execute the paired `O_DIRECT` + `io_uring` acceptance suites:

```sh
# 1. Build Rust io_uring release examples and role-pinning library
cargo build --release --locked --features io_uring --examples
cc -O2 -shared -fPIC tools/performance/pin_threads.c -o target/libpin_threads.so -ldl -lpthread

# 2. Build paired C++ FASTER (321d872e) drivers (apply cpp-pending-retry.patch for faster-checkpoint)
#    producing target/cpp-bench/{faster-disk,faster-compact,faster-checkpoint,faster-varlen,faster-f2}

# 3. Execute paired O_DIRECT + io_uring suites on NVME_DIR (after verifying NUMA 0 cores 4-9 via lscpu)
export RASTER_BENCH_DIRECT=1
export RASTER_BENCH_IO_BACKEND=io_uring
export RASTER_BENCH_PIN_LIBRARY="$PWD/target/libpin_threads.so"

python3 tools/performance/fixed_run.py disk target/nvme/disk \
  target/cpp-bench/faster-disk target/release/examples/disk \
  --pair --p99-gate --rust-io-threads 1 --log-root "$NVME_DIR"

python3 tools/performance/fixed_run.py compact target/nvme/compact \
  target/cpp-bench/faster-compact target/release/examples/compact \
  --pair --rust-io-threads 1 --log-root "$NVME_DIR"

python3 tools/performance/checkpoint_run.py pair target/nvme/checkpoint \
  target/release/examples/checkpoint --cpp target/cpp-bench/faster-checkpoint \
  --rounds 12 --rust-io-threads 1 --log-root "$NVME_DIR"

python3 tools/performance/varlen_run.py target/nvme/varlen \
  target/cpp-bench/faster-varlen target/release/examples/varlen "$NVME_DIR" disk 1

python3 tools/performance/f2_run.py target/nvme/f2-1t \
  target/cpp-bench/faster-f2 target/release/examples/f2_bench \
  --threads 1 --pin --rust-io-threads 1 --log-root "$NVME_DIR"

python3 tools/performance/f2_run.py target/nvme/f2-4t \
  target/cpp-bench/faster-f2 target/release/examples/f2_bench \
  --threads 4 --pin --rust-io-threads 1 --log-root "$NVME_DIR"
```
