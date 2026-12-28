# Local HTTP import comparison

Use a quiet Linux host with CPUs 2–5 available and comparable, Docker Engine, GNU tar and patch, util-linux, procps, PostgreSQL client tools, Git, Python 3.11+, Bun 1.4.4 (extracted from the pinned Docker image if needed), Node 24 and the .NET SDK specified in global.json. The host must expose /proc/pressure, have over 10 GiB free disk and more than 8 GiB available RAM. Run one matrix at a time. Stop other CPU or disk intensive jobs first.

From the .NET project root, with the original repository next to it, run

```bash
export BENCH_DIR="$(mktemp -d)/comparison"
nice -n 12 bash scripts/benchmark/prepare.sh ../bulk-data-pipeline
TUNE=1 bash scripts/benchmark/matrix.sh
python3 scripts/benchmark/compare.py
```

The preparation script expects a new directory. It exports reference revision 9191414a17bbb63926b62f03bbabf151d395a073, installs its frozen dependencies, generates the same CSV files for all hosts and publishes Release builds. The baseline is reconstructed from this version of src with baseline.patch inside the scratch directory. Keep that patch paired with this source snapshot. The original checkout is read-only. The web UI is outside the test.

Each invocation of run.py creates a fresh local PostgreSQL 18.7 container and disposable upload directory. It binds random loopback ports, initializes the schema, starts one API and one worker on different CPUs, then performs a 10k warm-up. The database has two CPUs, a 2 GiB memory limit, 256 MiB shared memory, parallel gather disabled and synchronous commits. The runner normally truncates business data, restores .NET slots and issues CHECKPOINT before each case. The grow case deliberately preserves the preceding million rows. Queue metadata, process state and caches can persist across cases within one run. An interrupt triggers cleanup. If the machine loses power, check for a leftover bdp-bench container. Never supply an existing database.

The matrix rotates base (pre-optimization .NET), nest (original Bun/NestJS) and ef (updated .NET) across three trials. All measure 10k and 100k. Among those three, only trial 1 continues with mixed (5% invalid), invalid (80% invalid), pair (two disjoint 100k files with verified processing overlap) and 1m. Trials 4 and 5 repeat the full workload for ef and nest in opposite orders. This yields five clean measurements and three of every other case for the two primary implementations. The pre-change baseline has three clean measurements and a single run of each remaining case. Before trials 4 and 5, TUNE adds separate EF provider auto-prepare trials and an unprepared control with the same shorter lead-in to 1m. The prepared/full run repeats the entire trial 1 workload order. The prepared label uses the ef binaries and adds Max Auto Prepare=64 and Auto Prepare Min Usages=3 to the EF connection string. Default batch size is 1,000 records in all variants. To try another size use a separate prepared workspace and e.g. `ROWS_PER_BATCH=2000 python3 scripts/benchmark/run.py ef experiment 10k 100k`. Do not combine different sizes in a matched comparison.

Results append to measurements.jsonl. For a stopped trial, preserve the partial log separately and repeat the entire trial with a fresh stack. The comparator rejects duplicates, missing main cases, differing inputs, batch sizes or error export hashes. Warm-ups and tuning are outside main medians. The watchdog records recent host and process samples in monitor.json and stops on pressure. run.log contains only the latest stack logs.

- seconds measures wall time from starting HTTP upload through the first observed terminal summary. Polling every 50 ms introduces detection delay. rps counts all input rows, including rejected records.
- upload ends at the last HTTP 202. queue and processing use the earliest upload/start and latest finish from server timestamps. These intervals can overlap. The pair uses total rows over elapsed wall time.
- workerCPU is process CPU seconds. workerMiB is the highest sampled worker RSS during polling. It excludes API and PostgreSQL memory. summaryP95ms is the nearest-rank latency for requests made by this polling client.
- walBytes measures cluster WAL movement during the timed interval. reportSeconds measures a separate errors.csv GET. SHA-256 fingerprints cover inputs and exported CSV bytes. The runner checks terminal status, totals, successful/invalid/duplicate counts, attempt count, persisted customer/error counts and error line count. It does not hash every stored customer value.
- This compares complete services. NestJS uses its own BullMQ PostgreSQL queue and UNNEST writes. EF Core uses tracked inserts, lease checks and checkpoints. Use the results for this workload and hardware only.

## EF Core command and transaction profiling

Use a separate, fresh workspace for this matrix. Do not mix it with measurements from matrix.sh. It uses the same Linux CPU pins, matching reference revision, HTTP client, fixtures, database settings, and correctness checks.

```bash
export BENCH_DIR="$(mktemp -d)/comparison"
nice -n 12 bash scripts/benchmark/prepare.sh ../bulk-data-pipeline
bash scripts/benchmark/profile.sh
python3 scripts/benchmark/profile_summary.py
```

The three phases can also run separately, in order, with arguments `first`, `repeat` and `validate`. Keep their measurements in the same directory. The summary rejects duplicate measurements, missing primary workloads, settings mismatches and different CSV or error report hashes.

1. **Profile.** Start a fresh stack for each setting, warm it with 10k rows and time 10k then 100k. Keep the logical transaction at 1,000 rows to test the provider default and EF MaxBatchSize of 50 or 100. Then leave the provider at its default and change the logical transaction to 500, 2,000 or 4,000 rows. At 1,000 rows, additional exploratory trials switch off worker tiered compilation, enable statement preparation, or combine both.
2. **Repeat.** Run the six batching configurations twice more, changing order. Compare medians across three runs per setting. Each transaction p95 uses nearest rank within the run, then the summary takes the median across runs.
3. **Validate.** Disable profiling, rotate the original NestJS stack, the default EF worker and the candidate. The candidate uses 1,000 rows, no explicit EF command limit, a 64-entry automatic preparation cache per connection after three uses, and worker tiered compilation off. Each gets three clean 10k and 100k trials. The first trial also tests mixed, invalid, pair and 1m in order. Exclude warm-ups from throughput. Compare warm-ups separately because the worker can still be compiling when the first upload arrives.

For one profile in a separate prepared workspace, run

```bash
IMPORT_PROFILE=1 EF_MAX_BATCH_SIZE=100 ROWS_PER_BATCH=1000 \
  nice -n 12 python3 scripts/benchmark/run.py ef example 10k 100k
```

The harness maps ROWS_PER_BATCH to IMPORT_BATCH_SIZE. The provider option EF_MAX_BATCH_SIZE limits modification statements per EF batch. It does not change the transaction boundary. WORKER_TIERED=0 sets DOTNET_TieredCompilation only in the .NET worker. The prepared label configures both API and worker connections.

### Reading BATCH_PROFILE

Each line reports one logical batch, scoped to the async batch writer. No SQL text, parameter values, customer data or job identifiers are included. Disable this opt-in output for normal operation and for final timing comparisons.

- commands counts successful EF CommandExecuted events from the batch writer, including lease guards, duplicate checks and progress. writes is the subset sourced from SaveChanges. These are client command executions. A single command can contain many statements. Transaction begin and commit, worker polling and the independent heartbeat are outside this count.
- commandMs and writeMs sum durations reported by EF Core. A reader may still have results to consume when the execution event fires. These durations exclude parts of materialization and are not network packet counts or PostgreSQL server CPU time.
- TrackingMs measures ordering and AddRange. SaveMs measures time awaiting SaveChangesAsync. TransactionMs spans the final successful transaction from before begin through commit. totalMs spans validation through the end of the batch writer, including any retries. Parsing outside the writer is excluded. Intervals overlap. Do not add them.
- Attempts counts transaction attempts inside one batch writer call. failures counts EF CommandError events. Committed indicates a successful batch. The sample includes row count, so a short last batch or an early 2 MiB flush can be identified.

## Sustained imports and managed allocations

Use Python 3.11+, the prerequisites above and a separate directory. Expect several gigabytes of temporary database writes. The runner uses only the disposable local database. Keep the host quiet and run one stack at a time.

```bash
export BENCH_DIR="$(mktemp -d)/comparison"
nice -n 12 bash scripts/benchmark/prepare.sh ../bulk-data-pipeline
bash scripts/benchmark/sustained.sh
python3 scripts/benchmark/sustained_summary.py
```

To rerun a specific series, pass its name to sustained.sh. Keep partial attempts in a separate file outside measurements.jsonl. Restart the entire series after any interruption because the worker needs the same prior work. The summary rejects incomplete series, changed process IDs, duplicate runs, mismatched settings, changed inputs and mismatched persisted customer hashes.

### Uninstrumented timings

Each stack receives one untimed 10k import and then three timed uploads of the same million-row CSV. The application, worker, connection pools and PostgreSQL processes remain alive. The database resets business tables before each file to avoid duplicate keys. There is a 15-second settling interval after CHECKPOINT before files two and three. The reported warm rate is two million divided by the sum of the last two upload-to-terminal times. It excludes the reset, settling time and verification. This tests a long-lived worker against empty business tables. It does not test a continuously growing customer table or an always-full queue.

| Series | Host | Tiered compilation | Customer key in worker | Large-object threshold |
| --- | --- | --- | --- | --- |
| nest | Original Bun / NestJS | N/A | N/A | N/A |
| previous | .NET | Off | Generated ID | Runtime default |
| control | .NET | On | Generated ID | Runtime default |
| candidate | .NET | On | National ID | 1 MiB |

The candidate also defers the preflight query for existing IDs until an insert conflict has been confirmed after rollback. All .NET series use a 64-statement preparation cache per connection after three uses, 1,000 rows per transaction and the default EF command limit. Timing runs disable diagnostic output and PostgreSQL statement instrumentation. After the final timed upload, the harness checks positive customer IDs and streams all eight customer business fields in national-ID order from psql into SHA-256. Surrogate keys and per-upload UUIDs are intentionally excluded. Only the digest is saved.

### Diagnostic runs

- baseline-profile, insert-profile, loh-profile and combined-profile each use a fresh .NET stack with tiered compilation enabled. They measure the control, the worker mapping alone, the GC setting alone and the complete candidate including optimistic inserts. Each has a 10k warm-up then one 1M import. The optimistic insert effect is not isolated. The worker emits BATCH_PROFILE lines, plus an IMPORT_PROFILE line per processing attempt with allocation, collection and pause counters. These runs are separate from throughput measurements.
- TrackingBytes is thread-local because ordering and AddRange are synchronous. SaveBytes and writerBytes use process-wide counters across async continuations. The import window includes CSV processing, EF work and concurrent worker overhead such as the heartbeat. Only interpret allocations with one active import. With multiple slots busy, intervals overlap. The values represent bytes allocated over time, not live objects. The GC heap sample is from the last collection. Timings overlap, and a GC pause can occur within SaveChangesAsync.
- pg-nest and pg-ef enable pg_stat_statements only on a separate temporary PostgreSQL server for each host. They reset the counters before each file and capture the number of customer insert executions, affected rows and combined PostgreSQL execution time on 100k clean rows. This extra instrumentation changes timing. The server calls are different from EF command events and network round trips. SQL text and parameter values are excluded from the result file. The diagnostic SQL lives only in the external Python harness.

## Growing tables and SaveChangesAsync

Use a fresh BENCH_DIR and the preparation command above. Then run

```bash
bash scripts/benchmark/growing.sh
python3 scripts/benchmark/growing_summary.py
```

Use a trial name to run just one stack, for example `bash scripts/benchmark/growing.sh set1`. Each stack gets the same 10k warm-up, reset and checkpoint. The first measured upload inserts one million customers. The second appends another million with a one-million offset, without a reset or a forced checkpoint. Counts, status and attempts are checked outside the timer. The count query can warm pages. A final SHA-256 covers the eight business fields ordered by national ID, excluding independent import IDs and surrogate keys. The summary rejects mismatched inputs, changed worker PIDs within a pair and mismatched output digests. Use a fresh output file if repeating a trial.

The timing series use the original NestJS default unnest path, the earlier .NET sustained settings and the same settings with IMPORT_SET_BASED=1. Both .NET variants use automatic preparation, tiered compilation, the 1 MiB large-object threshold, optimistic inserts and the worker insert model. The second pass reverses the order. Throughput is total rows divided by summed HTTP wall time. Results cover clean ordered files. The second upload changes both table size and worker warmth. To isolate table size alone would require controlling caches, JIT and file order. The optional set-check trial exercises mixed, invalid and concurrent inputs.

Diagnostic stacks run separately from timing.

- row-profile and set-profile capture one million rows with EF events and pg_stat_statements.track=all. The filter counts executions against customers, including the nested INSERT in the trigger. It excludes the outer view command. Compare calls to the number of EF write commands.
- beforeFirstCommandBytes measures the interval from entry into the save window until EF emits the first CommandExecuting. inCommandBytes sums CommandExecuting through CommandExecuted or CommandError. otherSaveBytes includes result consumption, preparation between commands, cleanup and instrumentation overhead. These process counters include concurrent worker tasks. Do not interpret the intervals as ownership by a particular library.
- row-ticks and set-ticks enable IMPORT_PROFILE=1 and IMPORT_ALLOCATIONS=1 on separate 100k uploads. The worker logs GC allocation tick type names and UTC timestamps. The harness joins event timestamps to save windows, since runtime events arrive asynchronously. Counts are sampled events, not exact object counts or attributed bytes. Samples may be lost or cross timing boundaries. Never use these runs for throughput. Disable both flags after profiling.

### Local results from 28 December 2026

| Writer | First million | Second million | Aggregate rows/s |
| --- | ---: | ---: | ---: |
| Tuned EF per customer | 47.38 s | 31.73 s | 25,281 |
| NestJS on Bun | 21.60 s | 20.96 s | 46,989 |
| EF batch view | 19.34 s | 17.59 s | 54,160 |

These are two complete pairs per writer on a shared host. One interrupted pair each for NestJS and the EF view was rerun after I/O pressure subsided. All six final payload digests matched. On separate million-row diagnostic runs, save intervals allocated 11.82 GB for the per-customer writer and 25.53 MB for the batch view. Both emitted 1,000 EF write commands. PostgreSQL executed 1,000,000 versus 1,000 customer inserts. These clean-data results do not establish duplicate-heavy performance.

## Duplicate loads, random keys and worker recovery

Use a **new directory** for this experiment. Reserve at least 32 GiB on both the benchmark and Docker filesystems before starting the growing-table phase. The previous matrices measure different builds or settings. Their numbers belong to separate comparisons.

```bash
export BENCH_DIR="$(mktemp -d)/comparison"
nice -n 12 bash scripts/benchmark/prepare.sh ../bulk-data-pipeline
nice -n 12 python3 scripts/benchmark/workload_inputs.py
bash scripts/benchmark/workloads.sh
bash scripts/benchmark/diagnose_writes.sh
python3 scripts/benchmark/workload_summary.py --diagnostics >"$BENCH_DIR/summary.json"
```

Run the offline checks with `python3 -m unittest discover -s scripts/benchmark`. They cover streamed HTTP body lengths and hashes, processing overlap during a slot handoff and pressure detection.

Run with Python assertions enabled. The harness requires Linux, `flock` and `ionice` in addition to the tools at the beginning of this guide. It creates fresh, local, disposable PostgreSQL instances and never connects to an application database. All sample IDs and payloads are synthetic. Keep the machine quiet. The script runs one stack at a time and monitors CPU, available RAM, swap activity and memory and I/O pressure. It retains recent samples in `monitor.json`. A guard interruption invalidates that whole series. Wait for pressure to clear before resuming.

The watchdog samples every five seconds. It pauses between cases or seed chunks when the system is busy. Synchronous WAL writes can raise host I/O pressure while only PostgreSQL is waiting. For elevated readings, the watchdog checks the user and database cgroups and the busiest physical disk. It allows an ongoing measurement to finish at elevated pressure only when the desktop is quiet, PostgreSQL accounts for the stalls and device busy time is below 35%. Missing evidence triggers the conservative guard. A desktop stall, severe host pressure or disk saturation stops the series regardless of its progress. This monitoring does not change database durability, flush caches or pause a timed upload.

Pass phase names to `workloads.sh` to queue selected phases, for example `bash scripts/benchmark/workloads.sh concurrent recovery`. Repeating a phase skips finished JSON files. An interrupted series is moved to `trials/interrupted` and run again with a new stack. Keep the binaries, fixtures, reference commit, experiment code and settings fixed across a resumed series. Start a fresh directory if they change. Keep `*.partial` and interrupted data out of comparisons. The summary without `--diagnostics` requires every workload phase and omits the separate parser and statement experiments.

### Timing and controls

- Pin the API to CPU 2, worker to CPU 3 and PostgreSQL to CPUs 4–5. The worker process may have two active imports. The PostgreSQL 18.7 container has a 2 GiB limit, synchronous commit and fsync enabled, and no parallel gather. Both services use 1,000-row logical batches. The .NET worker runs a Release build with tiered compilation, a 1 MiB large-object threshold and EF provider auto-prepare configured for 64 statements after three uses. The reference is the archived Bun 1.4.4 build at `9191414a17bbb63926b62f03bbabf151d395a073`.
- Generate deterministic fixtures from the reference CSV generator with shuffle seed 271828. Record SHA-256 for each file. The input generator permutes whole rows for the ordered vs shuffled comparison. Only the spread and in-file-repeat fixtures replace national IDs. Shared keys across concurrent files have identical payloads.
- Warm each stack with 10,000 rows, or 100,000 for the large-table series. The cold phase explicitly replaces the worker. Fresh cases truncate business data, restore worker slots and issue a checkpoint outside the timer. Business data accumulates during the scale phase. Queue implementation and persistent process caches belong to each service.
- Measure wall time from the HTTP upload request to the first observed terminal summary for every file. Status polling uses a 50 ms delay. The eight-file client uses two upload threads and streams multipart bodies with a fixed Content-Length. The timer includes the upload, queueing and polling, and excludes data generation, seeding, verification, error exports and process startup. Import-time rates count all input rows, including rejects. Report mean duration, the range of complete runs and total records divided by total elapsed time. A recovery run includes lease expiry and replacement time, so compare it separately.
- Worker CPU seconds and peak sampled worker RSS exclude the API, database and client. RSS sampling starts after the uploads. The status p95 uses the polling client's request latencies. Database counters are read after a short statistics-publication delay. WAL is a cluster insert-position delta and can include incidental queue activity. Index block reads are misses in PostgreSQL shared buffers. The OS may satisfy them from cache. Heap and index sizes use bytes. The hit fraction is hits divided by hits plus reads over the measurement interval.

### Workload phases

| Phase | Input and repetitions | Question |
| --- | --- | --- |
| `mix` | Two series per engine. Shuffled 100k with 0, 10, 50, 90 and 100% of keys already stored. Separate 90% in-file duplicates, 5% invalid and 80% invalid files. | How do duplicate checks and error writes behave under different rejection rates? |
| `million` | Two series each for NestJS and all three batched EF strategies. One million ordered and shuffled rows on empty tables, then 90% and 100% already present. Reverse the clean-file order for the repeat. | Does the clean result hold with a million randomly ordered keys and large error reports? |
| `aligned` | Two series each for NestJS and optimistic .NET. Shuffled million, 90% existing in 100k and 80% invalid in 100k. | How much does the comparison change when the two business tables have the same check constraints and indexes? |
| `cold` | For each stack, two independent worker restarts. Send a shuffled million to a new worker and repeat after clearing business data in that same worker. | How much does first-use initialization affect throughput? The API and database stay running. System caches are never cleared. |
| `concurrent` | Two series each for NestJS and all three batched EF strategies. Eight queued 250k files with two processing slots. Four pairs each share 125k keys, with 125k private keys per file. | Can the worker save 1.5M distinct customers and exactly 500k duplicates with overlapping imports and no deadlocks? |
| `recovery` | One eight-file run for NestJS and one per batched EF strategy. Kill only the owned worker after both active jobs have committed at least 1,000 rows. Verify durable progress and start a replacement with the normal lease settings. | Do the interrupted jobs resume on attempt two while all six other files complete on attempt one? |
| `scale` | One accumulating series per stack. Seed in 50k chunks, analyze and verify 5M, 10M and 20M starting rows. Add one million shuffled keys between existing keys at each step. End at 21M. | How do throughput, WAL, national-ID index size and cache behavior change as the table grows? |
| `profile` | One separate instrumented mix series per EF variant. | How many allocations, saves, retries and failed EF commands accompany each workload? |

The eight-file contention, worker-loss and growing-table phases set `shared_buffers=768MB` and `max_wal_size=2GB` on **both** stacks. This gives active pages more room inside the existing 2 GiB limit and reduces checkpoint pressure. The harness checks the effective values before uploading. Fsync and synchronous commit stay enabled. Compare engines within a phase. The smaller workloads use the image defaults.

By default, PostgreSQL storage uses a private Docker volume. On this workstation the three disk-heavy phases above used `export BENCH_STORAGE=btrfs-nocow` before `workloads.sh`. To replicate that storage choice use a non-root account, a local Btrfs benchmark directory and `findmnt`, `chattr` and `lsattr`. The harness sets the no-copy-on-write attribute on **one newly created, empty, disposable subdirectory** per stack. It mounts that directory at the PostgreSQL data root and runs the database under the caller's UID. The directory is removed after the container stops. Fsync, synchronous commits, WAL initialization and WAL recycling stay enabled. All other workloads retain Docker volume storage. Keep this setting identical for both implementations. The validator rejects mixed storage modes within the three phases.

The ordinary phases retain each project's migrations. The reference has additional format and payload checks. The EF schema has an additional customer import-ID index. In `aligned`, only the disposable EF database changes. The harness migrates a second disposable reference database, copies customer and error checks, removes the extra index and verifies catalog definitions for all checks and indexes on both tables. It leaves each application's queue, lease logic, foreign keys, API and SQL generation in place. Matching those definitions controls one source of variation. It does not isolate a programming language or runtime.

Scale seeding uses synthetic completed imports and evenly spaced national IDs. The first step seeds 5M rows. After each measured million, add another 4M and then 9M synthetic rows to reach the next starting size. Spread the three shuffled million-row inputs over the previous key range with separate offsets so none collide. IDs for new customers are distinct from the existing rows. The harness checks both the starting totals and the final 21M. The payload digest covers the new rows at each step.

### EF variants and diagnosis

`optimistic`, `preflight` and `returning` use the matching worker duplicate strategy with both batch views enabled. `row-errors` keeps the optimistic strategy and set-based customers but sends one tracked entity per rejected row to EF. It is the error-writer control. The labels identify starting strategies. A verified uniqueness conflict can move a set-based import from optimistic to preflight, then from preflight to returning on a genuine race. Only that import attempt changes strategy. The reference uses its existing database statements and queue.

The `profile` phase and `diagnose_writes.sh` stay out of uninstrumented rates. The latter reconstructs only the previous parser, validator and column permutation in a temporary source copy using `previous-parser.patch`. The same worker persistence code and options process one million clean rows, 80% invalid and 5% invalid files. Two more runs enable `pg_stat_statements.track=all` so nested trigger statements are counted. They compare individual and batched error writes independently of parser changes.

`readBytes` and `readMs` cover synchronous record decoding and reordering between batch saves. Validation and classification are measured separately with current-thread counters. `allocatedBytes` and `SaveBytes` use process-wide totals across async continuations. Other worker activity and profiling overhead can enter those totals. Use one active import for diagnostics. These are cumulative allocations and elapsed intervals. They are distinct from peak resident memory. A single EF command can contain many SQL statements. Count PostgreSQL insert calls separately.

All completed series must match row counts, batch and mode settings, attempts, input hashes and digests of the eight stored business fields. Error checks include category, reason codes, payload and, for a single file, record and line numbers plus the exact exported CSV. In a race either file can win a key, so the check compares the rejected payload multiset across files. A 100% duplicate file must end with `CSV_NO_SUCCESSFUL_RECORDS`. No-success imports are expected outcomes for that case. An unexpected status, a deadlock, a missing measurement, a mismatched digest or a leaked .NET worker slot fails the experiment.

> **Interpreting recovery time.** A 60-second lease does not guarantee progress at exactly 60 seconds. The .NET worker reclaims a job by the expired slot’s import ID. In the pinned NestJS dependency, BullMQ 6.7.10, the PostgreSQL backend checks for stalled jobs in two phases. Its `move_stalled_jobs_to_wait` gives a reclaimed job a fresh sequence number. `move_to_active` orders by priority and sequence, so a waiting job can run first. Compare the two interrupted files’ resume delays with the six unaffected files’ queue times. The resume delay includes scheduling, the first new commit and polling latency.

### Offline report

Generate a self-contained HTML report plus the checked JSON from the same benchmark directory.

```bash
python3 scripts/benchmark/workload_report.py "$BENCH_DIR/report"
```

Open `report/workloads.html` in a browser. The report embeds all accepted workload trials and the isolated diagnostic summaries. No external services are required. Select a workload and metric to compare implementations. The diagnostic selector shows allocations, EF command counts and retries by error mix. Use `--note "…"` for a machine-specific observation or a record of excluded trials. The full diagnostic batch records stay under each experiment's `measurements.jsonl`. When rerunning the diagnostic script with an unchanged build, completed runs are skipped. A failed publish requires a fresh scratch copy of the previous parser.

The million-row error download is hashed as it streams to bound client memory. Its separate export timer includes this incremental hashing. Smaller downloads are hashed after the export timer. Never add report time to import throughput unless the scenario explicitly includes downloading a report.
