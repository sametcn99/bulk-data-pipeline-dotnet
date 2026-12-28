# Bulk Data Pipeline for .NET

An independent ASP.NET Core 10 and EF Core 10 implementation of [bulk-data-pipeline at 9191414](https://github.com/sametcn99/bulk-data-pipeline/tree/9191414a17bbb63926b62f03bbabf151d395a073). The API and worker use separate processes. PostgreSQL 18.7 stores imports, customers, row errors and two worker leases. The React client and CSV fixtures come from the reference project.

## Run the local demo

Use the .NET 10.0.4xx SDK, Bun 1.4, Node 24 and Docker Compose on Linux. Build the UI and publish the two hosts before starting Compose. Only the loopback API port is exposed. Use synthetic data. The app retains source files and rejected values.

From the repository root in Bash, choose a long alphanumeric database password and a demo password at the hidden prompts. Keep the database password consistent when restarting against the same volume. The demo username defaults to demo.

```bash
bash scripts/publish.sh
read -rsp "Database password: " POSTGRES_PASSWORD && echo
read -rsp "Demo password: " DEMO_AUTH_PASSWORD && echo
export POSTGRES_PASSWORD DEMO_AUTH_PASSWORD
docker compose up -d
docker compose ps
```

Visit [the UI](http://127.0.0.1:3001/) and upload `samples/invalid/partial-import.csv`. On an empty database you should see one saved customer, one duplicate and one missing email. Download the report from the import details page. Re-uploading the same file creates a new import. Previously saved National IDs count as duplicates across all imports.

The one-shot migration service exits after applying EF migrations. A new database can log a missing migration-history table on the initial probe. Check the migration exit code and API health. To stop, run `docker compose down` in the same shell. Volumes persist. Rebuild after changes with the stack stopped, then start it again.

## HTTP

The protected [Scalar reference](http://127.0.0.1:3001/api/docs) renders the checked-in OpenAPI 3.1 contract at `/api/openapi.json`. The contract was exported from the original API. Update it with route changes and run the comparison suite.

GET and HEAD on `/api/health` are public. Other routes use demo Basic authentication.

| Request | Result |
| --- | --- |
| POST /api/imports | One multipart field named file. Returns 202, id and Location after registration |
| GET /api/imports | Latest first, with optional limit and UUID cursor |
| GET /api/imports/{id} | Status, counts, timing and failure metadata |
| GET /api/imports/{id}/errors | Ordered errors with optional limit and record cursor |
| GET /api/imports/{id}/errors.csv | Terminal report, or 409 while active |

The file limit is 512 MiB. The Linux worker accepts up to 1,000,000 data records and 16,384 bytes per record. A failure can leave earlier batches committed. The header is logical record 1. Line numbers count physical source lines, including quoted newlines.

## Implementation

- Core implements streaming CSV framing, strict UTF-8 decoding, field validation and model types.
- Infrastructure owns PipelineDbContext, PostgreSQL provider registration and migrations. Application queries and updates use EF Core exclusively.
- Api uses ImportsController and ImportErrorsController, streaming multipart storage, authenticated static files and paginated error export.
- ImportWorker schedules work. LeaseStore manages ownership and terminal updates, ImportProcessor reads each source, and BatchWriter saves records and checkpoints. The worker polls two slots, with 60-second leases, 15-second renewal and three attempts. Each batch uses a short-lived context and one transaction for inserts, errors, counters and checkpoint. Default boundaries are 1,000 records or 2 MiB. Checkpoint data includes column order, byte position, source line, logical record, and Linux statx identity (device, inode, size, mtime and ctime). Checkpoints from the earlier size/mtime-only prototype cannot be authenticated and fail closed with IMPORT_FILE_CHANGED. Drain any unfinished imports before upgrading.
- Web owns its browser contracts. Vite proxies API requests to port 3001 by default.

## Verification

The black-box test starts a private PostgreSQL container with a random loopback port and disposable credentials. It clears its own labelled test database before each sample. It requires Docker, Python 3, Bash, OpenSSL, curl, psql and pg_isready. The extra race test uploads the same clean file twice concurrently and checks the total saved and duplicate counts.

```bash
dotnet build -m:1
dotnet test --no-build -m:1
bash scripts/smoke.sh
(cd web && bun install --frozen-lockfile && bun run vitest run --maxWorkers=1)
```

Optional reference check with an adjacent compiled NestJS checkout and its dependencies installed: run `bash scripts/smoke.sh reference`. The normal .NET test is independent of that checkout. The original nine cases in samples/expectations.json were validated against both running stacks.

After a Debug build and tool restore, run `bash scripts/check-batch-migrations.sh` to apply, reverse and reapply the error and conflict view migrations on a new private database. The test verifies that existing customer and error records survive.

To work on migrations, run `dotnet tool restore`, then `dotnet ef migrations list --no-connect -p src/BulkDataPipeline.Infrastructure`.

## Recovery and browser checks

Run from the root after a Debug build. The recovery scripts use disposable PostgreSQL instances, test-only triggers and Linux process signals. They never signal an existing worker.

```bash
bash scripts/smoke.sh recovery
RECOVERY_CASE=stale bash scripts/smoke.sh recovery
RECOVERY_CASE=failure bash scripts/smoke.sh recovery
RECOVERY_REAL_LOCK=1 bash scripts/smoke.sh recovery
```

The default test interrupts two active imports during their second transactions while a third waits. It checks the committed prefix, original start time, exact error positions and replacement of one source with an identical file under a different inode. The stale case suspends an owner past expiry with another worker running. The failure case rejects checkpoint updates and verifies transaction rollback and bounded retries. Tests use a five-second lease by default. The full test waits through a 60-second lease. The production default is 60 seconds with renewal every quarter lease.

For the Chromium check, run `bash scripts/publish.sh`, install the browser with `(cd web && bun run playwright install chromium)`, then run `bash scripts/browser.sh`. It starts an isolated Compose project, tests a real upload and report and checks Scalar before removing its own volumes.

GitHub Actions runs build, migration drift, unit and integration checks. Manual dispatch also exercises the default 60-second lease.

## Performance

The [matched benchmark](scripts/benchmark/README.md) runs both APIs and workers against isolated PostgreSQL instances using identical input bytes, CPU assignments, batch size, warm-up and status polling. It includes the original .NET build for comparison, plus an optional automatic statement preparation experiment. The worker reads CSV in 64 KiB blocks, tracks consumed byte offsets for recovery, skips column remapping when the header is canonical, and uses pooled contexts with insert-only change tracking for batch saves. All application database access stays in EF Core.

The worker setting `IMPORT_BATCH_SIZE` accepts 1–4,000 records. The default is 1,000 and the 2 MiB flush threshold still applies. Compose also accepts `DB_MAX_AUTO_PREPARE=64` for the benchmark tuning profile. The default of 0 disables automatic preparation. This setting applies to database connections in both hosts. It can increase server memory per connection. Compare your representative data, overlap and connection limits before enabling it.

### EF Core profiling and optional throughput settings

The [command profiling matrix](scripts/benchmark/README.md#ef-core-command-and-transaction-profiling) separates the number of rows per checkpoint from the number of modifications EF groups in each command. Run it in its own benchmark directory. Use the following settings after publishing and configuring the demo.

| Setting | Default | Purpose |
| --- | --- | --- |
| IMPORT_PROFILE | 0 | Set to 1 for one BATCH_PROFILE JSON line per logical batch on worker stdout. |
| EF_MAX_BATCH_SIZE | Unset | Optional EF command batch limit of 1–4,000. Leave unset for provider defaults. |
| IMPORT_BATCH_SIZE | 1000 | Logical rows per transaction and recovery checkpoint, subject to the existing byte threshold. |
| WORKER_TIERED | 1 | Compose maps 0 to DOTNET_TieredCompilation=0 in the worker only. |
| DB_MAX_AUTO_PREPARE | 0 | Compose sets the statement cache limit per connection in both hosts, with a preparation threshold of three uses. |

To reproduce the original short-run tuning experiment, leave the command limit unset and the logical size at 1,000. In the shell where the demo credentials are set, run

```bash
WORKER_TIERED=0 DB_MAX_AUTO_PREPARE=64 docker compose up -d
```

With direct process launches, set DOTNET_TieredCompilation=0 on the worker and append `Max Auto Prepare=64;Auto Prepare Min Usages=3` to both EF connection strings. The settings can shift CPU work to startup and increase database memory per connection. The default remains unchanged. To restore defaults, remove the overrides and rerun Compose. No migration is required.

For a short diagnostic session, set IMPORT_PROFILE=1 when starting the worker, then inspect worker output with `docker compose logs worker | grep BATCH_PROFILE`. Avoid enabling profiling for steady-state performance comparisons. The profile contains aggregate measurements only. The [field guide](scripts/benchmark/README.md#reading-batch_profile) explains what each timer covers.

### Sustained throughput experiment

For long-lived workers processing mostly new customers, the optional [sustained matrix](scripts/benchmark/README.md#sustained-imports-and-managed-allocations) compares three successive million-row uploads in the same process. After publishing the current binaries and configuring the demo credentials, apply the measured profile with

```bash
DB_MAX_AUTO_PREPARE=64 docker compose -f compose.yaml -f compose.sustained.yaml up -d
```

Use the same pair of files for subsequent Compose commands. To restore defaults, run `docker compose -f compose.yaml up -d` without the overrides.

- The worker uses tiered compilation, a 1 MiB large object threshold (hexadecimal 100000 in DOTNET_GCLOHThreshold) and 1,000-row transactions. This changes GC behavior and can affect peak memory.
- IMPORT_INSERT_MODEL=1 keys tracked customers by their existing unique, required national ID. PostgreSQL still generates numeric IDs. The insert-only worker skips retrieving them. The API and migrations retain the original mapping. Do not use this mapping to read customer IDs or update customers.
- IMPORT_OPTIMISTIC_INSERTS=1 skips the initial customer lookup for each clean batch. In-file duplicate handling and the database unique constraint remain active. A confirmed collision triggers rollback, reclassification and preflight checks for the rest of that import attempt. A conflicting insert can generate a database error log and consume sequence numbers. Keep the ordinary preflight for duplicate-heavy data.
- IMPORT_PROFILE=1 emits process allocation counters. Run one import at a time when measuring. Timing and allocation experiments are separate.

The sustained profile by itself requires no migration. The batch profiles below require EF migrations. Application database access uses EF Core. External benchmark SQL runs only in the harness's disposable database.

## Optional set-based customer writes

Apply the current migrations, including CustomerBatchView and CustomerConflictView, before starting a worker with IMPORT_SET_BASED=1. The standard migration step creates an empty PostgreSQL view, an invoker-rights trigger function and an INSTEAD OF INSERT trigger. For separate worker and migration roles, also apply the view grants in the table below. The worker needs the conflict view even when it starts in preflight or optimistic mode.

```bash
IMPORT_SET_BASED=1 DB_MAX_AUTO_PREPARE=64 docker compose -f compose.yaml -f compose.sustained.yaml up -d
```

The flag defaults to 0. It selects the worker insert model even without IMPORT_INSERT_MODEL. It works with preflight or optimistic duplicate detection. The worker adds one EF entity containing eight typed arrays and the import ID per nonempty group of winners. With only the customer flag enabled, SaveChangesAsync writes this projection and ordinary error entities within the existing checkpoint transaction. The migration defines the PostgreSQL INSERT SELECT FROM unnest operation. No staging rows persist. Customer constraints, generated IDs and rollback still apply. The function checks column lengths, the 4,000-row maximum and the actual insert count. PostgreSQL-specific schema logic now needs to evolve with the customer columns.

For fallback remove IMPORT_SET_BASED or set it to 0 and recreate workers. The view can stay in place. Stop all set-based writers before downgrading the migration. For workloads with existing keys, see the duplicate modes below.

See [growing-table benchmarks](scripts/benchmark/README.md#growing-tables-and-savechangesasync) for the paired clean imports and allocation sampling. IMPORT_ALLOCATIONS=1 requires IMPORT_PROFILE=1 and emits runtime type names and timestamps. Use only on an isolated diagnostic worker.

## Batched errors and concurrent imports

After publishing and setting the demo credentials, use the batch profile with one of the three duplicate modes. The migration service must complete before the new worker starts. The example selects the preflight strategy.

```bash
DB_MAX_AUTO_PREPARE=64 IMPORT_DUPLICATE_MODE=preflight \
  docker compose -f compose.yaml -f compose.batched.yaml up -d
```

The overlay enables `IMPORT_SET_BASED=1` and `IMPORT_SET_BASED_ERRORS=1`. It uses 1,000 rows per checkpoint, the provider's default EF command limit, tiered compilation and a 1 MiB large-object threshold. The base Compose file keeps both batching options off. `IMPORT_SET_BASED_ERRORS=1` requires the customer batch model. Use `IMPORT_DUPLICATE_MODE` to choose a strategy. Outside the overlay, an unset mode honors the earlier `IMPORT_OPTIMISTIC_INSERTS` setting.

| Mode | How a valid key is classified | Trade-off |
| --- | --- | --- |
| `preflight` | Query existing IDs once per batch and insert the remaining candidates. If another writer wins a key after the query, roll back and switch to returning mode. | Avoids expected uniqueness errors on repeat imports. A clean batch pays for the lookup. |
| `optimistic` | Start without the lookup. On a confirmed collision, roll back and use preflight. A later preflight race switches this attempt to returning mode. | Useful for mostly new keys. A rejected batch can consume sequence values and produce a database error log. |
| `returning` | The migration uses `ON CONFLICT (national_id) DO NOTHING` and returns skipped keys through an EF-generated property. Save any errors in the same transaction. | Requires the customer batch model. Avoids a failed insert when writers compete. Adds conflict reconciliation and a second save for mixed batches. |

The strategy belongs to one import attempt. Each attempt starts from the configured mode. A confirmed conflict from an optimistic insert first enables preflight. When the lookup itself loses a race, the set-based worker switches to atomic conflict handling for the remaining batches of that attempt. The ordinary per-row model can only retry while the candidate count shrinks and the database confirms a newly committed winner. Other database failures propagate through the regular rollback and job retry path.

Every mode validates before choosing the first valid occurrence of a key. Later valid occurrences are duplicates. Invalid rows retain their original reason codes, line numbers and rejected payloads. Across imports the database unique constraint arbitrates the winner. A transaction includes the lease check, customers, errors, counters and resume checkpoint. A failed error write rolls back the customer write as well.

### Migrations and rollback

The migrations create empty views with invoker-rights insert triggers. The worker passes typed arrays through EF Core. The database expands them and verifies array lengths and counts. Raw fields remain JSON. Only internal, comma-free reason identifiers share a delimited array element. The application contains no direct driver commands, hand-written SQL calls or bulk-copy client. PostgreSQL-specific write logic lives in the EF migrations.

| Migration | Required by | Additional grants for a separate worker role |
| --- | --- | --- |
| `CustomerBatchView` | Set-based customer writes | `INSERT` on `public.customer_batches` |
| `ImportErrorBatchView` | Batched errors | `INSERT` on `public.import_error_batches` |
| `CustomerConflictView` | All set-based workers, including automatic race handling | `INSERT` and `SELECT (conflicting_ids)` on `public.customer_conflict_batches` |

Keep the worker's normal table, sequence, schema and lease permissions, including read access to customer national IDs. Apply all migrations with the regular migration service. To revert to per-row writes, remove the batch overlay, unset the batch and duplicate overrides and recreate the worker with the base file. The views can remain installed. Stop writers using these views before reversing migrations in newest-first order. The conflict view depends on the customer batch view.

### CSV and allocation checks

The reader decodes complete, unquoted eight-field lines directly from a 64 KiB block. Quoted, malformed, multiline, oversized and split records use the byte-counting parser. The two paths share strict UTF-8 handling, logical record and physical line positions, and resume offsets. Validation uses spans for ASCII checks, retains untrimmed fields for rejections and allocates a reason list only on rejection.

For the revised workload matrix, use the [controlled comparison and reproduction guide](scripts/benchmark/README.md#duplicate-loads-random-keys-and-worker-recovery). It covers shuffled keys, growing indexes, duplicate and invalid loads, cold workers, two simultaneous processing slots, forced worker loss and separate allocation profiles. Performance timings exclude diagnostic runs. Keep the selected configuration explicit when comparing results.

### What made imports faster

The main saving is doing less work for each row. With ordinary inserts, one EF write command can still contain 1,000 separate SQL inserts. A batch view lets EF track one projection instead. PostgreSQL expands its typed arrays into rows in one insert. The same change applies separately to rejected records. Customers, rejections and progress still commit together.

In the 28 December 2026 local comparison, the two runs per stack with matched customer and error table checks and indexes averaged 22.81 seconds for optimistic EF and 24.52 seconds for NestJS on a shuffled million. The eight-file test averaged 28.55 seconds and 35.63 seconds respectively. All four worker-loss exercises recovered 1.5 million stored customers and 500,000 duplicate rejections. A collision found in an earlier build exhausted retries. The updated worker escalates after a confirmed preflight race, and the final runs passed.

With the writer held constant, the revised CSV reader and validator reduced measured worker allocations from 1,090.24 MB to 865.72 MB per clean million. In a separate 100,000-row diagnostic with 80,000 invalid records, using the error view reduced PostgreSQL error inserts from 80,000 to 100 and allocations during saves from 798.40 MB to 3.85 MB. These are cumulative allocation counters.

Use optimistic mode for predominantly new keys. Preflight avoids expected uniqueness failures on repeat loads. Returning mode can handle competing writers from the first batch. The base configuration remains unchanged. These results cover a small local sample. The extended matrix was stopped before the growing-table and remaining repeat and profile runs. The full benchmark scripts remain available separately.

## Scope of local verification

The exercises use disposable databases, synthetic records and one worker process with two active slots. The recovery check kills that process and starts a replacement. Dedicated hardware, multiple simultaneous worker containers, a network failure during commit acknowledgement, crash recovery of the database itself and a cold operating-system cache are separate conditions. The API and UI retain their existing limits and authentication model.

Additional API parity checks outside this benchmark include disconnected or oversized uploads, broader Unicode and malformed CSV fixtures, response caching and auditing the remaining differences between native table checks.
