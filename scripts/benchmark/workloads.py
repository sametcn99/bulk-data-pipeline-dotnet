"""Matched, disposable large-table, duplicate, cold-worker and contention trials."""

import argparse
import hashlib
import json
import math
import os
import shutil
import subprocess as sp
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from uuid import UUID

import run
from workload_inputs import BASE, MILLION, STRESS, STRESS_SETTINGS

root = run.root
now = time.monotonic
COLUMNS = (
    "customer_id,first_name,last_name,national_id,email,phone,birth_date,created_date"
)
WORKLOADS = (
    "aligned",
    "smoke",
    "mix",
    "million",
    "cold",
    "concurrent",
    "recovery",
    "scale",
)
ENGINES = ("returning", "nest", "row-errors", "optimistic", "preflight")
RANDOM = "random-1m"

HEADER = (
    b'--bench\r\nContent-Disposition: form-data; name="file"; filename="input.csv"\r\n'
    b"Content-Type: text/csv\r\n\r\n"
)
FOOTER = b"\r\n--bench--\r\n"


class MultipartFile:
    """Stream the eight-file series without holding eight HTTP bodies in memory."""

    def __init__(self, path):
        self.path = path
        digest = hashlib.sha256()
        count = 0
        with path.open("rb") as source:
            while chunk := source.read(256 * 1024):
                digest.update(chunk)
                count += chunk.count(b"\n")
            self.size = source.tell()
        self.rows = count - 1
        self.sha256 = digest.hexdigest()

    def __len__(self):
        return len(HEADER) + self.size + len(FOOTER)

    def __iter__(self):
        yield HEADER
        with self.path.open("rb") as source:
            while chunk := source.read(256 * 1024):
                yield chunk
        yield FOOTER


def settle(limit=1.5):
    # Only used between measurements. Never pause a timed upload.
    run.settling.set()
    try:
        until = now() + 240
        while run.backoff.is_set() or max(run.system()[4][1:]) > limit:
            if now() > until:
                raise RuntimeError("Persistent desktop pressure")
            time.sleep(1)
    finally:
        run.settling.clear()


def fingerprint(env, query):
    # Stream psql output without accumulating a million-row export.
    with sp.Popen(
        ["psql", "-Xq", "--csv", "-v", "ON_ERROR_STOP=1", "-c", query],
        env=dict(env, PGOPTIONS="-c work_mem=224MB"),
        stdout=sp.PIPE,
    ) as child:
        result = hashlib.file_digest(child.stdout, "sha256").hexdigest()
        if child.wait():
            raise RuntimeError("Database export failed")
        return result


def stamp(summary, key):
    return datetime.fromisoformat(summary[key])


def processing_overlap(summaries):
    # Status GETs are sequential. A sweep across a slot handoff can observe
    # three processing statuses even when only two intervals overlap.
    events = []
    for job in summaries:
        start, end = stamp(job, "startedAt"), stamp(job, "finishedAt")
        assert start < end
        events.extend(((start, 1), (end, -1)))
    count = peak = 0
    for _, change in sorted(events):
        count += change
        peak = max(peak, count)
    assert count == 0
    return peak


def stats(sql):
    return json.loads(
        sql("""
    SELECT json_build_object(
    'wal',pg_current_wal_insert_lsn()-'0/0'::pg_lsn,
    'heap',pg_relation_size('customers'),
    'indexes',pg_indexes_size('customers'),
    'keyIndex',pg_relation_size(i.indexrelid),
    'keyReads',i.idx_blks_read,'keyHits',i.idx_blks_hit,
    'heapReads',c.heap_blks_read,'heapHits',c.heap_blks_hit,
    'checkpoints',(SELECT num_done FROM pg_stat_checkpointer),
    'deadlocks',(SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()))
    FROM pg_statio_user_indexes i JOIN pg_statio_user_tables c USING(relid)
    WHERE i.relname='customers' AND pg_get_indexdef(i.indexrelid) LIKE '%(national_id)%'
    """)
    )


def seed(sql, nest, count, *, start=0, duplicate=False):
    # A synthetic completed import per million rows respects the application
    # limits. Use small committed chunks so foreign-key checks stay bounded.
    extra = "" if nest else ",version"
    value = "" if nest else ",0"
    key = "91000000001::bigint+2*x" if duplicate else f"{BASE}::bigint+20*x"
    for base in range(start, start + count, MILLION):
        size = min(MILLION, start + count - base)
        job = sql(f"""
         WITH k AS (SELECT gen_random_uuid() AS id)
         INSERT INTO imports(id,storage_key,file_name,file_size_bytes,status,
           started_at,finished_at,active_attempt,last_record_number,total_records,
           processed_records,successful_records,duplicate_records,invalid_records{extra})
         SELECT id,id::text||'.csv','seed.csv',{size * 100},'completed',now(),now(),
           1,{size + 1},{size},{size},{size},0,0{value} FROM k RETURNING id
        """)
        UUID(job)
        for left in range(base, base + size, 50_000):
            settle(2)
            right = min(left + 50_000, base + size)
            written = sql(f"""
             WITH batch AS (
              INSERT INTO customers(import_id,{COLUMNS})
              SELECT '{job}','seed-'||x,'Example','Customer',({key})::text,
                'customer-'||x||'@example.test','+12025550100',date '1980-05-03',date '2025-01-01'
              FROM generate_series({left},{right - 1}) x RETURNING 1
             ) SELECT count(*) FROM batch
            """)
            assert int(written) == right - left
        print("Seeded", base + size, flush=True)


# Read the reference's actual DDL from a second disposable database.
# No reference source is edited, and this scenario never changes a deployed schema.
CHECKS = """
SELECT string_agg(format('ALTER TABLE public.%I ADD CONSTRAINT %I %s;',
    c.relname, x.conname, pg_get_constraintdef(x.oid)), E'\n' ORDER BY c.relname,x.conname)
FROM pg_constraint x JOIN pg_class c ON c.oid=x.conrelid
WHERE c.relnamespace='public'::regnamespace AND c.relname IN ('customers','import_errors')
AND x.contype='c'
"""
INDEXES = """
SELECT string_agg(t.relname||':'||i.indisunique||':'||i.indisprimary||':'||
                  substring(pg_get_indexdef(i.indexrelid) from 'USING .*'),E'\n' ORDER BY
                  t.relname,i.indisunique,i.indisprimary,substring(pg_get_indexdef(i.indexrelid) from 'USING .*'))
FROM pg_index i JOIN pg_class t ON t.oid=i.indrelid
WHERE t.relnamespace='public'::regnamespace AND t.relname IN ('customers','import_errors')
"""


def align_tables(sql, env, log):
    sql("CREATE DATABASE reference_schema")
    target = dict(env, PGDATABASE="reference_schema")
    sp.run(
        [
            str(root / "bun"),
            "-e",
            (
                "import { dataSource } from './dist/database/data-source.js'; "
                "await dataSource.initialize(); await dataSource.runMigrations(); await dataSource.destroy();"
            ),
        ],
        cwd=root / "nest",
        env=target,
        stdout=log,
        stderr=log,
        check=True,
        timeout=60,
    )

    def reference(query):
        return run.output(
            "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-c", query, env=target
        )

    checks = reference(CHECKS)
    indexes = reference(INDEXES)
    assert checks.count("ADD CONSTRAINT") >= 8 and indexes
    # pg_get_constraintdef expands BETWEEN into two comparisons. Replaying
    # that expansion flattens a nested AND on the second parse. Use the
    # reference spelling here and verify the complete catalog output below.
    statements = "\n".join(
        "ALTER TABLE public.import_errors ADD CONSTRAINT import_errors_position_bounds_check "
        "CHECK (record_number BETWEEN 2 AND 1000001 AND line_number >= record_number);"
        if line.startswith(
            "ALTER TABLE public.import_errors ADD CONSTRAINT import_errors_position_bounds_check "
        )
        else line
        for line in checks.split("\n")
    )
    sql(
        "BEGIN; ALTER TABLE customers DROP CONSTRAINT customer_format; "
        "ALTER TABLE import_errors DROP CONSTRAINT error_shape; "
        'DROP INDEX public."IX_customers_import_id"; ' + statements + " COMMIT;"
    )
    for query, expected in ((CHECKS, checks), (INDEXES, indexes)):
        actual = sql(query)
        if expected != actual:
            import difflib

            print(
                "\n".join(
                    difflib.unified_diff(expected.splitlines(), actual.splitlines())
                )
            )
            raise AssertionError("Mismatched reference table signature")


class Suite:
    def __init__(self, args):
        self.args = args
        self.database_settings = STRESS_SETTINGS if args.suite in STRESS else {}
        self.storage = (
            os.getenv("BENCH_STORAGE", "volume") if args.suite in STRESS else "volume"
        )
        self.nest = args.engine == "nest"
        self.records = []
        self.worker = None
        self.state = "cold"
        self.manifest = json.loads((root / "workload-inputs.json").read_text())["files"]

    def __call__(self, sql, launch, request, env, log):
        self.sql, self.launch, self.request, self.env, self.log = (
            sql,
            launch,
            request,
            env,
            log,
        )
        if self.args.suite == "aligned" and not self.nest:
            align_tables(sql, env, log)
        self.schema = hashlib.sha256(
            (sql(CHECKS) + "\n" + sql(INDEXES)).encode()
        ).hexdigest()
        self.start()
        getattr(self, self.args.suite)()

    def start(self):
        if self.worker is not None:
            self.worker.terminate()
            self.worker.wait(timeout=10)
        self.worker = self.launch("worker", 3)
        self.state = "cold"
        # Start-up is excluded. The cold worker has never processed a CSV.
        time.sleep(1.5)
        assert self.worker.poll() is None

    def reset(self):
        settle()
        self.sql(
            "TRUNCATE imports, customers, import_errors RESTART IDENTITY CASCADE;"
            + (
                ""
                if self.nest
                else "INSERT INTO worker_slots(id,version) VALUES(1,0),(2,0);"
            )
        )

    def warm(self, fixture="customers-10000"):
        self.reset()
        self.measure("warm", [fixture], record=False)

    def prepare(self, fixture):
        file = root / "csv" / f"{fixture}.csv"
        if self.args.suite in ("concurrent", "recovery"):
            body = MultipartFile(file)
            n, sha = body.rows, body.sha256
        else:
            data = file.read_bytes()
            sha = hashlib.sha256(data).hexdigest()
            n = data.count(b"\n") - 1
            body = HEADER + data + FOOTER
        if fixture in self.manifest:
            assert self.manifest[fixture] == {"rows": n, "sha256": sha}
        return n, sha, body

    def measure(
        self,
        name,
        fixtures,
        *,
        prior=0,
        duplicates=0,
        invalid=0,
        record=True,
        crash=False,
    ):
        sql = self.sql
        assert self.worker.poll() is None
        prepared = [self.prepare(f) for f in fixtures]
        n = sum(p[0] for p in prepared)
        expected = n - duplicates - invalid
        lower = int(sql("SELECT coalesce(max(id),0) FROM customers"))
        settle()
        sql("CHECKPOINT")
        time.sleep(1.25)
        settle()
        before = stats(sql)
        if record:
            print("Measuring", name, "with", prior, "existing rows", flush=True)
        cpu = run.stat(self.worker.pid)[0]
        pid = self.worker.pid
        initial = self.state
        log_start = os.fstat(self.log.fileno()).st_size
        t = now()

        def upload(item):
            return str(UUID(self.request("/api/imports", item[2])["id"]))

        with ThreadPoolExecutor(max_workers=2) as client:
            ids = list(client.map(upload, prepared))
        uploaded = now()
        assert len(set(ids)) == len(ids)
        results = {}
        latency = []
        peak = 0
        overlap = 0
        fault = None
        interrupted = {}
        while len(results) < len(ids):
            if now() - t > 600 or self.worker.poll() is not None:
                raise TimeoutError(f"Stopped or overdue worker in {name}")
            peak = max(peak, run.stat(self.worker.pid)[1])
            active = {}
            for key in ids:
                if key in results:
                    continue
                started = now()
                s = self.request("/api/imports/" + key)
                latency.append((now() - started) * 1000)
                if s["finishedAt"]:
                    results[key] = s
                elif s["status"] == "processing":
                    active[key] = s["processedRecords"]
                if key in interrupted and s["processedRecords"] > interrupted[key]:
                    fault["resumedAfterSeconds"][str(ids.index(key))] = (
                        now() - t - fault["elapsed"]
                    )
                    del interrupted[key]
            # After a forced crash, processing can include abandoned jobs
            # waiting for lease expiry. Count simultaneous pre-crash progress.
            if fault is None:
                overlap = max(overlap, len(active))
            if (
                crash
                and fault is None
                and len(active) == 2
                and min(active.values()) >= 1000
            ):
                fault = {
                    "elapsed": now() - t,
                    "committedBeforeKill": list(active.values()),
                    "resumedAfterSeconds": {},
                }
                self.worker.kill()
                self.worker.wait(timeout=5)
                for key, observed in active.items():
                    row = json.loads(
                        sql(f"""
                    SELECT json_build_object('records',processed_records,'last',last_record_number,
                      'ok',successful_records,'bad',invalid_records+duplicate_records,
                      'checkpoint',resume_state IS NOT NULL,'attempt',active_attempt)
                    FROM imports WHERE id='{key}'
                    """)
                    )
                    assert observed <= row["records"] < 250000
                    assert (
                        row["last"] == row["records"] + 1
                        and row["attempt"] == 1
                        and row["checkpoint"]
                    )
                    assert row["records"] == row["ok"] + row["bad"]
                    interrupted[key] = row["records"]
                fault["durableAtRestart"] = {
                    str(ids.index(k)): v for k, v in interrupted.items()
                }
                self.worker = self.launch("worker", 3)
                fault["replacement"] = self.worker.pid
            if len(results) < len(ids):
                time.sleep(0.05)
        elapsed = now() - t
        used = None if crash else run.stat(self.worker.pid)[0] - cpu
        self.state = "warm"
        if crash:
            assert (
                fault is not None
                and len(fault["resumedAfterSeconds"]) == 2
                and not interrupted
            )
        elif self.worker.pid != pid:
            raise RuntimeError("Unexpected worker restart")
        # Allow PostgreSQL to publish per-backend statistics before inspecting the result.
        time.sleep(1.25)
        after = stats(sql)
        # A completed upload can leave checkpointer IO behind. Let pressure
        # clear before starting the verification scans, outside the timer.
        settle()
        summaries = [results[key] for key in ids]
        for s, (count, _, _) in zip(summaries, prepared, strict=True):
            assert s["processedRecords"] == s["totalRecords"] == count, s
            ok = s["successfulRecords"]
            assert ok + s["duplicateRecords"] + s["invalidRecords"] == count
            assert s["status"] == (
                "failed"
                if ok == 0
                else "completed"
                if ok == count
                else "partially_completed"
            ), s
            if ok == 0:
                assert s["failureCode"] == "CSV_NO_SUCCESSFUL_RECORDS", s
        assert sum(s["successfulRecords"] for s in summaries) == expected
        assert sum(s["duplicateRecords"] for s in summaries) == duplicates
        assert sum(s["invalidRecords"] for s in summaries) == invalid
        pair_overlap = []
        if len(ids) > 1:
            if not crash:
                overlap = processing_overlap(summaries)
            assert overlap == 2
            for i in range(0, len(ids), 2):
                pair = summaries[i : i + 2]
                if not crash:
                    first_end = min(stamp(job, "finishedAt") for job in pair)
                    last_start = max(stamp(job, "startedAt") for job in pair)
                    pair_overlap.append(
                        max(0, (first_end - last_start).total_seconds())
                    )
                assert sum(s["successfulRecords"] for s in pair) == 375_000
                assert sum(s["duplicateRecords"] for s in pair) == 125_000
                assert all(s["successfulRecords"] >= 125_000 for s in pair)
            if not crash:
                assert any(pair_overlap), "No competing files ran concurrently"
        keys = ",".join(f"'{k}'" for k in ids)
        if not self.nest:
            assert (
                int(
                    sql("SELECT count(*) FROM worker_slots WHERE import_id IS NOT NULL")
                )
                == 0
            )
        attempts = sql(
            f"select active_attempt,count(*) from imports where id in ({keys}) group by active_attempt order by 1"
        )
        if crash:
            assert attempts == f"1|{len(ids) - 2}\n2|2", attempts
        else:
            assert attempts == f"1|{len(ids)}", attempts
        assert int(sql("select count(*) from import_errors")) == invalid + duplicates
        assert (
            int(
                sql(
                    f"select count(*) from customers where id>{lower} and import_id in ({keys})"
                )
            )
            == expected
        )
        if prior < 5 * MILLION:
            assert int(sql("select count(*) from customers")) == prior + expected
        if not record:
            return
        if after["deadlocks"] != before["deadlocks"]:
            raise RuntimeError("Deadlock during measurement")
        settle(2)
        digest = fingerprint(
            self.env,
            f"""SELECT {COLUMNS} FROM customers WHERE id>{lower}
            ORDER BY national_id COLLATE "C" """,
        )
        error_digest = report_digest = report_seconds = None
        if duplicates + invalid:
            if len(ids) == 1:
                q = "record_number,line_number,category,reason_codes,rejected_record"
                order = "record_number"
                start = now()
                url = "/api/imports/" + ids[0] + "/errors.csv"
                if n >= MILLION:
                    # Avoid buffering a million exported rejections on the client.
                    lines, report_digest = self.request(url, digest_csv=True)
                    report_seconds = now() - start
                else:
                    report = self.request(url)
                    report_seconds = now() - start
                    lines = report.count(b"\n")
                    report_digest = hashlib.sha256(report).hexdigest()
                assert lines == duplicates + invalid + 1
            else:
                # File and line can vary across races. Compare the full multiset.
                q = "category,reason_codes,rejected_record"
                order = "(rejected_record->>'nationalId') COLLATE \"C\""
            error_digest = fingerprint(
                self.env,
                f"SELECT {q} FROM import_errors WHERE import_id IN ({keys}) ORDER BY {order}",
            )

        result = {
            "engine": self.args.engine,
            "suite": self.args.suite,
            "trial": self.args.trial,
            "case": name,
            "tableSignature": self.schema,
            "initialState": initial,
            "workerPid": pid,
            "startingRows": prior,
            "records": n,
            "success": expected,
            "duplicates": duplicates,
            "invalid": invalid,
            "files": fixtures,
            "inputHashes": [p[1] for p in prepared],
            "seconds": elapsed,
            "rowsPerSecond": n / elapsed,
            "uploadSeconds": uploaded - t,
            "workerCPU": used,
            "workerMiB": peak,
            "concurrentSlots": overlap,
            "pairOverlapSeconds": pair_overlap,
            "databaseOverrides": self.database_settings,
            "databaseStorage": self.storage,
            "attempts": attempts,
            "crash": fault,
            "p95ms": sorted(latency)[math.ceil(len(latency) * 0.95) - 1],
            "polls": len(latency),
            "fileMetrics": [
                {
                    "rows": s["totalRecords"],
                    "success": s["successfulRecords"],
                    "duplicates": s["duplicateRecords"],
                    "queue": (
                        stamp(s, "startedAt") - stamp(s, "uploadedAt")
                    ).total_seconds(),
                    "process": (
                        stamp(s, "finishedAt") - stamp(s, "startedAt")
                    ).total_seconds(),
                }
                for s in summaries
            ],
            "batchSize": int(self.env["IMPORT_BATCH_SIZE"]),
            "errorBatches": self.env.get("IMPORT_SET_BASED_ERRORS") == "1",
            "duplicateMode": (
                "unnest"
                if self.nest
                else (
                    self.env.get("IMPORT_DUPLICATE_MODE")
                    or (
                        "optimistic"
                        if self.env.get("IMPORT_OPTIMISTIC_INSERTS") == "1"
                        else "preflight"
                    )
                )
            ),
            "before": before,
            "after": after,
            "customerDigest": digest,
            "errorDigest": error_digest,
            "reportDigest": report_digest,
            "reportSeconds": report_seconds,
        }
        if self.args.profile:
            with (root / "run.log").open("rb") as log:
                log.seek(log_start)
                lines = log.readlines()
            batches = [
                json.loads(l.split(b" ", 1)[1])
                for l in lines
                if l.startswith(b"BATCH_PROFILE ")
            ]
            windows = [
                json.loads(l.split(b" ", 1)[1])
                for l in lines
                if l.startswith(b"IMPORT_PROFILE ")
            ]
            assert (
                len(windows) == 1
                and sum(b["Rows"] for b in batches if b["Committed"]) == n
            )
            result["profile"] = {
                **windows[0],
                **{
                    k: sum(b[k] for b in batches)
                    for k in (
                        "Attempts",
                        "ValidationBytes",
                        "ClassificationBytes",
                        "TrackingBytes",
                        "SaveBytes",
                        "commands",
                        "writes",
                        "failures",
                        "SaveMs",
                        "ValidationMs",
                        "DuplicateRows",
                        "InvalidRows",
                    )
                },
            }
        self.records.append(result)
        print(
            name,
            round(elapsed, 3),
            round(n / elapsed),
            "rows/s",
            expected,
            "saved",
            duplicates,
            "duplicate",
            invalid,
            "invalid",
            flush=True,
        )
        path = self.args.dest.with_suffix(".partial")
        path.write_text(json.dumps(self.records, indent=2))

    def aligned(self):
        self.warm()
        self.reset()
        self.measure("random", [RANDOM])
        self.reset()
        seed(self.sql, self.nest, 90000, duplicate=True)
        self.measure("db-90", ["random-100k"], prior=90000, duplicates=90000)
        self.reset()
        self.measure("invalid", ["customers-100000-invalid"], invalid=80000)

    def smoke(self):
        self.warm()
        self.reset()
        seed(self.sql, self.nest, 90_000, duplicate=True)
        self.measure("db-90", ["random-100k"], prior=90_000, duplicates=90_000)

    def mix(self):
        self.warm()
        for pct in (0, 10, 50, 90, 100):
            self.reset()
            count = 1000 * pct
            if count:
                seed(self.sql, self.nest, count, duplicate=True)
            self.measure(f"db-{pct}", ["random-100k"], prior=count, duplicates=count)
        for case, file, duplicate, invalid in (
            ("in-file-90", "repeat-90", 90000, 0),
            ("mixed", "customers-100000-mixed", 0, 5000),
            ("invalid", "customers-100000-invalid", 0, 80000),
        ):
            self.reset()
            self.measure(case, [file], duplicates=duplicate, invalid=invalid)

    def million(self):
        self.warm()
        order = [("ordered", "customers-1000000"), ("random", RANDOM)]
        if self.args.trial % 2 == 0:
            order.reverse()
        for name, file in order:
            self.reset()
            self.measure(name, [file])
        for pct in (90, 100):
            self.reset()
            count = 10000 * pct
            seed(self.sql, self.nest, count, duplicate=True)
            self.measure(f"db-{pct}", [RANDOM], prior=count, duplicates=count)

    def cold(self):
        # Warm the API once, then replace only the worker for each pair.
        self.warm()
        for i in range(2):
            self.start()
            for label in ("cold", "warm"):
                self.reset()
                self.measure(f"{label}-{i + 1}", [RANDOM])

    def concurrent(self):
        self.warm()
        self.reset()
        self.measure("eight-files", [f"lane-{i}" for i in range(8)], duplicates=500_000)

    def recovery(self):
        self.warm()
        self.reset()
        self.measure(
            "worker-loss",
            [f"lane-{i}" for i in range(8)],
            duplicates=500_000,
            crash=True,
        )

    def scale(self):
        self.warm("customers-100000")
        self.reset()
        seeded = total = 0
        for size in (5, 10, 20):
            additional = size * MILLION - total
            seed(self.sql, self.nest, additional, start=seeded)
            seeded += additional
            total += additional
            self.sql("ANALYZE customers")
            assert int(self.sql("SELECT count(*) FROM customers")) == total
            self.measure(f"spread-{size}m", [f"spread-{size}m"], prior=total)
            total += MILLION
        assert int(self.sql("SELECT count(*) FROM customers")) == 21 * MILLION


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("engine", choices=ENGINES)
    parser.add_argument("suite", choices=WORKLOADS)
    parser.add_argument("trial", type=int, choices=range(1, 11))
    parser.add_argument("--profile", action="store_true")
    args = parser.parse_args()
    if args.profile and (
        args.engine == "nest" or args.suite not in ("mix", "million", "smoke")
    ):
        parser.error("Use isolated EF imports for profiling")
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    path = root / "trials"
    path.mkdir(exist_ok=True)
    suffix = "-profile" if args.profile else ""
    args.dest = path / f"{args.suite}-{args.engine}-{args.trial}{suffix}.json"
    if args.dest.exists() or args.dest.with_suffix(".partial").exists():
        parser.error("Use a fresh trial number or move prior results")
    os.environ.update(
        BENCH_DUPLICATE_MODE="returning" if args.engine == "returning" else "",
        IMPORT_SET_BASED="1",
        IMPORT_INSERT_MODEL="1",
        IMPORT_ALLOCATIONS="0",
        IMPORT_PROFILE=str(int(args.profile)),
        IMPORT_SET_BASED_ERRORS=str(int(args.engine != "row-errors")),
        IMPORT_OPTIMISTIC_INSERTS=str(int(args.engine != "preflight")),
        ROWS_PER_BATCH="1000",
        EF_MAX_BATCH_SIZE="",
        BENCH_LOH="1",
        BENCH_STATEMENTS="0",
        WORKER_TIERED="1",
    )
    if args.suite == "scale" and shutil.disk_usage(root).free < 32 * 2**30:
        parser.error("Reserve at least 32 GiB of disk space for large-table trials")
    suite = Suite(args)
    run.supervise("nest" if suite.nest else "prepared", str(args.dest.name), [], suite)
    args.dest.with_suffix(".partial").rename(args.dest)


if __name__ == "__main__":
    main()
