"""Matched HTTP benchmark. Only runs with a private, disposable Postgres container."""

import base64
import bisect
import collections
import hashlib
import http.client
import json
import math
import os
import secrets
import shutil
import signal
import socket
import subprocess as sp
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

root = Path(os.environ["BENCH_DIR"]).resolve()
now = time.monotonic
image = "postgres:18.7-bookworm"
cases = {
    "grow": ["1000000-1000000"],
    "warm": ["10000"],
    "10k": ["10000"],
    "100k": ["100000"],
    "1m": ["1000000"],
    "mixed": ["100000-mixed"],
    "invalid": ["100000-invalid"],
    "pair": ["100000", "100000-100000"],
}


def output(*args, **kw):
    return sp.check_output(args, text=True, **kw).strip()


def system():
    cpu = list(map(int, Path("/proc/stat").read_text().splitlines()[0].split()[1:9]))
    mem = {
        l.split()[0]: int(l.split()[1]) / 1048576
        for l in Path("/proc/meminfo").read_text().splitlines()
        if l.startswith(("MemTotal", "MemAvailable"))
    }
    swaps = [
        int(l.split()[1])
        for l in Path("/proc/vmstat").read_text().splitlines()
        if l.startswith("pswp")
    ]
    psi = [
        float(Path("/proc/pressure/" + k).read_text().split()[1].split("=")[1])
        for k in ("cpu", "io", "memory")
    ]
    return sum(cpu), sum(cpu[3:5]), mem, swaps, psi


def stat(pid):
    s = Path(f"/proc/{pid}/stat").read_text().split()
    return (int(s[13]) + int(s[14])) / os.sysconf("SC_CLK_TCK"), int(
        s[23]
    ) * os.sysconf("SC_PAGE_SIZE") / 1048576


children = []
stop = threading.Event()
settling = threading.Event()
backoff = threading.Event()
db = None
database_group = None


def group_io(group):
    if not group:
        return None
    try:
        sample = (group / "io.pressure").read_text().splitlines()[0]
        return float(sample.split()[1].split("=")[1])
    except (OSError, ValueError, IndexError):
        return None


def physical_disks():
    # Whole devices only. Device mapper may count the same request a second time.
    try:
        return now(), {
            dev.name: int((dev / "stat").read_text().split()[9])
            for dev in Path("/sys/block").iterdir()
            if (dev / "device").exists()
        }
    except (OSError, ValueError, IndexError):
        return now(), {}


def disk_busy(before, after):
    start, old = before
    end, new = after
    if end <= start or not new or old.keys() != new.keys():
        return None
    times = [new[dev] - old[dev] for dev in new]
    if min(times) < 0:
        return None
    # Kernel stats give milliseconds spent doing IO, per device.
    return round(max(times) / (10 * (end - start)), 2)


def stop_for_io(overall, previous, desktop, postgres, busy):
    # A backend waiting for synchronous WAL flushes can raise global IO PSI
    # even with an idle physical disk. Always stop on a desktop stall or
    # severe host pressure. Without independent readings, fail conservatively.
    if overall > 16 or (desktop is not None and desktop > 3):
        return True
    if busy is not None and busy > 80:
        return True
    if overall <= 5 or (overall <= 8 and previous <= 5):
        return False
    return not (
        desktop is not None
        and desktop < 0.5
        and postgres is not None
        and postgres >= overall
        and busy is not None
        and busy < 35
    )


def guard():
    old = system()
    devices = physical_disks()
    recent = collections.deque(maxlen=6)
    delay = 5.0
    while not stop.wait(delay):
        started = now()
        x = system()
        load = 100 * (1 - (x[1] - old[1]) / max(1, x[0] - old[0]))
        delta = [a - b for a, b in zip(x[3], old[3])]
        old = x
        latest = physical_disks()
        busy = disk_busy(devices, latest)
        devices = latest
        desktop = group_io(Path("/sys/fs/cgroup/user.slice"))
        postgres = group_io(database_group)
        io = {"desktop": desktop, "postgres": postgres, "diskBusyPct": busy}
        # Do not start another seed chunk or upload after a pressure warning.
        # When settling, the harness is idle until a clean sample arrives.
        if (
            load > 75
            or x[4][2] > 1
            or x[4][1] > 3
            or sum(delta) >= 32
            or delta[1]
            or (busy is not None and busy > 35)
            or (desktop is not None and desktop > 1)
        ):
            backoff.set()
        else:
            backoff.clear()
        active = [os.getpid()] + [c.pid for c in children if c.poll() is None]
        stats = []
        for pid in active:
            try:
                stats.append((pid, stat(pid)))
            except OSError:
                pass
        if db:
            try:
                stats.append(
                    output(
                        "docker",
                        "stats",
                        "--no-stream",
                        "--format",
                        "{{.MemUsage}}",
                        db,
                        timeout=2.5,
                        stderr=sp.DEVNULL,
                    )
                )
            except (sp.SubprocessError, OSError):
                pass
        recent.append([round(load, 2), x[2], delta, x[4], stats, io])
        delay = max(0, 5.0 - (now() - started))
        (root / "monitor.json").write_text(json.dumps(list(recent)))
        # A few isolated page-ins from desktop applications are common. Stop on sustained
        # traffic, swap-out pressure, low memory or prolonged CPU / IO pressure.
        if (
            x[2]["MemAvailable:"] < max(8, x[2]["MemTotal:"] / 4)
            or x[4][2] > 5
            or stop_for_io(
                x[4][1],
                recent[-2][3][1] if len(recent) >= 2 else 0,
                desktop,
                postgres,
                busy,
            )
            or sum(delta) > 256
            or len(recent) >= 2
            and all(sum(t[2]) >= 32 or t[2][1] > 0 for t in list(recent)[-2:])
            and (not settling.is_set() or sum(delta) >= 32)
            or len(recent) >= 3
            and all(t[0] > 85 for t in list(recent)[-3:])
        ):
            os.kill(os.getpid(), signal.SIGTERM)
            return


def interrupt(*args):
    raise KeyboardInterrupt("benchmark stopped")


signal.signal(signal.SIGTERM, interrupt)


def run(label, trial, names, exercise=None):
    storage = getattr(exercise, "storage", "volume")
    if storage == "volume":
        return run_stack(label, trial, names, exercise, [])
    if storage != "btrfs-nocow" or os.geteuid() == 0:
        raise ValueError("BENCH_STORAGE must be volume or btrfs-nocow (non-root)")
    # The attribute applies only to a new, empty, private scratch directory.
    # Docker runs under the caller's UID so cleanup needs no elevated permissions.
    with tempfile.TemporaryDirectory(dir=root, prefix="postgres-") as pg:
        if "," in pg or output("findmnt", "-T", pg, "-no", "FSTYPE") != "btrfs":
            raise ValueError("btrfs-nocow requires a local Btrfs path without commas")
        sp.run(["chattr", "+C", pg], check=True)
        assert "C" in output("lsattr", "-d", pg).split()[0]
        return run_stack(
            label,
            trial,
            names,
            exercise,
            [
                "--user",
                f"{os.geteuid()}:{os.getegid()}",
                "--mount",
                f"type=bind,source={pg},target=/var/lib/postgresql",
            ],
        )


def run_stack(label, trial, names, exercise, storage_args):
    global db, database_group
    if "grow" in names and names != ["1m", "grow"]:
        raise ValueError("Use 1m grow for a fresh and populated pair")
    print("starting", label, trial, flush=True)
    statement_stats = os.getenv("BENCH_STATEMENTS") == "1"
    large_objects = label in ("ef", "prepared") and os.getenv("BENCH_LOH") == "1"
    password = secrets.token_hex(16)
    env = {
        k: v
        for k, v in os.environ.items()
        if k in ("HOME", "PATH", "DOTNET_ROOT", "LANG")
    }
    env.update(
        POSTGRES_PASSWORD=password,
        PGHOST="127.0.0.1",
        PGUSER="postgres",
        PGDATABASE="postgres",
        PGPASSWORD=password,
        DEMO_AUTH_USERNAME="test",
        DEMO_AUTH_PASSWORD=secrets.token_hex(16),
        DOTNET_PROCESSOR_COUNT="1",
        NODE_ENV="production",
        DOTNET_ENVIRONMENT="Production",
        Logging__LogLevel__Default="Warning",
    )
    env["IMPORT_BATCH_SIZE"] = os.environ.get("ROWS_PER_BATCH", "1000")
    profile = label in ("ef", "prepared") and os.getenv("IMPORT_PROFILE") == "1"
    if label in ("ef", "prepared"):
        env["IMPORT_DUPLICATE_MODE"] = os.getenv("BENCH_DUPLICATE_MODE", "")
        env["IMPORT_OPTIMISTIC_INSERTS"] = os.getenv("IMPORT_OPTIMISTIC_INSERTS", "0")
        env["IMPORT_ALLOCATIONS"] = os.getenv("IMPORT_ALLOCATIONS", "0")
        if env["IMPORT_ALLOCATIONS"] == "1" and (not profile or "pair" in names):
            raise ValueError(
                "Allocation sampling needs IMPORT_PROFILE=1 and isolated imports"
            )
        env["IMPORT_SET_BASED_ERRORS"] = os.getenv("IMPORT_SET_BASED_ERRORS", "0")
        env["IMPORT_SET_BASED"] = os.getenv("IMPORT_SET_BASED", "0")
        env["IMPORT_INSERT_MODEL"] = os.getenv("IMPORT_INSERT_MODEL", "0")
        env["IMPORT_PROFILE"] = "1" if profile else "0"
        env["EF_MAX_BATCH_SIZE"] = os.getenv("EF_MAX_BATCH_SIZE", "")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env.update(PORT=str(port), ASPNETCORE_URLS=f"http://127.0.0.1:{port}")
    settings = getattr(exercise, "database_settings", {})
    db = output(
        "docker",
        "run",
        "--rm",
        "-d",
        *storage_args,
        "--name",
        "bdp-bench-" + secrets.token_hex(6),
        "--cpuset-cpus",
        "4,5",
        "--memory",
        "2g",
        "--memory-swap",
        "2g",
        "--shm-size",
        "256m",
        "-p",
        "127.0.0.1::5432",
        "-e",
        "POSTGRES_PASSWORD",
        image,
        "-c",
        "max_parallel_workers_per_gather=0",
        *[x for key, value in settings.items() for x in ("-c", f"{key}={value}")],
        *(
            [
                "-c",
                "shared_preload_libraries=pg_stat_statements",
                "-c",
                "pg_stat_statements.track=all",
            ]
            if statement_stats
            else []
        ),
        env=env,
    )
    try:
        try:
            db_pid = int(output("docker", "inspect", "-f", "{{.State.Pid}}", db))
            cg = Path(f"/proc/{db_pid}/cgroup").read_text().strip()
            if cg.startswith("0::/") and db in cg:
                database_group = Path("/sys/fs/cgroup") / cg.removeprefix("0::/")
        except (OSError, ValueError, sp.SubprocessError):
            database_group = None
        env["PGPORT"] = output("docker", "port", db, "5432/tcp").split(":")[-1]
        env["ConnectionStrings__Pipeline"] = (
            f"Host=127.0.0.1;Port={env['PGPORT']};Database=postgres;Username=postgres;Password={password}"
        )
        if label == "prepared":
            env["ConnectionStrings__Pipeline"] += (
                ";Max Auto Prepare=64;Auto Prepare Min Usages=3"
            )

        def sql(q):
            return output("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-c", q, env=env)

        for _ in range(100):
            if sp.call(["pg_isready", "-q", "-t", "1"], env=env) == 0:
                break
            time.sleep(0.1)
        if statement_stats:
            sql("CREATE EXTENSION pg_stat_statements")
        for key, value in settings.items():
            assert sql(f"SHOW {key}") == value
        assert sql("SHOW fsync") == "on" and sql("SHOW synchronous_commit") == "on"
        auth = (
            "Basic "
            + base64.b64encode(("test:" + env["DEMO_AUTH_PASSWORD"]).encode()).decode()
        )

        def request(path, body=None, *, digest_csv=False):
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=90)
            try:
                h = {"Authorization": auth}
                if body:
                    h["Content-Type"] = "multipart/form-data; boundary=bench"
                    h["Content-Length"] = str(len(body))
                c.request("POST" if body else "GET", path, body, headers=h)
                r = c.getresponse()
                if digest_csv and r.status == 200:
                    if not path.endswith(".csv") or body is not None:
                        raise ValueError("CSV fingerprints require an export request")
                    digest = hashlib.sha256()
                    lines = 0
                    while block := r.read(256 * 1024):
                        digest.update(block)
                        lines += block.count(b"\n")
                    return lines, digest.hexdigest()
                data = r.read()
                if r.status != (202 if body else 200):
                    raise ValueError((path, r.status, data[:200]))
                return data if path.endswith(".csv") else json.loads(data)
            finally:
                c.close()

        with (
            tempfile.TemporaryDirectory(dir=root) as tmp,
            open(root / "run.log", "w") as log,
        ):
            env["UPLOAD_DIR"] = tmp + "/uploads"

            def app(role):
                if label == "nest":
                    return [
                        str(root / "bun"),
                        str(
                            root
                            / "nest/dist"
                            / ("main.js" if role == "api" else "worker-main.js")
                        ),
                    ]
                return [
                    "dotnet",
                    str(
                        root
                        / ("ef" if label == "prepared" else label)
                        / role
                        / ("BulkDataPipeline." + role.capitalize() + ".dll")
                    ),
                ]

            def launch(role, cpu):
                process_env = env.copy()
                if (
                    role == "worker"
                    and label in ("ef", "prepared")
                    and os.getenv("WORKER_TIERED") == "0"
                ):
                    process_env["DOTNET_TieredCompilation"] = "0"
                if role == "worker" and large_objects:
                    process_env["DOTNET_GCLOHThreshold"] = "100000"
                p = sp.Popen(
                    ["taskset", "-c", str(cpu), *app(role)],
                    cwd=tmp,
                    env=process_env,
                    stdout=log,
                    stderr=log,
                )
                children.append(p)
                return p

            if label != "nest":
                sp.run(
                    ["taskset", "-c", "2", *app("api"), "--migrate"],
                    env=env,
                    cwd=tmp,
                    stdout=log,
                    stderr=log,
                    check=True,
                    timeout=45,
                )
            api = launch("api", 2)
            for _ in range(200):
                try:
                    if request("/api/health")["status"] == "ok":
                        break
                except OSError:
                    time.sleep(0.1)
                if api.poll() is not None:
                    raise RuntimeError("API stopped")
            else:
                raise TimeoutError("API did not become healthy")
            if exercise is not None:
                return exercise(sql, launch, request, env, log)
            worker = launch("worker", 3)
            time.sleep(1)
            for iteration, name in enumerate(["warm", *names]):
                prior = 1000000 if name == "grow" else 0
                if not prior:
                    sql(
                        "TRUNCATE imports, customers, import_errors CASCADE;"
                        + (
                            "INSERT INTO worker_slots(id,version) VALUES(1,0),(2,0);"
                            if label != "nest"
                            else ""
                        )
                        + "CHECKPOINT;"
                    )
                if iteration > 1 and names.count("1m") > 1:
                    # Let checkpoint I/O settle. The same worker remains alive.
                    # During the idle window, wait out a single transient I/O
                    # spike. The watchdog still stops sustained or severe stalls.
                    settling.set()
                    try:
                        time.sleep(15)
                        while system()[4][1] > 5:
                            time.sleep(1)
                    finally:
                        settling.clear()
                inputs = [
                    (root / "csv" / ("customers-" + f + ".csv")).read_bytes()
                    for f in cases[name]
                ]
                hashes = [hashlib.sha256(b).hexdigest() for b in inputs]
                bodies = [
                    b'--bench\r\nContent-Disposition: form-data; name="file"; filename="input.csv"\r\nContent-Type: text/csv\r\n\r\n'
                    + b
                    + b"\r\n--bench--\r\n"
                    for b in inputs
                ]
                rows = sum(int(k.split("-")[0]) for k in cases[name])
                invalid = {"mixed": 5000, "invalid": 80000}.get(name, 0)
                if statement_stats:
                    sql("SELECT pg_stat_statements_reset()")
                startwal = sql("select pg_current_wal_insert_lsn()")
                cpu = stat(worker.pid)[0]
                log_start = os.fstat(log.fileno()).st_size
                started = now()
                with ThreadPoolExecutor(len(inputs)) as pool:
                    ids = list(
                        pool.map(
                            lambda body: request("/api/imports", body)["id"], bodies
                        )
                    )
                uploaded = now()
                finished = {}
                latency = []
                rss = []
                while len(finished) < len(ids):
                    if now() - started > 400 or worker.poll() is not None:
                        raise TimeoutError(name)
                    rss.append(stat(worker.pid)[1])
                    for key in ids:
                        if key in finished:
                            continue
                        t = now()
                        summary = request("/api/imports/" + key)
                        latency.append((now() - t) * 1000)
                        if summary["finishedAt"]:
                            finished[key] = summary
                    if len(finished) < len(ids):
                        time.sleep(0.05)
                elapsed = now() - started
                workerCPU = stat(worker.pid)[0] - cpu
                wal = int(
                    sql("select pg_current_wal_insert_lsn() - '" + startwal + "'")
                )
                for s in finished.values():
                    assert (
                        s["status"]
                        == ("partially_completed" if invalid else "completed")
                        and s["invalidRecords"] == invalid
                        and s["successfulRecords"] == rows // len(ids) - invalid
                        and s["duplicateRecords"] == 0
                        and s["processedRecords"]
                        == s["totalRecords"]
                        == rows // len(ids)
                    ), s
                assert sql("select count(*) from customers") == str(
                    prior + rows - invalid
                )
                assert sql("select count(*) from import_errors") == str(invalid)
                assert sql("select max(active_attempt) from imports") == "1"
                export = digest = None
                if invalid:
                    t = now()
                    data = request("/api/imports/" + ids[0] + "/errors.csv")
                    export = now() - t
                    assert data.count(b"\n") == invalid + 1
                    digest = hashlib.sha256(data).hexdigest()

                def stamp(field, finished=finished):
                    return [datetime.fromisoformat(s[field]) for s in finished.values()]

                processing = (
                    max(stamp("finishedAt")) - min(stamp("startedAt"))
                ).total_seconds()
                delay = (
                    min(stamp("startedAt")) - min(stamp("uploadedAt"))
                ).total_seconds()
                if len(ids) > 1:
                    assert max(stamp("startedAt")) < min(stamp("finishedAt"))
                result = {
                    "batch": int(env["IMPORT_BATCH_SIZE"]),
                    "label": label,
                    "trial": trial,
                    "case": name,
                    "iteration": iteration,
                    "workerPid": worker.pid,
                    "records": rows,
                    "invalid": invalid,
                    "sha256": hashes,
                    "seconds": elapsed,
                    "upload": uploaded - started,
                    "queue": delay,
                    "processing": processing,
                    "rps": rows / elapsed,
                    "workerCPU": workerCPU,
                    "workerMiB": max(rss),
                    "summaryP95ms": sorted(latency)[math.ceil(len(latency) * 0.95) - 1],
                    "polls": len(latency),
                    "walBytes": wal,
                    "reportSeconds": export,
                    "reportDigest": digest,
                }
                result["tiered"] = (
                    os.getenv("WORKER_TIERED") != "0"
                    if label in ("ef", "prepared")
                    else None
                )
                result["startingRows"] = prior
                result["errorBatches"] = env.get("IMPORT_SET_BASED_ERRORS") == "1"
                result["setBased"] = env.get("IMPORT_SET_BASED") == "1"
                result["optimistic"] = env.get("IMPORT_OPTIMISTIC_INSERTS") == "1"
                result["insertModel"] = env.get("IMPORT_INSERT_MODEL") == "1"
                result["loh1MiB"] = large_objects
                if statement_stats:
                    result["customerInserts"] = json.loads(
                        sql("""
                        SELECT json_build_object('calls',sum(calls),'rows',sum(rows),
                            'executionMs',sum(total_exec_time),'sharedReads',sum(shared_blks_read))
                        FROM pg_stat_statements WHERE lower(query) LIKE '%insert into%customers%'
                        AND query NOT LIKE '%pg_stat_statements%'
                    """)
                    )
                    assert result["customerInserts"]["rows"] == rows - invalid, result[
                        "customerInserts"
                    ]
                    if invalid:
                        result["errorInserts"] = json.loads(
                            sql("""
                            SELECT json_build_object('calls',sum(calls),'rows',sum(rows),
                                'executionMs',sum(total_exec_time),'sharedReads',sum(shared_blks_read))
                            FROM pg_stat_statements WHERE lower(query) LIKE '%insert into%import_errors%'
                            AND query NOT LIKE '%pg_stat_statements%'
                        """)
                        )
                        assert result["errorInserts"]["rows"] == invalid, result[
                            "errorInserts"
                        ]
                result["commandLimit"] = int(env.get("EF_MAX_BATCH_SIZE") or 0) or None
                if (
                    (os.getenv("BENCH_VERIFY_PAYLOAD") == "1" and name != "warm")
                    or name == "grow"
                    or (
                        name == "1m"
                        and iteration == len(names)
                        and names.count("1m") > 1
                    )
                ):
                    # Outside the timed region. Compare all business columns in
                    # deterministic order while excluding independently generated IDs.
                    assert (
                        sql(
                            "select count(*) from customers where id <= 0 or id is null"
                        )
                        == "0"
                    )
                    query = (
                        "SELECT customer_id, first_name, last_name, national_id, email, "
                        "phone, birth_date, created_date FROM customers ORDER BY national_id"
                    )
                    with sp.Popen(
                        ["psql", "-Xq", "--csv", "-v", "ON_ERROR_STOP=1", "-c", query],
                        env=env,
                        stdout=sp.PIPE,
                    ) as export_rows:
                        result["customerDigest"] = hashlib.file_digest(
                            export_rows.stdout, "sha256"
                        ).hexdigest()
                        if export_rows.wait() != 0:
                            raise RuntimeError("Customer comparison failed")
                if profile:
                    if env["IMPORT_ALLOCATIONS"] == "1":
                        time.sleep(
                            1
                        )  # Let runtime events drain outside the measurement.
                    with open(root / "run.log", "rb") as stream:
                        stream.seek(log_start)
                        lines = stream.readlines()
                        windows = [
                            json.loads(line.removeprefix(b"IMPORT_PROFILE "))
                            for line in lines
                            if line.startswith(b"IMPORT_PROFILE ")
                        ]
                        if windows:
                            assert len(windows) == len(ids)
                            result["allocationWindows"] = windows
                        batches = [
                            json.loads(line.removeprefix(b"BATCH_PROFILE "))
                            for line in lines
                            if line.startswith(b"BATCH_PROFILE ")
                        ]
                    assert sum(b["Rows"] for b in batches if b["Committed"]) == rows, (
                        "Incomplete batch profile"
                    )
                    assert all(b["writes"] > 0 for b in batches if b["Committed"])
                    result["profile"] = batches
                    if env["IMPORT_ALLOCATIONS"] == "1":
                        bounds = [
                            t
                            for b in batches
                            for pair in b["saveWindows"]
                            for t in pair
                        ]
                        assert bounds == sorted(bounds)
                        samples = collections.Counter()
                        for line in lines:
                            if line.startswith(b"ALLOC_TICK "):
                                _, stamp, typename = line.decode().strip().split(" ", 2)
                                if bisect.bisect_right(bounds, int(stamp)) % 2:
                                    samples[typename] += 1
                        assert samples, "No GC allocation ticks captured inside saves"
                        result["saveAllocationTicks"] = dict(samples.most_common())
                    print(
                        "batches",
                        len(batches),
                        "commands",
                        sum(b["commands"] for b in batches),
                        "writes",
                        sum(b["writes"] for b in batches),
                        "save ms",
                        round(sum(b["SaveMs"] for b in batches)),
                        flush=True,
                    )
                print(
                    name,
                    round(elapsed, 3),
                    round(rows / elapsed),
                    "rows/s",
                    round(max(rss)),
                    "MiB",
                    flush=True,
                )
                with open(root / "measurements.jsonl", "a") as f:
                    print(json.dumps(result), file=f)
    finally:
        stop.set()
        for child in children[::-1]:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=3)
                except sp.TimeoutExpired:
                    child.kill()
                    child.wait()
        children.clear()
        sp.run(["docker", "rm", "-fv", db], stdout=sp.DEVNULL, check=True)
        db = None


def supervise(label, trial, names, exercise=None):
    if not __debug__:
        raise RuntimeError("Benchmark assertions must be enabled")
    print(
        output("df", "-h", str(root)),
        output("ps", "-eo", "comm,pcpu,rss", "--sort=-pcpu").splitlines()[:7],
        flush=True,
    )
    a = system()
    time.sleep(0.55)
    b = system()
    assert (
        b[2]["MemAvailable:"] > max(8, b[2]["MemTotal:"] / 4)
        and max(b[4][1:]) < 5
        and (b[1] - a[1]) / (b[0] - a[0]) > 0.15
        and sum(b[3]) - sum(a[3]) < 32
    )
    assert shutil.disk_usage(root).free > 10 * 2**30
    threading.Thread(target=guard, daemon=True).start()
    try:
        run(label, trial, names, exercise)
    finally:
        stop.set()


if __name__ == "__main__":
    if (
        not __debug__
        or len(sys.argv) < 4
        or sys.argv[1] not in ("base", "ef", "nest", "prepared")
        or any(k not in cases or k == "warm" for k in sys.argv[3:])
    ):
        sys.exit(
            "Use python3 run.py {base|ef|nest|prepared} TRIAL CASE [CASE ...] with assertions enabled"
        )
    if (
        sys.argv[1] in ("base", "nest")
        and os.getenv("ROWS_PER_BATCH", "1000") != "1000"
    ):
        sys.exit("Only the updated EF build supports custom batches")
    supervise(sys.argv[1], sys.argv[2], sys.argv[3:])
