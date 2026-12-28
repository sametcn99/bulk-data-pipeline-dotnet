"""Validate independent sustained series before reporting cold and warm costs."""

import json
import os
from collections import defaultdict
from pathlib import Path

SERIES = ("nest", "control", "previous", "candidate")
PROFILES = ("baseline-profile", "insert-profile", "loh-profile", "combined-profile")


def validate(rows):
    groups = defaultdict(list)
    hashes = {}
    for row in rows:
        key = row["trial"]
        groups[key].append(row)
        fingerprint = row["sha256"], row["records"], row["invalid"]
        if hashes.setdefault(row["case"], fingerprint) != fingerprint:
            raise ValueError(f"Unmatched input for {key}")
        if row["batch"] != 1000 or row["commandLimit"] is not None:
            raise ValueError(f"Unexpected batching in {key}")
    digest = None
    for key in (*SERIES, *PROFILES, "pg-ef", "pg-nest"):
        group = groups[key]
        case = "100k" if key.startswith("pg-") else "1m"
        expected = ["warm"] + [case] * (3 if key in SERIES else 1)
        if [r["case"] for r in group] != expected or [
            r["iteration"] for r in group
        ] != list(range(len(expected))):
            raise ValueError(f"Missing or duplicate run in {key}")
        if len({row["workerPid"] for row in group}) != 1:
            raise ValueError(f"Worker restarted in {key}")
        for row in group:
            if row["label"] != ("nest" if key in ("nest", "pg-nest") else "prepared"):
                raise ValueError(f"Incorrect host in {key}")
            if row.get("optimistic", False) != (
                key in ("candidate", "combined-profile")
            ):
                raise ValueError(f"Incorrect duplicate policy in {key}")
            if row["insertModel"] != (
                key in ("candidate", "combined-profile", "insert-profile")
            ):
                raise ValueError(f"Incorrect customer model in {key}")
            if row.get("loh1MiB", False) != (
                key in ("candidate", "combined-profile", "loh-profile")
            ):
                raise ValueError(f"Incorrect GC profile in {key}")
            if row["label"] != "nest" and row["tiered"] != (key != "previous"):
                raise ValueError(f"Incorrect compilation profile in {key}")
        if key in SERIES:
            if any("profile" in r or "customerInserts" in r for r in group):
                raise ValueError(f"Instrumented timing in {key}")
            last = group[-1]["customerDigest"]
            digest = digest or last
            if not last or digest != last:
                raise ValueError(f"Customer data mismatch in {key}")
        if key in PROFILES:
            r = group[-1]
            if (
                len(r["allocationWindows"]) != 1
                or len(r["profile"]) != 1000
                or not all(b["Committed"] and b["Rows"] == 1000 for b in r["profile"])
            ):
                raise ValueError(f"Incomplete allocation profile in {key}")
        if key.startswith("pg-") and group[-1]["customerInserts"]["rows"] != 100000:
            raise ValueError(f"PostgreSQL insert statistics missing in {key}")
    return groups


def warm_rate(group):
    return 2_000_000 / sum(r["seconds"] for r in group[2:])


def metrics(row):
    result = row["allocationWindows"][0].copy()
    for field in (
        "SaveBytes",
        "TrackingBytes",
        "writerBytes",
        "SaveMs",
        "TrackingMs",
        "totalMs",
        "writes",
        "commands",
        "failures",
    ):
        result[field] = sum(b[field] for b in row["profile"])
    result["writer100kSeconds"] = [
        sum(b["totalMs"] for b in row["profile"][i : i + 100]) / 1000
        for i in range(0, 1000, 100)
    ]
    return result


if __name__ == "__main__":
    data = [
        json.loads(line)
        for line in (Path(os.environ["BENCH_DIR"]) / "measurements.jsonl")
        .read_text()
        .splitlines()
    ]
    sets = validate(data)
    print(
        "Unprofiled million-row imports in seconds · warm throughput combines imports 2 and 3"
    )
    for name in SERIES:
        g = sets[name]
        print(
            name,
            *(round(x["seconds"], 3) for x in g[1:]),
            round(warm_rate(g)),
            "rows/s",
        )
    for name in PROFILES:
        print(name, metrics(sets[name][-1]))
    for name in ("pg-nest", "pg-ef"):
        print(name, sets[name][-1]["customerInserts"])
