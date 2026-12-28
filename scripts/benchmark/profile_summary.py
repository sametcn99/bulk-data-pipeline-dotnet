"""Compare only like-for-like cases, excluding warm-ups from timing medians."""

import json
import math
import os
from pathlib import Path
from statistics import median

SCREENS = {
    "cdefault": (1000, None),
    "c50": (1000, 50),
    "c100": (1000, 100),
    "r500": (500, None),
    "r2000": (2000, None),
    "r4000": (4000, None),
}
CASES = ("10k", "100k", "mixed", "invalid", "pair", "1m")
HOSTS = ("nest", "ef", "prepared")


def batch_metrics(row):
    samples = row["profile"]
    tx = sorted(b["TransactionMs"] for b in samples if b["Committed"])
    if sum(b["Rows"] for b in samples if b["Committed"]) != row["records"]:
        raise ValueError("Missing committed rows")
    return {
        "batches": len(tx),
        "p95ms": tx[math.ceil(0.95 * len(tx)) - 1],
        "retries": sum(b["Attempts"] - 1 for b in samples),
        **{
            k: sum(b[k] for b in samples)
            for k in (
                "commands",
                "writes",
                "failures",
                "SaveMs",
                "TrackingMs",
                "TransactionMs",
                "commandMs",
                "writeMs",
                "totalMs",
            )
        },
    }


def load(rows):
    fingerprints = {}
    index = {}
    for row in rows:
        case = row["case"]
        key = row["trial"], row["label"], case
        if key in index:
            raise ValueError(f"Duplicate {key}")
        index[key] = row
        fingerprint = [row[k] for k in ("records", "invalid", "sha256", "reportDigest")]
        if fingerprints.setdefault(case, fingerprint) != fingerprint:
            raise ValueError(f"Mismatch {key}")
    screen = {}
    for name, (size, limit) in SCREENS.items():
        runs = [index[name + suffix, "ef", "100k"] for suffix in ("", "-2", "-3")]
        for row in runs:
            if (row["batch"], row["commandLimit"]) != (size, limit) or not row.get(
                "tiered", True
            ):
                raise ValueError(f"Unexpected settings {name}")
        screen[name] = [{**row, **batch_metrics(row)} for row in runs]
    matched = {}
    for case in CASES:
        for label in HOSTS:
            runs = [
                index[f"validate-{i}", label, case]
                for i in ((1, 2, 3) if case in CASES[:2] else (1,))
            ]
            for row in runs:
                if (
                    row["batch"] != 1000
                    or row["commandLimit"]
                    or "profile" in row
                    or (label != "nest" and row["tiered"] != (label == "ef"))
                ):
                    raise ValueError(f"Unexpected validation settings {label} {case}")
            matched[label, case] = runs
    return screen, matched


def med(group, field="seconds"):
    return median(x[field] for x in group)


if __name__ == "__main__":
    data = [
        json.loads(line)
        for line in (Path(os.environ["BENCH_DIR"]) / "measurements.jsonl")
        .read_text()
        .splitlines()
    ]
    profiles, groups = load(data)
    print("100k profile medians · milliseconds except counts")
    fields = (
        "batches",
        "commands",
        "writes",
        "SaveMs",
        "TrackingMs",
        "p95ms",
        "retries",
        "failures",
    )
    print("trial", *fields)
    for key, group in profiles.items():
        print(key, *(round(med(group, f), 2) for f in fields))
    print("Unprofiled seconds · median and [min,max]")
    for (host, case), group in groups.items():
        times = [r["seconds"] for r in group]
        print(
            f"{host:10} {case:8} {med(group):7.3f} [{min(times):.3f}, {max(times):.3f}] {med(group, 'rps'):,.0f} rows/s"
        )
