"""Validate the matched runs and report medians from measurements.jsonl."""

import json
import os
from pathlib import Path
from statistics import median

labels = ["nest", "base", "ef"]
cases = ["10k", "100k", "mixed", "invalid", "pair", "1m"]


def read_runs():
    rows = [
        json.loads(line)
        for line in (Path(os.environ["BENCH_DIR"]) / "measurements.jsonl")
        .read_text()
        .splitlines()
    ]
    seen = set()
    profiles = {}
    for row in rows:
        key = row["label"], row["trial"], row["case"]
        if key in seen:
            raise ValueError(f"Duplicate measurement {key}")
        seen.add(key)
        fingerprint = [
            row[field]
            for field in ("sha256", "records", "invalid", "reportDigest", "batch")
        ]
        if profiles.setdefault(row["case"], fingerprint) != fingerprint:
            raise ValueError(f"Input, batch or report mismatch {key}")
    return rows


def matched(rows):
    groups = {}
    for case in cases:
        for label in labels:
            if case in ("10k", "100k"):
                trials = (
                    ["1", "2", "3", "4", "5"] if label != "base" else ["1", "2", "3"]
                )
            else:
                trials = ["1", "4", "5"] if label != "base" else ["1"]
            group = [
                r
                for r in rows
                if r["label"] == label and r["case"] == case and r["trial"] in trials
            ]
            if len(group) != len(trials):
                raise ValueError(f"Incomplete {label} {case}")
            groups[label, case] = group
    return groups


if __name__ == "__main__":
    runs = read_runs()
    groups = matched(runs)
    print("case    build   n    seconds     range (s)      rows/s    CPU s    RSS MiB")
    for (label, case), group in groups.items():
        seconds = [r["seconds"] for r in group]

        def med(k, group=group):
            return median(r[k] for r in group)

        print(
            f"{case:8}{label:8}{len(group):1} {median(seconds):10.3f}  {min(seconds):6.3f}–{max(seconds):6.3f}  {med('rps'):9,.0f}  {med('workerCPU'):7.2f} {med('workerMiB'):9.1f}"
        )
    for row in runs:
        if row["case"] != "warm" and row not in groups.get(
            (row["label"], row["case"]), []
        ):
            print(
                "extra",
                row["label"],
                row["trial"],
                row["case"],
                round(row["seconds"], 3),
            )
