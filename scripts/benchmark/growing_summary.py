"""Validate equivalent inputs and customer payloads before comparing rates."""

import json
import os
from pathlib import Path
from statistics import mean


def summarize(rows):
    records = {}
    for row in rows:
        if row["case"] == "warm" or row["trial"] == "set-check":
            continue
        key = (row["trial"], row["case"])
        if key in records:
            raise ValueError(f"Duplicate measurement {key}")
        records[key] = row

    timings = {}
    for engine in ("nest", "row", "set"):
        runs = []
        for repeat in (1, 2):
            trial = engine + str(repeat)
            a, b = (records[trial, k] for k in ("1m", "grow"))
            assert a["workerPid"] == b["workerPid"]
            assert a["iteration"] == 1 and b["iteration"] == 2
            assert a["startingRows"] == 0 and b["startingRows"] == 1000000
            assert a["sha256"] != b["sha256"]
            for r in (a, b):
                assert r["records"] == 1000000 and r["invalid"] == 0
                assert (
                    r["batch"] == 1000
                    and "profile" not in r
                    and "customerInserts" not in r
                )
                assert r["sha256"] == records["nest1", r["case"]]["sha256"]
                assert r["setBased"] == (engine == "set")
                if engine == "nest":
                    assert r["label"] == "nest"
                else:
                    assert (
                        r["label"] == "prepared"
                        and r["insertModel"]
                        and r["optimistic"]
                        and r["loh1MiB"]
                    )
            assert b["customerDigest"] == records["nest1", "grow"]["customerDigest"]
            runs.append([a, b])
        timings[engine] = {
            "empty": mean(pair[0]["seconds"] for pair in runs),
            "populated": mean(pair[1]["seconds"] for pair in runs),
            "rate": 4000000 / sum(r["seconds"] for pair in runs for r in pair),
            "cpu": mean(r["workerCPU"] for pair in runs for r in pair),
            "rss": max(r["workerMiB"] for pair in runs for r in pair),
        }
    profiles = {}
    for engine in ("row", "set"):
        r = records[engine + "-profile", "1m"]
        assert (
            r["setBased"] == (engine == "set")
            and r["sha256"] == records["nest1", "1m"]["sha256"]
        )
        batches = r["profile"]
        assert len(batches) == 1000 and all(
            b["Committed"] and b["Attempts"] == 1 for b in batches
        )
        totals = {
            k: sum(b[k] for b in batches)
            for k in (
                "SaveBytes",
                "TrackingBytes",
                "beforeFirstCommandBytes",
                "inCommandBytes",
                "otherSaveBytes",
                "SaveMs",
                "writes",
                "commands",
            )
        }
        assert totals["SaveBytes"] == sum(
            totals[k]
            for k in ("beforeFirstCommandBytes", "inCommandBytes", "otherSaveBytes")
        )
        assert r["customerInserts"]["calls"] == (1000 if engine == "set" else 1000000)
        sample = records[engine + "-ticks", "100k"]
        assert (
            sample["setBased"] == r["setBased"]
            and sample["sha256"] == records["row-ticks", "100k"]["sha256"]
        )
        ticks = sample["saveAllocationTicks"]
        profiles[engine] = {
            **totals,
            **r["allocationWindows"][0],
            **r["customerInserts"],
            "ticks": sum(ticks.values()),
            "top": dict(sorted(ticks.items(), key=lambda p: -p[1])[:8]),
        }
    return {
        "timings": timings,
        "profiles": profiles,
        "digest": records["nest1", "grow"]["customerDigest"],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions required")
    path = Path(os.environ["BENCH_DIR"]) / "measurements.jsonl"
    print(
        json.dumps(
            summarize([json.loads(s) for s in path.read_text().splitlines()]), indent=2
        )
    )
