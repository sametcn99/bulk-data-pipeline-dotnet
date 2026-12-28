"""Fail closed on missing series, mismatched data or contaminated timing results."""

import argparse
import json
import math
import os
from collections import defaultdict
from pathlib import Path
from statistics import mean

from workload_inputs import SEED, STRESS, STRESS_SETTINGS

M = 1_000_000
MIX = ["db-0", "db-10", "db-50", "db-90", "db-100", "in-file-90", "mixed", "invalid"]
LANES = [f"lane-{i}" for i in range(8)]
CASES = {
    "mix": MIX,
    "million": ["ordered", "random", "db-90", "db-100"],
    "aligned": ["random", "db-90", "invalid"],
    "cold": ["cold-1", "warm-1", "cold-2", "warm-2"],
    "scale": ["spread-5m", "spread-10m", "spread-20m"],
    "concurrent": ["eight-files"],
    "recovery": ["worker-loss"],
}
MATRIX = {
    "mix": (["nest", "optimistic", "preflight", "returning", "row-errors"], 2),
    "million": (["nest", "optimistic", "preflight", "returning"], 2),
    "aligned": (["nest", "optimistic"], 2),
    "cold": (["nest", "optimistic"], 1),
    "scale": (["nest", "optimistic"], 1),
    "concurrent": (["nest", "optimistic", "preflight", "returning"], 2),
    "recovery": (["nest", "optimistic", "preflight", "returning"], 1),
}
PROFILES = ["optimistic", "preflight", "returning", "row-errors"]


def check_series(series, suite, engine, trial, profile):
    by_name = {r["case"]: r for r in series}
    expected = CASES[suite].copy()
    if suite == "million" and trial % 2 == 0:
        expected[:2] = reversed(expected[:2])
    assert len(by_name) == len(series) and list(by_name) == expected, (
        engine,
        suite,
        trial,
        "missing or out-of-order case",
    )
    for r in series:
        assert (r["suite"], r["engine"], r["trial"]) == (suite, engine, trial)
        assert ("profile" in r) == profile
        assert r["batchSize"] == 1000
        assert r.get("databaseOverrides", {}) == (
            STRESS_SETTINGS if suite in STRESS else {}
        )
        assert r["duplicateMode"] == {"nest": "unnest", "row-errors": "optimistic"}.get(
            engine, engine
        )
        assert r["errorBatches"] == (engine not in ("nest", "row-errors"))
        assert r["tableSignature"] and r["polls"] > 0
        assert 0 < r["uploadSeconds"] <= r["seconds"] < 601
        assert math.isclose(r["rowsPerSecond"], r["records"] / r["seconds"])
        assert r["records"] == {
            "mix": 100_000,
            "concurrent": 2 * M,
            "recovery": 2 * M,
        }.get(suite, 100_000 if suite == "aligned" and r["case"] != "random" else M)
        assert r["invalid"] == {"mixed": 5000, "invalid": 80_000}.get(r["case"], 0)
        if not r["case"].startswith("db-"):
            assert r["duplicates"] == {
                "in-file-90": 90_000,
                "eight-files": 500_000,
                "worker-loss": 500_000,
            }.get(r["case"], 0)
            if suite != "scale":
                assert r["startingRows"] == 0
        assert len(r["files"]) == len(r["inputHashes"]) == len(r["fileMetrics"])
        assert r["success"] == sum(f["success"] for f in r["fileMetrics"])
        assert r["duplicates"] == sum(f["duplicates"] for f in r["fileMetrics"])
        assert all(
            f["rows"] == f["success"] + f["duplicates"] + r["invalid"]
            for f in r["fileMetrics"]
        )
        if suite not in ("concurrent", "recovery"):
            assert len(r["files"]) == 1
        else:
            assert all(
                f["rows"] == 250_000 and f["success"] >= 125_000
                for f in r["fileMetrics"]
            )
            assert all(
                sum(f["success"] for f in r["fileMetrics"][i : i + 2]) == 375_000
                for i in range(0, 8, 2)
            )
        assert r["success"] + r["invalid"] + r["duplicates"] == r["records"]
        assert r["after"]["deadlocks"] == r["before"]["deadlocks"]
        assert r["after"]["wal"] >= r["before"]["wal"]
        assert r["records"] == sum(m["rows"] for m in r["fileMetrics"])
        assert r["customerDigest"] and r["inputHashes"]
        if r["invalid"] + r["duplicates"]:
            assert r["errorDigest"]
            if len(r["files"]) == 1:
                assert r["reportDigest"]
                assert r["reportSeconds"] > 0
        else:
            assert r["errorDigest"] is None
        if len(r["files"]) > 1 or r["invalid"] + r["duplicates"] == 0:
            assert r["reportDigest"] is None and r["reportSeconds"] is None
        if profile:
            p = r["profile"]
            assert (
                p["InvalidRows"] == r["invalid"]
                and p["DuplicateRows"] == r["duplicates"]
            )
            assert (
                p["allocatedBytes"] > 0
                and p["writes"] > 0
                and p["commands"] >= p["writes"]
            )
            # With one isolated file, one confirmed collision switches the
            # entire attempt to preflight. Other modes should never retry.
            collisions = int(r["duplicateMode"] == "optimistic" and r["duplicates"] > 0)
            assert p["failures"] == collisions
            assert p["Attempts"] == r["records"] // r["batchSize"] + collisions
        if suite in ("concurrent", "recovery"):
            assert r["concurrentSlots"] == 2 and r["files"] == LANES
            assert (r["success"], r["duplicates"]) == (1_500_000, 500_000)
        if suite == "concurrent":
            assert len(r["pairOverlapSeconds"]) == 4 and any(r["pairOverlapSeconds"])
        if suite == "recovery":
            fault = r["crash"]
            assert (
                len(fault["durableAtRestart"]) == len(fault["resumedAfterSeconds"]) == 2
            )
            assert (
                fault["resumedAfterSeconds"].keys() == fault["durableAtRestart"].keys()
            )
            assert all(
                0 < elapsed < r["seconds"]
                for elapsed in fault["resumedAfterSeconds"].values()
            )
            assert (
                r["crash"]["replacement"] != r["workerPid"]
                and min(r["crash"]["committedBeforeKill"]) >= 1000
            )
            durable = fault["durableAtRestart"]
            assert all(0 <= int(k) < len(LANES) for k in durable)
            assert len(fault["committedBeforeKill"]) == 2
            assert all(
                observed <= stored < 250_000
                for observed, stored in zip(
                    fault["committedBeforeKill"], durable.values(), strict=True
                )
            )
            assert 0 < fault["elapsed"] < r["seconds"]
            assert (
                fault["elapsed"] + max(fault["resumedAfterSeconds"].values())
                <= r["seconds"]
            )
            assert r["attempts"] == "1|6\n2|2"
        else:
            assert not r["crash"] and r["attempts"] == f"1|{len(r['files'])}"
        if suite == "scale":
            assert r["startingRows"] == int(r["case"].split("-")[1][:-1]) * M
            assert r["records"] == r["success"] == M
            assert r["after"]["keyIndex"] >= r["before"]["keyIndex"]
        if r["case"].startswith("db-"):
            target = r["records"] * int(r["case"].split("-")[1]) // 100
            assert r["startingRows"] == r["duplicates"] == target
    if suite == "cold":
        for n in (1, 2):
            a, b = (by_name[f"{state}-{n}"] for state in ("cold", "warm"))
            assert a["workerPid"] == b["workerPid"]
            assert (a["initialState"], b["initialState"]) == ("cold", "warm")
            assert a["startingRows"] == b["startingRows"] == 0
        assert len({r["workerPid"] for r in series}) == 2
    else:
        assert len({r["workerPid"] for r in series}) == 1 and all(
            r["initialState"] == "warm" for r in series
        )


def summarize(path):
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    runs = []
    signatures = set()
    fingerprints = {}
    schema = set()
    signatures_by_engine = defaultdict(set)
    storage = set()
    inputs = {}
    scenarios = {}
    manifest = json.loads((path.parent / "workload-inputs.json").read_text())

    assert manifest["seed"] == SEED
    assert set(manifest["files"]) == {
        "random-1m",
        "random-100k",
        "repeat-90",
        *LANES,
        *CASES["scale"],
    }

    def include(suite, engine, trial, profile=False):
        suffix = "-profile" if profile else ""
        file = path / f"{suite}-{engine}-{trial}{suffix}.json"
        records = json.loads(file.read_text())
        check_series(records, suite, engine, trial, profile)
        for r in records:
            case = r["case"].split("-")[0] if suite == "cold" else r["case"]
            scenario = (
                tuple(r["files"]),
                r["startingRows"],
                r["records"],
                r["success"],
                r["duplicates"],
                r["invalid"],
            )
            assert scenarios.setdefault((suite, case), scenario) == scenario, (
                file,
                case,
                "different inputs or outcomes",
            )
            if suite == "cold" or case == "random":
                assert r["files"] == ["random-1m"]
            if case == "ordered":
                assert r["files"] == ["customers-1000000"]
            if suite == "scale":
                assert r["files"] == [case]
            if case == "in-file-90":
                assert r["files"] == ["repeat-90"]
            if case in ("mixed", "invalid"):
                assert r["files"] == ["customers-100000-" + case]
            if case.startswith("db-"):
                assert r["files"] == [
                    "random-1m" if suite == "million" else "random-100k"
                ]
            for label, digest, metric in zip(
                r["files"], r["inputHashes"], r["fileMetrics"], strict=True
            ):
                assert inputs.setdefault(label, digest) == digest, (
                    file,
                    label,
                    "inconsistent bytes",
                )
                if label in manifest["files"]:
                    assert manifest["files"][label] == {
                        "sha256": digest,
                        "rows": metric["rows"],
                    }
            if suite in STRESS:
                storage.add(r["databaseStorage"])
            else:
                assert r.get("databaseStorage", "volume") == "volume"
            if suite != "aligned":
                signatures_by_engine["nest" if engine == "nest" else "ef"].add(
                    r["tableSignature"]
                )
            key = (tuple(r["inputHashes"]), r["startingRows"], r["records"])
            payload = (r["customerDigest"], r["errorDigest"], r["reportDigest"])
            assert fingerprints.setdefault(key, payload) == payload, (
                file,
                r["case"],
                "mismatched output",
            )
            if r["case"] in ("ordered", "random") or suite == "cold":
                signatures.add(r["customerDigest"])
            if suite == "aligned":
                schema.add(r["tableSignature"])
        runs.extend(records)

    for suite, (engines, count) in MATRIX.items():
        for engine in engines:
            for n in range(1, count + 1):
                include(suite, engine, n)
    for engine in PROFILES:
        include("mix", engine, 1, True)
    assert len(signatures) == 1 and len(schema) == 1
    assert (
        schema == signatures_by_engine["nest"] and len(signatures_by_engine["ef"]) == 1
    )
    assert set(manifest["files"]).issubset(inputs)
    assert len(storage) == 1 and storage.issubset({"volume", "btrfs-nocow"})
    groups = defaultdict(list)
    for r in runs:
        if "profile" in r:
            continue
        case = r["case"].split("-")[0] if r["suite"] == "cold" else r["case"]
        groups[(r["suite"], r["engine"], case)].append(r)
    comparisons = []
    for (suite, engine, case), items in groups.items():
        comparisons.append(
            {
                "suite": suite,
                "engine": engine,
                "case": case,
                "trials": len(items),
                "durationRange": [
                    min(r["seconds"] for r in items),
                    max(r["seconds"] for r in items),
                ],
                "seconds": mean(r["seconds"] for r in items),
                "rps": sum(r["records"] for r in items)
                / sum(r["seconds"] for r in items),
                "workerCPU": None
                if suite == "recovery"
                else mean(r["workerCPU"] for r in items),
                "peakMiB": max(r["workerMiB"] for r in items),
                "walBytes": mean(r["after"]["wal"] - r["before"]["wal"] for r in items),
                "reportSeconds": mean(r["reportSeconds"] for r in items)
                if items[0]["reportSeconds"] is not None
                else None,
            }
        )
    return {
        "timedRows": sum(
            r["records"] for r in runs if not r["crash"] and "profile" not in r
        ),
        "timedFiles": sum(
            len(r["files"]) for r in runs if not r["crash"] and "profile" not in r
        ),
        "profileRows": sum(r["records"] for r in runs if "profile" in r),
        "recoveryRows": sum(r["records"] for r in runs if r["crash"]),
        "distinctDataSets": len(fingerprints),
        "signature": next(iter(schema)),
        "stressStorage": next(iter(storage)),
        "inputSeed": manifest["seed"],
        "inputs": inputs,
        "efSignature": next(iter(signatures_by_engine["ef"])),
        "comparisons": comparisons,
        "runs": runs,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--diagnostics",
        action="store_true",
        help="Check and attach the isolated diagnose_writes.sh results",
    )
    args = parser.parse_args()
    root = Path(os.environ["BENCH_DIR"])
    data = summarize(root / "trials")
    if args.diagnostics:
        from write_summary import diagnostics

        data["diagnostics"] = diagnostics(root, data["runs"])
    print(json.dumps(data, indent=2))
