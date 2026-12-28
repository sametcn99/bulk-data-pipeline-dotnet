"""Validate the isolated parser and SQL statement experiments against timed runs."""

import json


def diagnostics(root, runs):
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    controls = {
        r["case"]: r
        for r in runs
        if r["engine"] == "optimistic"
        and r["suite"] in ("million", "mix")
        and r["case"] in ("ordered", "invalid", "mixed")
        and "profile" not in r
    }
    output = []
    for name in ("previous-parser", "final", "statement-batch", "statement-row"):
        statements = name.startswith("statement-")
        cases = (
            ["warm", "invalid", "mixed"]
            if statements
            else ["warm", "1m", "invalid", "mixed"]
        )
        file = root / name / "measurements.jsonl"
        rows = [json.loads(line) for line in file.read_text().splitlines()]
        assert [r["case"] for r in rows] == cases, file
        assert len({r["workerPid"] for r in rows}) == 1
        for r in rows[1:]:
            case = r["case"]
            control = controls["ordered" if case == "1m" else case]
            assert r["trial"] == (name if statements else name + "-profile")
            assert (
                r["label"] == "prepared"
                and r["batch"] == 1000
                and r["startingRows"] == 0
            )
            assert r["commandLimit"] is None and r["tiered"] and r["loh1MiB"]
            assert r["optimistic"] and r["insertModel"] and r["setBased"]
            assert r["errorBatches"] == (name != "statement-row")
            assert (
                r["records"] == control["records"]
                and r["invalid"] == control["invalid"]
            )
            assert (
                r["sha256"] == control["inputHashes"]
                and r["reportDigest"] == control["reportDigest"]
            )
            assert r["customerDigest"] == control["customerDigest"]
            assert ("customerInserts" in r) == statements
            assert len(r["allocationWindows"]) == 1
            batches = r["profile"]
            assert len(batches) == r["records"] // 1000
            assert all(
                b["Committed"]
                and b["Attempts"] == 1
                and b["Rows"] == 1000
                and b["DuplicateRows"] == 0
                and b["failures"] == 0
                for b in batches
            )
            assert sum(b["InvalidRows"] for b in batches) == r["invalid"]
            assert all(
                b["beforeFirstCommandBytes"] + b["inCommandBytes"] + b["otherSaveBytes"]
                == b["SaveBytes"]
                for b in batches
            )
            values = {
                **r["allocationWindows"][0],
                **{
                    key: sum(b[key] for b in batches)
                    for key in (
                        "ValidationMs",
                        "ValidationBytes",
                        "ClassificationBytes",
                        "TrackingMs",
                        "TrackingBytes",
                        "SaveMs",
                        "SaveBytes",
                        "beforeFirstCommandBytes",
                        "inCommandBytes",
                        "otherSaveBytes",
                        "commands",
                        "writes",
                    )
                },
            }
            if statements:
                assert r["customerInserts"]["rows"] == control["success"]
                assert r["customerInserts"]["calls"] == sum(
                    b["InvalidRows"] < b["Rows"] for b in batches
                )
                assert r["errorInserts"]["rows"] == control["invalid"]
                expected = (
                    sum(b["InvalidRows"] > 0 for b in batches)
                    if r["errorBatches"]
                    else control["invalid"]
                )
                assert r["errorInserts"]["calls"] == expected
                values.update(
                    customerInserts=r["customerInserts"], errorInserts=r["errorInserts"]
                )
            output.append(
                dict(
                    name=name,
                    case=case,
                    rows=r["records"],
                    invalid=r["invalid"],
                    customerDigest=r["customerDigest"],
                    reportDigest=r["reportDigest"],
                    inputHashes=r["sha256"],
                    **values,
                )
            )
    return output
