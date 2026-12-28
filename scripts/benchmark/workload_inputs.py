"""Deterministic permutations of the original project's synthetic fixtures."""

import hashlib
import json
import os
import random
import re
from pathlib import Path

# Match the memory and WAL targets in each large-table and eight-file test.
STRESS = ("concurrent", "recovery", "scale")
STRESS_SETTINGS = {
    "shared_buffers": "768MB",
    "max_wal_size": "2GB",
}

SEED = 271828
MILLION = 1_000_000
BASE = 30_000_000_000
ID_PATTERN = re.compile(rb",91[0-9]{9},")


def make_inputs(root):
    folder = root / "csv"
    manifest = {}

    def read(suffix, size):
        with (folder / f"customers-{suffix}.csv").open("rb") as source:
            head = source.readline()
            data = source.readlines()
        if len(data) != size or not data[-1].endswith(b"\n"):
            raise ValueError(
                "Expected one complete LF-terminated line per benchmark record"
            )
        return head, data

    def save(name, count, lines):
        path = folder / f"{name}.csv"
        if path.is_symlink():
            raise ValueError("Refusing to overwrite symlinks")
        temp = path.with_suffix(".tmp")
        with temp.open("wb") as dest:
            dest.write(header)
            n = 0
            for line in lines:
                dest.write(line)
                n += 1
            assert n == count
        temp.replace(path)
        with path.open("rb") as f:
            manifest[name] = {
                "rows": n,
                "sha256": hashlib.file_digest(f, "sha256").hexdigest(),
            }
        print(name, n, flush=True)

    def replace(line, key):
        result, n = ID_PATTERN.subn(b"," + str(key).encode() + b",", line)
        if n != 1:
            raise ValueError("Expected one national ID in the fixture")
        return result

    header, small = read("100000", 100_000)
    rng = random.Random(SEED)
    rng.shuffle(small)
    save("random-100k", 100_000, small)
    # Ten copies of each key. Distinct payloads expose a wrong first winner.
    save(
        "repeat-90",
        100_000,
        (
            replace(row, 91_000_000_001 + 2 * (i % 10_000))
            for i, row in enumerate(small)
        ),
    )
    _, ordered = read("1000000", MILLION)
    permutation = list(range(MILLION))
    rng.shuffle(permutation)
    save("random-1m", MILLION, (ordered[i] for i in permutation))
    # Existing keys are multiples of 20. Spread unique new keys between
    # them across the full populated range, including middle index pages.
    for size, seeded, offset in ((5, 5, 1), (10, 9, 2), (20, 18, 3)):
        save(
            f"spread-{size}m",
            MILLION,
            (replace(ordered[i], BASE + 20 * seeded * i + offset) for i in permutation),
        )
    del permutation
    _, second = read("1000000-1000000", MILLION)
    ordered.extend(second[:500_000])
    del second
    # Four pairs with 125k shared and 125k private records per file.
    # Identical payloads for shared keys keep the outcome deterministic
    # even though either file is allowed to win each race.
    for pair in range(4):
        for side in range(2):
            start = pair * 375_000 + side * 125_000
            data = ordered[start : start + 250_000]
            rng.shuffle(data)
            save(f"lane-{2 * pair + side}", 250_000, data)
    (root / "workload-inputs.json").write_text(
        json.dumps({"seed": SEED, "files": manifest}, indent=2) + "\n"
    )


if __name__ == "__main__":
    make_inputs(Path(os.environ["BENCH_DIR"]))
