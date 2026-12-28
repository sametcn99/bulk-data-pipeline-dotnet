"""Build a self-contained report from the checked comparison and diagnostic files."""

import argparse
import json
import os
from datetime import UTC, datetime
from pathlib import Path

from workload_summary import summarize
from write_summary import diagnostics


def render(data, output):
    template = Path(__file__).with_suffix(".html").read_text()
    assert template.count("<!--MEASUREMENTS-->") == 1
    # Keep the JSON data inside its non-executable script element.
    payload = json.dumps(data, separators=(",", ":"), allow_nan=False).replace(
        "<", "\\u003c"
    )
    output.write_text(template.replace("<!--MEASUREMENTS-->", payload))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "destination", type=Path, help="Directory for workloads.json and workloads.html"
    )
    parser.add_argument(
        "--note",
        action="append",
        default=[],
        help="Optional local run or exclusion note",
    )
    args = parser.parse_args()
    root = Path(os.environ["BENCH_DIR"])
    data = summarize(root / "trials")
    data["diagnostics"] = diagnostics(root, data["runs"])
    data["publishedUTC"] = datetime.now(UTC).date().isoformat()
    data["notes"] = args.note
    args.destination.mkdir(parents=True, exist_ok=True)
    render(data, args.destination / "workloads.html")
    (args.destination / "workloads.json").write_text(
        json.dumps(data, indent=2, allow_nan=False) + "\n"
    )
