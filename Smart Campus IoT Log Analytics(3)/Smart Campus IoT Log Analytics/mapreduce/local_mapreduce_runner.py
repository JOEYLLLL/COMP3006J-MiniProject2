#!/usr/bin/env python3
"""Run the three MapReduce jobs locally with Hadoop-Streaming-compatible scripts."""

from __future__ import annotations

import argparse
import json
import platform
import subprocess
import sys
import time
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
JOB_DEFINITIONS = [
    {
        "name": "sensor_counts",
        "mapper": PROJECT_ROOT / "mapreduce" / "sensor_count_mapper.py",
        "reducer": PROJECT_ROOT / "mapreduce" / "sensor_count_reducer.py",
        "output": "mapreduce_sensor_counts.tsv",
    },
    {
        "name": "warning_error_by_building",
        "mapper": PROJECT_ROOT / "mapreduce" / "warning_error_by_building_mapper.py",
        "reducer": PROJECT_ROOT / "mapreduce" / "warning_error_by_building_reducer.py",
        "output": "mapreduce_warning_error_by_building.tsv",
    },
    {
        "name": "top_devices",
        "mapper": PROJECT_ROOT / "mapreduce" / "top_devices_mapper.py",
        "reducer": PROJECT_ROOT / "mapreduce" / "top_devices_reducer.py",
        "output": "mapreduce_top_devices.tsv",
    },
]


def run_process(script_path: Path, input_text: str | None = None, input_path: Path | None = None) -> str:
    stdin = None
    opened_file = None
    if input_path is not None:
        opened_file = input_path.open("r", encoding="utf-8-sig", newline="")
        stdin = opened_file

    try:
        result = subprocess.run(
            [sys.executable, str(script_path)],
            input=input_text,
            stdin=stdin,
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=True,
        )
    finally:
        if opened_file is not None:
            opened_file.close()

    if result.stderr:
        print(result.stderr, file=sys.stderr)
    return result.stdout


def sort_shuffle(mapper_output: str) -> str:
    lines = [line for line in mapper_output.splitlines() if line.strip()]
    lines.sort(key=lambda line: line.split("\t", 1)[0])
    return "\n".join(lines) + ("\n" if lines else "")


def run_job(job: dict[str, object], input_csv: Path, output_dir: Path) -> dict[str, object]:
    start = time.perf_counter()
    mapped = run_process(job["mapper"], input_path=input_csv)  # type: ignore[arg-type]
    shuffled = sort_shuffle(mapped)
    reduced = run_process(job["reducer"], input_text=shuffled)  # type: ignore[arg-type]
    output_path = output_dir / str(job["output"])
    output_path.write_text(reduced, encoding="utf-8", newline="")
    elapsed = time.perf_counter() - start
    return {
        "job": job["name"],
        "output": str(output_path.relative_to(PROJECT_ROOT)),
        "seconds": round(elapsed, 6),
        "emitted_pairs": len([line for line in mapped.splitlines() if line.strip()]),
    }


def count_data_rows(input_csv: Path) -> int:
    with input_csv.open("r", encoding="utf-8-sig", newline="") as handle:
        return max(sum(1 for _ in handle) - 1, 0)


def project_path(path: Path) -> str:
    try:
        return str(path.relative_to(PROJECT_ROOT))
    except ValueError:
        return str(path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run local MapReduce baseline analytics.")
    parser.add_argument("--input", default=str(PROJECT_ROOT / "data" / "iot_logs.csv"))
    parser.add_argument("--output-dir", default=str(PROJECT_ROOT / "outputs"))
    args = parser.parse_args()

    input_csv = Path(args.input).resolve()
    output_dir = Path(args.output_dir).resolve()
    output_dir.mkdir(parents=True, exist_ok=True)

    runs = [run_job(job, input_csv, output_dir) for job in JOB_DEFINITIONS]
    summary = {
        "environment": {
            "mode": "local MapReduce runner simulating Hadoop Streaming shuffle/sort",
            "python": sys.version.split()[0],
            "platform": platform.platform(),
        },
        "input": project_path(input_csv),
        "rows": count_data_rows(input_csv),
        "jobs": runs,
    }
    summary_path = output_dir / "mapreduce_runtime_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    for run in runs:
        print(f"{run['job']}: {run['output']} ({run['seconds']}s)")
    print(f"runtime summary: {summary_path.relative_to(PROJECT_ROOT)}")


if __name__ == "__main__":
    main()
