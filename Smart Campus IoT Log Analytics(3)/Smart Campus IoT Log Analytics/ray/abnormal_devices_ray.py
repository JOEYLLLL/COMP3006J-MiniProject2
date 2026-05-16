#!/usr/bin/env python3
"""Ray extension analytics: abnormal device detection."""

from __future__ import annotations

import argparse
import csv
import json
import platform
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Any

import ray


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def parse_int(value: str | None) -> int | None:
    try:
        return int(float(value)) if value not in (None, "") else None
    except ValueError:
        return None


def parse_float(value: str | None) -> float | None:
    try:
        return float(value) if value not in (None, "") else None
    except ValueError:
        return None


@ray.remote
def analyze_partition(rows: list[dict[str, str]]) -> dict[str, Any]:
    """Analyze one row partition and return mergeable device-level facts."""
    devices: dict[str, dict[str, Any]] = {}

    for row in rows:
        device_id = row.get("device_id", "").strip()
        if not device_id:
            continue

        building = row.get("building", "").strip() or "Unknown"
        sensor_type = row.get("sensor_type", "").strip()
        status = row.get("status", "").strip().upper()
        battery_level = parse_int(row.get("battery_level"))
        value = parse_float(row.get("value"))

        if device_id not in devices:
            devices[device_id] = {
                "building_counts": {},
                "low_battery": False,
                "error_count": 0,
                "high_temperature_count": 0,
            }

        facts = devices[device_id]
        facts["building_counts"][building] = facts["building_counts"].get(building, 0) + 1
        if battery_level is not None and battery_level < 20:
            facts["low_battery"] = True
        if status == "ERROR":
            facts["error_count"] += 1
        if sensor_type == "temperature" and value is not None and value > 32:
            facts["high_temperature_count"] += 1

    return devices


def load_rows(input_csv: Path) -> list[dict[str, str]]:
    with input_csv.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def partition_rows(rows: list[dict[str, str]], chunk_size: int) -> list[list[dict[str, str]]]:
    return [rows[index : index + chunk_size] for index in range(0, len(rows), chunk_size)]


def merge_partials(partials: list[dict[str, Any]]) -> dict[str, Any]:
    merged: dict[str, dict[str, Any]] = {}

    for partial in partials:
        for device_id, facts in partial.items():
            if device_id not in merged:
                merged[device_id] = {
                    "building_counts": Counter(),
                    "low_battery": False,
                    "error_count": 0,
                    "high_temperature_count": 0,
                }

            target = merged[device_id]
            target["building_counts"].update(facts["building_counts"])
            target["low_battery"] = target["low_battery"] or facts["low_battery"]
            target["error_count"] += facts["error_count"]
            target["high_temperature_count"] += facts["high_temperature_count"]

    return merged


def reason_list(facts: dict[str, Any]) -> list[str]:
    reasons = []
    if facts["low_battery"]:
        reasons.append("low battery")
    if facts["error_count"] >= 3:
        reasons.append("repeated errors")
    if facts["high_temperature_count"] >= 3:
        reasons.append("repeated high temperature")
    return reasons


def choose_building(building_counts: Counter[str]) -> str:
    if not building_counts:
        return "Unknown"
    return sorted(building_counts.items(), key=lambda item: (-item[1], item[0]))[0][0]


def build_output_rows(merged: dict[str, Any]) -> list[dict[str, str]]:
    output_rows: list[dict[str, str]] = []
    for device_id, facts in merged.items():
        reasons = reason_list(facts)
        if reasons:
            output_rows.append(
                {
                    "device_id": device_id,
                    "building": choose_building(facts["building_counts"]),
                    "reason": "; ".join(reasons),
                }
            )
    return sorted(output_rows, key=lambda row: row["device_id"])


def write_csv(output_path: Path, rows: list[dict[str, str]]) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["device_id", "building", "reason"])
        writer.writeheader()
        writer.writerows(rows)


def project_path(path: Path) -> str:
    try:
        return str(path.relative_to(PROJECT_ROOT))
    except ValueError:
        return str(path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Detect abnormal devices using Ray remote tasks.")
    parser.add_argument("--input", default=str(PROJECT_ROOT / "data" / "iot_logs.csv"))
    parser.add_argument("--output", default=str(PROJECT_ROOT / "outputs" / "ray_abnormal_devices.csv"))
    parser.add_argument("--summary", default=str(PROJECT_ROOT / "outputs" / "ray_runtime_summary.json"))
    parser.add_argument("--chunk-size", type=int, default=5000)
    args = parser.parse_args()

    input_csv = Path(args.input).resolve()
    output_path = Path(args.output).resolve()
    summary_path = Path(args.summary).resolve()

    start = time.perf_counter()
    rows = load_rows(input_csv)
    partitions = partition_rows(rows, args.chunk_size)

    ray.init(ignore_reinit_error=True, include_dashboard=False, log_to_driver=False)
    try:
        partial_refs = [analyze_partition.remote(partition) for partition in partitions]
        partials = ray.get(partial_refs)
    finally:
        ray.shutdown()

    merged = merge_partials(partials)
    abnormal_rows = build_output_rows(merged)
    elapsed = time.perf_counter() - start

    write_csv(output_path, abnormal_rows)
    summary = {
        "environment": {
            "mode": "Ray local mode with remote tasks",
            "python": sys.version.split()[0],
            "ray": ray.__version__,
            "platform": platform.platform(),
        },
        "input": project_path(input_csv),
        "rows": len(rows),
        "chunk_size": args.chunk_size,
        "partitions": len(partitions),
        "abnormal_devices": len(abnormal_rows),
        "seconds": round(elapsed, 6),
        "output": project_path(output_path),
    }
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    print(f"abnormal devices: {len(abnormal_rows)}")
    print(f"output: {output_path.relative_to(PROJECT_ROOT)}")
    print(f"runtime summary: {summary_path.relative_to(PROJECT_ROOT)}")


if __name__ == "__main__":
    main()
