#!/usr/bin/env python3
"""Validate MapReduce and Ray outputs against a sequential reference calculation."""

from __future__ import annotations

import argparse
import csv
import json
from collections import Counter
from pathlib import Path
from typing import Any


PROJECT_ROOT = Path(__file__).resolve().parents[1]
ISSUE_STATUSES = {"WARNING", "ERROR"}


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


def load_rows(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def read_tsv_counts(path: Path) -> dict[str, int]:
    counts: dict[str, int] = {}
    with path.open("r", encoding="utf-8", newline="") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            key, value = line.split("\t", 1)
            counts[key] = int(value)
    return counts


def read_top_devices(path: Path) -> list[tuple[str, int]]:
    return [(key, value) for key, value in read_tsv_counts(path).items()]


def expected_abnormal_rows(rows: list[dict[str, str]]) -> list[dict[str, str]]:
    devices: dict[str, dict[str, Any]] = {}
    for row in rows:
        device_id = row["device_id"]
        facts = devices.setdefault(
            device_id,
            {
                "building_counts": Counter(),
                "low_battery": False,
                "error_count": 0,
                "high_temperature_count": 0,
            },
        )
        facts["building_counts"][row["building"]] += 1

        battery_level = parse_int(row.get("battery_level"))
        value = parse_float(row.get("value"))
        if battery_level is not None and battery_level < 20:
            facts["low_battery"] = True
        if row.get("status", "").upper() == "ERROR":
            facts["error_count"] += 1
        if row.get("sensor_type") == "temperature" and value is not None and value > 32:
            facts["high_temperature_count"] += 1

    output = []
    for device_id, facts in devices.items():
        reasons = []
        if facts["low_battery"]:
            reasons.append("low battery")
        if facts["error_count"] >= 3:
            reasons.append("repeated errors")
        if facts["high_temperature_count"] >= 3:
            reasons.append("repeated high temperature")
        if not reasons:
            continue
        building = sorted(facts["building_counts"].items(), key=lambda item: (-item[1], item[0]))[0][0]
        output.append({"device_id": device_id, "building": building, "reason": "; ".join(reasons)})
    return sorted(output, key=lambda row: row["device_id"])


def read_abnormal_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        return sorted(list(csv.DictReader(handle)), key=lambda row: row["device_id"])


def select_abnormal_trace(rows: list[dict[str, str]], abnormal_rows: list[dict[str, str]]) -> dict[str, Any]:
    selected = abnormal_rows[0]["device_id"]
    device_rows = [row for row in rows if row["device_id"] == selected]
    return {
        "device_id": selected,
        "records": len(device_rows),
        "min_battery": min(parse_int(row.get("battery_level")) for row in device_rows if parse_int(row.get("battery_level")) is not None),
        "error_count": sum(1 for row in device_rows if row.get("status") == "ERROR"),
        "high_temperature_count": sum(
            1
            for row in device_rows
            if row.get("sensor_type") == "temperature"
            and (parse_float(row.get("value")) is not None and parse_float(row.get("value")) > 32)
        ),
        "output_reason": abnormal_rows[0]["reason"],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate project outputs.")
    parser.add_argument("--input", default=str(PROJECT_ROOT / "data" / "iot_logs.csv"))
    parser.add_argument("--output-dir", default=str(PROJECT_ROOT / "outputs"))
    args = parser.parse_args()

    input_csv = Path(args.input).resolve()
    output_dir = Path(args.output_dir).resolve()
    rows = load_rows(input_csv)

    expected_sensor_counts = dict(sorted(Counter(row["sensor_type"] for row in rows).items()))
    expected_issue_counts = dict(
        sorted(Counter(row["building"] for row in rows if row["status"] in ISSUE_STATUSES).items())
    )
    expected_top_devices = sorted(Counter(row["device_id"] for row in rows).items(), key=lambda item: (-item[1], item[0]))[:10]
    expected_abnormal = expected_abnormal_rows(rows)

    actual_sensor_counts = read_tsv_counts(output_dir / "mapreduce_sensor_counts.tsv")
    actual_issue_counts = read_tsv_counts(output_dir / "mapreduce_warning_error_by_building.tsv")
    actual_top_devices = read_top_devices(output_dir / "mapreduce_top_devices.tsv")
    actual_abnormal = read_abnormal_csv(output_dir / "ray_abnormal_devices.csv")

    checks = {
        "sensor_counts_match": actual_sensor_counts == expected_sensor_counts,
        "warning_error_by_building_match": actual_issue_counts == expected_issue_counts,
        "top_devices_match": actual_top_devices == expected_top_devices,
        "abnormal_devices_match": actual_abnormal == expected_abnormal,
    }
    if not all(checks.values()):
        raise AssertionError(json.dumps(checks, indent=2))

    trace = select_abnormal_trace(rows, expected_abnormal)
    summary_lines = [
        "Validation summary",
        "==================",
        f"Input rows checked: {len(rows)}",
        "",
        "MapReduce Output 1 - Event count by sensor type:",
        *[f"{key}\t{value}" for key, value in actual_sensor_counts.items()],
        "",
        "MapReduce Output 2 - WARNING/ERROR count by building:",
        *[f"{key}\t{value}" for key, value in actual_issue_counts.items()],
        "",
        "MapReduce Output 3 - Top 10 most active devices:",
        *[f"{key}\t{value}" for key, value in actual_top_devices],
        "",
        f"Ray abnormal devices: {len(actual_abnormal)}",
        "First 10 abnormal-device rows:",
        *[f"{row['device_id']},{row['building']},{row['reason']}" for row in actual_abnormal[:10]],
        "",
        "Concrete abnormal-device trace:",
        json.dumps(trace, indent=2),
        "",
        "All generated outputs match the sequential reference calculation.",
    ]
    summary_path = output_dir / "validation_summary.txt"
    summary_path.write_text("\n".join(summary_lines) + "\n", encoding="utf-8")

    print(json.dumps(checks, indent=2))
    print(f"validation summary: {summary_path.relative_to(PROJECT_ROOT)}")


if __name__ == "__main__":
    main()
