#!/usr/bin/env python3
"""Mapper for Output 1: event count by sensor type."""

import csv
import sys


SENSOR_TYPE_INDEX = 5


def main() -> None:
    reader = csv.reader(sys.stdin)
    for row in reader:
        if not row or row[0] == "timestamp":
            continue
        if len(row) <= SENSOR_TYPE_INDEX:
            continue
        sensor_type = row[SENSOR_TYPE_INDEX].strip()
        if sensor_type:
            print(f"{sensor_type}\t1")


if __name__ == "__main__":
    main()
