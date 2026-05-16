#!/usr/bin/env python3
"""Mapper for Output 3: device activity counts."""

import csv
import sys


DEVICE_ID_INDEX = 1


def main() -> None:
    reader = csv.reader(sys.stdin)
    for row in reader:
        if not row or row[0] == "timestamp":
            continue
        if len(row) <= DEVICE_ID_INDEX:
            continue
        device_id = row[DEVICE_ID_INDEX].strip()
        if device_id:
            print(f"{device_id}\t1")


if __name__ == "__main__":
    main()
