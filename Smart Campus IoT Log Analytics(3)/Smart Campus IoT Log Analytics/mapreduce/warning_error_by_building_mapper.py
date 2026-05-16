#!/usr/bin/env python3
"""Mapper for Output 2: WARNING/ERROR count by building."""

import csv
import sys


BUILDING_INDEX = 2
STATUS_INDEX = 8
ISSUE_STATUSES = {"WARNING", "ERROR"}


def main() -> None:
    reader = csv.reader(sys.stdin)
    for row in reader:
        if not row or row[0] == "timestamp":
            continue
        if len(row) <= STATUS_INDEX:
            continue
        status = row[STATUS_INDEX].strip().upper()
        if status in ISSUE_STATUSES:
            building = row[BUILDING_INDEX].strip()
            if building:
                print(f"{building}\t1")


if __name__ == "__main__":
    main()
