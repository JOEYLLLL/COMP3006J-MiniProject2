#!/usr/bin/env python3
"""Reducer for Output 2: WARNING/ERROR count by building."""

import sys


def emit(key, count):
    if key is not None:
        print(f"{key}\t{count}")


def main():
    current_key = None
    current_count = 0

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        key, value = line.split("\t", 1)
        if key != current_key:
            emit(current_key, current_count)
            current_key = key
            current_count = 0
        current_count += int(value)

    emit(current_key, current_count)


if __name__ == "__main__":
    main()
