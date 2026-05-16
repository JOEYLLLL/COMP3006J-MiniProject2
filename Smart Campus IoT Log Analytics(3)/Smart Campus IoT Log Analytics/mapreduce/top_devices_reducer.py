#!/usr/bin/env python3
"""Reducer for Output 3: top 10 most active devices.

For Hadoop Streaming, run this reducer with one reducer task or use it as the
second-stage reducer after per-device counts have been combined.
"""

import sys


def main():
    counts = {}
    current_key = None
    current_count = 0

    def store(key, count):
        if key is not None:
            counts[key] = counts.get(key, 0) + count

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        key, value = line.split("\t", 1)
        if key != current_key:
            store(current_key, current_count)
            current_key = key
            current_count = 0
        current_count += int(value)

    store(current_key, current_count)

    for device_id, count in sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:10]:
        print(f"{device_id}\t{count}")


if __name__ == "__main__":
    main()
