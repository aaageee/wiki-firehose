#!/usr/bin/env python3
"""Capture a slice of the live Wikimedia stream for replay-based demos.

The result is normalised NDJSON, ready for ``python -m firehose produce replay``.

Usage:
    python scripts/capture_sample.py --seconds 180 --out data/sample/firehose.ndjson.gz
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from firehose.producer import capture_to, iter_live  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=float, default=180)
    parser.add_argument("--max-events", type=int, default=200_000)
    parser.add_argument("--out", default=str(ROOT / "data" / "sample" / "firehose.ndjson.gz"))
    args = parser.parse_args()

    target = Path(args.out)
    if target.exists():
        target.unlink()

    started = time.monotonic()
    count = 0
    with capture_to(target) as write:
        for event in iter_live(max_events=args.max_events, max_seconds=args.seconds):
            write(event)
            count += 1
            if count % 2000 == 0:
                rate = count / max(time.monotonic() - started, 1e-6)
                print(f"  {count:,} events ({rate:.0f}/s)", flush=True)

    elapsed = time.monotonic() - started
    size_kb = target.stat().st_size / 1024
    print(f"captured {count:,} events in {elapsed:.0f}s -> {target} ({size_kb:.0f} KB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
