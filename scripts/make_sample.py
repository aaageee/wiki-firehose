#!/usr/bin/env python3
"""Slice a capture into the small committed sample used by demos and CI.

Usage:
    python scripts/make_sample.py --input /tmp/firehose_capture.ndjson \
        --seconds 240 --out data/sample/firehose.ndjson.gz
"""

from __future__ import annotations

import argparse
import gzip
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    parser.add_argument("--seconds", type=float, default=240)
    parser.add_argument("--out", default=str(ROOT / "data" / "sample" / "firehose.ndjson.gz"))
    args = parser.parse_args()

    source = Path(args.input)
    target = Path(args.out)
    first_ts: int | None = None
    kept = 0
    with source.open("r", encoding="utf-8") as handle, gzip.open(target, "wt", encoding="utf-8") as out:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            event = json.loads(line)
            if first_ts is None:
                first_ts = int(event["event_ts"])
            if int(event["event_ts"]) - first_ts > args.seconds:
                break
            out.write(json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n")
            kept += 1

    if not kept:
        raise SystemExit("no events written")
    size_kb = target.stat().st_size / 1024
    print(f"wrote {kept:,} events ({args.seconds:.0f}s of event time) to {target} ({size_kb:.0f} KB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
