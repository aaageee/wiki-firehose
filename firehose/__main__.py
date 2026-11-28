"""CLI: ``python -m firehose <command>``.

Commands map one-to-one to deployment stages so they can become container
commands or orchestrator tasks without changes:

    init       create the Kafka topic (3 partitions by default)
    produce    live SSE or replay a capture
    consume    window + sink, with periodic dashboard snapshots
    snapshot   re-render the dashboard from the Parquet sink
    demo       end-to-end replay for a laptop or CI smoke test
    reset      drop local sink/state (keeps Kafka untouched)
"""

from __future__ import annotations

import argparse
import logging
import shutil
import sys
import threading
import time
from pathlib import Path

from . import config
from .consumer import delete_topic, ensure_topic, run_consumer
from .dashboard import render
from .producer import iter_live, iter_replay, run_producer
from .util import utc_now


def _configure_logging(verbose: bool) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )


def cmd_init(args: argparse.Namespace) -> int:
    ensure_topic(partitions=args.partitions)
    print(f"topic {config.TOPIC_EDITS} ready on {config.kafka_bootstrap()}")
    return 0


def cmd_produce(args: argparse.Namespace) -> int:
    if args.source == "live":
        wikis = {item.strip() for item in args.wikis.split(",") if item.strip()} if args.wikis else None
        events = iter_live(max_events=args.max_events, max_seconds=args.seconds, wikis=wikis)
    else:
        events = iter_replay(
            Path(args.file),
            speed=args.speed,
            loop=args.loop,
            max_events=args.max_events,
            late_every=args.inject_late_every,
            late_by=args.inject_late_by,
        )

    result = run_producer(
        events,
        capture_path=Path(args.capture) if args.capture else None,
        progress_every=args.progress_every,
    )
    print(
        f"produced {result['published']:,} events in {result['duration_s']}s "
        f"(failed={result['failed']}, captured={result['captured']})"
    )
    return 0 if result["failed"] == 0 else 1


def cmd_consume(args: argparse.Namespace) -> int:
    summary = run_consumer(
        window_seconds=args.window_seconds,
        allowed_lateness=args.allowed_lateness,
        snapshot_every=args.snapshot_every,
        refresh_seconds=0,
        from_offset=args.from_offset,
        max_windows=args.max_windows or None,
        idle_timeout=args.idle_timeout or None,
    )
    print(
        f"stopped: counted={summary['counted']:,} duplicates={summary['duplicates']:,} "
        f"late={summary['late']:,} windows={summary['windows_closed']:,}"
    )
    return 0


def cmd_snapshot(args: argparse.Namespace) -> int:
    summary = render(refresh_seconds=0, window_seconds=args.window_seconds)
    if summary.get("empty"):
        print("sink is empty: run the consumer first")
        return 1
    print(
        f"dashboard: {summary['path']} ({summary['edits']:,} edits, "
        f"{summary['windows']} windows, bot share {summary['bot_share']:.1%})"
    )
    return 0


def _reset_local_state() -> None:
    for path in (config.sink_dir(), config.state_dir()):
        if path.exists():
            shutil.rmtree(path)


def cmd_reset(_: argparse.Namespace) -> int:
    _reset_local_state()
    print("removed local sink and state; Kafka topic left untouched")
    return 0


def cmd_demo(args: argparse.Namespace) -> int:
    sample = Path(args.sample)
    if not sample.exists():
        print(f"sample not found: {sample}", file=sys.stderr)
        return 1

    reset_local = not args.keep_state
    if reset_local:
        _reset_local_state()
    topic = f"{config.TOPIC_EDITS}.demo.{int(time.time())}"
    ensure_topic(topic=topic)

    stop = threading.Event()
    group = f"wiki-windowizer-demo-{int(time.time())}"
    print(f"[demo] topic={topic} group={group} sample={sample.name} speed={args.speed}x")
    thread = threading.Thread(
        target=run_consumer,
        kwargs={
            "topic": topic,
            "group": group,
            "from_offset": "earliest",
            "window_seconds": args.window_seconds,
            "allowed_lateness": args.allowed_lateness,
            "idle_seconds": 86_400,
            "snapshot_every": 5,
            "refresh_seconds": 0,
            "idle_timeout": args.idle_timeout,
            "stop_event": stop,
        },
        daemon=True,
    )
    thread.start()
    time.sleep(args.warmup)

    result = run_producer(
        iter_replay(
            sample,
            speed=args.speed,
            late_every=args.inject_late_every,
            late_by=args.inject_late_by,
        ),
        progress_every=5000,
        topic=topic,
    )
    print(f"[demo] produced {result['published']:,} events, waiting for windows to close...")
    thread.join(timeout=args.idle_timeout + 90)
    delete_topic(topic)

    summary = render(refresh_seconds=0, window_seconds=args.window_seconds)
    if summary.get("empty"):
        print("[demo] no windows finalised", file=sys.stderr)
        return 1
    print(
        f"[demo] {summary['edits']:,} edits in {summary['windows']} windows -> {summary['path']}"
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="firehose", description="Real-time Wikimedia edit analytics")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    init = sub.add_parser("init", help="Create the Kafka topic")
    init.add_argument("--partitions", type=int, default=3)
    init.set_defaults(func=cmd_init)

    produce = sub.add_parser("produce", help="Publish events to Kafka")
    psub = produce.add_subparsers(dest="source", required=True)

    live = psub.add_parser("live", help="Consume the live Wikimedia SSE feed")
    live.add_argument("--seconds", type=float, default=None)
    live.add_argument("--max-events", type=int, default=None)
    live.add_argument("--wikis", default=None, help="Comma-separated wiki filter (e.g. idwiki,jvwiki)")
    live.add_argument("--capture", default=None, help="Write normalised NDJSON to this path")
    live.set_defaults(func=cmd_produce)

    replay = psub.add_parser("replay", help="Replay a captured NDJSON file")
    replay.add_argument("--file", default=str(config.sample_path()))
    replay.add_argument("--speed", type=float, default=60.0, help="Event-time acceleration (0 = max)")
    replay.add_argument("--loop", action="store_true")
    replay.add_argument("--max-events", type=int, default=None)
    replay.add_argument("--capture", default=None)
    replay.add_argument(
        "--inject-late-every",
        type=int,
        default=0,
        help="Shift every Nth event into the past (chaos testing; 0 = off)",
    )
    replay.add_argument("--inject-late-by", type=int, default=600)
    replay.set_defaults(func=cmd_produce)

    for command in (live, replay):
        command.add_argument("--progress-every", type=int, default=1000)

    consume = sub.add_parser("consume", help="Consume, window and write Parquet")
    consume.add_argument("--window-seconds", type=int, default=config.WINDOW_SECONDS)
    consume.add_argument("--allowed-lateness", type=int, default=config.ALLOWED_LATENESS_SECONDS)
    consume.add_argument("--snapshot-every", type=int, default=15)
    consume.add_argument("--from-offset", choices=["earliest", "latest"], default="earliest")
    consume.add_argument("--max-windows", type=int, default=0)
    consume.add_argument("--idle-timeout", type=float, default=0)
    consume.set_defaults(func=cmd_consume)

    snapshot = sub.add_parser("snapshot", help="Render the dashboard from the sink")
    snapshot.add_argument("--window-seconds", type=int, default=config.WINDOW_SECONDS)
    snapshot.set_defaults(func=cmd_snapshot)

    demo = sub.add_parser("demo", help="Offline replay demo: consumer + producer + dashboard")
    demo.add_argument("--sample", default=str(config.sample_path()))
    demo.add_argument("--speed", type=float, default=120.0)
    demo.add_argument("--window-seconds", type=int, default=config.WINDOW_SECONDS)
    demo.add_argument("--allowed-lateness", type=int, default=config.ALLOWED_LATENESS_SECONDS)
    demo.add_argument("--idle-timeout", type=float, default=12)
    demo.add_argument("--warmup", type=float, default=2.0)
    demo.add_argument("--keep-state", action="store_true")
    demo.add_argument("--inject-late-every", type=int, default=0)
    demo.add_argument("--inject-late-by", type=int, default=600)
    demo.set_defaults(func=cmd_demo)

    reset = sub.add_parser("reset", help="Delete local sink and state")
    reset.set_defaults(func=cmd_reset)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _configure_logging(args.verbose)
    start = time.monotonic()
    try:
        status = int(args.func(args) or 0)
    except KeyboardInterrupt:
        print("interrupted")
        return 130
    finally:
        logging.getLogger(__name__).debug("finished at %s in %.1fs", utc_now().isoformat(), time.monotonic() - start)
    return status


if __name__ == "__main__":
    raise SystemExit(main())
