"""Consumer: Kafka -> event-time windows -> Parquet bundles.

Delivery semantics are **at-least-once on the wire, effectively-once in the
sink**: windows are only written after they close, writes are atomic, and a
restart rewinds to the last stable window, clears that range of dedupe state and
recomputed bundles before replaying.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import threading
import time
from collections import deque
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, KafkaError, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from . import config
from .dashboard import render
from .sink import WindowSink
from .state import SeenStore, write_checkpoint
from .util import epoch_seconds
from .windows import Windowizer

log = logging.getLogger(__name__)


def ensure_topic(*, topic: str | None = None, partitions: int = 3) -> None:
    topic = topic or config.TOPIC_EDITS
    admin = AdminClient({"bootstrap.servers": config.kafka_bootstrap()})
    metadata = admin.list_topics(timeout=10)
    if topic in metadata.topics:
        log.info("topic %s already exists", topic)
        return
    futures = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
    for name, future in futures.items():
        try:
            future.result()
            log.info("created topic %s with %d partitions", name, partitions)
        except Exception as exc:  # noqa: BLE001 - surface as a clear startup error
            raise RuntimeError(f"could not create topic {name}: {exc}") from exc


def delete_topic(topic: str) -> None:
    admin = AdminClient({"bootstrap.servers": config.kafka_bootstrap()})
    for name, future in admin.delete_topics([topic]).items():
        try:
            future.result()
            log.info("deleted topic %s", name)
        except Exception as exc:  # noqa: BLE001 - demo cleanup is best effort
            log.warning("could not delete topic %s: %s", name, exc)


class StreamConsumer:
    def __init__(
        self,
        *,
        sink: WindowSink,
        store: SeenStore,
        topic: str | None = None,
        group: str | None = None,
        window_seconds: int | None = None,
        allowed_lateness: int | None = None,
        idle_seconds: int | None = None,
        snapshot_every: int = 15,
        refresh_seconds: int = 15,
        from_offset: str = "earliest",
        state_dir: Path | None = None,
    ) -> None:
        self.topic = topic or config.TOPIC_EDITS
        self.group = group or config.CONSUMER_GROUP
        self.sink = sink
        self.store = store
        self.state_dir = Path(state_dir or config.state_dir()).resolve()
        self.snapshot_every = snapshot_every
        self.refresh_seconds = refresh_seconds
        self.window_seconds = window_seconds or config.WINDOW_SECONDS
        self.windowizer = Windowizer(
            window_seconds=self.window_seconds,
            allowed_lateness=allowed_lateness if allowed_lateness is not None else config.ALLOWED_LATENESS_SECONDS,
            idle_seconds=idle_seconds if idle_seconds is not None else config.IDLE_WATERMARK_SECONDS,
            store=store,
        )
        consumer_config = {
            "bootstrap.servers": config.kafka_bootstrap(),
            "group.id": self.group,
            "enable.auto.commit": False,
            "auto.offset.reset": from_offset,
            "max.poll.interval.ms": 120_000,
            "session.timeout.ms": 6_000,
            "heartbeat.interval.ms": 2_000,
            "partition.assignment.strategy": "cooperative-sticky",
            "client.id": "wiki-firehose-consumer",
        }
        debug = os.environ.get("FIREHOSE_KAFKA_DEBUG")
        if debug:
            consumer_config["debug"] = debug
        self.consumer = Consumer(consumer_config)
        self.from_offset = from_offset
        self.arrivals: deque[float] = deque()
        self.started_at = time.monotonic()
        self.last_event_wall = time.monotonic()
        self.last_metric_at = 0.0
        self.last_snapshot_at = 0.0
        self.stop_event = threading.Event()
        self.consumer_lag: int | None = None
        self._rewound: int | None = None

    # ------------------------------------------------------------------ lifecycle
    def prepare(self) -> None:
        """Apply restart semantics before the first message is processed."""
        checkpoint = self._read_checkpoint()
        last_stable = checkpoint.get("last_finalized_window_start")
        if isinstance(last_stable, int):
            rewind_ts = max(last_stable - self.windowizer.allowed_lateness, 0)
            removed_windows = self.sink.cleanup_windows(rewind_ts)
            removed_state = self.store.delete_since(rewind_ts)
            self._rewound = rewind_ts
            log.info(
                "restart: rewinding to %s (%d windows removed, %d dedupe rows cleared)",
                rewind_ts,
                removed_windows,
                removed_state,
            )
        try:
            ensure_topic(topic=self.topic)
        except Exception as exc:  # noqa: BLE001 - a missing admin right should not block reads
            log.warning("could not ensure topic %s: %s", self.topic, exc)
        self.consumer.subscribe([self.topic])
        self._await_assignment()
        if self._rewound is not None:
            self._seek_to(self._rewound)
        else:
            self._seek_initial()

    def _seek_initial(self) -> None:
        """Start from committed offsets, or from the configured reset policy.

        Polling during the group join can prefetch messages; seeking explicitly
        makes sure they are not silently skipped.
        """
        for tp in self.consumer.assignment():
            committed = self.consumer.committed([tp], timeout=5)[0].offset
            if committed >= 0:
                self.consumer.seek(TopicPartition(tp.topic, tp.partition, committed))
                continue
            low, high = self.consumer.get_watermark_offsets(tp, timeout=5, cached=False)
            target = high if self.from_offset == "latest" else low
            self.consumer.seek(TopicPartition(tp.topic, tp.partition, target))
            log.info("initial seek %s[%d] -> %d (%s)", tp.topic, tp.partition, target, self.from_offset)

    def _read_checkpoint(self) -> dict[str, Any]:
        from .state import read_checkpoint

        return read_checkpoint(self.state_dir)

    def _await_assignment(self, timeout: float = 20.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline and not self.stop_event.is_set():
            self.consumer.poll(0.25)
            if self.consumer.assignment():
                log.info("assigned partitions: %s", [tp.partition for tp in self.consumer.assignment()])
                return
        raise TimeoutError("consumer did not receive a partition assignment")

    def _seek_to(self, ts: int) -> None:
        for tp in self.consumer.assignment():
            resolved = self.consumer.offsets_for_times([TopicPartition(tp.topic, tp.partition, ts * 1000)])
            if resolved and resolved[0].offset >= 0:
                self.consumer.seek(resolved[0])
                log.info("seek %s[%d] -> offset %d", tp.topic, tp.partition, resolved[0].offset)
            else:
                beginning = self.consumer.get_watermark_offsets(tp, timeout=5)[0]
                self.consumer.seek(TopicPartition(tp.topic, tp.partition, beginning))

    # ----------------------------------------------------------------------- loop
    def run(
        self,
        *,
        max_windows: int | None = None,
        idle_timeout: float | None = None,
        flush_on_exit: bool = True,
    ) -> dict[str, Any]:
        self.prepare()
        self._render()
        try:
            while not self.stop_event.is_set():
                message = self.consumer.poll(0.5)
                now = epoch_seconds()

                if message is not None:
                    if message.error():
                        if message.error().code() != KafkaError._PARTITION_EOF:
                            log.error("consumer error: %s", message.error())
                    else:
                        self._handle(message, now)

                self._finalize_ready(now)
                self._maybe_emit_metric(now)
                self._maybe_snapshot(now)

                if max_windows and self.windowizer.closed >= max_windows:
                    log.info("reached max windows (%d)", max_windows)
                    break
                if idle_timeout and (time.monotonic() - self.last_event_wall) > idle_timeout:
                    log.info("idle for %.0fs, stopping (open windows will be flushed)", idle_timeout)
                    break
        finally:
            if flush_on_exit:
                self._finalize_partial()
            self._emit_metric(epoch_seconds())
            self._render()
            try:
                self.consumer.commit(asynchronous=False)
            except Exception as exc:  # noqa: BLE001 - best effort at shutdown
                log.debug("final commit skipped: %s", exc)
            self.consumer.close()
            self.store.close()
            self.sink.close()

        return {
            "counted": self.windowizer.counted,
            "duplicates": self.windowizer.duplicates,
            "late": self.windowizer.late,
            "windows_closed": self.windowizer.closed,
            "last_finalized_window_start": self.windowizer.last_finalized_start,
        }

    def _handle(self, message, now: int) -> None:  # noqa: ANN001 - confluent Message
        self.last_event_wall = time.monotonic()
        try:
            event = json.loads(message.value())
        except (TypeError, json.JSONDecodeError):
            log.warning("skipping malformed message at offset %s", message.offset())
            return

        status = self.windowizer.add(event, now=now)
        if status == "late":
            watermark = self.windowizer.late_watermark() or now
            self.sink.append_late(
                event,
                lateness_s=max(watermark - int(event["event_ts"]), 0),
                detected_at=now,
            )
        elif status == "counted":
            self.arrivals.append(time.monotonic())
            cutoff = time.monotonic() - 10
            while self.arrivals and self.arrivals[0] < cutoff:
                self.arrivals.popleft()

    def _finalize_ready(self, now: int) -> None:
        ready = self.windowizer.ready_windows(now=now)
        if not ready:
            return
        for agg in ready:
            self.sink.write_window(agg)
            self.windowizer.mark_finalized(agg)
            log.info(
                "closed window %s: %d edits (human=%d bot=%d)",
                agg.start,
                agg.edits,
                agg.human_edits,
                agg.bot_edits,
            )
        self._commit()
        self._write_checkpoint()

    def _finalize_partial(self) -> None:
        partial = self.windowizer.flush_partial()
        if not partial:
            return
        for agg in partial:
            self.sink.write_window(agg)
            self.windowizer.mark_finalized(agg)
            log.info("flushed partial window %s: %d edits", agg.start, agg.edits)
        self._commit()

    def _commit(self) -> None:
        try:
            self.store.commit()
            self.consumer.commit(asynchronous=False)
        except Exception as exc:  # noqa: BLE001 - commit failures are retried on the next window
            log.warning("commit failed: %s", exc)

    def _write_checkpoint(self) -> None:
        if self.windowizer.last_finalized_start is None:
            return
        write_checkpoint(
            self.state_dir,
            {
                "topic": self.topic,
                "consumer_group": self.group,
                "window_seconds": self.window_seconds,
                "allowed_lateness_s": self.windowizer.allowed_lateness,
                "last_finalized_window_start": self.windowizer.last_finalized_start,
                "counted": self.windowizer.counted,
                "duplicates": self.windowizer.duplicates,
                "late": self.windowizer.late,
            },
        )

    # ------------------------------------------------------------------ telemetry
    def _lag(self) -> int | None:
        total = 0
        try:
            for tp in self.consumer.assignment():
                _low, high = self.consumer.get_watermark_offsets(tp, timeout=0.5, cached=True)
                position = self.consumer.position([tp])[0].offset
                if position >= 0 and high >= position:
                    total += high - position
            return total
        except Exception:  # noqa: BLE001 - lag is best effort
            return None

    def _emit_metric(self, now: int) -> None:
        self.consumer_lag = self._lag()
        watermark = self.windowizer.late_watermark()
        max_event_ts = self.windowizer.max_event_ts
        metric = {
            "ts": now,
            "events": self.windowizer.counted,
            "duplicates": self.windowizer.duplicates,
            "late_events": self.windowizer.late,
            "windows_closed": self.windowizer.closed,
            "consumer_lag": self.consumer_lag,
            "watermark_ts": watermark,
            "watermark_lag_s": max(now - watermark, 0) if watermark else None,
            "watermark_offset_s": max(max_event_ts - watermark, 0) if watermark and max_event_ts else None,
            "event_age_s": max(now - max_event_ts, 0) if max_event_ts else None,
            "events_per_second": round(len(self.arrivals) / 10, 1),
            "assigned_partitions": len(self.consumer.assignment()),
            "consumer_group": self.group,
            "topic": self.topic,
            "uptime_s": round(time.monotonic() - self.started_at, 1),
        }
        self.sink.append_metric(metric)

    def _maybe_emit_metric(self, now: int) -> None:
        if now - self.last_metric_at >= 5:
            self.last_metric_at = now
            self._emit_metric(now)

    def _maybe_snapshot(self, now: int) -> None:
        if self.snapshot_every and now - self.last_snapshot_at >= self.snapshot_every:
            self.last_snapshot_at = now
            self._render()

    def _render(self) -> None:
        try:
            render(
                sink_root=self.sink.root,
                state_dir=self.state_dir,
                refresh_seconds=self.refresh_seconds,
                window_seconds=self.window_seconds,
            )
        except Exception as exc:  # noqa: BLE001 - serving must not kill ingestion
            log.warning("dashboard render failed: %s", exc)


def run_consumer(
    *,
    sink_root: Path | None = None,
    state_dir: Path | None = None,
    topic: str | None = None,
    group: str | None = None,
    window_seconds: int | None = None,
    allowed_lateness: int | None = None,
    idle_seconds: int | None = None,
    snapshot_every: int = 15,
    refresh_seconds: int = 15,
    from_offset: str = "earliest",
    max_windows: int | None = None,
    idle_timeout: float | None = None,
    stop_event: threading.Event | None = None,
) -> dict[str, Any]:
    sink = WindowSink(Path(sink_root) if sink_root else config.sink_dir())
    state_root = Path(state_dir) if state_dir else config.state_dir()
    store = SeenStore(state_root / "dedupe.sqlite")
    consumer = StreamConsumer(
        sink=sink,
        store=store,
        topic=topic,
        group=group,
        window_seconds=window_seconds,
        allowed_lateness=allowed_lateness,
        idle_seconds=idle_seconds,
        snapshot_every=snapshot_every,
        refresh_seconds=refresh_seconds,
        from_offset=from_offset,
        state_dir=state_root,
    )
    if stop_event is not None:
        consumer.stop_event = stop_event

        def _stop(*_args):  # noqa: ANN001
            stop_event.set()

        try:
            signal.signal(signal.SIGTERM, _stop)
        except ValueError:  # pragma: no cover - not in the main thread
            pass
    return consumer.run(max_windows=max_windows, idle_timeout=idle_timeout)
