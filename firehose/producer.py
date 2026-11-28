"""Producer: Wikimedia EventStreams -> Kafka topic.

Two sources are supported on purpose:

* ``live``   - the public SSE feed, reconnecting with backoff;
* ``replay`` - a captured NDJSON file, paced by event time. Replay makes the
  demo and the tests deterministic while exercising the exact same Kafka code
  path as production.
"""

from __future__ import annotations

import gzip
import json
import logging
import time
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
from confluent_kafka import Producer

from .config import STREAM_URL, TOPIC_EDITS, USER_AGENT, kafka_bootstrap
from .normalize import parse_recentchange
from .util import iter_jsonl, utc_now

log = logging.getLogger(__name__)


def iter_sse_payloads(response: requests.Response) -> Iterator[dict[str, Any]]:
    """Yield JSON payloads from a text/event-stream response."""
    for raw_line in response.iter_lines(decode_unicode=True):
        if not raw_line or not raw_line.startswith("data:"):
            continue
        body = raw_line[5:].strip()
        if not body:
            continue
        try:
            payload = json.loads(body)
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict):
            yield payload


def iter_live(
    *,
    session: requests.Session | None = None,
    url: str = STREAM_URL,
    max_events: int | None = None,
    max_seconds: float | None = None,
    wikis: set[str] | None = None,
) -> Iterator[dict[str, Any]]:
    """Consume the live stream forever (or until a limit), reconnecting on drops."""
    client = session or requests.Session()
    started = time.monotonic()
    emitted = 0
    backoff = 1.0

    while True:
        try:
            response = client.get(
                url,
                stream=True,
                timeout=(10, 120),
                headers={"User-Agent": USER_AGENT, "Accept": "text/event-stream"},
            )
            response.raise_for_status()
            backoff = 1.0
            for payload in iter_sse_payloads(response):
                event = parse_recentchange(payload)
                if event is None:
                    continue
                if wikis and event["wiki"] not in wikis:
                    continue
                yield event
                emitted += 1
                if max_events is not None and emitted >= max_events:
                    return
                if max_seconds is not None and time.monotonic() - started >= max_seconds:
                    return
            log.warning("stream ended, reconnecting")
        except (requests.RequestException, OSError) as exc:
            log.warning("stream error (%s), reconnecting in %.0fs", exc, backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, 30.0)
        if max_seconds is not None and time.monotonic() - started >= max_seconds:
            return


def iter_replay(
    path: Path,
    *,
    speed: float = 60.0,
    loop: bool = False,
    max_events: int | None = None,
    late_every: int = 0,
    late_by: int = 600,
) -> Iterator[dict[str, Any]]:
    """Replay a capture, compressing wall-clock gaps by ``speed``.

    ``late_every`` deliberately shifts every Nth event into the past so the
    late-data path can be exercised against a real broker (chaos mode for demos,
    off by default).
    """
    emitted = 0
    index = 0
    while True:
        first_ts: int | None = None
        started_at = time.monotonic()
        for event in iter_jsonl(path):
            if first_ts is None:
                first_ts = int(event["event_ts"])
            if speed > 0:
                # Deadline-based pacing: sleeping per event would add Python
                # overhead to every gap and make high speeds crawl.
                target = started_at + (int(event["event_ts"]) - first_ts) / speed
                delay = target - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
            index += 1
            outgoing = event
            if late_every and index % late_every == 0:
                shifted = int(event["event_ts"]) - int(late_by)
                outgoing = {
                    **event,
                    "event_ts": shifted,
                    "event_time": datetime.fromtimestamp(shifted, timezone.utc)
                    .isoformat(timespec="seconds")
                    .replace("+00:00", "Z"),
                }
            yield outgoing
            emitted += 1
            if max_events is not None and emitted >= max_events:
                return
        if not loop:
            return


class KafkaPublisher:
    """Thin wrapper with delivery accounting and backpressure handling."""

    def __init__(self, *, bootstrap: str | None = None, topic: str = TOPIC_EDITS):
        self.topic = topic
        self.delivered = 0
        self.failed = 0
        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap or kafka_bootstrap(),
                "client.id": "wiki-firehose-producer",
                "enable.idempotence": True,
                "acks": "all",
                "compression.type": "lz4",
                "linger.ms": 50,
            }
        )

    def _delivery(self, error, _message) -> None:  # noqa: ANN001 - confluent callback
        if error is not None:
            self.failed += 1
            log.error("delivery failed: %s", error)
        else:
            self.delivered += 1

    def publish(self, event: dict[str, Any]) -> None:
        payload = json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        key = (event.get("page_key") or f"{event['wiki']}:{event.get('page_id') or event['title']}").encode("utf-8")
        while True:
            try:
                self.producer.produce(self.topic, key=key, value=payload, on_delivery=self._delivery)
                break
            except BufferError:
                self.producer.poll(0.5)
        self.producer.poll(0)

    def close(self) -> None:
        remaining = self.producer.flush(30)
        if remaining:
            raise RuntimeError(f"{remaining} messages were not delivered before shutdown")


@contextmanager
def capture_to(path: Path):
    """Write normalised events as NDJSON (gzip when the suffix is .gz)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    opener = gzip.open if path.suffix == ".gz" else open
    handle = opener(path, "at", encoding="utf-8")
    rows = {"count": 0}

    def writer(event: dict[str, Any]) -> None:
        handle.write(json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n")
        rows["count"] += 1

    try:
        yield writer
    finally:
        handle.close()


def run_producer(
    events: Iterable[dict[str, Any]],
    *,
    capture_path: Path | None = None,
    progress_every: int = 1000,
    topic: str | None = None,
) -> dict[str, Any]:
    """Publish an iterable of events and optionally capture them to disk."""
    publisher = KafkaPublisher(topic=topic) if topic else KafkaPublisher()
    started = time.monotonic()
    captured = 0
    with capture_to(capture_path) if capture_path else _null_context() as write:
        for event in events:
            publisher.publish(event)
            if capture_path:
                write(event)
                captured += 1
            if publisher.delivered and publisher.delivered % progress_every == 0:
                log.info(
                    "published=%d failed=%d rate=%.0f/s",
                    publisher.delivered,
                    publisher.failed,
                    publisher.delivered / max(time.monotonic() - started, 1e-6),
                )
    publisher.close()
    return {
        "published": publisher.delivered,
        "failed": publisher.failed,
        "captured": captured,
        "duration_s": round(time.monotonic() - started, 2),
        "finished_at": utc_now().isoformat(timespec="seconds"),
    }


@contextmanager
def _null_context():
    yield None


def read_capture(path: Path, limit: int | None = None) -> list[dict[str, Any]]:
    events = []
    for event in iter_jsonl(path):
        events.append(event)
        if limit is not None and len(events) >= limit:
            break
    return events
