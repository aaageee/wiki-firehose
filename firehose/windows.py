"""Event-time windowing: the part of the pipeline that must be exactly right.

Semantics implemented here:

* **Tumbling windows** align to ``window_seconds`` boundaries in event time.
* **Watermark** = ``max(event_time) - allowed_lateness``. A window is finalised
  when its end is at or below the watermark. When the stream is idle, a
  processing-time floor (``now - idle_seconds``) lets windows close anyway.
* **Lateness** is judged against the event-time watermark only, so a quiet period
  in the feed does not turn on-time events into "late" ones.
* **Duplicates** are keyed by ``wiki:revision_id`` (revision ids are not global)
  and recorded in a checkpointed store, which survives restarts.
"""

from __future__ import annotations

import datetime as dt
from collections import Counter
from dataclasses import dataclass, field
from typing import Any

from .normalize import dedupe_key
from .util import epoch_seconds

MAX_RETAINED_EVENTS = 200


@dataclass
class WindowAgg:
    start: int
    end: int
    edits: int = 0
    human_edits: int = 0
    bot_edits: int = 0
    minor_edits: int = 0
    new_pages: int = 0
    reverts: int = 0
    bytes_added: int = 0
    bytes_removed: int = 0
    first_event_ts: int | None = None
    last_event_ts: int | None = None
    is_partial: bool = False
    editors: set[str] = field(default_factory=set)
    pages: set[tuple[str, int]] = field(default_factory=set)
    wiki_counts: Counter[str] = field(default_factory=Counter)
    namespace_counts: Counter[tuple[int, str]] = field(default_factory=Counter)
    top_pages: Counter[tuple[str, str]] = field(default_factory=Counter)
    top_editors: Counter[tuple[str, bool]] = field(default_factory=Counter)
    events: list[dict[str, Any]] = field(default_factory=list)

    @property
    def distinct_editors(self) -> int:
        return len(self.editors)

    @property
    def distinct_pages(self) -> int:
        return len(self.pages)

    @property
    def distinct_wikis(self) -> int:
        return len(self.wiki_counts)

    def add(self, event: dict[str, Any]) -> None:
        self.edits += 1
        if event.get("bot"):
            self.bot_edits += 1
        else:
            self.human_edits += 1
        if event.get("minor"):
            self.minor_edits += 1
        if event.get("edit_type") == "new":
            self.new_pages += 1
        if event.get("is_revert"):
            self.reverts += 1

        delta = event.get("bytes_delta")
        if isinstance(delta, int):
            if delta >= 0:
                self.bytes_added += delta
            else:
                self.bytes_removed += -delta

        self.editors.add(event["user"])
        self.pages.add((event["wiki"], event["page_key"]))
        self.wiki_counts[event["wiki"]] += 1
        self.namespace_counts[(event["namespace"], event["namespace_label"])] += 1
        self.top_pages[(event["wiki"], event["title"])] += 1
        self.top_editors[(event["user"], bool(event.get("bot")))] += 1

        ts = event["event_ts"]
        self.first_event_ts = ts if self.first_event_ts is None else min(self.first_event_ts, ts)
        self.last_event_ts = ts if self.last_event_ts is None else max(self.last_event_ts, ts)

        if len(self.events) < MAX_RETAINED_EVENTS:
            self.events.append(event)


class Windowizer:
    """In-memory window state with a pluggable dedupe store."""

    def __init__(
        self,
        *,
        window_seconds: int = 60,
        allowed_lateness: int = 120,
        idle_seconds: int = 120,
        store: Any,
    ) -> None:
        if window_seconds < 1:
            raise ValueError("window_seconds must be positive")
        if allowed_lateness < 0:
            raise ValueError("allowed_lateness must be >= 0")
        self.window_seconds = window_seconds
        self.allowed_lateness = allowed_lateness
        self.idle_seconds = idle_seconds
        self.store = store
        self.windows: dict[int, WindowAgg] = {}
        self.max_event_ts: int | None = None
        self.counted = 0
        self.duplicates = 0
        self.late = 0
        self.dropped = 0
        self.closed = 0
        self.last_finalized_start: int | None = None

    # ------------------------------------------------------------------ helpers
    def window_start(self, ts: int) -> int:
        return ts - (ts % self.window_seconds)

    def late_watermark(self) -> int | None:
        if self.max_event_ts is None:
            return None
        return self.max_event_ts - self.allowed_lateness

    def closing_watermark(self, now: int | None = None) -> int:
        reference = now if now is not None else epoch_seconds()
        event_watermark = self.late_watermark()
        idle_floor = reference - self.idle_seconds
        if event_watermark is None:
            return idle_floor
        return max(event_watermark, idle_floor)

    # --------------------------------------------------------------------- input
    def add(self, event: dict[str, Any], *, now: int | None = None) -> str:
        """Return ``counted``, ``duplicate`` or ``late``."""
        reference = now if now is not None else epoch_seconds()
        ts = int(event["event_ts"])
        start = self.window_start(ts)

        if self.late_watermark() is not None and ts < self.late_watermark():
            self.store.record(dedupe_key(event), start, reference)
            self.late += 1
            return "late"

        # A finalised window is immutable. Without this guard an out-of-order
        # event could recreate the window and overwrite the bundle with a
        # one-row aggregate.
        if self.last_finalized_start is not None and start <= self.last_finalized_start:
            self.store.record(dedupe_key(event), start, reference)
            self.late += 1
            return "late"

        if not self.store.record(dedupe_key(event), start, reference):
            self.duplicates += 1
            return "duplicate"

        window = self.windows.get(start)
        if window is None:
            window = WindowAgg(start=start, end=start + self.window_seconds)
            self.windows[start] = window
        window.add(event)

        if self.max_event_ts is None or ts > self.max_event_ts:
            self.max_event_ts = ts
        self.counted += 1
        return "counted"

    # -------------------------------------------------------------------- output
    def ready_windows(self, *, now: int | None = None) -> list[WindowAgg]:
        watermark = self.closing_watermark(now)
        ready = sorted(
            (window for window in self.windows.values() if window.end <= watermark and not window.is_partial),
            key=lambda window: window.start,
        )
        for window in ready:
            self.windows.pop(window.start, None)
        return ready

    def flush_partial(self) -> list[WindowAgg]:
        partial = sorted(self.windows.values(), key=lambda window: window.start)
        for window in partial:
            window.is_partial = True
        self.windows.clear()
        return partial

    def mark_finalized(self, agg: WindowAgg) -> None:
        self.closed += 1
        if agg.is_partial:
            return
        if self.last_finalized_start is None or agg.start > self.last_finalized_start:
            self.last_finalized_start = agg.start


def window_iso(ts: int) -> str:
    return dt.datetime.fromtimestamp(ts, dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
