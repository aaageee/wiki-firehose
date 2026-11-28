"""Sink: one immutable Parquet bundle per finalised window.

Layout::

    data/sink/windows/ws=<epoch>/aggregate.parquet
                                top_pages.parquet
                                top_editors.parquet
                                wiki_counts.parquet
                                namespaces.parquet
                                events.parquet
    data/sink/late/late.ndjson
    data/sink/metrics/metrics.ndjson

A window bundle is written into a temporary directory and renamed into place, so
readers never observe a half-written window. Rewriting a window (after a restart
rewind) replaces the directory atomically.
"""

from __future__ import annotations

import datetime as dt
import json
import shutil
import uuid
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import duckdb

from .util import append_jsonl, ensure_dir
from .windows import WindowAgg

TIMESTAMP = "TIMESTAMP"
BIGINT = "BIGINT"
DOUBLE = "DOUBLE"
VARCHAR = "VARCHAR"
BOOLEAN = "BOOLEAN"

AGG_SCHEMA: list[tuple[str, str]] = [
    ("window_start", TIMESTAMP),
    ("window_end", TIMESTAMP),
    ("edits", BIGINT),
    ("human_edits", BIGINT),
    ("bot_edits", BIGINT),
    ("minor_edits", BIGINT),
    ("new_pages", BIGINT),
    ("reverts", BIGINT),
    ("bytes_added", BIGINT),
    ("bytes_removed", BIGINT),
    ("distinct_editors", BIGINT),
    ("distinct_pages", BIGINT),
    ("distinct_wikis", BIGINT),
    ("is_partial", BOOLEAN),
    ("first_event_ts", BIGINT),
    ("last_event_ts", BIGINT),
]

WIKI_SCHEMA = [("window_start", TIMESTAMP), ("wiki", VARCHAR), ("edits", BIGINT)]
PAGE_SCHEMA = [
    ("window_start", TIMESTAMP),
    ("wiki", VARCHAR),
    ("title", VARCHAR),
    ("edits", BIGINT),
]
EDITOR_SCHEMA = [
    ("window_start", TIMESTAMP),
    ("user", VARCHAR),
    ("is_bot", BOOLEAN),
    ("edits", BIGINT),
]
NAMESPACE_SCHEMA = [
    ("window_start", TIMESTAMP),
    ("namespace", BIGINT),
    ("label", VARCHAR),
    ("edits", BIGINT),
]
EVENT_SCHEMA = [
    ("window_start", TIMESTAMP),
    ("event_time", TIMESTAMP),
    ("event_ts", BIGINT),
    ("wiki", VARCHAR),
    ("title", VARCHAR),
    ("user", VARCHAR),
    ("bot", BOOLEAN),
    ("namespace", BIGINT),
    ("bytes_delta", BIGINT),
    ("is_revert", BOOLEAN),
    ("comment", VARCHAR),
    ("rev_id", BIGINT),
    ("page_id", BIGINT),
    ("page_key", VARCHAR),
    ("server_url", VARCHAR),
]

# Top-N lists are capped so a single huge window cannot blow up the sink.
TOP_N = 20


def _naive_utc(ts: int) -> dt.datetime:
    return dt.datetime.fromtimestamp(ts, dt.timezone.utc).replace(tzinfo=None)


def _write_parquet(
    con: duckdb.DuckDBPyConnection,
    path: Path,
    schema: list[tuple[str, str]],
    rows: Iterable[dict[str, Any]],
) -> None:
    rows = list(rows)
    table = f"tmp_{uuid.uuid4().hex[:12]}"
    columns = ", ".join(f'"{name}" {kind}' for name, kind in schema)
    con.execute(f"create or replace temp table {table} ({columns})")
    if rows:
        placeholders = ", ".join("(" + ", ".join("?" for _ in schema) + ")" for _ in rows)
        flat = [row.get(name) for row in rows for name, _ in schema]
        # One multi-row INSERT is ~16x faster than executemany for these small
        # window batches (DuckDB pays a fixed cost per Python call).
        con.execute(f"insert into {table} values {placeholders}", flat)
    escaped = str(path).replace("'", "''")
    con.execute(f"copy {table} to '{escaped}' (format parquet, compression zstd)")
    con.execute(f"drop table {table}")


def _window_rows(agg: WindowAgg) -> dict[str, list[dict[str, Any]]]:
    start = _naive_utc(agg.start)
    aggregate = [
        {
            "window_start": start,
            "window_end": _naive_utc(agg.end),
            "edits": agg.edits,
            "human_edits": agg.human_edits,
            "bot_edits": agg.bot_edits,
            "minor_edits": agg.minor_edits,
            "new_pages": agg.new_pages,
            "reverts": agg.reverts,
            "bytes_added": agg.bytes_added,
            "bytes_removed": agg.bytes_removed,
            "distinct_editors": agg.distinct_editors,
            "distinct_pages": agg.distinct_pages,
            "distinct_wikis": agg.distinct_wikis,
            "is_partial": agg.is_partial,
            "first_event_ts": agg.first_event_ts,
            "last_event_ts": agg.last_event_ts,
        }
    ]
    wikis = [
        {"window_start": start, "wiki": wiki, "edits": count}
        for wiki, count in agg.wiki_counts.most_common()
    ]
    pages = [
        {"window_start": start, "wiki": wiki, "title": title, "edits": count}
        for (wiki, title), count in agg.top_pages.most_common(TOP_N)
    ]
    editors = [
        {"window_start": start, "user": user, "is_bot": is_bot, "edits": count}
        for (user, is_bot), count in agg.top_editors.most_common(TOP_N)
    ]
    namespaces = [
        {
            "window_start": start,
            "namespace": namespace,
            "label": label,
            "edits": count,
        }
        for (namespace, label), count in agg.namespace_counts.most_common()
    ]
    events = [
        {
            "window_start": start,
            "event_time": _naive_utc(event["event_ts"]),
            "event_ts": event["event_ts"],
            "wiki": event["wiki"],
            "title": event["title"],
            "user": event["user"],
            "bot": bool(event.get("bot")),
            "namespace": event["namespace"],
            "bytes_delta": event.get("bytes_delta"),
            "is_revert": bool(event.get("is_revert")),
            "comment": event.get("comment") or "",
            "rev_id": event["rev_id"],
            "page_id": event.get("page_id"),
            "page_key": event.get("page_key") or f"{event['wiki']}:{event['title']}",
            "server_url": event.get("server_url") or "",
        }
        for event in agg.events
    ]
    return {
        "aggregate": aggregate,
        "wiki_counts": wikis,
        "top_pages": pages,
        "top_editors": editors,
        "namespaces": namespaces,
        "events": events,
    }


class WindowSink:
    def __init__(self, root: Path):
        self.root = Path(root)
        self.windows_dir = self.root / "windows"
        self.late_dir = self.root / "late"
        self.metrics_dir = self.root / "metrics"
        ensure_dir(self.windows_dir)
        ensure_dir(self.late_dir)
        ensure_dir(self.metrics_dir)
        self._con = duckdb.connect()

    def close(self) -> None:
        self._con.close()

    def write_window(self, agg: WindowAgg) -> Path:
        rows = _window_rows(agg)
        schemas = {
            "aggregate": AGG_SCHEMA,
            "wiki_counts": WIKI_SCHEMA,
            "top_pages": PAGE_SCHEMA,
            "top_editors": EDITOR_SCHEMA,
            "namespaces": NAMESPACE_SCHEMA,
            "events": EVENT_SCHEMA,
        }
        final = self.windows_dir / f"ws={agg.start}"
        staging = self.windows_dir / f".tmp-{agg.start}-{uuid.uuid4().hex[:8]}"
        staging.mkdir(parents=True)
        try:
            for name, schema in schemas.items():
                _write_parquet(self._con, staging / f"{name}.parquet", schema, rows[name])
            (staging / "_SUCCESS").write_text("ok\n", encoding="utf-8")
            if final.exists():
                shutil.rmtree(final)
            staging.rename(final)
        except Exception:
            shutil.rmtree(staging, ignore_errors=True)
            raise
        return final

    def cleanup_windows(self, since_ts: int) -> int:
        removed = 0
        for path in sorted(self.windows_dir.glob("ws=*")):
            try:
                start = int(path.name.split("=", 1)[1])
            except (IndexError, ValueError):
                continue
            if start >= since_ts:
                shutil.rmtree(path, ignore_errors=True)
                removed += 1
        return removed

    def append_late(self, event: dict[str, Any], *, lateness_s: int, detected_at: int) -> None:
        append_jsonl(
            self.late_dir / "late.ndjson",
            [
                {
                    "rev_id": event["rev_id"],
                    "wiki": event["wiki"],
                    "title": event["title"],
                    "event_ts": event["event_ts"],
                    "detected_at": detected_at,
                    "lateness_s": lateness_s,
                }
            ],
        )

    def append_metric(self, payload: dict[str, Any]) -> None:
        append_jsonl(self.metrics_dir / "metrics.ndjson", [payload])

    def latest_metric(self) -> dict[str, Any]:
        return latest_metric(self.root)


def latest_metric(root: Path) -> dict[str, Any]:
    path = root / "metrics" / "metrics.ndjson"
    if not path.exists():
        return {}
    last = ""
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            if line.strip():
                last = line
    try:
        return json.loads(last) if last else {}
    except json.JSONDecodeError:
        return {}
