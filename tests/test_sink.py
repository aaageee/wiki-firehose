from __future__ import annotations

import duckdb

from firehose.sink import WindowSink
from firehose.state import MemoryStore
from firehose.windows import Windowizer


def make_window(events, window_seconds: int = 60):
    windowizer = Windowizer(
        window_seconds=window_seconds,
        allowed_lateness=10,
        idle_seconds=600,
        store=MemoryStore(),
    )
    for event in events:
        windowizer.add(event)
    return windowizer


def read_parquet(path):
    con = duckdb.connect()
    try:
        return con.execute(f"select * from read_parquet('{path}')").fetchall()
    finally:
        con.close()


def test_window_bundle_is_written_atomically(tmp_path, event_factory):
    windowizer = make_window(
        [
            event_factory(ts=1_000),
            event_factory(rev_id=2, ts=1_010, bot=True, wiki="idwiki"),
        ]
    )
    agg = windowizer.windows[960]
    sink = WindowSink(tmp_path)
    try:
        path = sink.write_window(agg)
        assert path == tmp_path / "windows" / "ws=960"
        assert (path / "_SUCCESS").exists()
        assert {child.name for child in path.iterdir()} >= {
            "aggregate.parquet",
            "wiki_counts.parquet",
            "top_pages.parquet",
            "top_editors.parquet",
            "namespaces.parquet",
            "events.parquet",
        }
        aggregate = read_parquet(path / "aggregate.parquet")[0]
        assert aggregate[2] == 2  # edits
        assert aggregate[3] == 1  # human
        assert aggregate[4] == 1  # bot
        wikis = read_parquet(path / "wiki_counts.parquet")
        assert {row[1] for row in wikis} == {"enwiki", "idwiki"}
        events = read_parquet(path / "events.parquet")
        assert len(events) == 2
    finally:
        sink.close()


def test_rewriting_a_window_replaces_the_bundle(tmp_path, event_factory):
    windowizer = make_window([event_factory(ts=1_000)])
    agg = windowizer.windows[960]
    sink = WindowSink(tmp_path)
    try:
        sink.write_window(agg)
        sink.write_window(agg)
        assert len(list((tmp_path / "windows").glob("ws=*"))) == 1
        assert not list((tmp_path / "windows").glob(".tmp-*"))
    finally:
        sink.close()


def test_cleanup_removes_windows_at_or_after_the_rewind_point(tmp_path, event_factory):
    windowizer = make_window([event_factory(ts=960), event_factory(rev_id=2, ts=1_080)])
    sink = WindowSink(tmp_path)
    try:
        for agg in windowizer.windows.values():
            sink.write_window(agg)
        assert sink.cleanup_windows(1_020) == 1
        remaining = [path.name for path in (tmp_path / "windows").glob("ws=*")]
        assert remaining == ["ws=960"]
    finally:
        sink.close()


def test_late_and_metric_appends(tmp_path, event_factory):
    sink = WindowSink(tmp_path)
    try:
        sink.append_late(event_factory(ts=900), lateness_s=42, detected_at=1_000)
        sink.append_metric({"ts": 1, "events": 5})
        sink.append_metric({"ts": 2, "events": 9})
        late = (tmp_path / "late" / "late.ndjson").read_text().strip().splitlines()
        assert len(late) == 1 and '"lateness_s":42' in late[0]
        assert sink.latest_metric()["events"] == 9
    finally:
        sink.close()
