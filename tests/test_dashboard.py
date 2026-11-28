from __future__ import annotations

import json

from firehose.dashboard import render, wiki_domain
from firehose.sink import WindowSink
from firehose.state import MemoryStore
from firehose.windows import Windowizer


def build_sink(tmp_path, event_factory, windows=3):
    windowizer = Windowizer(
        window_seconds=60,
        allowed_lateness=10,
        idle_seconds=600,
        store=MemoryStore(),
    )
    sink = WindowSink(tmp_path / "sink")
    for index in range(windows):
        start = 960 + index * 60
        windowizer.add(event_factory(rev_id=index * 2 + 1, ts=start + 1))
        windowizer.add(
            event_factory(
                rev_id=index * 2 + 2,
                ts=start + 2,
                wiki="idwiki",
                title=f"Artikel {index}",
                user="Budi",
                delta=5,
                comment="Reverted edits by Spammer" if index == 0 else "expand",
            )
        )
        agg = windowizer.windows[start]
        sink.write_window(agg)
    sink.append_late(event_factory(ts=900), lateness_s=30, detected_at=1_200)
    sink.append_metric(
        {
            "ts": 1_200,
            "events": 6,
            "duplicates": 1,
            "late_events": 1,
            "windows_closed": windows,
            "consumer_lag": 0,
            "watermark_ts": 1_140,
            "watermark_lag_s": 60,
            "events_per_second": 12.0,
            "assigned_partitions": 3,
            "consumer_group": "test-group",
        }
    )
    sink.close()
    return tmp_path / "sink"


def test_render_contains_the_expected_sections(tmp_path, event_factory):
    sink_root = build_sink(tmp_path, event_factory)
    out = tmp_path / "dashboard"
    summary = render(sink_root=sink_root, state_dir=tmp_path / "state", out_dir=out, window_seconds=60)

    assert summary["empty"] is False
    assert summary["edits"] == 6
    assert summary["windows"] == 3

    html = (out / "index.html").read_text()
    assert "Wikipedia edits, windowed in real time" in html
    assert "Late arrivals" in html
    assert "Indonesian &amp; regional watchlist" in html
    assert "<svg" in html
    assert "Artikel 0" in html
    assert "test-group" in html

    payload = json.loads((out / "data.json").read_text())
    assert payload["totals"]["edits"] == 6
    assert payload["totals"]["late_events"] == 1
    assert payload["metrics"]["consumer_lag"] == 0


def test_empty_sink_renders_an_instruction_page(tmp_path):
    out = tmp_path / "dashboard"
    summary = render(sink_root=tmp_path / "missing", state_dir=tmp_path / "state", out_dir=out)
    assert summary["empty"] is True
    assert "No window has been finalised yet" in (out / "index.html").read_text()


def test_wiki_domain_mapping():
    assert wiki_domain("idwiki") == "id.wikipedia.org"
    assert wiki_domain("commonswiki") == "commons.wikimedia.org"
    assert wiki_domain("idwiktionary") == "id.wiktionary.org"
    assert wiki_domain("metawiki") == "meta.wikimedia.org"
