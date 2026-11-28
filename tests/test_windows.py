from __future__ import annotations

from firehose.state import MemoryStore
from firehose.windows import Windowizer


def build(**kwargs):
    store = MemoryStore()
    defaults = dict(window_seconds=60, allowed_lateness=10, idle_seconds=600, store=store)
    defaults.update(kwargs)
    return Windowizer(**defaults), store


def test_alignment_and_counts(event_factory):
    windowizer, _ = build()
    assert windowizer.add(event_factory(ts=1_000), now=1_000) == "counted"
    assert windowizer.add(event_factory(rev_id=2, ts=1_001), now=1_001) == "counted"
    assert len(windowizer.windows) == 1
    agg = windowizer.windows[960]
    assert agg.start == 960 and agg.end == 1020
    assert agg.edits == 2
    assert agg.human_edits == 2
    assert agg.bytes_added == 20
    assert agg.distinct_pages == 1
    assert agg.top_pages[("enwiki", "Example")] == 2


def test_bot_and_minor_accounting(event_factory):
    windowizer, _ = build()
    windowizer.add(event_factory(ts=1_000, bot=True), now=1_000)
    windowizer.add(event_factory(rev_id=2, ts=1_001, minor=True, bot=False), now=1_001)
    agg = windowizer.windows[960]
    assert agg.bot_edits == 1
    assert agg.human_edits == 1
    assert agg.minor_edits == 1


def test_duplicates_are_dropped(event_factory):
    windowizer, store = build()
    first = windowizer.add(event_factory(ts=1_000), now=1_000)
    second = windowizer.add(event_factory(ts=1_000), now=1_000)
    assert (first, second) == ("counted", "duplicate")
    assert windowizer.counted == 1
    assert windowizer.duplicates == 1
    assert store.count() == 1


def test_late_events_are_quarantined(event_factory):
    windowizer, _ = build()
    windowizer.add(event_factory(ts=1_100), now=1_100)  # watermark = 1090
    assert windowizer.add(event_factory(rev_id=2, ts=1_000), now=1_100) == "late"
    assert windowizer.late == 1
    assert all(agg.start != 960 for agg in windowizer.windows.values())


def test_out_of_order_within_lateness_lands_in_the_right_window(event_factory):
    windowizer, _ = build(allowed_lateness=120)
    windowizer.add(event_factory(ts=1_020), now=1_020)
    windowizer.add(event_factory(rev_id=2, ts=1_001), now=1_021)
    assert windowizer.windows[960].edits == 1
    assert windowizer.windows[1020].edits == 1


def test_windows_close_only_below_the_watermark(event_factory):
    windowizer, _ = build()
    windowizer.add(event_factory(ts=1_000), now=1_000)
    assert windowizer.ready_windows(now=1_000) == []
    windowizer.add(event_factory(rev_id=2, ts=1_095), now=1_095)
    windowizer.add(event_factory(rev_id=3, ts=1_100), now=1_100)
    ready = windowizer.ready_windows(now=1_100)
    assert [agg.start for agg in ready] == [960]
    assert 1080 in windowizer.windows


def test_idle_floor_closes_windows(event_factory):
    windowizer, _ = build(idle_seconds=30)
    windowizer.add(event_factory(ts=1_000), now=1_000)
    assert windowizer.ready_windows(now=1_500)  # processing time moves the watermark
    assert not windowizer.windows


def test_finalized_window_is_immutable(event_factory):
    windowizer, _ = build()
    windowizer.add(event_factory(ts=1_000), now=1_000)
    windowizer.add(event_factory(rev_id=2, ts=1_100), now=1_100)
    for agg in windowizer.ready_windows(now=1_100):
        windowizer.mark_finalized(agg)

    # Within the lateness budget by timestamp, but the window is already closed.
    assert windowizer.add(event_factory(rev_id=3, ts=1_005), now=1_100) == "late"
    assert 960 not in windowizer.windows


def test_flush_partial_marks_and_clears(event_factory):
    windowizer, _ = build()
    windowizer.add(event_factory(ts=1_000), now=1_000)
    partial = windowizer.flush_partial()
    assert len(partial) == 1
    assert partial[0].is_partial
    assert not windowizer.windows


def test_finalized_checkpoint_only_advances_for_full_windows(event_factory):
    windowizer, _ = build()
    windowizer.add(event_factory(ts=1_000), now=1_000)
    partial = windowizer.flush_partial()[0]
    windowizer.mark_finalized(partial)
    assert windowizer.last_finalized_start is None

    windowizer.add(event_factory(rev_id=3, ts=1_200), now=1_200)
    windowizer.add(event_factory(rev_id=4, ts=1_320), now=1_320)
    ready = windowizer.ready_windows(now=1_320)
    for agg in ready:
        windowizer.mark_finalized(agg)
    assert windowizer.last_finalized_start == 1200


def test_retention_cap_keeps_counts_exact(event_factory):
    windowizer, _ = build()
    for index in range(250):
        windowizer.add(event_factory(rev_id=index, ts=1_000), now=1_000)
    agg = windowizer.windows[960]
    assert agg.edits == 250
    assert len(agg.events) == 200
