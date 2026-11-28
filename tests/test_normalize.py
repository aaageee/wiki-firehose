from __future__ import annotations

from firehose.normalize import dedupe_key, parse_recentchange


def test_parses_a_normal_edit(payload_factory):
    event = parse_recentchange(payload_factory(), now=1_795_900_100)
    assert event is not None
    assert event["wiki"] == "idwiki"
    assert event["rev_id"] == 1001
    assert event["page_id"] == 123
    assert event["page_key"] == "idwiki:Jakarta"
    assert event["bytes_delta"] == 30
    assert event["namespace_label"] == "Article"
    assert event["event_ts"] == 1_795_900_000


def test_ignores_non_edit_messages(payload_factory):
    assert parse_recentchange(payload_factory(type="log")) is None
    assert parse_recentchange(payload_factory(type="categorize")) is None


def test_ignores_messages_without_required_fields(payload_factory):
    assert parse_recentchange(payload_factory(wiki="")) is None
    assert parse_recentchange(payload_factory(title="")) is None
    assert parse_recentchange(payload_factory(revision={})) is None


def test_accepts_payloads_without_page_id(payload_factory):
    payload = payload_factory(page_id=None)
    event = parse_recentchange(payload, now=1_795_900_100)
    assert event is not None
    assert event["page_id"] is None
    assert event["page_key"] == "idwiki:Jakarta"


def test_drops_events_far_in_the_future(payload_factory):
    payload = payload_factory(timestamp=1_795_900_000 + 7200)
    assert parse_recentchange(payload, now=1_795_900_000) is None


def test_falls_back_to_meta_timestamp(payload_factory):
    payload = payload_factory(timestamp=None)
    payload["meta"]["dt"] = "2026-11-29T12:34:56Z"
    event = parse_recentchange(payload, now=1_800_000_000)
    assert event is not None
    assert event["event_time"] == "2026-11-29T12:34:56Z"


def test_handles_missing_length(payload_factory):
    event = parse_recentchange(payload_factory(length={}), now=1_795_900_100)
    assert event is not None
    assert event["bytes_delta"] is None


def test_detects_reverts_heuristically(payload_factory):
    reverted = parse_recentchange(payload_factory(comment="Reverted edits by Spammer"), now=1_795_900_100)
    undone = parse_recentchange(payload_factory(comment="Undo revision 123"), now=1_795_900_100)
    normal = parse_recentchange(payload_factory(comment="add reference"), now=1_795_900_100)
    assert reverted is not None and reverted["is_revert"]
    assert undone is not None and undone["is_revert"]
    assert normal is not None and not normal["is_revert"]


def test_truncates_long_comments(payload_factory):
    event = parse_recentchange(payload_factory(comment="x" * 5000), now=1_795_900_100)
    assert event is not None
    assert len(event["comment"]) == 300


def test_dedupe_key_is_wiki_scoped(payload_factory):
    first = parse_recentchange(payload_factory(wiki="idwiki", revision={"new": 42}), now=1_795_900_100)
    second = parse_recentchange(payload_factory(wiki="jvwiki", revision={"new": 42}), now=1_795_900_100)
    assert first and second
    assert dedupe_key(first) != dedupe_key(second)
    assert dedupe_key(first) == "idwiki:42"


def test_marks_new_pages(payload_factory):
    event = parse_recentchange(payload_factory(type="new", revision={"old": None, "new": 7}), now=1_795_900_100)
    assert event is not None
    assert event["edit_type"] == "new"
