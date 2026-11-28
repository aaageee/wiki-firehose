from __future__ import annotations

import json
from pathlib import Path

from firehose.producer import iter_replay


def write_events(path: Path, count: int) -> None:
    with path.open("w", encoding="utf-8") as handle:
        for index in range(count):
            handle.write(
                json.dumps(
                    {
                        "rev_id": index,
                        "page_id": index,
                        "page_key": f"idwiki:Page {index}",
                        "wiki": "idwiki",
                        "title": f"Page {index}",
                        "namespace": 0,
                        "namespace_label": "Article",
                        "user": "Editor",
                        "bot": False,
                        "minor": False,
                        "edit_type": "edit",
                        "comment": "",
                        "old_length": 1,
                        "new_length": 2,
                        "bytes_delta": 1,
                        "is_revert": False,
                        "event_ts": 1_800_000_000 + index,
                        "event_time": "2026-12-01T00:00:00Z",
                        "server_url": "",
                        "domain": "",
                    }
                )
                + "\n"
            )


def test_replay_preserves_order_and_respects_limit(tmp_path):
    capture = tmp_path / "capture.ndjson"
    write_events(capture, 5)
    events = list(iter_replay(capture, speed=0, max_events=3))
    assert [event["rev_id"] for event in events] == [0, 1, 2]


def test_replay_can_inject_late_events(tmp_path):
    capture = tmp_path / "capture.ndjson"
    write_events(capture, 4)
    events = list(iter_replay(capture, speed=0, late_every=2, late_by=600))
    assert events[0]["event_ts"] == 1_800_000_000
    assert events[1]["event_ts"] == 1_800_000_001 - 600
    assert events[1]["event_time"] == "2027-01-15T07:50:01Z"
    assert events[2]["event_ts"] == 1_800_000_002
