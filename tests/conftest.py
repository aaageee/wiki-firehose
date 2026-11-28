from __future__ import annotations

import datetime as dt

import pytest


@pytest.fixture
def event_factory():
    def make(
        *,
        rev_id: int = 1,
        page_id: int = 10,
        wiki: str = "enwiki",
        ts: int = 1_795_900_000,
        bot: bool = False,
        minor: bool = False,
        edit_type: str = "edit",
        namespace: int = 0,
        delta: int | None = 10,
        user: str = "Editor",
        title: str = "Example",
        comment: str = "",
        is_revert: bool = False,
    ) -> dict:
        return {
            "rev_id": rev_id,
            "page_id": page_id,
            "page_key": f"{wiki}:{title}",
            "wiki": wiki,
            "title": title,
            "namespace": namespace,
            "namespace_label": "Article" if namespace == 0 else f"Namespace {namespace}",
            "user": user,
            "bot": bot,
            "minor": minor,
            "edit_type": edit_type,
            "comment": comment,
            "old_length": 100 if delta is not None else None,
            "new_length": (100 + delta) if delta is not None else None,
            "bytes_delta": delta,
            "is_revert": is_revert,
            "event_ts": ts,
            "event_time": dt.datetime.fromtimestamp(ts, dt.timezone.utc).isoformat(),
            "server_url": f"https://{wiki[:-4]}.wikipedia.org",
            "domain": f"{wiki[:-4]}.wikipedia.org",
        }

    return make


def raw_payload(**overrides):
    payload = {
        "type": "edit",
        "wiki": "idwiki",
        "title": "Jakarta",
        "page_id": 123,
        "namespace": 0,
        "user": "Budi",
        "bot": False,
        "minor": False,
        "comment": "fix typo",
        "timestamp": 1_795_900_000,
        "revision": {"old": 1000, "new": 1001},
        "length": {"old": 1200, "new": 1230},
        "server_url": "https://id.wikipedia.org",
        "meta": {"dt": "2026-11-29T10:00:00Z", "domain": "id.wikipedia.org"},
    }
    payload.update(overrides)
    return payload


@pytest.fixture
def payload_factory():
    return raw_payload
