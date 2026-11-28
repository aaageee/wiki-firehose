"""Normalisation of Wikimedia recentchange events.

The public stream is chatty: edits, new pages, log entries, categorisations and
occasional malformed payloads all arrive on the same feed. Everything downstream
(the producer, the windower, the dashboard) expects one compact shape, so that
translation lives here and is covered by unit tests.
"""

from __future__ import annotations

import datetime as dt
import re
from typing import Any

from .config import NAMESPACE_LABELS
from .util import parse_iso, truncate

EDIT_TYPES = {"edit", "new"}

# Heuristic only. MediaWiki does not expose a cross-language "this was a revert"
# flag on recentchange, so we look for the markers humans and tools leave behind.
REVERT_PATTERN = re.compile(r"\b(revert|reverted|reverting|undo|undid|rv)\b", re.IGNORECASE)

MAX_FUTURE_SKEW_SECONDS = 3600


def _event_time(payload: dict[str, Any]) -> int | None:
    timestamp = payload.get("timestamp")
    if isinstance(timestamp, (int, float)) and timestamp > 0:
        return int(timestamp)
    meta_dt = (payload.get("meta") or {}).get("dt")
    if isinstance(meta_dt, str):
        try:
            return parse_iso(meta_dt)
        except ValueError:
            return None
    return None


def _revision_id(payload: dict[str, Any]) -> int | None:
    revision = payload.get("revision") or {}
    candidate = revision.get("new") or payload.get("id")
    try:
        return int(candidate) if candidate is not None else None
    except (TypeError, ValueError):
        return None


def parse_recentchange(payload: dict[str, Any], *, now: int | None = None) -> dict[str, Any] | None:
    """Return a compact edit event, or ``None`` when the message is not usable."""
    if not isinstance(payload, dict):
        return None
    if payload.get("type") not in EDIT_TYPES:
        return None

    wiki = payload.get("wiki")
    title = payload.get("title")
    page_id_raw = payload.get("page_id")
    rev_id = _revision_id(payload)
    event_ts = _event_time(payload)
    if not wiki or not title or rev_id is None or event_ts is None:
        return None

    try:
        page_id = int(page_id_raw) if page_id_raw is not None else None
    except (TypeError, ValueError):
        page_id = None
    # The recentchange schema does not always include page_id, so the stable
    # page identity is wiki + title (title_url would change when a page moves).
    page_key = f"{wiki}:{title}"

    current = now if now is not None else int(dt.datetime.now(dt.timezone.utc).timestamp())
    if event_ts > current + MAX_FUTURE_SKEW_SECONDS:
        return None

    length = payload.get("length") or {}
    old_length = length.get("old") if isinstance(length.get("old"), (int, float)) else None
    new_length = length.get("new") if isinstance(length.get("new"), (int, float)) else None
    bytes_delta = int(new_length - old_length) if old_length is not None and new_length is not None else None

    namespace = payload.get("namespace")
    try:
        namespace = int(namespace) if namespace is not None else -1
    except (TypeError, ValueError):
        namespace = -1

    comment = truncate(payload.get("comment") or "", 300)
    user = payload.get("user") or payload.get("user_agent") or "Unknown"

    return {
        "rev_id": rev_id,
        "page_id": page_id,
        "page_key": page_key,
        "wiki": str(wiki),
        "title": str(title),
        "namespace": namespace,
        "namespace_label": NAMESPACE_LABELS.get(namespace, f"Namespace {namespace}"),
        "user": str(user)[:120],
        "bot": bool(payload.get("bot")),
        "minor": bool(payload.get("minor")),
        "edit_type": payload.get("type"),
        "comment": comment,
        "old_length": int(old_length) if old_length is not None else None,
        "new_length": int(new_length) if new_length is not None else None,
        "bytes_delta": bytes_delta,
        "is_revert": bool(REVERT_PATTERN.search(comment)),
        "event_ts": event_ts,
        "event_time": dt.datetime.fromtimestamp(event_ts, dt.timezone.utc)
        .isoformat(timespec="seconds")
        .replace("+00:00", "Z"),
        "server_url": payload.get("server_url") or "",
        "domain": (payload.get("meta") or {}).get("domain") or "",
    }


def dedupe_key(event: dict[str, Any]) -> str:
    """Revision ids are only unique within a wiki, so the key needs both."""
    return f"{event['wiki']}:{event['rev_id']}"
