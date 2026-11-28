"""Dedupe state and consumer checkpoints.

A revision id is only unique inside a wiki. The store therefore keys on
``wiki:rev_id`` and remembers which event-time window first saw it, so a restart
can safely delete the state for the windows it is about to replay.

SQLite is deliberate: this is a small key-value workload that needs durable,
transactional writes and zero operational overhead. Analytics stay in Parquet.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

from .util import atomic_write_json, ensure_dir, epoch_seconds


class SeenStore:
    def __init__(self, path: Path, *, commit_every: int = 100):
        ensure_dir(path.parent)
        self.path = path
        self.connection = sqlite3.connect(str(path), timeout=30, check_same_thread=False)
        self.connection.execute("pragma journal_mode=wal")
        self.connection.execute("pragma synchronous=normal")
        self.connection.execute(
            """
            create table if not exists seen (
                key          text primary key,
                window_start integer not null,
                seen_at      integer not null
            )
            """
        )
        self.connection.execute("create index if not exists seen_window on seen(window_start)")
        self.connection.commit()
        self.commit_every = commit_every
        self.pending = 0

    def record(self, key: str, window_start: int, seen_at: int) -> bool:
        """Return True when the key is new, False when it was already seen."""
        cursor = self.connection.execute(
            "insert or ignore into seen(key, window_start, seen_at) values (?, ?, ?)",
            (key, window_start, seen_at),
        )
        inserted = cursor.rowcount == 1
        if inserted:
            self.pending += 1
            if self.pending >= self.commit_every:
                self.connection.commit()
                self.pending = 0
        return inserted

    def delete_since(self, window_start: int) -> int:
        cursor = self.connection.execute("delete from seen where window_start >= ?", (window_start,))
        self.connection.commit()
        self.pending = 0
        return cursor.rowcount

    def prune(self, older_than: int) -> int:
        cursor = self.connection.execute("delete from seen where seen_at < ?", (older_than,))
        self.connection.commit()
        self.pending = 0
        return cursor.rowcount

    def count(self) -> int:
        return int(self.connection.execute("select count(*) from seen").fetchone()[0])

    def commit(self) -> None:
        if self.pending:
            self.connection.commit()
            self.pending = 0

    def close(self) -> None:
        self.commit()
        self.connection.close()


class MemoryStore:
    """Same interface as SeenStore, for unit tests and dry runs."""

    def __init__(self) -> None:
        self.seen: dict[str, int] = {}

    def record(self, key: str, window_start: int, seen_at: int) -> bool:
        if key in self.seen:
            return False
        self.seen[key] = window_start
        return True

    def delete_since(self, window_start: int) -> int:
        keys = [key for key, value in self.seen.items() if value >= window_start]
        for key in keys:
            del self.seen[key]
        return len(keys)

    def prune(self, older_than: int) -> int:
        return 0

    def count(self) -> int:
        return len(self.seen)

    def commit(self) -> None:
        return None

    def close(self) -> None:
        return None


def checkpoint_path(state_dir: Path) -> Path:
    return state_dir / "checkpoint.json"


def write_checkpoint(state_dir: Path, payload: dict[str, Any]) -> None:
    payload = {**payload, "updated_at": epoch_seconds()}
    atomic_write_json(checkpoint_path(state_dir), payload)


def read_checkpoint(state_dir: Path) -> dict[str, Any]:
    path = checkpoint_path(state_dir)
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
