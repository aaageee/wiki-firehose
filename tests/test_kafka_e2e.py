from __future__ import annotations

import os
import threading
import time
import uuid

import duckdb
import pytest
from confluent_kafka.admin import AdminClient, NewTopic

from firehose.consumer import run_consumer
from firehose.producer import KafkaPublisher

pytestmark = pytest.mark.kafka

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9092")


def broker_ready(timeout: float = 40.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            AdminClient({"bootstrap.servers": BOOTSTRAP}).list_topics(timeout=3)
            return True
        except Exception:  # noqa: BLE001 - broker may still be starting
            time.sleep(1)
    return False


@pytest.fixture(scope="module")
def topic():
    if not broker_ready():
        pytest.skip(f"no Kafka broker at {BOOTSTRAP}")
    name = f"test.wiki.edits.{uuid.uuid4().hex[:8]}"
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    admin.create_topics([NewTopic(name, num_partitions=2, replication_factor=1)])
    yield name
    admin.delete_topics([name])


def test_end_to_end_windows_and_sink(tmp_path, topic, event_factory):
    base = 1_800_000_000
    events = [event_factory(rev_id=index, ts=base + index, wiki="idwiki") for index in range(12)]

    publisher = KafkaPublisher(topic=topic)
    for event in events:
        publisher.publish(event)
    publisher.close()
    assert publisher.failed == 0

    sink_root = tmp_path / "sink"
    state_root = tmp_path / "state"
    result: dict = {}

    def target():
        result.update(
            run_consumer(
                sink_root=sink_root,
                state_dir=state_root,
                topic=topic,
                group=f"test-group-{uuid.uuid4().hex[:8]}",
                window_seconds=5,
                allowed_lateness=0,
                snapshot_every=0,
                refresh_seconds=0,
                from_offset="earliest",
                max_windows=3,
                idle_timeout=20,
            )
        )

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(timeout=90)
    if thread.is_alive():
        import sys
        import traceback

        frame = sys._current_frames().get(thread.ident)
        if frame is not None:
            traceback.print_stack(frame)
    assert not thread.is_alive(), "consumer did not stop in time"
    assert result["counted"] == 12
    assert result["duplicates"] == 0
    assert result["late"] == 0

    con = duckdb.connect()
    try:
        rows = con.execute(
            f"select count(*), sum(edits), sum(human_edits), sum(bytes_added) "
            f"from read_parquet('{sink_root}/windows/*/aggregate.parquet')"
        ).fetchone()
    finally:
        con.close()

    assert rows[0] == 3
    assert rows[1] == 12
    assert rows[2] == 12
    assert rows[3] == 120
