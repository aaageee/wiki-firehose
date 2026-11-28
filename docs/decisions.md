# Engineering decisions

## ADR-001 — Kafka, single node, and no cloud dependency

**Decision:** Apache Kafka in KRaft mode via the official image, one broker,
three partitions.

**Why:** Kafka is the vocabulary hiring teams use, and the project should be
runnable with `docker compose up -d`. KRaft removes ZooKeeper from the setup.

**Trade-off:** one broker means no replication and no HA. The code never assumes
replication, so moving to MSK/Confluent/Redpanda is a bootstrap-server change.

## ADR-002 — Parquet window bundles instead of a database sink

**Decision:** each closed window becomes an immutable directory of Parquet files,
written via a temp directory and atomic rename.

**Why:** readers (DuckDB, Spark, Trino) can query the sink concurrently without
fighting a writer for a lock; the sink is cheap to archive; a window rewrite is
a directory replacement. It also mirrors how a lakehouse actually looks.

**Trade-off:** many small files at high window counts. Compaction (monthly
partitions) is the obvious next step and is listed in the README.

## ADR-003 — Plain Python consumer, not Flink or Spark Structured Streaming

**Decision:** implement windowing, watermarking and dedupe in ~250 lines of
Python with `confluent-kafka`.

**Why:** the interesting part of this project is the semantics, not hiding them
inside a framework. A reviewer can read `firehose/windows.py` and see exactly how
late data and restarts are handled. Running a Flink cluster would also break the
"clone and run" promise.

**Trade-off:** no distributed state backend, no exactly-once Kafka transactions,
no built-in checkpointing. The design is honest about being a single-consumer
pipeline; the README explains what would change at higher volume.

## ADR-004 — SQLite for dedupe state

**Decision:** a small SQLite database with WAL mode for `wiki:rev_id` dedupe.

**Why:** durable, transactional, zero operations, and fast enough for tens of
thousands of events per minute. The alternative (Redis) adds a service to run
for a key-value workload that fits in a file.

**Trade-off:** state is local to the consumer instance. Scaling out requires a
shared store; that limitation is explicit.

## ADR-005 — Event-time windows with an allowed-lateness budget

**Decision:** close a window when `window_end <= max(event_time) - 120s`, and
quarantine anything older than that watermark.

**Why:** Wikimedia's stream is near-real-time but reconnects and revisions can
produce out-of-order events. Processing-time windows would make yesterday's
dashboard change whenever the consumer was slow.

**Trade-off:** two minutes of added latency before a window is queryable. Late
events after the budget are visible as a metric instead of being silently
miscounted.

## ADR-006 — Heuristic revert detection

**Decision:** flag a revert when the comment matches `revert|undo|undid|rv`.

**Why:** recentchange does not expose a language-independent revert flag. The
metric is labelled as a heuristic and is never used as a correctness invariant.

**Trade-off:** misses non-English revert summaries and over-counts comments that
mention reverts. A production system would join the MediaWiki revision tags.
