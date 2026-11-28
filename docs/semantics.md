# Streaming semantics

This file is the contract the consumer tries to keep. If a number on the
dashboard looks wrong, one of these invariants is the first place to look.

## Delivery: at-least-once on the wire, effectively-once in the sink

- The producer uses `enable.idempotence=true`, `acks=all` and a stable partition
  key, so a retry does not duplicate a record inside Kafka.
- The consumer disables auto-commit and commits offsets only after a window
  bundle has been written to Parquet.
- Every event is deduplicated on `wiki:revision_id` before it is counted. The
  dedupe key lives in SQLite, so it survives a restart.
- Window directories are replaced atomically (write to `.tmp-*`, then rename),
  so a reader never sees a half-written window.

What this means in practice: a crash can cause a window to be recomputed, but it
cannot cause an edit to be counted twice or a window to be observed mid-write.

## Event time, not processing time

Each event carries its origin timestamp (`timestamp`, epoch seconds). Windows
are tumbling and aligned to the epoch:

```
window_start = event_ts - (event_ts % window_seconds)
```

A window is finalised when its end is at or below the watermark:

```
watermark = max(event_time seen so far) - allowed_lateness
```

When the stream goes quiet the watermark can stall, so a processing-time floor
(`now - idle_seconds`) is used to close windows anyway. That floor is only used
for closing windows; lateness is judged against the event-time watermark, so a
quiet feed does not retroactively mark on-time events as late.

## Late arrivals

An event is **late** when its timestamp is older than the event-time watermark:

```
event_ts < max(event_time) - allowed_lateness
```

Late events are:

1. recorded in `data/sink/late/late.ndjson` with their lateness in seconds,
2. counted in the consumer metrics (`late_events`, shown as a percentage),
3. **not** folded into a closed window.

The alternative (silently mutating a closed Parquet bundle) makes historical
reports unstable and hides backpressure problems. If a source can be late by
hours, the fix is a larger `allowed_lateness` and a longer window, not a rewrite.

## Duplicates

Wikimedia revises pages and the stream can redeliver after a reconnect. Revision
ids are only unique **within a wiki**, so the dedupe key is `wiki:rev_id`.
Duplicates are dropped before counting and reported in the metrics.

The dedupe store is pruned lazily (24h retention by default) and deleted for the
window range being replayed on restart.

## Restart and rewind

The consumer writes `data/state/checkpoint.json` after each fully closed window:

```json
{
  "last_finalized_window_start": 1795904400,
  "allowed_lateness_s": 120,
  "window_seconds": 60
}
```

On startup:

1. compute `rewind_ts = last_finalized_window_start - allowed_lateness`;
2. delete window bundles with `window_start >= rewind_ts`;
3. delete dedupe rows with `window_start >= rewind_ts`;
4. seek the Kafka consumer to `rewind_ts` (via `offsets_for_times`);
5. recompute the affected windows.

Partial windows flushed at shutdown are **not** used to advance the checkpoint.
They are written so the dashboard shows current activity, and they are replaced
by the recomputed bundle after a restart.

## Partitioning and scale

- Topic: `wiki.edits`, 3 partitions by default.
- Key: `wiki:title` (stable page identity), so edits to the same page stay in
  order within a partition.
- Group: `wiki-windowizer`. Multiple consumer instances are safe from Kafka's
  point of view, but each instance has its own SQLite dedupe store and its own
  set of open windows, so a partitioned deployment would need a shared state
  store (or one consumer per partition with disjoint output paths).

That last sentence is the honest scaling limit of this design and is documented
as such in the README.

## What is not handled

- Schema registry / Avro: events are JSON with a documented normalisation step.
- Exactly-once across Kafka transactions: the sink is made idempotent instead.
- Late events that arrive after the dedupe retention window.
- Clock skew beyond one hour (events further in the future are dropped).
