# Data dictionary

The sink is a set of Parquet files, one directory per finalised window:

```
data/sink/windows/ws=<epoch>/
    aggregate.parquet
    wiki_counts.parquet
    top_pages.parquet
    top_editors.parquet
    namespaces.parquet
    events.parquet
    _SUCCESS
```

Timestamps are naive UTC (`TIMESTAMP`), not local time. The dashboard renders
them as UTC and labels them accordingly.

## `aggregate.parquet` (one row)

| Column | Type | Description |
|---|---|---|
| `window_start` | TIMESTAMP | Inclusive start of the window. |
| `window_end` | TIMESTAMP | Exclusive end of the window. |
| `edits` | BIGINT | All edits/new pages in the window. |
| `human_edits` | BIGINT | Edits from accounts without the bot flag. |
| `bot_edits` | BIGINT | Edits from accounts with the bot flag. |
| `minor_edits` | BIGINT | Edits marked minor. |
| `new_pages` | BIGINT | Events with `type = new`. |
| `reverts` | BIGINT | Heuristic revert count (see below). |
| `bytes_added` | BIGINT | Sum of positive byte deltas (nulls ignored). |
| `bytes_removed` | BIGINT | Sum of absolute negative byte deltas. |
| `distinct_editors` | BIGINT | Distinct usernames in the window. |
| `distinct_pages` | BIGINT | Distinct `wiki:title` pairs. |
| `distinct_wikis` | BIGINT | Distinct wikis touched. |
| `is_partial` | BOOLEAN | True when the window was flushed at shutdown. |
| `first_event_ts` | BIGINT | Earliest event timestamp (epoch seconds). |
| `last_event_ts` | BIGINT | Latest event timestamp (epoch seconds). |

## `wiki_counts.parquet`

`window_start`, `wiki`, `edits`. One row per wiki with activity in the window.

## `top_pages.parquet`

`window_start`, `wiki`, `title`, `edits`. Top 20 pages per window.

## `top_editors.parquet`

`window_start`, `user`, `is_bot`, `edits`. Top 20 editors per window.

## `namespaces.parquet`

`window_start`, `namespace`, `label`, `edits`. Namespace labels come from a
static map in `firehose/config.py`; unknown namespaces fall back to
`Namespace <id>`.

## `events.parquet`

The latest (up to) 200 events in the window, kept for the dashboard feed and
spot checks. Aggregate counts are exact; this table is a **sample by design**.

| Column | Type |
|---|---|
| `window_start` | TIMESTAMP |
| `event_time` | TIMESTAMP |
| `event_ts` | BIGINT |
| `wiki` | VARCHAR |
| `title` | VARCHAR |
| `user` | VARCHAR |
| `bot` | BOOLEAN |
| `namespace` | BIGINT |
| `bytes_delta` | BIGINT |
| `is_revert` | BOOLEAN |
| `comment` | VARCHAR |
| `rev_id` | BIGINT |
| `page_id` | BIGINT (nullable — the recentchange schema often omits it) |
| `page_key` | VARCHAR (`wiki:title`) |
| `server_url` | VARCHAR |

## Side outputs

| Path | Content |
|---|---|
| `data/sink/late/late.ndjson` | Quarantined late events with `lateness_s`. |
| `data/sink/metrics/metrics.ndjson` | One line per consumer flush: lag, throughput, dedupe and late counts. |
| `data/state/dedupe.sqlite` | `seen(key, window_start, seen_at)` dedupe state. |
| `data/state/checkpoint.json` | Last stable window for restart rewind. |

## Derived definitions

| Metric | Definition |
|---|---|
| Bot share | `bot_edits / edits`. |
| Revert | Comment matches `revert`, `reverted`, `undo`, `undid`, `rv` (case-insensitive). A heuristic, not a MediaWiki tag. |
| Throughput | Events counted in the last 10 seconds / 10. |
| Consumer lag | Sum over assigned partitions of `high_watermark - position`. |
| Watermark lag | `now - (max_event_time - allowed_lateness)`, floored at zero. |
