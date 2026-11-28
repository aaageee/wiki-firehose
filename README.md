# wiki-firehose

[![ci](https://github.com/aaageee/wiki-firehose/actions/workflows/ci.yml/badge.svg)](https://github.com/aaageee/wiki-firehose/actions/workflows/ci.yml)
[![python](https://img.shields.io/badge/python-3.10%2B-3776ab.svg)](https://www.python.org/)
[![kafka](https://img.shields.io/badge/kafka-4.x-231f20.svg)](https://kafka.apache.org/)
[![duckdb](https://img.shields.io/badge/duckdb-1.x-fff000.svg)](https://duckdb.org/)
[![license](https://img.shields.io/badge/license-MIT-22c55e.svg)](LICENSE)

Real-time analytics for the Wikimedia edit firehose: a Python producer writes the
public SSE stream into Kafka, a consumer turns it into event-time windows with
watermarking and deduplication, and every closed window becomes an immutable
Parquet bundle that feeds a static dashboard.

![Dashboard built from Parquet window bundles](docs/dashboard.png)

*Screenshot from `make demo WINDOW=10 LATE_EVERY=400`: 5,201 edits, 25 closed windows, 53.4% bot traffic, 13 late arrivals quarantined.*

---

## Why another “real-time” project?

Because the hard part is not `consumer.poll()`. It is deciding what happens when:

- the same revision is delivered twice after a reconnect (at-least-once);
- an edit shows up after its window has closed (late data);
- the consumer restarts mid-window (double counting);
- a reader queries the sink while a window is being written (partial files);
- nobody notices that the consumer is 400k messages behind (no observability).

`wiki-firehose` makes each of those decisions explicit, implements them in a few
hundred lines of readable Python, and tests them — including an end-to-end test
against a real Kafka broker.

## Architecture

```mermaid
flowchart LR
  SSE["Wikimedia EventStreams<br/>(SSE, ~25 edits/s)"] -->|requests stream| P["producer<br/>normalise + key by page"]
  P -->|acks=all, idempotent| K[("Kafka<br/>wiki.edits · 3 partitions")]
  K --> C["consumer<br/>watermark · dedupe · top-N"]
  C -->|closed window| S["Parquet bundles<br/>data/sink/windows/ws=…"]
  C -->|late events| L["late.ndjson"]
  C -->|every 5s| M["metrics.ndjson"]
  S --> D["dashboard/index.html<br/>DuckDB over Parquet"]
  M --> D
  C -.->|restart rewind| K
```

## Quickstart

Requires Python 3.10+ and Docker (for the single-node Kafka broker).

```bash
git clone https://github.com/aaageee/wiki-firehose.git
cd wiki-firehose
make install && source .venv/bin/activate

make up        # Kafka on localhost:9092
make init      # topic wiki.edits, 3 partitions
make demo      # replay the committed sample -> windows -> dashboard
open dashboard/index.html
```

`make demo` starts a consumer with a fresh group, replays
`data/sample/firehose.ndjson.gz` at 120× event time, waits for the windows to
close, flushes the final partial window and renders the dashboard. It is
deterministic and works offline apart from Kafka. The screenshot above used
`make demo WINDOW=10 LATE_EVERY=400`, which also injects out-of-order events to
exercise the late-data path.

Live mode, in two terminals:

```bash
make consume    # window + sink + dashboard snapshots every 10s
make produce    # 5 minutes of the live Wikimedia feed
```

## What the pipeline guarantees

| Concern | Implementation |
|---|---|
| Ordering per page | Kafka key = `wiki:title`, so all edits of a page land in one partition. |
| Duplicates | Dedupe on `wiki:revision_id` in SQLite (revision ids are not global). |
| Event-time windows | Tumbling windows aligned to the epoch; closing driven by `max(event_time) - 120s`. |
| Late data | Quarantined in `data/sink/late/`, counted in metrics, never folded into a closed window. |
| Restart safety | Checkpoint of the last stable window; the consumer rewinds, clears that state range and rewrites the bundles. |
| Reader safety | Each window is written to `.tmp-*` and renamed; `_SUCCESS` marks a complete bundle. |
| Observability | Consumer lag, throughput, duplicate and late counts, watermark lag, emitted every 5 seconds. |

The full contract, formulas and restart sequence are in
[`docs/semantics.md`](docs/semantics.md).

## Results from the demo run

| Metric | Value |
|---|---|
| Edits processed | **5,201** |
| Closed windows (10s each) | **25** |
| Replay wall-clock time | ≈40 s (24 s replay at 10× plus sink writes) |
| Human / bot split | 2,426 / 2,775 (53.4% bots) |
| Busiest wiki | `commonswiki` (1,313 edits) |
| Median consumer lag during replay | 0 |
| Duplicates dropped | 0 |
| Late arrivals quarantined | 13 (0.25%) |
| Regional watchlist edits (id, jv, su, ms, …) | 4 (`idwiki`) |

The late arrivals are produced on purpose with `--inject-late-every 400`: those
events are shifted 15 minutes into the past, which is well outside the 120-second
lateness budget. That is how the quarantine path is demonstrated against a real
broker rather than only in a unit test.

Every number above comes from the Parquet sink and `metrics.ndjson`; the
dashboard you see is rendered from the same files.

## The dashboard

`dashboard/index.html` is static HTML with inline SVG and no JavaScript. It is
rebuilt by the consumer every 10 seconds, so serving the folder with any static
file server gives you a live view while the pipeline runs.

It shows: edit rate split by human/bot, most edited wikis, namespace
distribution, an Indonesian/regional-language watchlist (id, jv, su, ms, min,
ban, map-bms, ace, bug, gor, nia), busiest pages, the latest edits, and a
pipeline-health strip with lag, throughput, duplicates, late events and
watermark lag.

## Tests

```bash
make test        # 31 unit tests, no broker needed
make test-kafka  # end-to-end against localhost:9092
make lint
```

- **Unit:** normalisation edge cases (missing `page_id`, future timestamps,
  comment truncation, revert heuristic), window alignment, watermark closing,
  out-of-order events, dedupe, partial flush, atomic Parquet bundles, sink
  cleanup, dashboard rendering and replay lateness injection.
- **End-to-end:** creates a topic, produces 12 edits across three windows, runs
  the real consumer, then asserts three Parquet bundles with the exact totals.

CI runs both: a fast unit job and a Kafka job with the official
`apache/kafka:4.4.0` service container, followed by a full `make demo` and an
uploaded dashboard artifact.

## Design decisions and limits

Short ADRs live in [`docs/decisions.md`](docs/decisions.md): why Kafka in KRaft
mode, why Parquet bundles instead of a database sink, why plain Python instead
of Flink, and why SQLite is enough for dedupe state.

Being explicit about the limits matters more than pretending they are not there:

- **One consumer instance.** Kafka could distribute partitions across a group,
  but each instance owns its own SQLite state and open windows. Scaling out
  needs a shared dedupe store or partition-scoped jobs.
- **Two-minute lateness budget.** Anything older is quarantined (and visible).
- **Small files.** One Parquet bundle per window; at high window counts this
  needs compaction into hourly/daily partitions.
- **Heuristic revert detection.** Comment matching, not a MediaWiki tag.
- **No schema registry.** JSON with one documented normalisation step.

What I would do at 10× volume: keep the producer, replace the consumer state
with RocksDB/Redis keyed by partition, checkpoint offsets and window state
together, compact Parquet hourly, and export the metrics to Prometheus instead
of NDJSON.

## Repository layout

```
firehose/
  producer.py    SSE reader, normalisation, Kafka publisher, replay + late injection
  consumer.py    group lifecycle, watermark loop, restart rewind, metrics
  windows.py     pure window/dedupe logic (the part with the tests)
  sink.py        atomic Parquet bundles, late events, metrics
  state.py       SQLite dedupe store + checkpoint helpers
  dashboard.py   static HTML renderer over Parquet
  charts.py      dependency-free SVG charts
tests/           31 unit tests + Kafka end-to-end
scripts/         live capture and sample slicer
docs/            semantics, data dictionary, ADRs, screenshot
```

## Data source

[Wikimedia EventStreams](https://stream.wikimedia.org/), public and
unauthenticated. Wikimedia content is licensed CC BY-SA; this project is not
affiliated with the Wikimedia Foundation. See the
[stream documentation](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams)
for schema details.

Code: MIT.
