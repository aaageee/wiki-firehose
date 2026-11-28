"""Serving layer: Parquet window bundles -> one self-contained HTML page."""

from __future__ import annotations

import datetime as dt
import html
from pathlib import Path
from typing import Any
from urllib.parse import quote

import duckdb

from . import charts, config
from .sink import latest_metric
from .state import read_checkpoint
from .util import atomic_write_json, atomic_write_text, iso_utc, utc_now

HUMAN_COLOR = "#38bdf8"
BOT_COLOR = "#a78bfa"
NAMESPACE_COLORS = ["#f59e0b", "#38bdf8", "#a78bfa", "#34d399", "#fb7185", "#facc15", "#64748b"]

SPECIAL_DOMAINS = {
    "commonswiki": "commons.wikimedia.org",
    "wikidatawiki": "www.wikidata.org",
    "metawiki": "meta.wikimedia.org",
    "specieswiki": "species.wikimedia.org",
    "mediawikiwiki": "www.mediawiki.org",
    "incubatorwiki": "incubator.wikimedia.org",
    "outreachwiki": "outreach.wikimedia.org",
    "sourceswiki": "wikisource.org",
}


def wiki_domain(wiki: str) -> str:
    if wiki in SPECIAL_DOMAINS:
        return SPECIAL_DOMAINS[wiki]
    if wiki.endswith("wiktionary"):
        return f"{wiki[:-10]}.wiktionary.org"
    if wiki.endswith("wikisource"):
        return f"{wiki[:-10]}.wikisource.org"
    if wiki.endswith("wikibooks"):
        return f"{wiki[:-9]}.wikibooks.org"
    if wiki.endswith("wikinews"):
        return f"{wiki[:-8]}.wikinews.org"
    if wiki.endswith("wikiquote"):
        return f"{wiki[:-9]}.wikiquote.org"
    if wiki.endswith("wiki"):
        return f"{wiki[:-4]}.wikipedia.org"
    return "www.wikimedia.org"


def wiki_link(wiki: str, title: str) -> str:
    return f"https://{wiki_domain(wiki)}/wiki/{quote(title.replace(' ', '_'))}"


def _fmt_int(value: Any) -> str:
    if value is None:
        return "-"
    return f"{float(value):,.0f}"


def _fmt_num(value: Any, digits: int = 1) -> str:
    if value is None:
        return "-"
    return f"{float(value):,.{digits}f}"


def _fmt_time(value: Any, fmt: str = "%d %b %H:%M") -> str:
    if value is None:
        return "-"
    if isinstance(value, str):
        try:
            value = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return value
    return value.strftime(fmt)


def _ago(value: Any) -> str:
    seconds = _age_seconds(value)
    if seconds is None:
        return "unknown"
    if seconds < 60:
        return f"{seconds}s ago"
    if seconds < 3600:
        return f"{seconds // 60}m ago"
    return f"{seconds // 3600}h ago"


def _age_seconds(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        moment = dt.datetime.fromtimestamp(float(value), dt.timezone.utc)
    elif isinstance(value, str):
        try:
            moment = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    elif isinstance(value, dt.datetime):
        moment = value
    else:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=dt.timezone.utc)
    return max(int((utc_now() - moment.astimezone(dt.timezone.utc)).total_seconds()), 0)


def _fetch(con: duckdb.DuckDBPyConnection, sql: str) -> list[dict[str, Any]]:
    cursor = con.execute(sql)
    columns = [description[0] for description in cursor.description]
    return [dict(zip(columns, row, strict=False)) for row in cursor.fetchall()]


def _parquet_glob(root: Path, name: str) -> str:
    return str(root / "windows" / "*" / f"{name}.parquet").replace("'", "''")


def _count_lines(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open("r", encoding="utf-8") as handle:
        return sum(1 for line in handle if line.strip())


def _load(sink_root: Path, state_dir: Path) -> dict[str, Any]:
    window_files = sorted(sink_root.glob("windows/*/aggregate.parquet"))
    if not window_files:
        return {"empty": True}

    con = duckdb.connect()
    try:
        aggregates = _fetch(con, f"select * from read_parquet('{_parquet_glob(sink_root, 'aggregate')}') order by window_start")
        wikis = _fetch(
            con,
            f"""
            select wiki, sum(edits) as edits
            from read_parquet('{_parquet_glob(sink_root, 'wiki_counts')}')
            group by 1
            order by edits desc
            """,
        )
        pages = _fetch(
            con,
            f"""
            select wiki, title, sum(edits) as edits
            from read_parquet('{_parquet_glob(sink_root, 'top_pages')}')
            where wiki not in ('wikidatawiki', 'commonswiki')
            group by 1, 2
            order by edits desc, title
            limit 10
            """,
        )
        editors = _fetch(
            con,
            f"""
            select "user" as user, is_bot, sum(edits) as edits
            from read_parquet('{_parquet_glob(sink_root, 'top_editors')}')
            group by 1, 2
            order by edits desc
            limit 8
            """,
        )
        namespaces = _fetch(
            con,
            f"""
            select label, sum(edits) as edits
            from read_parquet('{_parquet_glob(sink_root, 'namespaces')}')
            group by 1
            order by edits desc
            """,
        )
        events = _fetch(
            con,
            f"""
            select * from read_parquet('{_parquet_glob(sink_root, 'events')}')
            order by event_ts desc
            limit 15
            """,
        )
        regional = _fetch(
            con,
            f"""
            select wiki, sum(edits) as edits
            from read_parquet('{_parquet_glob(sink_root, 'wiki_counts')}')
            group by 1
            """,
        )
    finally:
        con.close()

    metrics = latest_metric(sink_root)
    checkpoint = read_checkpoint(state_dir)
    late_count = _count_lines(sink_root / "late" / "late.ndjson")

    return {
        "empty": False,
        "aggregates": aggregates,
        "wikis": wikis,
        "pages": pages,
        "editors": editors,
        "namespaces": namespaces,
        "events": events,
        "regional": {row["wiki"]: row["edits"] for row in regional},
        "metrics": metrics,
        "checkpoint": checkpoint,
        "late_count": late_count,
    }


CSS = """
:root {
  --bg: #0b1017; --panel: #131b26; --panel-2: #0f1620; --border: #223042;
  --text: #e6edf3; --muted: #93a4b8; --accent: #f59e0b; --grid: #223042;
  --human: #38bdf8; --bot: #a78bfa; color-scheme: dark;
}
* { box-sizing: border-box; }
body { margin: 0; background: radial-gradient(1100px 620px at 12% -12%, #1b2f45 0%, var(--bg) 58%) no-repeat, var(--bg);
  color: var(--text); font: 15px/1.55 ui-sans-serif, system-ui, -apple-system, "Segoe UI", Inter, Roboto, sans-serif;
  -webkit-font-smoothing: antialiased; }
.wrap { max-width: 1180px; margin: 0 auto; padding: 40px 24px 64px; }
.eyebrow { color: var(--accent); font-size: 11.5px; letter-spacing: .16em; text-transform: uppercase; font-weight: 650; }
h1 { font-size: clamp(28px, 4vw, 42px); line-height: 1.1; margin: 10px 0 10px; letter-spacing: -.02em; }
h2 { font-size: 15px; margin: 0 0 2px; letter-spacing: -.01em; }
.sub { color: var(--muted); max-width: 760px; margin: 0 0 18px; }
.meta { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 28px; }
.pill { border: 1px solid var(--border); background: var(--panel); border-radius: 999px; padding: 5px 12px; font-size: 12px; color: var(--muted); }
.pill b { color: var(--text); font-weight: 600; }
.pill.live::before { content: ""; display: inline-block; width: 7px; height: 7px; border-radius: 50%; background: #22c55e; margin-right: 7px; box-shadow: 0 0 0 3px rgba(34,197,94,.15); }
.kpis { display: grid; grid-template-columns: repeat(auto-fit, minmax(158px, 1fr)); gap: 12px; margin-bottom: 22px; }
.kpi { background: linear-gradient(180deg, var(--panel) 0%, var(--panel-2) 100%); border: 1px solid var(--border); border-radius: 14px; padding: 15px 16px; }
.kpi .label { color: var(--muted); font-size: 11px; letter-spacing: .05em; text-transform: uppercase; }
.kpi .value { font-size: 26px; font-weight: 680; letter-spacing: -.02em; margin-top: 6px; font-variant-numeric: tabular-nums; }
.kpi .hint { color: var(--muted); font-size: 11.5px; margin-top: 2px; }
.kpi.accent .value { color: var(--accent); }
.grid { display: grid; grid-template-columns: repeat(12, 1fr); gap: 14px; }
.card { background: var(--panel); border: 1px solid var(--border); border-radius: 16px; padding: 16px 18px; overflow: hidden; }
.card.wide { grid-column: span 12; }
.card.half { grid-column: span 6; }
@media (max-width: 900px) { .card.half, .card.third { grid-column: span 12; } .wrap { padding: 28px 16px 48px; } }
.card-head { display: flex; justify-content: space-between; align-items: baseline; gap: 12px; margin-bottom: 4px; }
.card-head .note { color: var(--muted); font-size: 11.5px; }
.chart { width: 100%; height: auto; display: block; margin-top: 6px; }
.axis { fill: var(--muted); font-size: 10px; font-variant-numeric: tabular-nums; }
.axis-label { fill: var(--muted); font-size: 10px; letter-spacing: .04em; }
.bar-label { fill: var(--text); font-size: 11.5px; }
.bar-value { fill: var(--muted); font-size: 11px; font-variant-numeric: tabular-nums; }
.donut-wrap { display: flex; gap: 14px; align-items: center; flex-wrap: wrap; }
.donut { width: 180px; height: 180px; flex: 0 0 auto; }
.donut-value { fill: var(--text); font-size: 23px; font-weight: 680; }
.donut-label { fill: var(--muted); font-size: 10px; letter-spacing: .06em; text-transform: uppercase; }
.legend { list-style: none; padding: 0; margin: 0; flex: 1 1 150px; }
.legend li { display: grid; grid-template-columns: 10px 1fr auto auto; gap: 8px; align-items: center; padding: 4px 0; font-size: 12px; }
.legend .dot { width: 8px; height: 8px; border-radius: 2px; }
.legend-label { color: var(--muted); }
.legend-value { font-variant-numeric: tabular-nums; }
.legend-share { color: var(--muted); width: 34px; text-align: right; font-variant-numeric: tabular-nums; }
table { width: 100%; border-collapse: collapse; font-size: 12.5px; }
th { text-align: left; color: var(--muted); font-weight: 550; font-size: 10.5px; letter-spacing: .06em; text-transform: uppercase; padding: 8px; border-bottom: 1px solid var(--border); }
td { padding: 8px; border-bottom: 1px solid rgba(34,48,66,.55); vertical-align: middle; }
tr:last-child td { border-bottom: none; }
td.num { font-variant-numeric: tabular-nums; color: var(--muted); }
td a { color: var(--text); text-decoration: none; border-bottom: 1px dotted var(--border); }
td a:hover { border-bottom-color: var(--accent); }
.tag { display: inline-block; border-radius: 5px; padding: 1px 5px; font-size: 10px; letter-spacing: .04em; text-transform: uppercase; border: 1px solid var(--border); color: var(--muted); }
.tag.bot { color: var(--bot); border-color: color-mix(in srgb, var(--bot) 40%, transparent); }
.tag.revert { color: #fb7185; border-color: rgba(251,113,133,.35); }
.pos { color: #34d399; } .neg { color: #fb7185; }
.muted { color: var(--muted); }
.quality { display: grid; grid-template-columns: repeat(auto-fit, minmax(140px, 1fr)); gap: 10px; margin-top: 10px; }
.q-item { border: 1px solid var(--border); border-radius: 10px; padding: 9px 11px; background: var(--panel-2); }
.q-item .label { color: var(--muted); font-size: 10.5px; text-transform: uppercase; letter-spacing: .05em; }
.q-item .value { font-size: 16px; font-weight: 620; font-variant-numeric: tabular-nums; margin-top: 2px; }
footer { margin-top: 26px; color: var(--muted); font-size: 12px; display: flex; flex-wrap: wrap; gap: 10px; justify-content: space-between; }
footer a { color: var(--text); text-decoration: none; border-bottom: 1px dotted var(--border); }
details { margin-top: 10px; color: var(--muted); font-size: 12px; }
details summary { cursor: pointer; color: var(--text); }
.method { margin-top: 8px; padding-left: 18px; }
.method li { margin: 4px 0; }
.empty { color: var(--muted); font-size: 12.5px; }
.empty-state { border: 1px dashed var(--border); border-radius: 16px; padding: 40px; text-align: center; color: var(--muted); }
code { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: .92em; color: #cbd5e1; }
"""


def _empty_page(refresh_seconds: int) -> str:
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>wiki-firehose - waiting for data</title>
<style>{CSS}</style></head>
<body><div class="wrap">
<div class="eyebrow">Data engineering portfolio &middot; Project 02</div>
<h1>Wikipedia edit firehose</h1>
<p class="sub">No window has been finalised yet. Start a consumer and replay the committed sample:</p>
<div class="empty-state">
<code>make init &amp;&amp; make consume</code> in one terminal, then
<code>make produce-replay</code> in another.
</div>
</div></body></html>
"""


def render(
    *,
    sink_root: Path | None = None,
    state_dir: Path | None = None,
    out_dir: Path | None = None,
    refresh_seconds: int = 0,
    window_seconds: int | None = None,
) -> dict[str, Any]:
    sink_root = (sink_root or config.sink_dir()).resolve()
    state_dir = (state_dir or config.state_dir()).resolve()
    out_dir = (out_dir or config.dashboard_dir()).resolve()
    window_seconds = window_seconds or config.WINDOW_SECONDS

    data = _load(sink_root, state_dir)
    if data.get("empty"):
        atomic_write_text(out_dir / "index.html", _empty_page(refresh_seconds))
        return {"path": str(out_dir / "index.html"), "empty": True}

    aggregates: list[dict[str, Any]] = data["aggregates"]
    total_edits = sum(int(row["edits"]) for row in aggregates)
    human = sum(int(row["human_edits"]) for row in aggregates)
    bots = sum(int(row["bot_edits"]) for row in aggregates)
    bytes_added = sum(int(row["bytes_added"]) for row in aggregates)
    bytes_removed = sum(int(row["bytes_removed"]) for row in aggregates)
    reverts = sum(int(row["reverts"]) for row in aggregates)
    new_pages = sum(int(row["new_pages"]) for row in aggregates)
    windows = len(aggregates)
    partial = sum(1 for row in aggregates if row["is_partial"])
    bot_share = (bots / total_edits) if total_edits else 0.0
    minutes = max(windows * window_seconds / 60, 1e-9)
    edits_per_minute = total_edits / minutes
    late_count = data["late_count"]
    late_rate = late_count / max(total_edits + late_count, 1)

    metrics = data["metrics"] or {}
    checkpoint = data["checkpoint"] or {}
    latest_event = data["events"][0]["event_time"] if data["events"] else None
    first_window = aggregates[0]["window_start"]
    window_end = aggregates[-1]["window_end"]
    lag = metrics.get("consumer_lag")
    watermark_ts = metrics.get("watermark_ts")
    watermark_label = iso_utc(watermark_ts)[11:19] + " UTC" if watermark_ts else "-"
    last_event_label = _fmt_time(latest_event, "%H:%M:%S")

    recent = aggregates[-40:]
    chart_rows = []
    for row in recent:
        start = row["window_start"]
        chart_rows.append(
            {
                "date": start.isoformat() if hasattr(start, "isoformat") else str(start),
                "human": int(row["human_edits"]),
                "bot": int(row["bot_edits"]),
            }
        )
    chart_svg = charts.stacked_bars(
        chart_rows,
        keys=["human", "bot"],
        colors=[HUMAN_COLOR, BOT_COLOR],
        legend=["human", "bot"],
        height=250,
        label_fmt="%H:%M:%S" if window_seconds < 60 else "%H:%M",
        aria_label="Edits per window, split by human and bot accounts",
    )

    wiki_items = [(row["wiki"], row["edits"]) for row in data["wikis"][:10]]
    wiki_svg = charts.hbar(wiki_items, width=470, aria_label="Most edited wikis")

    namespace_rows = data["namespaces"]
    top_namespaces = namespace_rows[:6]
    other = sum(int(row["edits"]) for row in namespace_rows[6:])
    namespace_items = [
        (row["label"], int(row["edits"]), NAMESPACE_COLORS[idx % len(NAMESPACE_COLORS)])
        for idx, row in enumerate(top_namespaces)
    ]
    if other:
        namespace_items.append(("Other", other, NAMESPACE_COLORS[-1]))
    namespace_svg = charts.donut(
        namespace_items,
        center_label="edits",
        center_value=_fmt_int(total_edits),
        aria_label="Edits by namespace",
    )

    def _page_row(row: dict[str, Any]) -> str:
        link = wiki_link(row["wiki"], row["title"])
        title = row["title"]
        if len(title) > 60:
            title = title[:57] + "..."
        return (
            "<tr>"
            f'<td class="muted">{html.escape(row["wiki"])}</td>'
            f'<td><a href="{html.escape(link, quote=True)}" target="_blank" rel="noopener">{html.escape(title)}</a></td>'
            f'<td class="num">{_fmt_int(row["edits"])}</td>'
            "</tr>"
        )

    page_rows = "".join(_page_row(row) for row in data["pages"])

    def _event_row(row: dict[str, Any]) -> str:
        link = wiki_link(row["wiki"], row["title"])
        title = row["title"]
        if len(title) > 48:
            title = title[:45] + "..."
        delta = row["bytes_delta"]
        if delta is None:
            delta_html = '<span class="muted">-</span>'
        else:
            klass = "pos" if delta >= 0 else "neg"
            delta_html = f'<span class="{klass}">{int(delta):+,}</span>'
        tags = ""
        if row["bot"]:
            tags += ' <span class="tag bot">bot</span>'
        if row["is_revert"]:
            tags += ' <span class="tag revert">revert</span>'
        return (
            "<tr>"
            f'<td class="num">{_fmt_time(row["event_time"], "%H:%M:%S")}</td>'
            f'<td class="muted">{html.escape(row["wiki"])}</td>'
            f'<td><a href="{html.escape(link, quote=True)}" target="_blank" rel="noopener">{html.escape(title)}</a></td>'
            f'<td>{html.escape(row["user"])}{tags}</td>'
            f'<td class="num">{delta_html}</td>'
            "</tr>"
        )

    event_rows = "".join(_event_row(row) for row in data["events"])

    regional_rows = []
    regional_items = sorted(
        ((code, language, data["regional"].get(code, 0)) for code, language in config.REGIONAL_WIKIS.items()),
        key=lambda item: (-item[2], item[1]),
    )
    for code, language, edits in regional_items:
        muted = "" if edits else ' class="muted"'
        regional_rows.append(
            "<tr>"
            f'<td><a href="https://{html.escape(wiki_domain(code))}" target="_blank" rel="noopener">{html.escape(code)}</a></td>'
            f'<td class="muted">{html.escape(language)}</td>'
            f'<td class="num"{muted}>{_fmt_int(edits)}</td>'
            f'<td class="num"{muted}>{edits / max(total_edits, 1):.2%}</td>'
            "</tr>"
        )

    generated = dt.datetime.now().strftime("%d %b %Y %H:%M")
    refresh_tag = f'<meta http-equiv="refresh" content="{int(refresh_seconds)}">' if refresh_seconds else ""
    latest_age = _age_seconds(latest_event)
    freshness_pill = (
        f'<span class="pill live">latest edit <b>{html.escape(_ago(latest_event))}</b></span>'
        if latest_age is not None and latest_age <= 300
        else f'<span class="pill">data through <b>{html.escape(_fmt_time(latest_event, "%d %b %H:%M"))} UTC</b></span>'
    )

    html_doc = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
{refresh_tag}
<title>wiki-firehose - real-time edit analytics</title>
<meta name="description" content="Kafka + Python event-time windowing of the Wikimedia edit firehose, with Parquet sinks and a static dashboard.">
<style>{CSS}</style>
</head>
<body>
<div class="wrap">
  <div class="eyebrow">Data engineering portfolio &middot; Project 02</div>
  <h1>Wikipedia edits, windowed in real time</h1>
  <p class="sub">
    Kafka carries the public Wikimedia firehose. A Python consumer assigns edits to
    event-time windows, drops duplicates, keeps late arrivals out of the aggregates,
    and writes one immutable Parquet bundle per closed window. Every number below is
    read from those bundles &mdash; no sample data baked into the page.
  </p>

  <div class="meta">
    {freshness_pill}
    <span class="pill">window <b>{window_seconds}s</b></span>
    <span class="pill">watermark <b>{html.escape(watermark_label)}</b></span>
    <span class="pill">windows <b>{windows}</b></span>
    <span class="pill">kafka lag <b>{_fmt_int(lag)}</b></span>
    <span class="pill">source <b>Wikimedia EventStreams</b></span>
  </div>

  <section class="kpis">
    <div class="kpi">
      <div class="label">Edits processed</div>
      <div class="value">{_fmt_int(total_edits)}</div>
      <div class="hint">{_fmt_int(edits_per_minute)} per minute</div>
    </div>
    <div class="kpi">
      <div class="label">Human edits</div>
      <div class="value">{_fmt_int(human)}</div>
      <div class="hint">{_fmt_num(100 * (1 - bot_share), 1)}% of traffic</div>
    </div>
    <div class="kpi">
      <div class="label">Bot share</div>
      <div class="value">{_fmt_num(100 * bot_share, 1)}%</div>
      <div class="hint">{_fmt_int(bots)} automated edits</div>
    </div>
    <div class="kpi">
      <div class="label">Bytes added</div>
      <div class="value">{_fmt_int(bytes_added)}</div>
      <div class="hint">{_fmt_int(bytes_removed)} removed</div>
    </div>
    <div class="kpi">
      <div class="label">New pages</div>
      <div class="value">{_fmt_int(new_pages)}</div>
      <div class="hint">{_fmt_int(reverts)} reverts detected</div>
    </div>
    <div class="kpi accent">
      <div class="label">Late arrivals</div>
      <div class="value">{_fmt_num(100 * late_rate, 2)}%</div>
      <div class="hint">{_fmt_int(late_count)} quarantined events</div>
    </div>
  </section>

  <div class="grid">
    <div class="card wide">
      <div class="card-head">
        <div>
          <h2>Edit rate by window</h2>
          <span class="note">last {len(chart_rows)} windows, split by account type</span>
        </div>
        <span class="note">{_fmt_time(first_window, "%H:%M")} &rarr; {_fmt_time(window_end, "%H:%M")} UTC</span>
      </div>
      {chart_svg}
    </div>

    <div class="card half">
      <div class="card-head">
        <div>
          <h2>Most edited wikis</h2>
          <span class="note">all windows in the sink</span>
        </div>
      </div>
      {wiki_svg}
    </div>

    <div class="card half">
      <div class="card-head">
        <div>
          <h2>Where edits happen</h2>
          <span class="note">namespace distribution</span>
        </div>
      </div>
      <div class="donut-wrap">{namespace_svg}</div>
    </div>

    <div class="card half">
      <div class="card-head">
        <div>
          <h2>Indonesian &amp; regional watchlist</h2>
          <span class="note">id, jv, su, ms, min, ban, map-bms, ace, bug, gor, nia</span>
        </div>
      </div>
      <table>
        <thead><tr><th>Wiki</th><th>Language</th><th>Edits</th><th>Share</th></tr></thead>
        <tbody>{''.join(regional_rows)}</tbody>
      </table>
    </div>

    <div class="card half">
      <div class="card-head">
        <div>
          <h2>Busiest pages</h2>
          <span class="note">article edits outside Wikidata and Commons</span>
        </div>
      </div>
      <table>
        <thead><tr><th>Wiki</th><th>Page</th><th>Edits</th></tr></thead>
        <tbody>{page_rows}</tbody>
      </table>
    </div>

    <div class="card wide">
      <div class="card-head">
        <div>
          <h2>Latest edits</h2>
          <span class="note">from the retained event sample in each window bundle</span>
        </div>
        <span class="note">{html.escape(str(metrics.get("consumer_group") or "wiki-windowizer"))}</span>
      </div>
      <table>
        <thead><tr><th>Time (UTC)</th><th>Wiki</th><th>Page</th><th>Editor</th><th>Bytes</th></tr></thead>
        <tbody>{event_rows}</tbody>
      </table>
    </div>

    <div class="card wide">
      <div class="card-head">
        <div>
          <h2>Pipeline health</h2>
          <span class="note">emitted by the consumer every few seconds</span>
        </div>
        <span class="note">generated {html.escape(generated)} &middot; checkpoint {html.escape(_ago(checkpoint.get("updated_at"))) if checkpoint else "none"}</span>
      </div>
      <div class="quality">
        <div class="q-item"><div class="label">Kafka lag</div><div class="value">{_fmt_int(lag)}</div></div>
        <div class="q-item"><div class="label">Throughput</div><div class="value">{_fmt_num(metrics.get("events_per_second"), 0)}/s</div></div>
        <div class="q-item"><div class="label">Duplicates dropped</div><div class="value">{_fmt_int(metrics.get("duplicates"))}</div></div>
        <div class="q-item"><div class="label">Late events</div><div class="value">{_fmt_int(metrics.get("late_events"))}</div></div>
        <div class="q-item"><div class="label">Windows closed</div><div class="value">{_fmt_int(metrics.get("windows_closed"))}</div></div>
        <div class="q-item"><div class="label">Partial windows</div><div class="value">{_fmt_int(partial)}</div></div>
        <div class="q-item"><div class="label">Watermark offset</div><div class="value">{_fmt_int(metrics.get("watermark_offset_s"))}s</div></div>
        <div class="q-item"><div class="label">Last edit</div><div class="value">{html.escape(last_event_label)}</div></div>
      </div>
      <details>
        <summary>Why these numbers can be trusted</summary>
        <ul class="method">
          <li>Windows close on an event-time watermark (max event time minus allowed lateness), so a slow consumer cannot silently change the answer.</li>
          <li>Dedupe is keyed on <code>wiki:revision_id</code> in SQLite; revision ids are not globally unique.</li>
          <li>On restart the consumer rewinds to the last stable window, deletes that state range, and rewrites the affected bundles instead of double-counting.</li>
          <li>Each window directory is written to a temporary path and renamed, so readers never see half a Parquet bundle.</li>
          <li>Late arrivals are quarantined in <code>data/sink/late/</code> and reported above rather than quietly folded into a closed window.</li>
        </ul>
      </details>
    </div>
  </div>

  <footer>
    <span>Source: <a href="https://stream.wikimedia.org/">Wikimedia EventStreams</a>. Data licensed CC BY-SA; this page is not affiliated with the Wikimedia Foundation.</span>
    <span>Kafka &middot; Python &middot; DuckDB &middot; Parquet &middot; GitHub Actions</span>
  </footer>
</div>
</body>
</html>
"""

    atomic_write_text(out_dir / "index.html", html_doc)
    payload = {
        "generated_at": utc_now().isoformat(timespec="seconds"),
        "window_seconds": window_seconds,
        "totals": {
            "edits": total_edits,
            "human_edits": human,
            "bot_edits": bots,
            "bytes_added": bytes_added,
            "bytes_removed": bytes_removed,
            "reverts": reverts,
            "new_pages": new_pages,
            "windows": windows,
            "late_events": late_count,
        },
        "metrics": metrics,
        "top_wikis": _jsonable(data["wikis"][:20]),
        "top_pages": _jsonable(data["pages"]),
        "latest_events": _jsonable(data["events"]),
        "regional": _jsonable(data["regional"]),
    }
    atomic_write_json(out_dir / "data.json", payload)
    return {
        "path": str(out_dir / "index.html"),
        "empty": False,
        "edits": total_edits,
        "windows": windows,
        "bot_share": round(bot_share, 4),
        "late_rate": round(late_rate, 6),
    }


def _jsonable(value: Any) -> Any:
    if isinstance(value, (dt.datetime, dt.date)):
        return value.isoformat()
    if isinstance(value, dict):
        return {key: _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    return value
