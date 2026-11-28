"""Central configuration, resolved lazily so tests and CI can override paths."""

from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
USER_AGENT = "wiki-firehose/0.1 (portfolio project; contact: github.com/aaageee)"

TOPIC_EDITS = os.environ.get("FIREHOSE_TOPIC", "wiki.edits")
CONSUMER_GROUP = os.environ.get("FIREHOSE_GROUP", "wiki-windowizer")


def kafka_bootstrap() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9092")


def data_dir() -> Path:
    return Path(os.environ.get("FIREHOSE_DATA_DIR", ROOT / "data")).resolve()


def sink_dir() -> Path:
    return Path(os.environ.get("FIREHOSE_SINK_DIR", data_dir() / "sink")).resolve()


def state_dir() -> Path:
    return Path(os.environ.get("FIREHOSE_STATE_DIR", data_dir() / "state")).resolve()


def dashboard_dir() -> Path:
    return Path(os.environ.get("FIREHOSE_DASHBOARD_DIR", ROOT / "dashboard")).resolve()


def sample_path() -> Path:
    return Path(os.environ.get("FIREHOSE_SAMPLE", ROOT / "data" / "sample" / "firehose.ndjson.gz")).resolve()


# Window semantics
WINDOW_SECONDS = int(os.environ.get("FIREHOSE_WINDOW_SECONDS", "60"))
ALLOWED_LATENESS_SECONDS = int(os.environ.get("FIREHOSE_ALLOWED_LATENESS", "120"))
IDLE_WATERMARK_SECONDS = int(os.environ.get("FIREHOSE_IDLE_WATERMARK", "120"))

# Wikipedias in Indonesian languages, plus Malay as a neighbour. Used for the
# "regional watchlist" panel on the dashboard.
REGIONAL_WIKIS = {
    "idwiki": "Indonesian",
    "jvwiki": "Javanese",
    "suwiki": "Sundanese",
    "mswiki": "Malay",
    "minwiki": "Minangkabau",
    "banwiki": "Balinese",
    "map_bmswiki": "Banyumasan",
    "acewiki": "Acehnese",
    "bugwiki": "Buginese",
    "gorwiki": "Gorontalo",
    "niawiki": "Nias",
    "bbcwiki": "Batak Toba",
}

NAMESPACE_LABELS = {
    0: "Article",
    1: "Talk",
    2: "User",
    3: "User talk",
    4: "Project",
    5: "Project talk",
    6: "File",
    7: "File talk",
    8: "MediaWiki",
    10: "Template",
    11: "Template talk",
    12: "Help",
    13: "Help talk",
    14: "Category",
    15: "Category talk",
    118: "Draft",
    710: "Gadget",
    828: "Module",
}
