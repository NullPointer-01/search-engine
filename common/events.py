import re
from dataclasses import dataclass

_HASH_RE = re.compile(r"^[0-9a-f]{64}$")


@dataclass(frozen=True)
class CrawlEvent:
    url: str
    url_hash: str
    timestamp: int


def encode_crawl_event(event: CrawlEvent):
    return json.dumps(asdict(event)).encode("utf-8")


def decode_crawl_event(raw: bytes) -> CrawlEvent:
    try:
        data = json.loads(raw.decode("utf-8"))
    except json.decoder.JSONDecodeError as e:
        raise InvalidEvent(f"Invalid JSON {e}")

    if not isinstance(data, dict):
        raise InvalidEvent("not a JSON object")

    url = data.get("url")
    url_hash = data.get("url_hash")
    timestamp = data.get("timestamp")

    if not isinstance(url, str):
        raise InvalidEvent("url missing")

    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise InvalidEvent("url is not http(s)")

    if not isinstance(url_hash, str) or not _HASH_RE.match(url_hash):
        raise InvalidEvent("url_hash is not 64 hex chars")

    if url_hash != get_url_hash(url):
        raise InvalidEvent("url_hash does not match url")

    if not isinstance(timestamp, int) or timestamp <= 0:
        raise InvalidEvent("timestamp is invalid")

    return CrawlEvent(url=url, url_hash=url_hash, timestamp=timestamp)


import json
import re
from dataclasses import asdict, dataclass
from urllib.parse import urlparse

from common.exceptions import InvalidEvent
from common.urls import get_url_hash

_HASH_RE = re.compile(r"^[0-9a-f]{64}$")


@dataclass(frozen=True)
class CrawlEvent:
    url: str
    url_hash: str
    timestamp: int  # epoch ms


def encode_crawl_event(event: CrawlEvent) -> bytes:
    return json.dumps(asdict(event)).encode("utf-8")


def decode_crawl_event(raw: bytes) -> CrawlEvent:
    try:
        data = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise InvalidEvent(f"not JSON: {exc}") from exc

    if not isinstance(data, dict):
        raise InvalidEvent("not a JSON object")

    url = data.get("url")
    url_hash = data.get("url_hash")
    timestamp = data.get("timestamp")

    if not isinstance(url, str):
        raise InvalidEvent("url missing")
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise InvalidEvent("url is not http(s)")

    if not isinstance(url_hash, str) or not _HASH_RE.match(url_hash):
        raise InvalidEvent("url_hash is not 64 hex chars")
    if url_hash != get_url_hash(url):
        raise InvalidEvent("url_hash does not match url")

    # bool is an int subclass
    if not isinstance(timestamp, int) or isinstance(timestamp, bool) or timestamp <= 0:
        raise InvalidEvent("timestamp is not a positive int")

    return CrawlEvent(url=url, url_hash=url_hash, timestamp=timestamp)


def encode_dead_letter(
    topic: str,
    partition: int,
    offset: int,
    key: bytes | None,
    value: bytes | None,
    reason: str,
    error: str = "",
) -> bytes:
    def text(b: bytes | None) -> str | None:
        return b.decode("utf-8", errors="replace") if b is not None else None

    return json.dumps({
        "source_topic": topic,
        "partition": partition,
        "offset": offset,
        "key": text(key),
        "value": text(value),
        "reason": reason,
        "error": error,
    }).encode("utf-8")
