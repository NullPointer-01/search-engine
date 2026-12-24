import logging
from datetime import datetime, timezone

from elasticsearch import ApiError, ConflictError, Elasticsearch, TransportError

from common.events import CrawlEvent
from indexer.app.exceptions import IndexRejected, IndexTransient

logger = logging.getLogger(__name__)

_TRANSIENT_STATUSES = frozenset({429, 500, 502, 503, 504})


class Indexer:
    def __init__(self, host: str, port: str, index: str):
        self._index = index
        self._client = Elasticsearch(f"http://{host}:{port}")

    def index(self, event: CrawlEvent, title: str, description: str, body: str) -> None:
        crawled_at = datetime.fromtimestamp(event.timestamp / 1000, tz=timezone.utc)
        doc = {
            "url": event.url,
            "title": title,
            "description": description,
            "body": body,
            "crawled_at": crawled_at.isoformat(),
        }

        try:
            self._client.index(
                index=self._index,
                id=event.url_hash,
                document=doc,
                version=event.timestamp,  # Timestamp used as version
                version_type="external_gte",
            )
        except ConflictError:
            # Stale writes with lower versions are rejected with Conflict Error
            logger.info("event=index_stale url=%s", event.url)
        except ApiError as exc:
            if exc.status_code in _TRANSIENT_STATUSES:
                raise IndexTransient(f"status={exc.status_code} {exc.message}") from exc
            raise IndexRejected(f"status={exc.status_code} {exc.message}") from exc
        except TransportError as exc:
            raise IndexTransient(str(exc)) from exc
