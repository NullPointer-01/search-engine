import asyncio
import logging
from collections import deque
from datetime import datetime, timezone
from crawler.app.fetcher import Fetcher
from crawler.app.store import Store
from crawler.app.indexer import Indexer
from urllib.parse import urlparse

from common.urls import normalize_url, get_url_hash
from common.extractor import extract
from common.blobstore import BlobStore

from crawler.app.config import (
    CASSANDRA_HOST,
    CASSANDRA_PORT,
    CASSANDRA_KEYSPACE,
    ES_HOST,
    ES_PORT,
    ES_INDEX,
    SEED_URLS,
    ALLOWED_DOMAINS,
    BATCH_SIZE,
    MAX_DEPTH,
    MAX_OUTGOING_LINKS,
    INDEX_MAX_RETRIES,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger(__name__)


class Crawler:
    def __init__(
        self, store: Store, indexer: Indexer, fetcher: Fetcher, blobstore: BlobStore
    ):
        self._store = store
        self._indexer = indexer
        self._fetcher = fetcher
        self._blobstore = blobstore

        self._queue: deque[tuple[str, int]] = deque()
        self._enqueued: set[str] = set()

        # (norm_url, url_hash, retry count)
        self._retry_queue: deque[tuple[str, str, int]] = deque()

    async def run(self) -> None:
        logger.info("Starting crawler")

        for url in SEED_URLS:
            self._enqueue(url, 0)

        while self._queue or self._retry_queue:
            # Retry failed sites if main queue is empty
            if not self._queue:
                self._retry_indexing()
                continue

            batch = self._next_batch()
            if not batch:
                continue

            # Fetch sites concurrently
            results = await asyncio.gather(
                *[self._fetcher.fetch(norm_url) for norm_url, _, _ in batch],
                return_exceptions=True,
            )

            for (norm_url, url_hash, depth), result in zip(batch, results):
                self._process_result(norm_url, url_hash, depth, result)

    def _enqueue(self, url: str, depth: int = 0) -> bool:
        norm_url = normalize_url(url)
        url_hash = get_url_hash(norm_url)

        if url_hash in self._enqueued:
            return False

        self._enqueued.add(url_hash)
        self._queue.append((norm_url, depth))
        return True

    def _next_batch(self) -> list[tuple[str, str, int]]:
        batch: list[tuple[str, str, int]] = []

        while self._queue and len(batch) < BATCH_SIZE:
            norm_url, depth = self._queue.popleft()
            url_hash = get_url_hash(norm_url)

            if not self._should_skip(norm_url, url_hash):
                batch.append((norm_url, url_hash, depth))

        return batch

    def _should_skip(self, norm_url: str, url_hash: str) -> bool:
        # Skip if domain is restricted
        hostname = urlparse(norm_url).hostname
        if ALLOWED_DOMAINS and hostname not in ALLOWED_DOMAINS:
            logger.info("Skipping restricted domain=%s, url=%s", hostname, norm_url)
            return True

        try:
            page = self._store.get_page(url_hash)
        except Exception:
            logger.exception("Error while checking url in store, url = %s", norm_url)
            return True

        if page is not None and page["indexed_at"] is not None:
            logger.info("Skipping url = %s since it is already indexed", norm_url)
            return True

        return False

    def _process_result(self, norm_url: str, url_hash: str, depth: int, result) -> None:
        if isinstance(result, BaseException):
            logger.warning("Error during fetch url = %s error = %r", norm_url, result)
            return

        if result is None:
            return

        content_type, content, status_code, final_url = result

        # Blob first, then metadata
        saved = False
        try:
            content_hash = self._blobstore.put(url_hash, content)
            self._store.save_raw_page(
                url_hash, norm_url, content_type, content_hash, status_code
            )
            saved = True
        except Exception:
            logger.exception("Error while storing page, url = %s", norm_url)

        try:
            # Use final_url to resolve relative links
            title, description, body, outgoing_urls = extract(final_url, content)
        except Exception:
            logger.exception("Error while extracting page, url = %s", norm_url)
            return

        if saved:
            self._index_page(
                norm_url,
                url_hash,
                title,
                description,
                body,
                datetime.now(timezone.utc),
            )

        # Already seen urls do not count towards the MAX_OUTGOING_LINKS cap
        if depth < MAX_DEPTH:
            queued = 0
            for url in outgoing_urls:
                if queued >= MAX_OUTGOING_LINKS:
                    break

                if self._enqueue(url, depth + 1):
                    queued += 1

    def _index_page(
        self,
        norm_url: str,
        url_hash: str,
        title: str,
        description: str,
        body: str,
        crawled_at: datetime,
        retries: int = 0,
    ) -> None:
        indexed = False
        try:
            indexed = self._indexer.index_document(
                norm_url, url_hash, title, description, body, crawled_at
            )
        except Exception:
            logger.exception(
                "Error while indexing page, url = %s, retry_attempt = %s",
                norm_url,
                retries,
            )

        if not indexed:
            if retries < INDEX_MAX_RETRIES:
                self._retry_queue.append((norm_url, url_hash, retries + 1))
            return

        try:
            self._store.mark_indexed(url_hash)
        except Exception:
            logger.exception("Error while marking page as indexed, url = %s", norm_url)

    def _retry_indexing(self) -> None:
        while self._retry_queue:
            norm_url, url_hash, retries = self._retry_queue.popleft()

            try:
                page = self._store.get_page(url_hash)
            except Exception:
                logger.exception("Error while reading stored page, url = %s", norm_url)
                continue

            if page is None or page["indexed_at"] is not None:
                continue

            try:
                content = self._blobstore.get(url_hash)
            except Exception:
                logger.exception("Error while reading raw HTML, url = %s", norm_url)
                continue

            if content is None:
                logger.warning("Raw HTML missing in blob store, url = %s", norm_url)
                continue

            try:
                title, description, body, _ = extract(norm_url, content)
            except Exception:
                logger.exception("Error while extracting page, url = %s", norm_url)
                continue

            self._index_page(
                norm_url,
                url_hash,
                title,
                description,
                body,
                page["last_crawled_at"] or datetime.now(timezone.utc),
                retries,
            )


async def run_crawler() -> None:
    store = Store(CASSANDRA_HOST, CASSANDRA_PORT, CASSANDRA_KEYSPACE)
    indexer = Indexer(ES_HOST, ES_PORT, ES_INDEX)
    fetcher = Fetcher()
    blobstore = BlobStore()
    crawler = Crawler(store, indexer, fetcher, blobstore)

    try:
        await crawler.run()
    finally:
        await fetcher.close()


def main() -> None:
    asyncio.run(run_crawler())


if __name__ == "__main__":
    main()
