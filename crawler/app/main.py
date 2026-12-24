import asyncio
import logging
import time
from collections import deque
from urllib.parse import urlparse

from aiokafka import AIOKafkaProducer

from common.blobstore import BlobStore
from common.config import EVENTS_TOPIC
from common.events import CrawlEvent, encode_crawl_event
from common.extractor import extract
from common.kafka import create_producer
from common.urls import get_url_hash, normalize_url
from crawler.app.config import (
    ALLOWED_DOMAINS,
    BATCH_SIZE,
    BLOOM_EXPECTED_ITEMS,
    BLOOM_FP_RATE,
    CASSANDRA_HOST,
    CASSANDRA_KEYSPACE,
    CASSANDRA_PORT,
    MAX_DEPTH,
    MAX_OUTGOING_LINKS,
    SEED_URLS,
)
from crawler.app.dedup import BloomFilter, content_hash
from crawler.app.fetcher import Fetcher
from crawler.app.store import Store

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger(__name__)


class Crawler:
    def __init__(
        self,
        store: Store,
        fetcher: Fetcher,
        blobstore: BlobStore,
        producer: AIOKafkaProducer,
        seen: BloomFilter,
    ):
        self._store = store
        self._fetcher = fetcher
        self._blobstore = blobstore
        self._producer = producer
        self._seen = seen

        self._queue: deque[tuple[str, int]] = deque()
        self._enqueued: set[str] = set()

    async def run(self) -> None:
        logger.info("Starting crawler")

        for url in SEED_URLS:
            self._enqueue(url, 0)

        while self._queue:
            batch = self._next_batch()
            if not batch:
                continue

            # Fetch sites concurrently
            results = await asyncio.gather(
                *[self._fetcher.fetch(norm_url) for norm_url, _, _ in batch],
                return_exceptions=True,
            )

            for (norm_url, url_hash, depth), result in zip(batch, results):
                await self._process_result(norm_url, url_hash, depth, result)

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

        # Bloom miss = never crawled, so skip the Cassandra lookup.
        if not self._seen.contains(url_hash):
            return False

        try:
            page = self._store.get_page(url_hash)
        except Exception:
            logger.exception("Error while checking url in store, url = %s", norm_url)
            return True

        if page is not None and page["crawled_at"] is not None:
            logger.info("Skipping url = %s since it is already crawled", norm_url)
            return True

        return False

    async def _process_result(
        self, norm_url: str, url_hash: str, depth: int, result,
    ) -> None:
        if isinstance(result, BaseException):
            logger.warning("Error during fetch url = %s error = %r", norm_url, result)
            return

        if result is None:
            return

        content_type, content, status_code, final_url = result

        try:
            # Use final_url to resolve relative links
            _, _, body, outgoing_urls = extract(final_url, content)
        except Exception:
            logger.exception("Error while extracting page, url = %s", norm_url)
            return

        await self._store_and_publish(
            norm_url, url_hash, content_type, content, status_code, body,
        )

        # Already seen urls do not count towards the MAX_OUTGOING_LINKS cap
        if depth < MAX_DEPTH:
            queued = 0
            for url in outgoing_urls:
                if queued >= MAX_OUTGOING_LINKS:
                    break

                if self._enqueue(url, depth + 1):
                    queued += 1

    async def _store_and_publish(
        self,
        norm_url: str,
        url_hash: str,
        content_type: str,
        content: str,
        status_code: int,
        body: str,
    ) -> None:
        # Claim content ownership, then blob, metadata, event, then crawled_at update
        step = "content claim"
        try:
            body_hash = content_hash(body)
            owner = (
                self._store.claim_content(
                    body_hash,
                    url_hash,
                ) if body_hash else url_hash
            )

            if owner != url_hash:
                # Duplicate page - Update metadata only
                step = "duplicate metadata insert"
                self._store.save_raw_page(
                    url_hash,
                    norm_url,
                    content_type,
                    body_hash,
                    status_code,
                    duplicate_of=owner,
                )

                step = "mark_crawled"
                self._store.mark_crawled(url_hash)
                self._seen.add(url_hash)
                logger.info("event=duplicate url=%s duplicate_of=%s", norm_url, owner)
                return

            step = "blob store"
            self._blobstore.put(url_hash, content)

            step = "metadata insert"
            self._store.save_raw_page(
                url_hash, norm_url, content_type, body_hash, status_code,
            )

            step = "kafka publish"
            event = CrawlEvent(
                url=norm_url, url_hash=url_hash, timestamp=int(time.time() * 1000),
            )
            await self._producer.send_and_wait(
                EVENTS_TOPIC, key=url_hash.encode(), value=encode_crawl_event(event),
            )

            step = "mark_crawled"
            self._store.mark_crawled(url_hash)
            self._seen.add(url_hash)
        except Exception:
            logger.exception(
                "event=store_publish_failed step=%s url=%s", step, norm_url,
            )


def load_seen_filter(store: Store) -> BloomFilter:
    seen = BloomFilter(BLOOM_EXPECTED_ITEMS, BLOOM_FP_RATE)
    started = time.monotonic()

    count = 0
    for url_hash in store.iter_crawled_url_hashes():
        seen.add(url_hash)
        count += 1

    logger.info(
        "event=bloom_loaded count=%d seconds=%.1f size_mb=%.1f",
        count,
        time.monotonic() - started,
        len(seen.bit_array) / 1_000_000,
    )
    if count > BLOOM_EXPECTED_ITEMS:
        logger.warning(
            "event=bloom_over_capacity count=%d expected=%d",
            count,
            BLOOM_EXPECTED_ITEMS,
        )
    return seen


async def run_crawler() -> None:
    store = Store(CASSANDRA_HOST, CASSANDRA_PORT, CASSANDRA_KEYSPACE)
    seen = load_seen_filter(store)  # Load before crawling

    fetcher = Fetcher()
    producer = create_producer()
    crawler = Crawler(store, fetcher, BlobStore(), producer, seen)

    await producer.start()
    try:
        await crawler.run()
    finally:
        # Fetcher only opens sessions lazily on first fetch during crawler.run()
        await fetcher.close()
        await producer.stop()


def main() -> None:
    asyncio.run(run_crawler())


if __name__ == "__main__":
    main()
