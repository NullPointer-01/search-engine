import asyncio
import logging
import signal

from aiokafka import AIOKafkaConsumer

from common.blobstore import BlobStore
from common.config import (
    DEAD_LETTER_TOPIC,
    ES_HOST,
    ES_INDEX,
    ES_PORT,
    EVENTS_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS,
)
from common.events import CrawlEvent, decode_crawl_event, encode_dead_letter
from common.exceptions import InvalidEvent
from common.extractor import extract
from common.kafka import create_producer
from indexer.app.config import (
    CONSUMER_GROUP_ID,
    INDEX_MAX_BACKOFF,
    INDEX_MAX_RETRIES,
    INDEX_RETRY_BACKOFF,
    MAX_POLL_RECORDS,
    POLL_TIMEOUT_MS,
)
from indexer.app.exceptions import (
    BlobMissing,
    BlobReadError,
    IndexRejected,
    IndexTransient,
    RetriesExhausted,
)
from indexer.app.indexer import Indexer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger(__name__)


class IndexerWorker:
    def __init__(self, consumer, producer, blobstore: BlobStore, indexer: Indexer):
        self._consumer = consumer
        self._producer = producer
        self._blobstore = blobstore
        self._indexer = indexer

    async def run(self, stop: asyncio.Event) -> None:
        logger.info("Starting indexer")
        while not stop.is_set():
            batches = await self._consumer.getmany(
                timeout_ms=POLL_TIMEOUT_MS, max_records=MAX_POLL_RECORDS,
            )
            for tp, messages in batches.items():
                await self._process_partition(tp, messages)

    async def _process_partition(self, tp, messages) -> None:
        last_done = None
        for msg in messages:
            try:
                await self._handle(msg)
            except Exception:
                # Dead-letter publish failed: redeliver this message, never skip it
                logger.exception(
                    "event=dead_letter_failed partition=%s offset=%s",
                    msg.partition,
                    msg.offset,
                )

                # Commit the last processed offset
                if last_done is not None:
                    await self._commit(tp, last_done)

                # Advance the consumer's in memory pointer
                self._consumer.seek(tp, msg.offset)
                await asyncio.sleep(INDEX_RETRY_BACKOFF)
                return

            last_done = msg.offset

        # Commit the last processed offset
        if last_done is not None:
            await self._commit(tp, last_done)

    async def _commit(self, tp, offset: int) -> None:
        try:
            await self._consumer.commit({tp: offset + 1})
        except Exception:
            # Uncommitted messages are redelivered, indexing is idempotent
            logger.exception("event=commit_failed partition=%s", tp.partition)

    async def _handle(self, msg) -> None:
        try:
            event = decode_crawl_event(msg.value)
        except InvalidEvent as exc:
            await self._dead_letter(msg, "invalid_event", str(exc))
            return

        try:
            await self._index_with_retries(event)
        except BlobMissing:
            logger.warning("event=blob_missing url=%s", event.url)
            await self._dead_letter(msg, "blob_missing")
        except IndexRejected as exc:
            await self._dead_letter(msg, "index_rejected", str(exc))
        except RetriesExhausted as exc:
            await self._dead_letter(msg, "retries_exhausted", str(exc))
        except Exception as exc:
            logger.exception("event=index_error url=%s", event.url)
            await self._dead_letter(msg, "unexpected_error", repr(exc))

    async def _index_with_retries(self, event: CrawlEvent) -> None:
        last_error: Exception | None = None
        for attempt in range(INDEX_MAX_RETRIES + 1):
            try:
                await asyncio.to_thread(self._index_page, event)
                logger.info("event=indexed url=%s", event.url)
                return
            except (IndexTransient, BlobReadError) as exc:
                last_error = exc
                if attempt < INDEX_MAX_RETRIES:
                    delay = min(INDEX_RETRY_BACKOFF * 2 ** attempt, INDEX_MAX_BACKOFF)
                    logger.warning(
                        "event=index_retry url=%s attempt=%d error=%s",
                        event.url,
                        attempt + 1,
                        exc,
                    )
                    await asyncio.sleep(delay)

        raise RetriesExhausted(str(last_error))

    def _index_page(self, event: CrawlEvent) -> None:
        try:
            html = self._blobstore.get(event.url_hash)
        except Exception as exc:
            raise BlobReadError(str(exc)) from exc

        if html is None:
            raise BlobMissing(event.url_hash)

        title, description, body, _ = extract(event.url, html)
        self._indexer.index(event, title, description, body)

    async def _dead_letter(self, msg, reason: str, error: str = "") -> None:
        await self._producer.send_and_wait(
            DEAD_LETTER_TOPIC,
            key=msg.key,
            value=encode_dead_letter(
                msg.topic, msg.partition, msg.offset, msg.key, msg.value, reason, error,
            ),
        )
        logger.warning(
            "event=dead_lettered reason=%s partition=%s offset=%s",
            reason,
            msg.partition,
            msg.offset,
        )


async def run_indexer() -> None:
    consumer = AIOKafkaConsumer(
        EVENTS_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    producer = create_producer()
    worker = IndexerWorker(
        consumer, producer, BlobStore(), Indexer(ES_HOST, ES_PORT, ES_INDEX),
    )

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    await producer.start()
    try:
        await consumer.start()
        try:
            await worker.run(stop)
        finally:
            await consumer.stop()
    finally:
        await producer.stop()


def main() -> None:
    asyncio.run(run_indexer())


if __name__ == "__main__":
    main()
