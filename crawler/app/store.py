from datetime import datetime, timezone

from cassandra.cluster import Cluster


class Store:
    def __init__(self, host: str, port: str, keyspace: str):
        self._cluster = Cluster(contact_points=[host], port=port)
        self._session = self._cluster.connect(keyspace)

        self._insert_page = self._session.prepare(
            """
            INSERT INTO pages (url_hash, url, content_type, content_hash, status_code,
                               created_at, last_crawled_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
        )

        self._check_page_exists = self._session.prepare(
            """
            SELECT url_hash
            FROM pages
            WHERE url_hash = ?
            """,
        )

        self._select_page = self._session.prepare(
            """
            SELECT url_hash, url, last_crawled_at, crawled_at
            FROM pages
            WHERE url_hash = ?
            """,
        )

        self._update_crawled_at = self._session.prepare(
            """
            UPDATE pages
            SET crawled_at = ?
            WHERE url_hash = ?
            """,
        )

    def save_raw_page(
        self,
        url_hash: str,
        url: str,
        content_type: str,
        content_hash: str,
        status_code: int,
    ) -> None:
        now = datetime.now(tz=timezone.utc)
        self._session.execute(
            self._insert_page,
            (url_hash, url, content_type, content_hash, status_code, now, now),
        )

    def check_exists(self, url_hash: str) -> bool:
        rows = self._session.execute(self._check_page_exists, (url_hash,))
        return rows.one() is not None

    def get_page(self, url_hash: str) -> dict | None:
        row = self._session.execute(self._select_page, (url_hash,)).one()
        if not row:
            return None
        return {
            "url": row.url,
            "last_crawled_at": _as_utc(row.last_crawled_at),
            "crawled_at": _as_utc(row.crawled_at),
        }

    def mark_crawled(self, url_hash: str) -> None:
        now = datetime.now(tz=timezone.utc)
        self._session.execute(self._update_crawled_at, (now, url_hash))


def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None

    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        else:
            value = value.astimezone(timezone.utc)

    return value
