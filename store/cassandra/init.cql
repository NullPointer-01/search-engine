CREATE KEYSPACE IF NOT EXISTS search
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS search.pages (
  url_hash TEXT PRIMARY KEY,
  url TEXT,
  content_type TEXT,
  content_hash TEXT,
  duplicate_of TEXT,
  status_code INT,
  created_at TIMESTAMP,
  last_crawled_at TIMESTAMP,
  crawled_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS search.content_hashes (
  content_hash TEXT PRIMARY KEY,
  url_hash TEXT
);
