import os

# --- Elasticsearch ---
INDEX_MAX_RETRIES = int(os.getenv("INDEX_MAX_RETRIES", "3"))
INDEX_RETRY_BACKOFF = float(os.getenv("INDEX_RETRY_BACKOFF", "1.0"))
INDEX_MAX_BACKOFF = float(os.getenv("INDEX_MAX_BACKOFF", "30.0"))

# --- Kafka Consumer ---
CONSUMER_GROUP_ID = os.getenv("CONSUMER_GROUP_ID", "indexer")
POLL_TIMEOUT_MS = int(os.getenv("POLL_TIMEOUT_MS", "1000"))
MAX_POLL_RECORDS = int(os.getenv("MAX_POLL_RECORDS", "100"))
