import os

# --- Kafka ---
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
FRONTIER_TOPIC = os.getenv("FRONTIER_TOPIC", "crawl-frontier")
EVENTS_TOPIC = os.getenv("EVENTS_TOPIC", "crawl-events")
DEAD_LETTER_TOPIC = os.getenv("DEAD_LETTER_TOPIC", "crawl-dead-letter")

# --- RustFS ---
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "http://localhost:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "rustfsadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "rustfsadmin")
S3_REGION = os.getenv("S3_REGION", "us-east-1")
RAW_HTML_BUCKET = os.getenv("RAW_HTML_BUCKET", "raw-html")

# --- Cassandra ---
CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "localhost")
CASSANDRA_PORT = int(os.getenv("CASSANDRA_PORT", "9042"))
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "search")

# --- Elasticsearch ---
ES_HOST = os.getenv("ES_HOST", "localhost")
ES_PORT = os.getenv("ES_PORT", "9200")
ES_INDEX = os.getenv("ES_INDEX", "search")
