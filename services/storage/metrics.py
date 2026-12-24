from prometheus_client import Histogram

DB_LATENCY = Histogram("aether_db_query_duration_seconds", "Database statement latency.", ["shard", "op"])
