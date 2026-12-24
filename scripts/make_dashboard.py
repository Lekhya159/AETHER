"""Writes monitoring/dashboards/aether.json. Then import that file in Grafana."""

import json
from pathlib import Path

PANELS = [
    ("Services up (failure and recovery history)", "state-timeline", "up", "{{job}} {{instance}}"),
    ("Kafka reachable", "stat", "max(aether_kafka_up)", "kafka"),
    ("Partitions assigned per worker", "timeseries", "aether_assigned_partitions", "{{instance}}"),
    ("Queue lag by partition", "timeseries", "max by (partition) (aether_consumer_lag)", "p{{partition}}"),
    ("Events published per second", "timeseries", "sum(rate(aether_events_published_total[1m]))", "published"),
    ("Events stored per second, by worker", "timeseries",
     "rate(aether_events_processed_total[1m])", "{{instance}}"),
    ("API requests per second", "timeseries",
     "sum by (route) (rate(aether_http_requests_total{service=\"gateway\"}[1m]))", "{{route}}"),
    ("API 5xx ratio", "timeseries",
     "sum(rate(aether_http_requests_total{service=\"gateway\",status=~\"5..\"}[1m])) / "
     "sum(rate(aether_http_requests_total{service=\"gateway\"}[1m]))", "errors"),
    ("API latency p95", "timeseries",
     "histogram_quantile(0.95, sum by (le, route) (rate(aether_http_request_duration_seconds_bucket"
     "{service=\"gateway\"}[1m])))", "{{route}}"),
    ("Database latency p95", "timeseries",
     "histogram_quantile(0.95, sum by (le, op) (rate(aether_db_query_duration_seconds_bucket[1m])))", "{{op}}"),
    ("Processing delay p95", "timeseries",
     "histogram_quantile(0.95, sum by (le) (rate(aether_processing_delay_seconds_bucket[1m])))", "delay"),
    ("Cache hit ratio", "timeseries",
     "sum(rate(aether_cache_requests_total{result=\"hit\"}[1m])) / "
     "sum(rate(aether_cache_requests_total{result=~\"hit|miss\"}[1m]))", "hit ratio"),
    ("Retries, duplicates and dead letters per second", "timeseries",
     "sum by (__name__) (rate({__name__=~\"aether_(processing_retries|events_duplicate|events_dead_lettered)"
     "_total\"}[1m]))", ""),
    ("Circuit breakers (0 closed, 1 open, 2 half-open)", "state-timeline",
     "aether_circuit_state", "{{instance}} {{target}}"),
    ("Consumer failures per second", "timeseries", "sum(rate(aether_consumer_failures_total[1m]))", "failures"),
    ("CPU cores used", "timeseries", "rate(aether_process_cpu_seconds[1m])", "{{job}} {{instance}}"),
    ("Resident memory", "timeseries", "aether_process_resident_memory_bytes", "{{job}} {{instance}}"),
]

SOURCE = {"type": "prometheus", "uid": "${datasource}"}

dashboard = {
    "title": "AETHER", "uid": "aether", "schemaVersion": 39, "refresh": "5s",
    "time": {"from": "now-15m", "to": "now"},
    "templating": {"list": [{"name": "datasource", "type": "datasource", "query": "prometheus"}]},
    "panels": [{"id": i + 1, "title": title, "type": kind, "datasource": SOURCE,
                "gridPos": {"x": (i % 2) * 12, "y": (i // 2) * 8, "w": 12, "h": 8},
                "targets": [{"expr": expr, "legendFormat": legend, "refId": "A", "datasource": SOURCE}]}
               for i, (title, kind, expr, legend) in enumerate(PANELS)],
}

path = Path(__file__).resolve().parent.parent / "monitoring" / "dashboards" / "aether.json"
path.write_text(json.dumps(dashboard, indent=2), encoding="utf-8")
print(f"wrote {path}")
