from __future__ import annotations

import re

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

HTTP_REQUESTS_TOTAL = Counter(
    "kv_http_requests_total",
    "Total HTTP requests handled by service",
    ["service", "replica_id", "shard_id", "method", "path", "status_code"],
)

HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "kv_http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["service", "replica_id", "shard_id", "method", "path"],
    buckets=(0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)

REPLICA_UP = Gauge(
    "kv_replica_up",
    "Replica availability observed by coordinator (1=up, 0=down)",
    ["shard_id", "replica_id", "role"],
)

REPLICATION_LAG_ENTRIES = Gauge(
    "kv_replication_lag_entries",
    "Replication lag in WAL entries",
    ["shard_id", "replica_id"],
)

REPLICATION_LAG_SECONDS = Gauge(
    "kv_replication_lag_seconds",
    "Replication lag in seconds",
    ["shard_id", "replica_id"],
)

SHARD_ITEMS_TOTAL = Gauge(
    "kv_shard_items_total",
    "Active (non-deleted) items stored per replica",
    ["shard_id", "replica_id", "role"],
)

LWW_CONFLICTS_TOTAL = Counter(
    "kv_lww_conflicts_resolved_total",
    "Total Last-Write-Wins conflict resolutions",
    ["service", "winner"],
)

REBALANCE_KEYS_MOVED_TOTAL = Counter(
    "kv_rebalance_keys_moved_total",
    "Total keys migrated during background rebalancing",
    ["from_shard", "to_shard"],
)

_TABLE_PATH_RE = re.compile(r"^/tables/[^/]+")


def normalize_path(path: str) -> str:
    if path.startswith("/tables/"):
        return _TABLE_PATH_RE.sub("/tables/{table}", path, count=1)
    return path


def render_prometheus_metrics() -> tuple[bytes, str]:
    return generate_latest(), CONTENT_TYPE_LATEST