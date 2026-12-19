from __future__ import annotations

from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from app.config import CoordinatorSettings, ReplicaSettings
from app.coordinator import create_coordinator_app
from app.models import LWWMergeRequest, ReplicaRegistration
from app.replica import create_replica_app


class RoutingTransport(httpx.AsyncBaseTransport):
    def __init__(self, mapping: dict[str, httpx.AsyncBaseTransport]) -> None:
        self._mapping = mapping

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        origin = f"{request.url.scheme}://{request.url.host}:{request.url.port}"
        return await self._mapping[origin].handle_async_request(request)


def test_metrics_version_and_lww_read_repair(tmp_path: Path) -> None:
    coord = create_coordinator_app(
        CoordinatorSettings(
            sharding_mode="consistent",
            db_path=str(tmp_path / "coord.db"),
            quorum_n=3,
            quorum_w=2,
            quorum_r=2,
            auto_rebalance=False,
            enable_background_tasks=False,
        )
    )
    r1 = create_replica_app(
        ReplicaSettings(
            shard_id="shard-1",
            replica_id="shard-1-r1",
            role="leader",
            coordinator_url="http://coord:8000",
            advertise_url="http://r1:8001",
            db_path=str(tmp_path / "r1.db"),
            wal_path=str(tmp_path / "r1.jsonl"),
            default_quorum_w=2,
            enable_background_tasks=False,
        )
    )
    r2 = create_replica_app(
        ReplicaSettings(
            shard_id="shard-1",
            replica_id="shard-1-r2",
            role="follower",
            coordinator_url="http://coord:8000",
            advertise_url="http://r2:8001",
            leader_url="http://r1:8001",
            db_path=str(tmp_path / "r2.db"),
            wal_path=str(tmp_path / "r2.jsonl"),
            enable_background_tasks=False,
        )
    )

    transport = RoutingTransport(
        {
            "http://r1:8001": httpx.ASGITransport(app=r1),
            "http://r2:8001": httpx.ASGITransport(app=r2),
        }
    )

    with TestClient(coord) as c, TestClient(r1) as c_r1, TestClient(r2) as c_r2:
        shared = httpx.AsyncClient(transport=transport)
        coord.state.http_client = shared
        r1.state.http_client = shared
        r2.state.http_client = shared
        r1.state.followers = {"shard-1-r2": "http://r2:8001"}

        for rid, role, url in (("shard-1-r1", "leader", "http://r1:8001"), ("shard-1-r2", "follower", "http://r2:8001")):
            reg = ReplicaRegistration(shard_id="shard-1", replica_id=rid, role=role, url=url)
            assert c.post("/shards/register", json=reg.model_dump()).status_code == 200

        assert c.post("/tables", json={"name": "docs", "partition_key_name": "doc_id"}).status_code == 201

        # 1. Write newer timestamp (ts=2000), then send stale write (ts=1000) -> LWW keeps ts=2000
        w1 = c.post(
            "/tables/docs/items",
            params={"w": 2},
            json={"partition_key": "d1", "value": {"v": "newer"}, "client_ts_ms": 2000},
        )
        assert w1.status_code == 201
        stale = c.put(
            "/tables/docs/items",
            params={"w": 2},
            json={"partition_key": "d1", "value": {"v": "stale"}, "client_ts_ms": 1000},
        )
        assert stale.status_code == 200
        assert stale.json()["conflict_resolved"] is True
        assert stale.json()["lww_winner"] == "existing"
        assert stale.json()["value"] == {"v": "newer"}

        # 2. Simulate divergence on follower r2 with ts=3000 -> quorum read picks ts=3000 and read-repairs r1
        merge_req = LWWMergeRequest(
            table_name="docs",
            partition_key="d1",
            value={"v": "from-r2-latest"},
            version_ts_ms=3000,
            version_seq=9,
            version_node="shard-1-r2",
        )
        assert c_r2.post("/internal/lww/merge", json=merge_req.model_dump()).json()["applied"] is True

        rd = c.get("/tables/docs/items", params={"partition_key": "d1", "r": 2})
        assert rd.status_code == 200
        assert rd.json()["value"] == {"v": "from-r2-latest"}
        assert rd.json()["conflict_resolved"] is True

        # Verify r1 converged via read repair
        assert c_r1.get("/internal/items", params={"table_name": "docs", "partition_key": "d1"}).json()["value"] == {
            "v": "from-r2-latest"
        }

        # 3. Verify Prometheus /metrics and /version
        metrics_body = c.get("/metrics").text
        assert "kv_http_requests_total" in metrics_body
        assert "kv_http_request_duration_seconds_bucket" in metrics_body
        assert "kv_lww_conflicts_resolved_total" in metrics_body
        assert c.get("/version").json()["build_version"] == "4.0.0"
        assert c_r1.get("/version").json()["build_version"] == "4.0.0"


def test_background_rebalance_on_new_shard(tmp_path: Path) -> None:
    coord = create_coordinator_app(
        CoordinatorSettings(
            sharding_mode="consistent",
            db_path=str(tmp_path / "coord.db"),
            quorum_n=1,
            quorum_w=1,
            quorum_r=1,
            auto_rebalance=False,
            enable_background_tasks=False,
        )
    )
    shards = {}
    for idx in (1, 2, 3):
        sid = f"shard-{idx}"
        shards[sid] = create_replica_app(
            ReplicaSettings(
                shard_id=sid,
                replica_id=f"{sid}-r1",
                role="leader",
                coordinator_url="http://coord:8000",
                advertise_url=f"http://{sid}:8001",
                db_path=str(tmp_path / f"{sid}.db"),
                wal_path=str(tmp_path / f"{sid}.jsonl"),
                default_quorum_w=1,
                enable_background_tasks=False,
            )
        )

    transport = RoutingTransport(
        {f"http://{sid}:8001": httpx.ASGITransport(app=app) for sid, app in shards.items()}
    )

    with TestClient(coord) as c, TestClient(shards["shard-1"]), TestClient(shards["shard-2"]), TestClient(shards["shard-3"]):
        shared = httpx.AsyncClient(transport=transport)
        coord.state.http_client = shared
        for app in shards.values():
            app.state.http_client = shared

        for sid in ("shard-1", "shard-2"):
            reg = ReplicaRegistration(shard_id=sid, replica_id=f"{sid}-r1", role="leader", url=f"http://{sid}:8001")
            assert c.post("/shards/register", json=reg.model_dump()).status_code == 200

        assert c.post("/tables", json={"name": "orders", "partition_key_name": "order_id"}).status_code == 201
        for i in range(30):
            resp = c.post("/tables/orders/items", params={"w": 1}, json={"partition_key": f"ord-{i}", "value": {"n": i}})
            assert resp.status_code == 201

        # Add shard-3 and run rebalance
        reg3 = ReplicaRegistration(shard_id="shard-3", replica_id="shard-3-r1", role="leader", url="http://shard-3:8001")
        assert c.post("/shards/register", json=reg3.model_dump()).status_code == 200

        rb = c.post("/cluster/rebalance")
        assert rb.status_code == 200
        rb_data = rb.json()
        assert rb_data["state"] == "completed"
        assert rb_data["moved_keys"] > 0
        assert rb_data["errors"] == 0

        # Every key is readable from its new owner with zero data loss
        for i in range(30):
            rd = c.get("/tables/orders/items", params={"partition_key": f"ord-{i}", "r": 1})
            assert rd.status_code == 200
            assert rd.json()["value"] == {"n": i}

        assert shards["shard-3"].state.storage.count_active_items() == rb_data["moved_keys"]