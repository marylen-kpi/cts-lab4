from __future__ import annotations

import argparse
import os
import uuid
from typing import Any

import httpx
from mcp.server.fastmcp import FastMCP

COORDINATOR_URL = os.getenv("COORDINATOR_URL", "http://localhost:8000").rstrip("/")
MCP_ALLOW_DELETE = os.getenv("MCP_ALLOW_DELETE", "true").strip().lower() in {"1", "true", "yes"}
MCP_TIMEOUT_SECONDS = float(os.getenv("MCP_TIMEOUT_SECONDS", "5.0"))

mcp = FastMCP("kv-storage")


def _headers() -> dict[str, str]:
    return {"X-Trace-Id": f"mcp-{uuid.uuid4().hex[:12]}"}


def _request(
    method: str,
    path: str,
    *,
    params: dict[str, Any] | None = None,
    json_body: dict[str, Any] | None = None,
) -> dict[str, Any]:
    url = f"{COORDINATOR_URL}{path}"
    try:
        with httpx.Client(timeout=MCP_TIMEOUT_SECONDS) as client:
            resp = client.request(method, url, params=params, json=json_body, headers=_headers())
    except httpx.HTTPError as exc:
        return {"ok": False, "error": f"Coordinator unreachable: {exc}"}

    try:
        data = resp.json()
    except ValueError:
        data = {"raw": resp.text}

    return {
        "ok": resp.status_code < 400,
        "status_code": resp.status_code,
        "trace_id": resp.headers.get("X-Trace-Id", "-"),
        "data": data,
    }


@mcp.tool()
def kv_list_tables() -> dict[str, Any]:
    """List registered tables and their key schemas (read-only discovery)."""
    return _request("GET", "/tables")


@mcp.tool()
def kv_exists(table: str, partition_key: str, sort_key: str | None = None) -> dict[str, Any]:
    """Check whether an item exists in a table by partition_key (and optional sort_key)."""
    params: dict[str, Any] = {"partition_key": partition_key}
    if sort_key is not None:
        params["sort_key"] = sort_key
    return _request("GET", f"/tables/{table}/items/exists", params=params)


@mcp.tool()
def kv_create(
    table: str,
    partition_key: str,
    value: Any,
    sort_key: str | None = None,
) -> dict[str, Any]:
    """Create a new key-value item in the specified table."""
    body: dict[str, Any] = {"partition_key": partition_key, "value": value}
    if sort_key is not None:
        body["sort_key"] = sort_key
    return _request("POST", f"/tables/{table}/items", json_body=body)


@mcp.tool()
def kv_read(table: str, partition_key: str, sort_key: str | None = None) -> dict[str, Any]:
    """Read an item by partition_key (and optional sort_key) using quorum read."""
    params: dict[str, Any] = {"partition_key": partition_key}
    if sort_key is not None:
        params["sort_key"] = sort_key
    return _request("GET", f"/tables/{table}/items", params=params)


@mcp.tool()
def kv_delete(
    table: str,
    partition_key: str,
    sort_key: str | None = None,
    confirm: bool = False,
) -> dict[str, Any]:
    """Delete an item by key (writes a tombstone). Requires confirm=True and MCP_ALLOW_DELETE=true."""
    if not MCP_ALLOW_DELETE:
        return {"ok": False, "error": "Delete operations are disabled by MCP_ALLOW_DELETE=false policy"}
    if not confirm:
        return {
            "ok": False,
            "error": "Destructive operation requires explicit confirm=True",
        }
    params: dict[str, Any] = {"partition_key": partition_key}
    if sort_key is not None:
        params["sort_key"] = sort_key
    return _request("DELETE", f"/tables/{table}/items", params=params)


def main() -> None:
    parser = argparse.ArgumentParser(description="MCP server for Sharded KV Storage")
    parser.add_argument("--transport", choices=["stdio", "sse"], default="stdio")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8090)
    args = parser.parse_args()

    if args.transport == "sse":
        mcp.settings.host = args.host
        mcp.settings.port = args.port
        mcp.run(transport="sse")
    else:
        mcp.run(transport="stdio")


if __name__ == "__main__":
    main()