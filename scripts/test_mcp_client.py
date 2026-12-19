from __future__ import annotations

import asyncio
import json
import os
import sys

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


async def main() -> None:
    coordinator_url = os.getenv("COORDINATOR_URL", "http://localhost:8000")
    server_params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "app.mcp_server", "--transport", "stdio"],
        env={**os.environ, "COORDINATOR_URL": coordinator_url, "MCP_ALLOW_DELETE": "true"},
    )

    async with stdio_client(server_params) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()

            tools = await session.list_tools()
            print("MCP tools:", [t.name for t in tools.tools])

            for name, args in [
                ("kv_list_tables", {}),
                ("kv_exists", {"table": "orders", "partition_key": "mcp-user-1", "sort_key": "2026-12-19"}),
                (
                    "kv_create",
                    {
                        "table": "orders",
                        "partition_key": "mcp-user-1",
                        "sort_key": "2026-12-19",
                        "value": {"source": "mcp-agent", "sum": 777},
                    },
                ),
                ("kv_read", {"table": "orders", "partition_key": "mcp-user-1", "sort_key": "2026-12-19"}),
                ("kv_delete", {"table": "orders", "partition_key": "mcp-user-1", "sort_key": "2026-12-19", "confirm": False}),
                ("kv_delete", {"table": "orders", "partition_key": "mcp-user-1", "sort_key": "2026-12-19", "confirm": True}),
                ("kv_exists", {"table": "orders", "partition_key": "mcp-user-1", "sort_key": "2026-12-19"}),
            ]:
                result = await session.call_tool(name, args)
                text = result.content[0].text if result.content else ""
                print(f"\n--- {name}({args}) ---")
                try:
                    print(json.dumps(json.loads(text), indent=2, ensure_ascii=False))
                except ValueError:
                    print(text)


if __name__ == "__main__":
    asyncio.run(main())