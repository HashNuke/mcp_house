"""Verify automatic fallback and the lifecycle of the SDK's HTTP session."""
import asyncio
import sys

import httpx2
from mcp import Client
from mcp.client.sse import sse_client
from mcp.client.streamable_http import streamable_http_client


async def probe(url):
    issued = []
    closed = []

    async def record(response):
        if sid := response.headers.get("mcp-session-id"):
            issued.append(sid)
        if response.request.method == "DELETE":
            closed.append((response.status_code, response.request.headers.get("mcp-session-id")))

    async with httpx2.AsyncClient(
        headers={"Authorization": "Bearer test-client"}, event_hooks={"response": [record]}
    ) as http:
        async with Client(streamable_http_client(url, http_client=http)) as client:
            assert client.protocol_version == "2025-11-25"
            assert client.session.initialize_result is not None
            tool, = (await client.list_tools()).tools
            assert tool.name == "echo"
            result = await client.call_tool("echo", {"text": "session echo"})
            assert not result.is_error
            assert result.content[0].text == "session echo"
        assert len(issued) == 1
        assert closed == [(204, issued[0])]


if __name__ == "__main__":
    async def restricted(url, revision):
        transport = sse_client(url) if revision == "2024-11-05" else streamable_http_client(url)
        async with Client(transport, mode="legacy") as client:
            assert client.protocol_version == revision
            assert (await client.list_tools()).tools[0].name == "echo"
            result = await client.call_tool("echo", {"text": "wire"})
            assert result.content[0].text == "wire"

    asyncio.run(restricted(*sys.argv[1:]) if len(sys.argv) == 3 else probe(sys.argv[1]))
