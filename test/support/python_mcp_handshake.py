"""Verify automatic fallback and the lifecycle of the SDK's HTTP session."""
import asyncio
import sys

import httpx2
from mcp import Client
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
    asyncio.run(probe(sys.argv[1]))
