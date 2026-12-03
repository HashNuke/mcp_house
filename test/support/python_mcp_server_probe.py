"""Exercise the mounted Plug through the official SDK's auto-discovery path."""
import asyncio
import sys

from mcp import Client


async def probe(url):
    async with Client(url) as client:
        assert client.session.discover_result is not None
        assert client.session.initialize_result is None
        assert client.protocol_version == "2026-07-28"
        assert client.server_info.name == "reference echo"
        echo, search = (await client.list_tools()).tools
        assert echo.name == "echo"
        assert echo.input_schema["properties"]["text"]["type"] == "string"
        result = await client.call_tool("echo", {"text": "hello from Python"})
        assert not result.is_error
        assert [item.text for item in result.content] == ["hello from Python"]
        result = await client.call_tool(search.name, {"region": "Tōkyō"})
        assert not result.is_error
        assert result.structured_content == {"region": "Tōkyō"}


if __name__ == "__main__":
    asyncio.run(probe(sys.argv[1]))
