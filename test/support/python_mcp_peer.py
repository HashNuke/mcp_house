"""Run the pinned Python MCP peer and verify it with its own client."""

import asyncio
import json
import logging
import socket
import sys
from importlib.metadata import version
from typing import Annotated

import uvicorn
from mcp import Client
from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import Field

REVISION = "2026-07-28"
mcp = MCPServer("McpHouse reference peer")


@mcp.tool()
async def echo(text: str, ctx: Context) -> str:
    """Echo the input text."""
    await ctx.report_progress(1, 2)
    return text


@mcp.tool()
async def routed_echo(
    region: Annotated[str, Field(json_schema_extra={"x-mcp-header": "Region"})],
    limit: Annotated[int, Field(json_schema_extra={"x-mcp-header": "Limit"})],
    enabled: Annotated[bool, Field(json_schema_extra={"x-mcp-header": "Enabled"})],
    ctx: Context,
) -> str:
    """Echo a region after the transport validates the annotated headers."""
    await ctx.report_progress(1, 2)
    return region


@mcp.tool()
def fail() -> str:
    """Return a tool execution error."""
    raise ToolError("test tool failure")


async def progress(progress, total, message):
    pass


async def main(mode: str, revision: str) -> None:
    assert version("mcp") == "2.3.0"
    modern = revision == REVISION
    app = mcp.streamable_http_app(json_response=mode == "json")
    exchange = []
    capturing = True

    async def record(scope, receive, send):
        if scope["type"] != "http" or scope["method"] != "POST":
            return await app(scope, receive, send)
        capture_reference = capturing
        body = bytearray()
        response_body = bytearray()
        recorded = {}

        async def record_receive():
            message = await receive()
            body.extend(message.get("body", b""))
            return message

        async def record_send(message):
            if message["type"] == "http.response.start":
                request = json.loads(body) if body else {}
                content_type = dict(message["headers"]).get(b"content-type", b"").decode()
                if not capture_reference and request.get("params", {}).get("name") == "echo":
                    print(json.dumps({"echo_content_type": content_type}), flush=True)
                if not capture_reference and request.get("params", {}).get("name") == "routed_echo":
                    print(json.dumps({
                        "routed_echo": {
                            "status": message["status"],
                            "content_type": content_type,
                            "arguments": request["params"]["arguments"],
                            "headers": {
                                key.decode(): value.decode() for key, value in scope["headers"]
                                if key.startswith(b"mcp-param-")
                            },
                        }
                    }), flush=True)
                recorded.update({
                    "request": request,
                    "headers": dict(
                        (key.decode(), value.decode()) for key, value in scope["headers"]
                        if key.startswith(b"mcp-")
                    ),
                    "content_type": content_type,
                })
            elif capture_reference and message["type"] == "http.response.body":
                response_body.extend(message.get("body", b""))
                if not message.get("more_body", False):
                    recorded["response"] = response_body.decode()
                    exchange.append(recorded)
            await send(message)

        request_headers = dict(scope["headers"])
        if not modern and request_headers.get(b"mcp-method") == b"server/discover":
            await receive()
            await send({"type": "http.response.start", "status": 400, "headers": []})
            await send({"type": "http.response.body", "body": b""})
            return
        await app(scope, record_receive, record_send)

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{listener.getsockname()[1]}/mcp"
        server = uvicorn.Server(uvicorn.Config(record, log_config=None, log_level="warning"))
        logging.getLogger().setLevel(logging.WARNING)
        server_task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            while not server.started:
                if server_task.done():
                    await server_task
                    raise RuntimeError("Python MCP peer stopped during startup")
                await asyncio.sleep(0.01)
            async with Client(url, mode="auto" if modern else "legacy") as client:
                listing = await client.list_tools()
                assert any(tool.name == "echo" for tool in listing.tools)
                result = await client.call_tool("echo", {"text": "reference echo"}, progress_callback=progress)
                assert not result.is_error and result.content[0].text == "reference echo"
            handshake = ["server/discover"] if modern else ["initialize", "notifications/initialized"]
            assert [entry["request"]["method"] for entry in exchange] == handshake + [
                "tools/list", "tools/call"
            ]
            assert exchange[-1]["headers"]["mcp-protocol-version"] == revision
            capturing = False
            print(json.dumps({"url": url, "exchange": exchange}), flush=True)
            await asyncio.to_thread(sys.stdin.buffer.read, 1)
        finally:
            server.should_exit = True
            await server_task


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], sys.argv[2]))
