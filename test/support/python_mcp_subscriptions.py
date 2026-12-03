"""Exercise both notification delivery models of the Python MCP server."""

import asyncio
import functools
import json
import logging
import socket
import sys
from importlib.metadata import version

import mcp.types as types
import uvicorn
from mcp import Client
from mcp.server.lowlevel import NotificationOptions
from mcp.server.mcpserver import Context, MCPServer

from python_mcp_peer import legacy_event_store


async def main():
    assert version("mcp") == "2.3.0"
    logging.getLogger().setLevel(logging.WARNING)
    server = MCPServer("Subscription reference")
    watched_uri = "test://watched"
    subscribed = False

    @server.resource(watched_uri)
    def resource() -> str:
        return "value"

    @server.tool()
    async def publish(ctx: Context) -> str:
        if ctx.request_context.protocol_version == "2026-07-28":
            await ctx.notify_resources_changed()
            await ctx.notify_resource_updated(watched_uri)
        else:
            await ctx.session.send_resource_list_changed()
            if subscribed:
                await ctx.session.send_resource_updated(watched_uri)
        return "published"

    @server.tool()
    async def interrupt_listener(ctx: Context) -> str:
        await ctx.close_standalone_sse_stream()
        return "closed"

    async def subscribe(_ctx, params):
        nonlocal subscribed
        assert params.uri == watched_uri
        subscribed = True
        return types.EmptyResult()

    async def unsubscribe(_ctx, params):
        nonlocal subscribed
        assert params.uri == watched_uri
        subscribed = False
        print(json.dumps({"unsubscribed": watched_uri}), flush=True)
        return types.EmptyResult()

    lowlevel = server._lowlevel_server
    lowlevel.add_request_handler("resources/subscribe", types.SubscribeRequestParams, subscribe)
    lowlevel.add_request_handler("resources/unsubscribe", types.UnsubscribeRequestParams, unsubscribe)
    lowlevel.create_initialization_options = functools.partial(
        lowlevel.create_initialization_options, NotificationOptions(resources_changed=True)
    )
    sdk_app = server.streamable_http_app(event_store=legacy_event_store(), retry_interval=5)

    async def app(scope, receive, send):
        if scope["type"] == "http" and scope["method"] == "GET":
            headers = dict(scope["headers"])
            if b"x-listener-generation" in headers:
                print(json.dumps({
                    "generation": headers[b"x-listener-generation"].decode(),
                    "cursor": headers.get(b"last-event-id", b"").decode(),
                    "session": headers[b"mcp-session-id"].decode(),
                }), flush=True)
        await sdk_app(scope, receive, send)

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{listener.getsockname()[1]}/mcp"
        host = uvicorn.Server(uvicorn.Config(app, log_config=None, log_level="warning"))
        task = asyncio.create_task(host.serve(sockets=[listener]))
        try:
            while not host.started:
                if task.done():
                    await task
                    raise RuntimeError("Subscription reference server stopped during startup")
                await asyncio.sleep(0.01)
            async with Client(url) as client:
                async with client.listen(resources_list_changed=True, resource_subscriptions=[watched_uri]) as stream:
                    await client.call_tool("publish", {})
                    assert await asyncio.wait_for(anext(stream), 2)
                    assert await asyncio.wait_for(anext(stream), 2)
            print(json.dumps({"url": url}), flush=True)
            await asyncio.to_thread(sys.stdin.buffer.read, 1)
        finally:
            host.should_exit = True
            await task


if __name__ == "__main__":
    asyncio.run(main())
