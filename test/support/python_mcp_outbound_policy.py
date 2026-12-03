"""Expose the SDK legacy SSE server and record its MCP HTTP exchanges."""

import asyncio
import json
import logging
import socket
import sys
from importlib.metadata import version

import uvicorn

from python_mcp_peer import legacy_event_store, mcp


async def main():
    assert version("mcp") == "2.3.0"
    app = mcp.streamable_http_app(
        json_response=False,
        event_store=legacy_event_store(),
        retry_interval=0,
    )

    async def record(scope, receive, send):
        if scope["type"] != "http" or scope["path"] != "/mcp":
            await app(scope, receive, send)
            return

        headers = dict(scope["headers"])
        initial_messages = []
        rpc = {}

        if scope["method"] == "POST":
            while True:
                message = await receive()
                initial_messages.append(message)
                if not message.get("more_body", False):
                    break
            rpc = json.loads(b"".join(message.get("body", b"") for message in initial_messages))

        print(
            json.dumps(
                {
                    "wire": {
                        "http_method": scope["method"],
                        "rpc_method": rpc.get("method"),
                        "id": rpc.get("id"),
                        "cancelled_id": rpc.get("params", {}).get("requestId"),
                        "tool": rpc.get("params", {}).get("name"),
                        "profile": headers.get(b"x-test-profile", b"").decode(),
                        "version": headers.get(b"mcp-protocol-version", b"").decode(),
                        "session": headers.get(b"mcp-session-id", b"").decode(),
                        "cursor": headers.get(b"last-event-id", b"").decode(),
                    }
                }
            ),
            flush=True,
        )

        async def receive_with_initial_message():
            if initial_messages:
                return initial_messages.pop(0)
            return await receive()

        await app(scope, receive_with_initial_message, send)

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{listener.getsockname()[1]}/mcp"
        server = uvicorn.Server(uvicorn.Config(record, log_config=None, log_level="warning"))
        logging.getLogger().setLevel(logging.WARNING)
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            while not server.started:
                if task.done():
                    await task
                    raise RuntimeError("Python MCP peer stopped during startup")
                await asyncio.sleep(0.01)
            print(json.dumps({"url": url}), flush=True)
            await asyncio.to_thread(sys.stdin.buffer.read, 1)
        finally:
            server.should_exit = True
            await task


if __name__ == "__main__":
    asyncio.run(main())
