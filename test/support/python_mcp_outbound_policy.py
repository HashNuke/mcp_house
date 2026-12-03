"""Expose the SDK legacy SSE server and record its MCP HTTP exchanges."""

import asyncio
import json
import logging
import socket
import sys
from pathlib import Path

import mcp as sdk
from mcp.server import Server
from importlib.metadata import version

import uvicorn

from python_mcp_peer import legacy_event_store, mcp, poll_echo


class ToolsOnlyServer(Server):
    def get_capabilities(self, *args, **kwargs):
        capabilities = super().get_capabilities(*args, **kwargs)
        capabilities.tools.list_changed = None
        return capabilities


async def main():
    assert version("mcp") == "2.3.0"
    tools_only = sys.argv[1:] in (["tools-only"], ["hold-resume"], ["session-stream"])
    peer = mcp
    if tools_only:
        sys.path.insert(0, str(Path(sdk.__file__).resolve().parents[2]))
        from tests.interaction.transports.test_streamable_http import _smoke_server

        tools = _smoke_server()
        tools.tool()(poll_echo)
        peer = ToolsOnlyServer("tools only", on_list_tools=tools._handle_list_tools, on_call_tool=tools._handle_call_tool)

    app = peer.streamable_http_app(
        json_response=False,
        event_store=legacy_event_store(),
        retry_interval=0,
    )

    responses = []

    async def record(scope, receive, send):
        if scope["type"] != "http" or scope["path"] != "/mcp":
            await app(scope, receive, send)
            return

        headers = dict(scope["headers"])
        if sys.argv[1:] == ["session-stream"]:
            if scope["method"] == "DELETE":
                assert b"mcp-example" not in headers
            else:
                assert headers[b"mcp-example"] == b"one\ttwo"
        initial_messages = []
        rpc = {}

        if scope["method"] == "POST":
            while True:
                message = await receive()
                initial_messages.append(message)
                if not message.get("more_body", False):
                    break
            body = json.loads(b"".join(message.get("body", b"") for message in initial_messages))
            if isinstance(body, dict):
                rpc = body
        params = rpc.get("params")
        params = params if isinstance(params, dict) else {}
        index = len(responses)
        responses.append(None)

        async def record_response(message):
            if message["type"] == "http.response.start":
                responses[index] = message["status"]
            await send(message)

        print(
            json.dumps(
                {
                    "wire": {
                        "http_method": scope["method"],
                        "rpc_method": rpc.get("method"),
                        "id": rpc.get("id"),
                        "cancelled_id": params.get("requestId"),
                        "tool": params.get("name"),
                        "accept": headers.get(b"accept", b"").decode(),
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

        if sys.argv[1:] == ["hold-resume"] and scope["method"] == "GET":
            await record_response({"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"text/event-stream")]})
            await record_response({"type": "http.response.body", "body": b": open\n\n", "more_body": True})
            while (await receive())["type"] != "http.disconnect":
                pass
            print(json.dumps({"wire": {"disconnected_resume": headers[b"mcp-session-id"].decode()}}), flush=True)
            return
        if sys.argv[1:] == ["tools-only"] and scope["method"] == "GET":
            await record_response({"type": "http.response.start", "status": 405, "headers": [(b"allow", b"POST, DELETE")]})
            await record_response({"type": "http.response.body", "body": b""})
            return
        await app(scope, receive_with_initial_message, record_response)
        if sys.argv[1:] == ["session-stream"] and scope["method"] == "GET":
            print(json.dumps({"stream_closed": headers[b"mcp-session-id"].decode()}), flush=True)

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
        print(json.dumps({"responses": responses}), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
