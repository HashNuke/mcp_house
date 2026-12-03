"""Run the pinned Python MCP peer and verify it with its own client."""

import asyncio
import json
import logging
import socket
import sys
from pathlib import Path
from importlib.metadata import version
from typing import Annotated

import uvicorn
import mcp as sdk
from mcp import Client
import mcp.types as types
from mcp.server.mcpserver import Context, Elicit, ElicitationResult, MCPServer, Resolve
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel, Field

REVISION = "2026-07-28"


class ReferenceServer(MCPServer):
    async def _handle_list_resources(self, ctx, params):
        if params and params.cursor == "second":
            return types.ListResourcesResult(
                resources=[types.Resource(uri="test://second", name="second")]
            )
        return types.ListResourcesResult(
            resources=[types.Resource(uri="test://first", name="first")],
            next_cursor="second",
        )


mcp = ReferenceServer("McpHouse reference peer")


@mcp.resource("test://second", mime_type="text/plain")
def second_resource() -> str:
    return "second resource"


@mcp.resource("test://blob", mime_type="application/octet-stream")
def blob_resource() -> bytes:
    return b"\x00\xff"


@mcp.resource("test://greeting/{name}", mime_type="text/plain")
def greeting_resource(name: str) -> str:
    return f"Hello, {name}"


@mcp.prompt()
def greet(name: str) -> str:
    return f"Please greet {name}."


@mcp.completion()
async def complete(ref, argument, context):
    if isinstance(ref, types.PromptReference) and ref.name == "greet" and argument.name == "name":
        excluded = (context.arguments or {}).get("excluded") if context else None
        values = [name for name in ("Ada", "Grace") if name.startswith(argument.value) and name != excluded]
        return types.Completion(values=values, total=len(values), has_more=False)
    return None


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
async def poll_echo(ctx: Context) -> str:
    await ctx.report_progress(1, 2, "before-close")
    await ctx.close_sse_stream()
    await ctx.report_progress(2, 2, "after-close")
    return "resumed"


@mcp.tool()
async def slow(ctx: Context) -> str:
    await ctx.report_progress(1, 2, "started")
    try:
        await asyncio.sleep(30)
    except asyncio.CancelledError:
        print(json.dumps({"slow_cancelled": True}), flush=True)
        raise
    return "unexpected completion"


def legacy_event_store():
    sys.path.insert(0, str(Path(sdk.__file__).resolve().parents[2] / "examples"))
    from stories.sse_polling.event_store import InMemoryEventStore
    return InMemoryEventStore()


class ElicitedName(BaseModel):
    name: str


def ask_name() -> Elicit[ElicitedName]:
    return Elicit("Who should be greeted?", ElicitedName)


@mcp.tool()
async def ask(answer: Annotated[ElicitationResult[ElicitedName], Resolve(ask_name)]) -> str:
    if answer.action == "accept":
        return f"accepted {answer.data.name}"
    return answer.action


@mcp.tool()
async def wait_after_input(
    trace: str,
    ctx: Context,
    answer: Annotated[ElicitationResult[ElicitedName], Resolve(ask_name)],
) -> str:
    await ctx.report_progress(1, 2, "continuation started")
    try:
        await asyncio.sleep(30)
    except asyncio.CancelledError:
        if trace:
            Path(trace).write_text(answer.action, encoding="utf-8")
        else:
            print(json.dumps({"input_call_cancelled": answer.action}), flush=True)
        raise
    return "unexpected completion"


@mcp.tool()
def fail() -> str:
    """Return a tool execution error."""
    raise ToolError("test tool failure")


async def progress(progress, total, message):
    pass


async def main(mode: str, revision: str) -> None:
    assert version("mcp") == "2.3.0"
    if mode == "pinned":
        old_sse = revision == "2024-11-05"
        app = mcp.sse_app() if old_sse else mcp.streamable_http_app(json_response=True)
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            server = uvicorn.Server(uvicorn.Config(app, log_config=None, log_level="warning"))
            task = asyncio.create_task(server.serve(sockets=[listener]))
            try:
                while not server.started:
                    await asyncio.sleep(0.01)
                path = "sse" if old_sse else "mcp"
                print(json.dumps({"url": f"http://127.0.0.1:{listener.getsockname()[1]}/{path}"}), flush=True)
                await asyncio.to_thread(sys.stdin.buffer.read, 1)
            finally:
                server.should_exit = True
                await task
        return
    modern = revision == REVISION
    app = mcp.streamable_http_app(
        json_response=mode == "json",
        event_store=legacy_event_store() if not modern and mode == "sse" else None,
        retry_interval=0,
    )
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
            async with Client(url, mode="auto" if modern else "legacy") as client:
                first = await client.list_resources()
                assert first.next_cursor == "second"
                second = await client.list_resources(cursor=first.next_cursor)
                assert str(second.resources[0].uri) == "test://second"
                assert (await client.read_resource("test://second")).contents[0].text == "second resource"
                assert (await client.list_resource_templates()).resource_templates[0].name == "greeting_resource"
                assert (await client.list_prompts()).prompts[0].name == "greet"
                prompt = await client.get_prompt("greet", {"name": "Ada"})
                assert prompt.messages[0].content.text == "Please greet Ada."
                result = await client.complete(
                    types.PromptReference(name="greet"),
                    {"name": "name", "value": ""},
                    context_arguments={"excluded": "Ada"},
                )
                assert result.completion.values == ["Grace"]
            print(json.dumps({"url": url, "exchange": exchange}), flush=True)
            await asyncio.to_thread(sys.stdin.buffer.read, 1)
        finally:
            server.should_exit = True
            await server_task


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], sys.argv[2]))
