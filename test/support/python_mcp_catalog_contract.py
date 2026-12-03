"""Run the pinned interaction suite's original cases against our two HTTP mounts."""
import asyncio
import sys
from contextlib import asynccontextmanager
from pathlib import Path

import pytest


@asynccontextmanager
async def mounted_client(_reference_server, *, spec_version):
    from mcp import Client
    from mcp.client.streamable_http import streamable_http_client

    legacy = spec_version == "2025-11-25"
    url = BASE + ("/legacy" if legacy else "/library")
    async with Client(streamable_http_client(url), mode="legacy" if legacy else spec_version) as client:
        assert client.protocol_version == spec_version
        yield client


@pytest.fixture(autouse=True)
def live_endpoint(connect, monkeypatch):
    # Keep upstream cell selection, stamp validation, and all test assertions.
    monkeypatch.setattr(connect, "_factory", mounted_client)


async def discover(url, revision):
    from mcp import Client, MCPError
    from mcp.client.sse import sse_client
    from mcp.client.streamable_http import streamable_http_client

    transport = sse_client(url) if revision == "2024-11-05" else streamable_http_client(url)
    async with Client(transport, mode=revision if revision == "2026-07-28" else "legacy") as client:
        assert client.protocol_version == revision
        page = await client.list_resources()
        assert [r.name for r in page.resources] == ["greeting"]
        assert page.next_cursor
        page = await client.list_resources(cursor=page.next_cursor)
        assert [r.name for r in page.resources] == ["pixel"] and page.next_cursor is None
        templates = await client.list_resource_templates()
        assert [t.uri_template for t in templates.resource_templates] == ["memo://items/{id}"]
        assert templates.next_cursor
        templates = await client.list_resource_templates(cursor=templates.next_cursor)
        assert [t.uri_template for t in templates.resource_templates] == ["users://{user_id}/profile"]
        assert templates.next_cursor is None
        prompts = await client.list_prompts()
        assert [p.name for p in prompts.prompts] == ["greet"]
        assert prompts.prompts[0].arguments[0].required and prompts.next_cursor
        prompts = await client.list_prompts(cursor=prompts.next_cursor)
        assert [p.name for p in prompts.prompts] == ["media"] and prompts.next_cursor is None
        text, = (await client.read_resource("memo://items/2")).contents
        assert text.text == "item 2"
        message, = (await client.get_prompt("greet", {"name": "Ada"})).messages
        assert message.role == "user" and message.content.text == "Hello, Ada!"
        try:
            await client.get_prompt("greet")
        except MCPError as error:
            assert error.error.code == -32602
        else:
            raise AssertionError("prompt accepted missing required argument")


if __name__ == "__main__":
    sdk = Path(sys.argv[1]).resolve()
    BASE = sys.argv[2]
    sys.path.insert(0, str(sdk))
    if len(sys.argv) == 4:
        asyncio.run(discover(BASE, sys.argv[3]))
        sys.exit(0)
    root = sdk / "tests/interaction/lowlevel"
    cases = {
        "resources": ["read_resource_text", "read_resource_binary"],
        "prompts": ["get_prompt_substitutes_arguments", "get_prompt_unknown_name_is_protocol_error"],
    }
    nodes = [
        f"{root}/test_{module}.py::test_{name}[streamable-http-{revision}]"
        for module, names in cases.items() for name in names
        for revision in ["2025-11-25", "2026-07-28"]
    ]
    nodes.append(f"{root}/test_resources.py::test_read_resource_unknown_uri_is_protocol_error[streamable-http-2025-11-25]")
    nodes.append(f"{root.parent}/mcpserver/test_resources.py::test_read_unknown_uri_is_error[streamable-http-2026-07-28]")
    for revision in ["2025-11-25","2026-07-28"]:
        nodes.append(f"{root.parent}/mcpserver/test_resources.py::test_read_templated_resource[streamable-http-{revision}]")
        nodes.append(f"{root}/test_prompts.py::test_get_prompt_with_non_text_content_round_trips[streamable-http-{revision}]")
    for case in ["call_tool_returns_text_content", "call_tool_execution_error_is_returned_as_result"]:
        nodes.append(f"{root}/test_tools.py::test_{case}[streamable-http-2025-11-25]")
    raise SystemExit(pytest.main(["-q", "--color=no", *nodes], plugins=[sys.modules[__name__]]))
