"""Protected Python MCP server and loopback OAuth fixture for interoperability."""

import asyncio
import base64
import hashlib
import json
import logging
import secrets
import socket
import sys
from importlib.metadata import version
from urllib.parse import parse_qs, urlencode

import httpx2
import uvicorn
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from mcp.server.auth.provider import AccessToken
from mcp.server.auth.settings import AuthSettings
from mcp.server.mcpserver import MCPServer
from starlette.requests import Request
from starlette.responses import JSONResponse, RedirectResponse


async def main():
    assert version("mcp") == "2.3.0"
    logging.getLogger().setLevel(logging.WARNING)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        origin = f"http://127.0.0.1:{listener.getsockname()[1]}"
        resource = f"{origin}/mcp"
        issued = {"reference-token"}
        grants = {}

        class Verifier:
            async def verify_token(self, token):
                if token in issued:
                    return AccessToken(token=token, client_id="test-client", scopes=["read"], resource=resource)
                return None

        mcp = MCPServer(
            "Protected McpHouse peer",
            auth=AuthSettings(
                issuer_url=origin, resource_server_url=resource, required_scopes=["read"],
                validate_token_resource=True,
            ),
            token_verifier=Verifier(),
        )

        @mcp.tool()
        def verify(text: str) -> str:
            return text

        @mcp.custom_route("/.well-known/oauth-authorization-server", methods=["GET"])
        async def metadata(_request: Request):
            return JSONResponse({
                "issuer": origin,
                "authorization_endpoint": origin + "/authorize",
                "token_endpoint": origin + "/token",
                "code_challenge_methods_supported": ["S256"],
                "authorization_response_iss_parameter_supported": True,
            })

        @mcp.custom_route("/authorize", methods=["GET"])
        async def authorize(request: Request):
            query = request.query_params
            assert query["client_id"] == "test-client"
            assert query["resource"] == resource
            assert query["code_challenge_method"] == "S256"
            assert query["redirect_uri"] == "http://127.0.0.1:4000/callback"
            code = secrets.token_urlsafe()
            grants[code] = (query["code_challenge"], query["redirect_uri"])
            callback = urlencode({"code": code, "state": query["state"], "iss": origin})
            return RedirectResponse(query["redirect_uri"] + "?" + callback)

        @mcp.custom_route("/token", methods=["POST"])
        async def token(request: Request):
            form = parse_qs((await request.body()).decode())
            assert form["resource"] == [resource]
            assert form["client_id"] == ["test-client"]
            if form["grant_type"] == ["authorization_code"]:
                verifier = form["code_verifier"][0]
                challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
                assert grants.pop(form["code"][0]) == (challenge, form["redirect_uri"][0])
                key = "access-token"
            else:
                assert form["grant_type"] == ["refresh_token"]
                assert form["refresh_token"] == ["refresh-token"]
                key = "refreshed-token"
                issued.discard("access-token")
            issued.add(key)
            return JSONResponse({
                "access_token": key, "token_type": "Bearer", "refresh_token": "refresh-token",
            })

        server = uvicorn.Server(uvicorn.Config(mcp.streamable_http_app(), log_config=None, log_level="warning"))
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            while not server.started:
                if task.done():
                    await task
                    raise RuntimeError("Protected MCP peer stopped during startup")
                await asyncio.sleep(0.01)
            async with httpx2.AsyncClient(headers={"Authorization": "Bearer reference-token"}) as http:
                async with streamable_http_client(resource, http_client=http) as (read, write):
                    async with ClientSession(read, write) as client:
                        await client.initialize()
                        assert (await client.call_tool("verify", {"text": "python"})).content[0].text == "python"
            print(json.dumps({"issuer": origin, "resource": resource}), flush=True)
            await asyncio.to_thread(sys.stdin.buffer.read, 1)
        finally:
            server.should_exit = True
            await task


if __name__ == "__main__":
    asyncio.run(main())
