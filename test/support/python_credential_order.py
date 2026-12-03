"""Live SDK method-level auth ordering against an isolated loopback TCP peer."""

import asyncio
import contextvars
import json
import logging
import sys
from importlib.metadata import version

import httpx2
from mcp.client.streamable_http import streamable_http_client
from mcp.shared.message import SessionMessage
from mcp_types import JSONRPCNotification, JSONRPCRequest

current = contextvars.ContextVar("credential_request", default=None)
probe = None


def audit(kind, args):
    if kind == "socket.connect" and probe and isinstance(args[1], tuple):
        if len(args[1]) > 1 and args[1][1] == probe.port:
            probe.mark("dial", current.get())


sys.addaudithook(audit)


class Probe:
    def __init__(self, target, allow):
        self.target, self.allow = target, allow
        self.events = []
        self.unattributed = []
        self.checked = asyncio.Event()
        self.seen = asyncio.Event()
        self.initialized = asyncio.Event()
        self.port = None

    def mark(self, phase, label):
        if label is None:
            self.unattributed.append(phase)
        if label == self.target:
            self.events.append(phase)
            if phase == "auth":
                self.checked.set()
            if phase == "wire":
                self.seen.set()

    async def serve(self, reader, writer):
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode()
            lines = head.split("\r\n")
            method = lines[0].split()[0]
            hdrs = {
                k.lower(): v.strip()
                for line in lines[1:]
                if ":" in line
                for k, v in [line.split(":", 1)]
            }
            body = (
                json.loads(await reader.readexactly(int(hdrs["content-length"])))
                if method == "POST"
                else {}
            )
            rpc = body.get("method")
            label = rpc if method == "POST" else method
            self.mark("wire", label)
            headers = {}
            payload = b""
            if rpc == "initialize":
                headers = {"mcp-session-id": "s1", "content-type": "application/json"}
                payload = json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": {
                            "protocolVersion": "2025-11-25",
                            "capabilities": {"tools": {}},
                            "serverInfo": {"name": "local", "version": "1"},
                        },
                    }
                ).encode()
                status = "200 OK"
            elif rpc == "tools/list":
                headers["content-type"] = "application/json"
                payload = json.dumps(
                    {"jsonrpc": "2.0", "id": body["id"], "result": {"tools": []}}
                ).encode()
                status = "200 OK"
            elif method == "GET":
                # A session may decline the optional notification stream.
                headers["allow"] = "POST, DELETE"
                status = "405 Method Not Allowed"
            else:
                status = "202 Accepted" if method == "POST" else "204 No Content"
            headers.update({"connection": "close", "content-length": str(len(payload))})
            header = "".join(f"{key}: {value}\r\n" for key, value in headers.items())
            writer.write(f"HTTP/1.1 {status}\r\n{header}\r\n".encode() + payload)
            await writer.drain()
            if rpc == "notifications/initialized":
                self.initialized.set()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()


class Denied(httpx2.HTTPError):
    pass


class ObservedClient(httpx2.AsyncClient):
    async def send(self, request, **kwargs):
        # Attribute even a lookup or socket opened before the auth flow runs.
        label = (
            json.loads(request.content)["method"]
            if request.method == "POST"
            else request.method
        )
        context = current.set(label)
        try:
            return await super().send(request, **kwargs)
        finally:
            current.reset(context)


class CredentialGate(httpx2.Auth):
    async def async_auth_flow(self, request):
        label = current.get()
        probe.mark("auth", label)
        if label == probe.target and not probe.allow:
            raise Denied("denied by local credential resolver")
        yield request


async def case(target, allow):
    global probe
    probe = state = Probe(target, allow)
    loop = asyncio.get_running_loop()
    resolve = loop.getaddrinfo

    async def observe(host, *args, **kwargs):
        if host in ("localhost", b"localhost"):
            state.mark("dns", current.get())
        return await resolve(host, *args, **kwargs)

    server = await asyncio.start_server(state.serve, "127.0.0.1", 0)
    state.port = server.sockets[0].getsockname()[1]
    loop.getaddrinfo = observe
    try:
        try:
            async with asyncio.timeout(5):
                async with ObservedClient(
                    auth=CredentialGate(),
                    trust_env=False,
                    limits=httpx2.Limits(max_keepalive_connections=0),
                ) as client:
                    async with streamable_http_client(
                        f"http://localhost:{state.port}/mcp", http_client=client
                    ) as (read, write):
                        await write.send(
                            SessionMessage(
                                JSONRPCRequest(
                                    jsonrpc="2.0",
                                    id=1,
                                    method="initialize",
                                    params={
                                        "protocolVersion": "2025-11-25",
                                        "capabilities": {},
                                        "clientInfo": {"name": "c", "version": "1"},
                                    },
                                )
                            )
                        )
                        assert (await read.receive()).message.id == 1
                        await write.send(
                            SessionMessage(
                                JSONRPCNotification(
                                    jsonrpc="2.0", method="notifications/initialized"
                                )
                            )
                        )
                        await state.initialized.wait()
                        if target == "tools/list":
                            await write.send(
                                SessionMessage(
                                    JSONRPCRequest(
                                        jsonrpc="2.0",
                                        id=2,
                                        method="tools/list",
                                        params={},
                                    )
                                )
                            )
                            reply = await read.receive()
                            assert (
                                isinstance(reply, Denied)
                                if not allow
                                else reply.message.id == 2
                            )
                        elif target == "GET":
                            await (state.seen if allow else state.checked).wait()
        except* Denied:
            if allow:
                raise
        assert not state.unattributed, state.unattributed
        events = state.events
        if allow:
            assert (
                events[0] == "auth"
                and events[-1] == "wire"
                and events.index("dns") < events.index("dial")
            ), events
        else:
            assert events == ["auth"], events
        print(target, "allow" if allow else "deny", " ".join(events), flush=True)
    finally:
        server.close()
        server.close_clients()
        await asyncio.wait_for(server.wait_closed(), timeout=2)
        loop.getaddrinfo = resolve
        probe = None


async def main():
    logging.disable(logging.CRITICAL)
    print("mcp", version("mcp"), "httpx2", version("httpx2"))
    for target in ["tools/list", "GET", "DELETE"]:
        for allow in (True, False):
            await case(target, allow)
    print("6 passed")


asyncio.run(main())
