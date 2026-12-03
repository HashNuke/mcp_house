"""Exercise the path-based metadata and bearer middleware contracts with the pinned SDK."""
import asyncio
import sys
from pathlib import Path

import httpx2
from mcp import Client
from mcp.client.auth.utils import (
    build_protected_resource_metadata_discovery_urls,
    extract_resource_metadata_from_www_auth,
    extract_scope_from_www_auth,
)
from mcp.client.streamable_http import streamable_http_client
from mcp.shared.auth import ProtectedResourceMetadata


async def probe(url):
    sys.path.insert(0, str(Path(sys.argv[2]).resolve()))
    from tests.server.auth.test_protected_resource import test_metadata_endpoint_root_path_returns_404

    async with httpx2.AsyncClient(base_url=url.rsplit("/", 1)[0], trust_env=False) as http:
        await test_metadata_endpoint_root_path_returns_404(http)
        challenge = await http.post(url)
        assert challenge.status_code == 401
        metadata_url = extract_resource_metadata_from_www_auth(challenge)
        assert metadata_url == build_protected_resource_metadata_discovery_urls(None, url)[0]
        response = await http.get(metadata_url)
        response.raise_for_status()
        metadata = ProtectedResourceMetadata.model_validate(response.json())
        assert str(metadata.resource) == url
        assert metadata.scopes_supported == ["read", "write"]
        assert [str(server) for server in metadata.authorization_servers] == ["https://issuer.example"]
        denied = await http.post(url, headers={"Authorization": "Bearer limited"})
        assert denied.status_code == 403
        assert extract_scope_from_www_auth(denied) == "write"
        http.headers["Authorization"] = "Bearer good"
        async with Client(streamable_http_client(url, http_client=http)) as client:
            result = await client.call_tool("whoami", {})
            assert [item.text for item in result.content] == ["alice"]


if __name__ == "__main__":
    asyncio.run(probe(sys.argv[1]))
