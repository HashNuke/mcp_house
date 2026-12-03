"""Run unmodified v2.3.0 server wire tests against the mounted Elixir Plug."""
import os
import sys
from pathlib import Path

import httpx2
import pytest


@pytest.fixture(autouse=True)
def live_endpoint(monkeypatch, request):
    def client(_reference_server, *, json_response=True, accept="application/json, text/event-stream"):
        assert json_response
        return httpx2.AsyncClient(
            base_url=os.environ["MCP_HOUSE_TEST_URL"],
            trust_env=False,
            headers={
                "mcp-protocol-version": "2026-07-28",
                "content-type": "application/json",
                "accept": accept,
            },
        )

    monkeypatch.setattr(request.module, "_asgi_client", client)


# These cases assert external HTTP/JSON behavior. SDK-internal tests create
# Python handlers, inspect their state or require an SSE transport.
CASES = (
    "handle_modern_request_rejects_non_post_with_http_405_and_allow_header",
    "handle_modern_request_acknowledges_a_notification_post_with_202_and_drops_it",
    "handle_modern_request_rejects_a_notification_post_at_an_unserved_version",
    "handle_modern_request_rejects_a_body_that_is_neither_request_nor_notification",
    "handle_modern_request_rejects_malformed_body_with_parse_error",
    "handle_modern_request_missing_capabilities_rejects_naming_the_key",
    "handle_modern_request_rejects_mismatched_method_header_with_400_and_header_mismatch",
    "handle_modern_request_rejects_mismatched_name_header_with_400_and_header_mismatch",
    "accept_missing_sse_ok_in_json_mode",
    "modern_tools_call_leaves_mis_shaped_name_and_arguments_to_dispatch",
    "modern_post_rejects_a_duplicated_routing_header",
)

if __name__ == "__main__":
    sdk = Path(sys.argv[1]).resolve()
    sys.path.insert(0, str(sdk))
    os.environ["MCP_HOUSE_TEST_URL"] = sys.argv[2]
    module = sdk / "tests/server/test_streamable_http_modern.py"
    raise SystemExit(pytest.main(
        ["-q", "--color=no", *(f"{module}::test_{name}" for name in CASES)],
        plugins=[sys.modules[__name__]],
    ))
