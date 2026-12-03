"""stdio MCP peer that answers initialize with one JSON-RPC line of a chosen size.

Usage: python3 -I stdio_large_line_peer.py <instructions-bytes>
"""

import json
import sys

size = int(sys.argv[1])

for line in sys.stdin:
    message = json.loads(line)
    if message.get("method") == "initialize":
        result = {
            "protocolVersion": message["params"]["protocolVersion"],
            "capabilities": {},
            "serverInfo": {"name": "large-line", "version": "1"},
            "instructions": "x" * size,
        }
        sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": result}))
        sys.stdout.write("\n")
        sys.stdout.flush()
