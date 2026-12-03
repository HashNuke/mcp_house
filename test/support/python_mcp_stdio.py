"""Run the pinned MCP reference server over stdio."""

import logging
from importlib.metadata import version

from python_mcp_peer import mcp

assert version("mcp") == "2.3.0"
logging.getLogger().setLevel(logging.WARNING)
mcp.run(transport="stdio")
