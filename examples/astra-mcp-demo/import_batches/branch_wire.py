"""Send standalone MCP requests as required by the pre-OAuth Data API branch."""

import json
from pathlib import Path
import sys
from urllib.error import HTTPError
from urllib.request import Request, urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from permissions import fixture_token


REVISION = "2026-07-28"


def rpc(role, method, params, request_id, *, direct=False):
    """POST once and return the branch server's original completed JSON-RPC result."""
    meta = {
        "io.modelcontextprotocol/protocolVersion": REVISION,
        "io.modelcontextprotocol/clientCapabilities": {},
    }
    body = {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": method,
        "params": {**params, "_meta": meta},
    }
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
        "Token": fixture_token(role),
        "MCP-Protocol-Version": REVISION,
        "Mcp-Method": method,
    }
    if method == "tools/call":
        headers["Mcp-Name"] = params["name"]
    endpoint = "http://127.0.0.1:18182/v1/mcp" if direct else f"http://127.0.0.1:18183/{role}"
    request = Request(endpoint, data=json.dumps(body).encode(), headers=headers)
    try:
        with urlopen(request, timeout=90) as response:
            reply = json.load(response)
    except HTTPError as error:
        raise RuntimeError(
            f"MCP {method} returned HTTP {error.code}: {error.read().decode()}"
        ) from error
    if reply.get("id") != request_id or "error" in reply:
        raise RuntimeError(f"MCP {method} returned a protocol error: {reply}")
    result = reply["result"]
    if result.get("resultType") != "complete":
        raise RuntimeError(f"MCP {method} did not return a completed July 2026 result: {result}")
    return result
