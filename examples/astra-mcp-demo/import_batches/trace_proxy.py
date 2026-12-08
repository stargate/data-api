"""Forward the demo clients to the local Data API and record their MCP exchanges."""

import argparse
from hmac import compare_digest
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys

from events import emit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from permissions import fixture_token


UPSTREAM = ("127.0.0.1", 18182)
ROLES = {"/builder": "builder", "/worker": "worker"}


def parse_object(payload):
    try:
        value = json.loads(payload)
    except (ValueError, UnicodeDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


def trace_request(path, role, body, headers=None):
    message = parse_object(body)
    method = message.get("method")
    if method not in ("server/discover", "tools/call", "tools/list") or "id" not in message:
        return None
    params = message.get("params", {})
    if not isinstance(params, dict):
        return None
    fields = {
        "role": role,
        "method": method,
        "id": message["id"],
        "tool": params.get("name", "") if method == "tools/call" else "",
    }
    if method == "tools/call":
        arguments = params.get("arguments", {})
    else:
        arguments = {"cursor": params["cursor"]} if "cursor" in params else {}
    protocol_headers = {
        name: headers[name]
        for name in ("MCP-Protocol-Version", "Mcp-Method", "Mcp-Name")
        if headers is not None and name in headers
    }
    emit(
        path,
        "request",
        **fields,
        arguments=arguments,
        rpc=message,
        protocol_headers=protocol_headers,
    )
    return fields


def trace_response(path, request, payload, status=200):
    message = parse_object(payload)
    if message.get("id") != request["id"] and not (
        "error" in message and message.get("id") is None
    ):
        return
    wire = {"jsonrpc": message.get("jsonrpc"), "rpc_id": message.get("id"), "http_status": status}
    if "result" in message:
        emit(path, "response", **request, **wire, result=message["result"])
    elif "error" in message:
        emit(path, "response", **request, **wire, error=message["error"])


class TraceHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        # The JSONL file is the trace. Ordinary access logs include unfiltered URLs.
        pass

    def forward(self):
        role = ROLES.get(self.path)
        if role is None:
            self.send_error(404)
            return
        token = self.headers.get("Token", "")
        if not compare_digest(token.encode(), fixture_token(role).encode()):
            self.send_error(401)
            return
        if self.headers.get("Transfer-Encoding"):
            self.send_error(411, "Send a Content-Length for the JSON request")
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = -1
        if length < 0:
            self.send_error(400, "Invalid Content-Length")
            return
        body = self.rfile.read(length) if length else None
        request = trace_request(self.server.events, role, body, self.headers) if body else None
        headers = {
            key: value
            for key, value in self.headers.items()
            if key.lower()
            in {"token", "accept", "content-type", "last-event-id", "user-agent", "origin"}
            or key.lower().startswith("mcp-")
        }
        connection = HTTPConnection(*UPSTREAM, timeout=None if self.command == "GET" else 120)
        started = False
        try:
            connection.request(self.command, "/v1/mcp", body=body, headers=headers)
            upstream = connection.getresponse()
            self.send_response_only(upstream.status, upstream.reason)
            for key, value in upstream.getheaders():
                if key.lower() not in {"connection", "transfer-encoding", "keep-alive", "trailer"}:
                    self.send_header(key, value)
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            started = True
            content_type = upstream.getheader("Content-Type", "").split(";")[0].strip().lower()
            if content_type == "text/event-stream":
                self.relay_events(upstream, request)
            else:
                payload = upstream.read()
                if request and payload:
                    trace_response(self.server.events, request, payload, upstream.status)
                self.wfile.write(payload)
        except (HTTPException, OSError):
            if not started:
                self.send_error(502, "Local Data API unavailable")
        finally:
            connection.close()

    def relay_events(self, upstream, request):
        # Preserve the upstream byte stream, including comments and heartbeats.
        data_lines = []
        for line in upstream:
            if request:
                field = line.rstrip(b"\r\n")
                if field.startswith(b"data:"):
                    value = field[5:]
                    data_lines.append(value[1:] if value.startswith(b" ") else value)
                elif not field and data_lines:
                    trace_response(
                        self.server.events, request, b"\n".join(data_lines), upstream.status
                    )
                    data_lines.clear()
            self.wfile.write(line)
            self.wfile.flush()

    do_POST = forward
    do_GET = forward
    do_DELETE = forward


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=Path, required=True)
    parser.add_argument("--port", type=int, default=18183)
    args = parser.parse_args()
    args.events.touch(exist_ok=True)
    with ThreadingHTTPServer(("127.0.0.1", args.port), TraceHandler) as server:
        server.events = args.events
        print(
            f"Listening on 127.0.0.1:{server.server_port} for builder and worker MCP calls.",
            flush=True,
        )
        server.serve_forever()


if __name__ == "__main__":
    main()
