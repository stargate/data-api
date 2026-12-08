"""Run the Data API and MCP pagination demos against the local Compose fixture."""

import argparse
from itertools import count
import json
import sys
from urllib.error import HTTPError
from urllib.request import Request, urlopen


BASE_URL = "http://127.0.0.1:18181"
TOKEN = "astra-mcp-demo"
KEYSPACE = "astra_mcp_demo"
TABLE = "users"
TABLE_PATH = f"/v1/{KEYSPACE}/{TABLE}"
NAMES = ("Aroha", "Mia", "Noah", "Pita", "Tui")
QUERY = {"filter": {"country": "NZ"}, "projection": {"user_id": 1, "name": 1}}
REQUEST_IDS = count(1)


def post(path, body, accept="application/json", *, base_url=BASE_URL, token=TOKEN):
    request = Request(
        base_url + path,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json", "Accept": accept, "Token": token},
    )
    try:
        with urlopen(request, timeout=30) as response:
            if response.headers.get_content_type() == "text/event-stream":
                data = []
                for line in response:
                    line = line.decode().rstrip("\r\n")
                    if line.startswith("data:"):
                        data.append(line.removeprefix("data:").lstrip())
                    if not line and data:
                        event = json.loads("\n".join(data))
                        if event.get("id") == body["id"]:
                            return event
                        data.clear()
                raise RuntimeError(f"No response to MCP request {body['id']}.")
            return json.load(response)
    except HTTPError as error:
        raise RuntimeError(f"HTTP {error.code} from {path}: {error.read().decode()}") from error


def rest(path, command, arguments):
    result = post(path, {command: arguments})
    if result.get("errors"):
        raise RuntimeError(f"Data API {command}: {result['errors']}")
    return result


def seed():
    keyspaces = rest("/v1", "findKeyspaces", {})["status"]["keyspaces"]
    if KEYSPACE not in keyspaces:
        rest(
            "/v1",
            "createKeyspace",
            {
                "name": KEYSPACE,
                "options": {"replication": {"class": "NetworkTopologyStrategy", "datacenter1": 1}},
            },
        )
    rest(
        f"/v1/{KEYSPACE}",
        "createTable",
        {
            "name": TABLE,
            "definition": {
                "columns": {"country": "text", "user_id": "int", "name": "text"},
                "primaryKey": {"partitionBy": ["country"], "partitionSort": {"user_id": 1}},
            },
            "options": {"ifNotExists": True},
        },
    )
    documents = [
        {"country": "NZ", "user_id": user_id, "name": name}
        for user_id, name in enumerate(NAMES, 1)
    ]
    documents.append({"country": "US", "user_id": 1, "name": "Alex"})
    rest(TABLE_PATH, "insertMany", {"documents": documents})
    print(f"Seeded {KEYSPACE}.{TABLE} with {len(documents)} fictional rows.")


def mcp_result(method, arguments, *, base_url=BASE_URL, token=TOKEN):
    request_id = next(REQUEST_IDS)
    name = f" {arguments['name']}" if method == "tools/call" else ""
    print(f"MCP {method}{name}")
    reply = post(
        "/v1/mcp",
        {"jsonrpc": "2.0", "id": request_id, "method": method, "params": arguments},
        "application/json, text/event-stream",
        base_url=base_url,
        token=token,
    )
    if reply.get("id") != request_id or "error" in reply:
        raise RuntimeError(f"MCP {method} failed: {reply}")
    return reply["result"]


def mcp(method, arguments):
    result = mcp_result(method, arguments)
    if result.get("isError"):
        raise RuntimeError(f"MCP {method} failed: {result}")
    return result


def discover():
    tools = {}
    cursors = set()
    arguments = {}
    while True:
        page = mcp("tools/list", arguments)
        tools.update((entry["name"], entry) for entry in page["tools"])
        cursor = page.get("nextCursor")
        if not cursor:
            break
        if cursor in cursors:
            raise RuntimeError("MCP repeated a tool-list cursor.")
        cursors.add(cursor)
        arguments = {"cursor": cursor}

    expected = {
        "listTables": {"keyspace"},
        "find": {"keyspace", "collection", "filter", "projection", "options"},
    }
    for name, fields in expected.items():
        tool = tools.get(name)
        if tool is None or not fields.issubset(tool["inputSchema"]["properties"]):
            raise RuntimeError(f"The live MCP catalog lacks the expected {name} arguments.")
    print(f"Discovered {len(tools)} tools. Selected {', '.join(expected)}.")
    return [tools[name] for name in expected]


def show_pages(read_page, *, interactive=False):
    page_state = None
    cursors = set()
    rows = []
    page_sizes = (2, 2, 1)
    for number, expected_size in enumerate(page_sizes, 1):
        arguments = dict(QUERY)
        if page_state:
            arguments["options"] = {"pageState": page_state}
            print(f"Request page {number} with the previous cursor in options.pageState.")
        page = read_page(arguments)
        documents = page["documents"]
        page_state = page.get("nextPageState")
        print(f"Page {number} IDs: {', '.join(str(row['user_id']) for row in documents)}")
        print(f"  nextPageState: {'present' if page_state else '(none)'}")
        if len(documents) != expected_size or bool(page_state) != (number < len(page_sizes)):
            raise RuntimeError(f"Unexpected page {number}. Check the fixture and configured page size.")
        if page_state:
            if page_state in cursors:
                raise RuntimeError(f"The database repeated a cursor on page {number}.")
            cursors.add(page_state)
        rows.extend(documents)

        if interactive and page_state:
            if input("Fetch the next page? [y/N] ").strip().lower() not in {"y", "yes"}:
                print("Stopped with another page available.")
                return

    expected = [{"user_id": user_id, "name": name} for user_id, name in enumerate(NAMES, 1)]
    if rows != expected:
        raise RuntimeError(f"Expected five New Zealand rows in order. Got {rows}.")
    print("Verified page sizes 2/2/1, IDs 1–5 in order, and no final cursor.")


def run_rest(interactive=False):
    print(f"\nData API: POST {TABLE_PATH} with find")
    show_pages(lambda arguments: rest(TABLE_PATH, "find", arguments)["data"], interactive=interactive)


def run_mcp():
    print("\nMCP: discover and compose a read-only workflow")
    list_tables, find = discover()
    tables = mcp("tools/call", {"name": list_tables["name"], "arguments": {"keyspace": KEYSPACE}})
    if TABLE not in tables["_meta"]["status"]["tables"]:
        raise RuntimeError(f"Table {KEYSPACE}.{TABLE} is missing. Run seed first.")
    print(f"Confirmed {KEYSPACE}.{TABLE} through listTables.")

    def read_page(arguments):
        return mcp(
            "tools/call",
            {"name": find["name"], "arguments": {"keyspace": KEYSPACE, "collection": TABLE, **arguments}},
        )["structuredContent"]

    show_pages(read_page)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("verify", "seed", "rest", "discover", "mcp"))
    parser.add_argument("--interactive", action="store_true", help="Ask before fetching another REST page")
    args = parser.parse_args()
    if args.interactive and args.mode != "rest":
        parser.error("--interactive requires rest mode")

    try:
        if args.mode == "verify":
            seed()
            run_rest()
            run_mcp()
        elif args.mode == "rest":
            run_rest(args.interactive)
        elif args.mode == "discover":
            for tool in discover():
                print(json.dumps({"name": tool["name"], "inputSchema": tool["inputSchema"]}, indent=2))
        else:
            {"seed": seed, "mcp": run_mcp}[args.mode]()
    except EOFError:
        print("\nStopped with another page available.")
    except (OSError, KeyError, ValueError, RuntimeError) as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
