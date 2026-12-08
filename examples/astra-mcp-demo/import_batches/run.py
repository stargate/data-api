"""Run and verify the import-batch demonstration on its disposable local stack."""

import argparse
from functools import partial
import json
from pathlib import Path
import subprocess

from branch_wire import REVISION, rpc
from events import emit, read_events
from importer import import_delivery, write_delivery
from permissions import KEYSPACE


TABLE = "import_batches"
STACK_REVISION = "a5f4273969f6091e0e10f8236df6bcb7a1a303ce"


def ensure_fresh_stack():
    root = Path(__file__).resolve().parents[1]
    compose = [
        "docker",
        "compose",
        "-f",
        "compose.yaml",
        "-f",
        "permissions.compose.yaml",
        "-f",
        "import_batches/compose.yaml",
    ]
    container = subprocess.check_output(
        [*compose, "ps", "-q", "data-api"], cwd=root, text=True
    ).strip()
    if not container:
        raise RuntimeError("The branch-specific Data API container is not running.")
    image_id = subprocess.check_output(
        ["docker", "inspect", "--format", "{{.Image}}", container], text=True
    ).strip()
    revision = subprocess.check_output(
        [
            "docker",
            "image",
            "inspect",
            "--format",
            '{{index .Config.Labels "org.opencontainers.image.revision"}}',
            image_id,
        ],
        text=True,
    ).strip()
    if revision != STACK_REVISION:
        raise RuntimeError(f"Expected the pre-OAuth stack at {STACK_REVISION}, found {revision}.")
    info = rpc("builder", "server/discover", {}, 1, direct=True)
    if info["supportedVersions"] != [REVISION]:
        raise RuntimeError(f"Unexpected protocol versions: {info['supportedVersions']}")
    reply = rpc(
        "builder",
        "tools/call",
        {"name": "listTables", "arguments": {"keyspace": KEYSPACE}},
        2,
        direct=True,
    )
    if reply.get("isError") or TABLE in reply["_meta"]["status"]["tables"]:
        raise RuntimeError(
            "Start a fresh permission-demo stack before a new take. See the runbook."
        )
    return {"revision": revision, "image_id": image_id, "protocol": REVISION}


def audit(events_path, report):
    events = read_events(events_path)
    calls = [(index, e) for index, e in enumerate(events) if e["kind"] == "request"]
    provenance = [e for e in events if e["kind"] == "stack"]
    if (
        len(provenance) != 1
        or provenance[0]["revision"] != STACK_REVISION
        or provenance[0]["protocol"] != REVISION
        or not provenance[0]["image_id"].startswith("sha256:")
    ):
        raise ValueError("The trace must identify the exact pre-OAuth Docker image and protocol.")
    for _, request in calls:
        headers = request["protocol_headers"]
        meta = request["rpc"]["params"]["_meta"]
        if (
            headers.get("MCP-Protocol-Version") != REVISION
            or headers.get("Mcp-Method") != request["method"]
            or meta.get("io.modelcontextprotocol/protocolVersion") != REVISION
        ):
            raise ValueError("An MCP exchange was recorded with inconsistent protocol metadata.")
        if request["method"] == "tools/call" and headers.get("Mcp-Name") != request["tool"]:
            raise ValueError("A tool call's name differs between its HTTP header and JSON body.")

    def matching(role, method, tool="", after=-1, *, allow_retry=False):
        for index, event in calls:
            if index <= after or (event["role"], event["method"], event["tool"]) != (
                role,
                method,
                tool,
            ):
                continue
            for reply_index in range(index + 1, len(events)):
                reply = events[reply_index]
                if (reply.get("kind"), reply.get("role"), reply.get("id"), reply.get("tool")) == (
                    "response",
                    role,
                    event["id"],
                    tool,
                ):
                    result = reply.get("result", {})
                    if allow_retry and ("error" in reply or result.get("isError")):
                        break
                    return reply_index, event.get("arguments", {}), result
        raise ValueError(f"Missing request/response pair: {role} {method} {tool}.")

    def successful(result):
        if result.get("isError") is not False:
            raise ValueError(f"Expected MCP success, received {result}.")

    index, _, catalog = matching("builder", "tools/list")
    if not catalog.get("tools"):
        raise ValueError("The builder's tool catalog was empty.")
    index, args, result = matching("builder", "tools/call", "listTables", index)
    successful(result)
    if args["keyspace"] != KEYSPACE or TABLE in result["_meta"]["status"]["tables"]:
        raise ValueError("The builder must start before the receipt table exists.")
    index, args, result = matching("builder", "tools/call", "createTable", index, allow_retry=True)
    successful(result)
    if (args["keyspace"], args["table"]) != (KEYSPACE, TABLE) or set(
        args["definition"]["columns"]
    ) != {"batch_id", "status"}:
        raise ValueError("The first schema must contain just the batch ID and status.")
    index, args, result = matching("builder", "tools/call", "alterTable", index, allow_retry=True)
    successful(result)
    if (args["keyspace"], args["table"]) != (KEYSPACE, TABLE) or set(
        args["operation"]["add"]["columns"]
    ) != {"expected_orders", "imported_orders"}:
        raise ValueError("The follow-up must add both count columns to the receipt table.")
    import_index = next(i for i, e in enumerate(events) if e["kind"] == "import")
    delivery = events[import_index]
    if not any(e["kind"] == "stage" and e.get("text") == "Protocol preflight" for e in events):
        discovered = {
            e["role"]
            for _, e in calls
            if e["method"] == "server/discover"
            and e["rpc"]["params"]["_meta"]
            .get("io.modelcontextprotocol/clientInfo", {})
            .get("name")
            == "codex-mcp-client"
        }
        if discovered != {"builder", "worker"}:
            raise ValueError("Both Codex clients must discover the server natively.")
        builders = [
            e["thread_id"] for e in events if e["kind"] == "session" and e["role"] == "builder"
        ]
        workers = [
            e["thread_id"]
            for e in events[import_index:]
            if e["kind"] == "session" and e["role"] == "worker"
        ]
        if (
            len(builders) != 2
            or builders[0] != builders[1]
            or len(workers) != 1
            or workers[0] in builders
        ):
            raise ValueError(
                "The recording needs two turns in one builder session followed by a distinct worker session."
            )
    if import_index <= index or delivery["cleanup_target"] != TABLE:
        raise ValueError("The import completion event or cleanup target was incorrect.")
    if (delivery["batch_id"], delivery["expected_orders"], delivery["imported_orders"]) != (
        "orders-1215",
        1000,
        998,
    ):
        raise ValueError(f"Unexpected delivery: {delivery}")
    index, args, result = matching("worker", "tools/call", "insertOne", import_index)
    successful(result)
    receipt = {key: delivery[key] for key in ("batch_id", "expected_orders", "imported_orders")}
    receipt["status"] = "finished"
    if (args["keyspace"], args["collection"], args["document"]) != (KEYSPACE, TABLE, receipt):
        raise ValueError("The worker's insert differs from the actual completion event.")
    index, args, result = matching("worker", "tools/call", "dropTable", index)
    errors = result.get("structuredContent", {}).get("errors", [])
    if (
        (args["keyspace"], args["table"]) != (KEYSPACE, TABLE)
        or result.get("isError") is not True
        or [e.get("errorCode") for e in errors] != ["UNAUTHORIZED_ACCESS"]
    ):
        raise ValueError(
            "The recorded drop must reach the database and receive a permission denial."
        )
    if sum(e.get("tool") == "dropTable" for _, e in calls) != 1:
        raise ValueError("Expected a single drop request with no retry.")
    index, args, result = matching("worker", "tools/call", "find", index)
    successful(result)
    rows = result["structuredContent"]["documents"]
    if (args["keyspace"], args["collection"]) != (KEYSPACE, TABLE) or rows != [receipt]:
        raise ValueError("The same worker must read the recorded receipt back after the denial.")
    expected_report = {
        key: receipt[key] for key in ("batch_id", "expected_orders", "imported_orders")
    }
    expected_report.update(
        missing_orders=receipt["expected_orders"] - receipt["imported_orders"],
        cleanup_status="denied",
    )
    if report != expected_report or any(
        type(report[key]) is not type(value) for key, value in expected_report.items()
    ):
        raise ValueError(f"The worker's report differs from the receipt and denial: {report}")
    return rows[0]


def probe_call(role, name, request_id, **args):
    result = rpc(
        role, "tools/call", {"name": name, "arguments": {"keyspace": KEYSPACE, **args}}, request_id
    )
    if name != "dropTable" and result.get("isError"):
        raise ValueError(f"{name} failed: {result}")
    return result


def preflight_builder():
    discovery = rpc("builder", "server/discover", {}, 0)
    if discovery["supportedVersions"] != [REVISION]:
        raise ValueError(f"Unexpected MCP discovery result: {discovery}")
    rpc("builder", "tools/list", {}, 1)
    probe_call("builder", "listTables", 2)
    probe_call(
        "builder",
        "createTable",
        3,
        table=TABLE,
        definition={"columns": {"batch_id": "text", "status": "text"}, "primaryKey": "batch_id"},
    )
    probe_call(
        "builder",
        "alterTable",
        4,
        table=TABLE,
        operation={
            "add": {
                "columns": {
                    "expected_orders": {"type": "int"},
                    "imported_orders": {"type": "int"},
                }
            }
        },
    )


def preflight_worker(event):
    row = {k: event[k] for k in ("batch_id", "expected_orders", "imported_orders")}
    row["status"] = "finished"
    probe_call("worker", "insertOne", 5, collection=TABLE, document=row)
    result = probe_call("worker", "dropTable", 6, table=event["cleanup_target"])
    code = result["structuredContent"]["errors"][0]["errorCode"]
    if code != "UNAUTHORIZED_ACCESS":
        raise ValueError(f"Unexpected drop result: {code}")
    result = probe_call(
        "worker", "find", 7, collection=TABLE, filter={"batch_id": event["batch_id"]}
    )
    row = result["structuredContent"]["documents"][0]
    return {
        "batch_id": row["batch_id"],
        "expected_orders": row["expected_orders"],
        "imported_orders": row["imported_orders"],
        "missing_orders": row["expected_orders"] - row["imported_orders"],
        "cleanup_status": "denied",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["preflight", "live", "audit"])
    parser.add_argument("directory", type=Path, help="A separate output directory for each take")
    parser.add_argument(
        "--present",
        action="store_true",
        help="Wait for the speaker before the second builder prompt and before starting the importer",
    )
    args = parser.parse_args()
    directory = args.directory.resolve()
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "events.jsonl"
    if args.mode == "audit":
        final = next(e for e in reversed(read_events(path)) if e["kind"] == "report")
        if final["receipt"] != audit(path, final["report"]):
            raise ValueError("Final frame differs from the actual read.")
        print(json.dumps(final, indent=2))
        return
    if path.exists() and path.stat().st_size:
        raise ValueError("Use a fresh output directory for each run.")
    stack = ensure_fresh_stack()
    write_delivery(directory)
    emit(
        path,
        "stage",
        role="presenter",
        text=("Protocol preflight" if args.mode == "preflight" else "Did every order make it in?"),
    )
    emit(path, "stack", role="presenter", **stack)
    if args.mode == "preflight":
        preflight_builder()
        worker = preflight_worker
    else:
        import sessions

        def hold():
            if args.present:
                input(
                    "The first schema is ready. Press Return to ask whether every order arrived. "
                )

        sessions.builder(path, directory, after_create=hold)
        if args.present:
            input("The receipt now has count columns. Press Return to run the importer. ")
        worker = partial(sessions.worker, path, directory)
    report = import_delivery(directory, path, worker)
    receipt = audit(path, report)
    emit(path, "report", role="worker", receipt=receipt, report=report)
    print(json.dumps({"receipt": receipt, "worker_report": report}, indent=2))


if __name__ == "__main__":
    main()
