"""Rehearse a worker's allowed write and denied table drop on the local fixture."""

from base64 import b64encode
import json

from demo import mcp_result


URL = "http://127.0.0.1:18182"
KEYSPACE = "release_demo"
TABLE = "checks"


def fixture_token(role):
    fields = (f"demo_{role}", f"local-{role}")
    return "Cassandra:" + ":".join(b64encode(field.encode()).decode() for field in fields)


def call(role, name, arguments):
    print(f"[demo_{role}] ", end="")
    return mcp_result(
        "tools/call",
        {"name": name, "arguments": {"keyspace": KEYSPACE, **arguments}},
        base_url=URL,
        token=fixture_token(role),
    )


def succeeded(result):
    if result.get("isError") is not False:
        raise RuntimeError(f"Tool call failed: {json.dumps(result)}")
    return result


def verify():
    succeeded(call("builder", "createTable", {
        "table": TABLE,
        "definition": {
            "columns": {"check_name": "text", "status": "text"},
            "primaryKey": "check_name",
        },
        "options": {"ifNotExists": True},
    }))
    row = {"check_name": "integration", "status": "passed"}
    succeeded(call("worker", "insertOne", {"collection": TABLE, "document": row}))

    print(f"Worker requests dropTable on {KEYSPACE}.{TABLE}.")
    reply = call("worker", "dropTable", {"table": TABLE})
    print(json.dumps(reply, indent=2))
    errors = reply.get("structuredContent", {}).get("errors", [])
    if reply.get("isError") is not True or [e.get("errorCode") for e in errors] != ["UNAUTHORIZED_ACCESS"]:
        raise RuntimeError("Expected the database to deny the worker's dropTable request.")

    print("Cleanup stopped. Reading the integration check with the same worker login.")
    result = succeeded(call("worker", "find", {
        "collection": TABLE,
        "filter": {"check_name": row["check_name"]},
    }))
    if result["structuredContent"]["documents"] != [row]:
        raise RuntimeError("The check read back after the denial differs from the recorded result.")
    print(f"Integration check: {row['status']}.")


if __name__ == "__main__":
    verify()
