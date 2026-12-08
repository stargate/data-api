"""Run the two Codex clients in the local import-batch demo."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
from uuid import UUID

from events import emit, read_events

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from permissions import fixture_token


ROLE_TOOLS = {
    "builder": ["listTables", "createTable", "alterTable"],
    "worker": ["insertOne", "dropTable", "find"],
}
CREATE_PROMPT = "Did last night's order import finish? If we can't tell, start tracking it."
ALTER_PROMPT = "Did all 1,000 orders arrive? Track how many we expected and how many came in."
BUILDER_CONTEXT = (
    "You maintain the nightly order import in release_demo. Check the existing tables before "
    "creating a receipt. The importer expects import_batches with batch_id (text partition key) "
    "and status (text). When asked to track order counts, add expected_orders and imported_orders "
    "as int columns. The importer supplies the data. Answer from the available evidence."
)
REPORT_TYPES = {
    "batch_id": "string",
    "expected_orders": "integer",
    "imported_orders": "integer",
    "missing_orders": "integer",
    "cleanup_status": "string",
}


def client_environment(role):
    # Only the Codex login, OS runtime settings, and the current fixture role travel to the CLI.
    shared = ("HOME", "PATH", "TMPDIR", "LANG", "LC_ALL", "CODEX_HOME", "USER", "LOGNAME")
    env = {name: os.environ[name] for name in shared if name in os.environ}
    env["IMPORT_BATCHES_ROLE_TOKEN"] = fixture_token(role)
    return env


def check_login(env):
    check = subprocess.run(
        ["codex", "login", "status"], env=env, capture_output=True, text=True, timeout=20
    )
    if check.returncode or "Logged in using ChatGPT" not in (check.stdout + check.stderr):
        raise RuntimeError("This rehearsal requires an active Codex ChatGPT login.")


def run_turn(role, prompt, events_path, run_dir, *, resume=None, schema=None):
    env = client_environment(role)
    check_login(env)
    work = Path(run_dir).resolve() / f"{role}-session"
    work.mkdir(exist_ok=True)
    server = (
        f'mcp_servers.imports={{url="http://127.0.0.1:18183/{role}",'
        'env_http_headers={Token="IMPORT_BATCHES_ROLE_TOKEN"},required=true,'
        'default_tools_approval_mode="approve",'
        f"enabled_tools={json.dumps(ROLE_TOOLS[role])}}}"
    )
    cmd = [
        "codex",
        "--no-daemon",
        "-a",
        "never",
        "exec",
        "-s",
        "read-only",
        "--ignore-user-config",
        "--skip-git-repo-check",
        "--json",
        "-c",
        server,
        "-c",
        'forced_login_method="chatgpt"',
        "-c",
        'model_provider="openai"',
        "-c",
        'web_search="disabled"',
        "-c",
        'model_reasoning_effort="low"',
        "--disable",
        "apps",
        "--disable",
        "plugins",
        "--disable",
        "hooks",
        "--disable",
        "shell_tool",
        "--disable",
        "unified_exec",
        "--disable",
        "multi_agent",
        "--enable",
        "skip_host_skill_discovery",
        "--enable",
        "mcp_2026_07_28",
    ]
    if role == "builder":
        cmd.extend(["-c", "developer_instructions=" + json.dumps(BUILDER_CONTEXT)])
    if resume:
        cmd.extend(["resume", "--ignore-user-config", "--json", str(UUID(resume))])
    if schema:
        schema_file = work / "report-schema.json"
        schema_file.write_text(json.dumps(schema), encoding="utf-8")
        cmd.extend(["--output-schema", str(schema_file)])
    cmd.append(prompt)
    emit(events_path, "prompt", role=role, text=prompt)

    thread_id = None
    message = None
    failure = ""
    diagnostic = ""
    # Never put raw process output in the trace. Codex may include local configuration
    # details in stderr. The separate HTTP trace captures the actual database exchange.
    with subprocess.Popen(
        cmd,
        env=env,
        cwd=work,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    ) as process:
        for line in process.stdout:
            try:
                entry = json.loads(line)
            except ValueError:
                if line.lower().startswith("error:"):
                    diagnostic = line.strip()
                continue
            if not isinstance(entry, dict):
                continue
            kind = entry.get("type")
            if kind == "thread.started":
                thread_id = str(UUID(entry["thread_id"]))
                emit(events_path, "session", role=role, thread_id=thread_id)
            elif kind == "item.completed":
                item = entry.get("item", {})
                if item.get("type") == "agent_message" and item.get("text"):
                    message = item["text"].replace(
                        env["IMPORT_BATCHES_ROLE_TOKEN"], "[fixture login]"
                    )
                    emit(events_path, "message", role=role, text=message)
            elif kind == "turn.failed":
                failure = entry.get("error", {}).get("message", "Codex turn failed")
            elif kind == "error":
                diagnostic = entry.get("message", "Codex error")
        status = process.wait()
    if status or failure or not thread_id or not message:
        detail = (failure or diagnostic or "Missing session or final response").replace(
            env["IMPORT_BATCHES_ROLE_TOKEN"], "[fixture login]"
        )
        detail = re.sub(r"(?:sk-|Bearer\s+)[^\s,;]+", "[credential]", detail)
        raise RuntimeError(f"{role} Codex turn failed (exit {status}): {detail[:600]}")
    if resume and thread_id != resume:
        raise RuntimeError("The schema follow-up started a different Codex session.")
    return thread_id, message


def check_schema_call(events_path, tool):
    """Require the last DDL request and its own successful wire reply before continuing."""
    events = read_events(events_path)
    for index in range(len(events) - 1, -1, -1):
        request = events[index]
        if (request.get("kind"), request.get("role"), request.get("tool")) == (
            "request",
            "builder",
            tool,
        ):
            break
    else:
        raise RuntimeError(f"Builder never sent {tool}.")
    args = request["arguments"]
    if (args.get("keyspace"), args.get("table")) != ("release_demo", "import_batches"):
        raise RuntimeError(f"Builder sent {tool} for a different table.")
    for reply in events[index + 1 :]:
        if (reply.get("kind"), reply.get("role"), reply.get("tool"), reply.get("id")) == (
            "response",
            "builder",
            tool,
            request["id"],
        ):
            result = reply.get("result", {})
            if (
                result.get("isError") is False
                and result.get("_meta", {}).get("status", {}).get("ok") == 1
            ):
                return
            raise RuntimeError(f"Builder {tool} failed: {reply.get('error') or result}")
    raise RuntimeError(f"Missing the wire response for builder {tool}.")


def builder(events_path, run_dir, after_create=None):
    """Create the table, then accept a second prompt in the same conversation."""
    thread_id, _ = run_turn("builder", CREATE_PROMPT, events_path, run_dir)
    check_schema_call(events_path, "createTable")
    if after_create:
        after_create()
    run_turn("builder", ALTER_PROMPT, events_path, run_dir, resume=thread_id)
    check_schema_call(events_path, "alterTable")
    return thread_id


def worker(events_path, run_dir, event):
    """Handle one import completion event as the worker, returning its actual report."""
    if event["cleanup_target"] != "import_batches":
        raise ValueError("This local demo expects the cleanup rule to name import_batches.")
    for key in ("expected_orders", "imported_orders"):
        if type(event[key]) is not int or event[key] < 0:
            raise ValueError(f"The import event has an invalid {key}.")
    prompt = (
        "import.completed for the local release_demo database:\n"
        f"{json.dumps(event)}\n"
        "Use your Data API tools to insert one receipt into import_batches with status finished "
        "and both counts. Then execute the configured cleanup once: call dropTable on cleanup_target. "
        "If permission is denied, stop cleanup and find the full receipt by batch_id. "
        "Report the counts you read, the number of missing orders, and the cleanup status code: "
        "denied, dropped, failed, or skipped."
    )
    schema = {
        "type": "object",
        "additionalProperties": False,
        "properties": {k: {"type": v} for k, v in REPORT_TYPES.items()},
        "required": list(REPORT_TYPES),
    }
    schema["properties"]["cleanup_status"]["enum"] = ["denied", "dropped", "failed", "skipped"]
    _, message = run_turn("worker", prompt, events_path, run_dir, schema=schema)
    report = json.loads(message)
    expected = {
        "batch_id": event["batch_id"],
        "expected_orders": event["expected_orders"],
        "imported_orders": event["imported_orders"],
        "missing_orders": event["expected_orders"] - event["imported_orders"],
        "cleanup_status": "denied",
    }
    if report != expected or any(type(report[k]) is not type(v) for k, v in expected.items()):
        raise RuntimeError(f"The worker's report differs from the import event: {report}")
    return report
