# Astra Data API and MCP demos

For the live Codex presentation, see [Did every order make it in?](import_batches/RUNBOOK.md). A builder creates the receipt table, an importer loads a batch, and a second Codex session processes the completion event under its own database role. The runbook includes the local setup, speaker notes, and captioned recording command.

## Pagination demos

Both demos read the same fictional New Zealand users from `astra_mcp_demo.users`. Expect three pages with IDs **1–2**, **3–4**, and **5**. The first two pages return a continuation cursor. The last page ends the query.

## Run both demos

From this directory, with Docker Compose and Python 3.9 or newer:

```sh
docker compose up -d --wait --wait-timeout 150
python3 demo.py verify
```

Compose runs a pinned Data API release and disposable Cassandra on your machine. The Data API listens on `127.0.0.1:18181`. The runner creates and seeds the table, verifies pagination over REST, then discovers the MCP tools and verifies the same query over MCP. No Astra account or Java build is needed.

## 1. Show the Data API cursor

```sh
python3 demo.py rest --interactive
```

The first `find` filters on `country = NZ`. Type `y` to request the next page. Each continuation sends the previous response's `data.nextPageState` as `find.options.pageState` with the same filter and projection.

## 2. Discover MCP tools, write a skill, and run it in a fresh chat

Run this command from the demo directory to open a Codex CLI chat with the local MCP connection. It exposes just the two tools used in the walkthrough.

```sh
codex -c 'mcp_servers.astra_demo={url="http://127.0.0.1:18181/v1/mcp",http_headers={Token="astra-mcp-demo"},enabled_tools=["listTables","find"]}'
```

Paste this into the chat:

> Inspect the live `astra_demo` MCP tool definitions. Use their schemas to write `skills/local-table-pagination/SKILL.md` for a read-only workflow that calls `listTables` in `astra_mcp_demo` and uses `find` on `users` to return every New Zealand row. Explain how the skill carries the cursor from one call to the next and what it should do if the client hides the table list. Tell me which arguments you learned from the tool definitions.

Start a fresh chat with the same command, then paste:

> Read `skills/local-table-pagination/SKILL.md` and run it using the native `astra_demo` MCP tools. Show which tools you called, the IDs on each page, and whether a continuation remains.

The [sample skill](skills/astra-table-pagination/SKILL.md) can be used directly in the second prompt. The release reports table names in MCP `_meta`, which some clients hide from the model. The sample calls `listTables` and uses the explicitly supplied table name for `find` if needed. `python3 demo.py discover` prints the two live schemas, and `python3 demo.py mcp` shows the full sequence and confirms the table from the raw response.

When finished, run `docker compose down` to remove the demo containers and fictional data.

## Rehearse a worker's table permissions

This separate local stack runs the same images on port 18182 with Cassandra authentication and authorization enabled. Run these commands from this directory with Docker Compose 2.24.4 or newer.

```sh
docker compose -f compose.yaml -f permissions.compose.yaml up -d --wait --wait-timeout 150
docker compose -f compose.yaml -f permissions.compose.yaml exec -T cassandra cqlsh -u cassandra -p cassandra < permissions.cql
python3 -B permissions.py
```

A builder creates the `release_demo.checks` table through MCP. A worker records the integration check, then requests `dropTable` using its own login. The worker has `SELECT` and `MODIFY` in this disposable keyspace. Cassandra denies the drop. The script prints the full MCP result, checks for `UNAUTHORIZED_ACCESS`, and uses the same worker login to read the recorded result back. You can repeat the last command on the running stack.

In Data API v1.0.57, the error message prints `release_demo.null` for this keyspace-level command. The MCP request identifies the table as `checks`. The worker uses the structured error code to decide when to stop cleanup.

When finished, run `docker compose -f compose.yaml -f permissions.compose.yaml down`.
