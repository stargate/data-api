---
name: astra-table-pagination
description: Discover the local Astra Data API MCP tools and run a read-only table query through all server pages.
---

# Paginate a table through Astra Data API MCP

Use the `astra_demo` MCP connection to read the fictional New Zealand users in `astra_mcp_demo.users`.

1. Inspect the live input schemas for `listTables` and `find`. Call `listTables` with `keyspace: astra_mcp_demo`. Confirm `users` from `_meta.status.tables` when visible. If the client hides that field, report that and use the supplied table name.
2. Call `find` with `keyspace: astra_mcp_demo`, `collection: users`, `filter: {"country": "NZ"}`, and `projection: {"user_id": 1, "name": 1}`. The `collection` argument also accepts a table name. Omit `options.pageState` on the first call.
3. Read `documents` and `nextPageState` from the structured result. Keep the query arguments fixed and pass the latest cursor unchanged in `options.pageState`. Stop when there is no cursor or a tool call fails. Treat a repeated cursor as an error.
4. Report the tool calls, the IDs on each page, and whether another page remains. Expect IDs `1, 2`, then `3, 4`, then `5` with no final cursor.
