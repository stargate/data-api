# MCP tools

The Data API exposes commands as MCP tools over Streamable HTTP. Use `tools/list` to discover their input schemas. The [tool behavior guide](mcp-tool-behavior-hints.md) explains the catalog hints and retry behavior.

## Endpoint and requests

The default endpoint is `/v1/mcp`. It follows the HTTP and MCP root paths described in the [configuration guide](../CONFIGURATION.md#mcp-logging). The server derives the MCP authentication paths from that configuration.

Tool execution is disabled by default. Enable it with `stargate.feature.flags.mcp=true`, or send `Feature-Flag-mcp` with value `true` when the server has no configured override. This flag does not grant database permissions.

The server accepts protocol versions `2026-07-28`, `2025-11-25`, and `2025-06-18`. With `2026-07-28`, clients call tools without initialization or a session ID, and each request carries its own protocol metadata. Clients on the older versions start with `initialize` and receive a session ID. Any instance can answer their later requests, even one that does not know the session, so no sticky routing is needed. An idle session is dropped after about a minute, and the client can carry on without it. Those requests still need the `MCP-Protocol-Version` header. The HTTP+SSE transport from `2024-11-05` is not supported.

Most tests use `2026-07-28`. [McpHttpTestSupport](../src/test/java/io/stargate/sgv2/jsonapi/api/v1/mcp/McpHttpTestSupport.java) defines the tested headers and JSON-RPC envelope.

The existing Data API `Token` and `X-Cassandra-Token` headers remain supported on ordinary REST endpoints when header authentication is enabled. MCP retains that behavior until OAuth mode is enabled. Missing credentials return HTTP 401 before tool execution. These tests do not establish compatibility with every MCP client or protocol revision.

## OAuth authentication

OAuth mode is disabled by default. Enabling it makes the MCP transport accept only Bearer access tokens and leaves ordinary REST authentication unchanged. Configure the public MCP origin, authorization server, and JWT trust settings. For the default endpoint:

```properties
stargate.auth.bearer.enabled=true
stargate.feature.flags.mcp=true
stargate.mcp.auth.public-base-url=https://api.example.com
stargate.mcp.auth.server-url=https://auth.example.com
mp.jwt.verify.issuer=https://auth.example.com
mp.jwt.verify.publickey.location=https://auth.example.com/.well-known/jwks.json
mp.jwt.verify.audiences=https://api.example.com/v1/mcp
```

Use the issuer and verification key published by your authorization server. A local public-key file can replace the JWKS URL. Enabling Bearer authentication requires a build with `quarkus.smallrye-jwt.enabled=true`, an explicit issuer, and a verification key. For a fixed public URL, configure its audience at startup. Use the canonical value `Authorization` for `mp.jwt.token.header`. With MCP enabled, the token's `aud` claim must name the public MCP resource URL. The claim can be a single string or an array, and an array may also name other resources.

The public base URL contains the scheme, host, and optional port. The server derives the MCP resource path from its HTTP and MCP root configuration. For example, HTTP root `/service` and MCP root `/tools` require audience `https://api.example.com/service/tools`. If a reverse proxy exposes Data API under an external prefix such as `/api/json` and strips that prefix before forwarding `/v1/mcp`, set `stargate.mcp.auth.public-path-prefix=/api/json` so the published resource, challenge, and audience use `https://api.example.com/api/json/v1/mcp`. OAuth mode requires a dedicated MCP path beneath the HTTP root. Root-only configurations are rejected at startup because the current framework does not keep those transport routes within application authentication. Public discovery requires MCP to be enabled in server configuration. An approved browser origin can complete `OPTIONS` preflight, read the challenge, and fetch the metadata without credentials. The metadata is served at both the RFC 9728 §3.1 path-inserted URI `/.well-known/oauth-protected-resource<publicEndpointPath>` (advertised in `WWW-Authenticate`) and the fallback URI `/.well-known/oauth-protected-resource`, and is absent when Bearer authentication or MCP is disabled. Keep `quarkus.http.root-path=/` (the default) and use `stargate.mcp.auth.public-path-prefix` when behind a prefix-stripping proxy so `.well-known` remains mounted at the origin root per RFC 8615.

A deployment that serves one public host per database sets a host suffix instead of the fixed base URL. Each request host made of a single DNS label under that suffix is then its own resource.

```properties
stargate.mcp.auth.public-host-suffix=.apps.example.com
```

A request to `https://db1-us-east-2.apps.example.com/v1/mcp` receives metadata and a challenge that name that host, and its token must carry that exact URL in its `aud` claim. One token can name several databases and works on each of them. A token that does not name the requested database receives HTTP 401. The published scheme is always `https`, and a port other than 443 is kept. A request on any other host receives HTTP 401 without a challenge, and its metadata request receives HTTP 404. Set either `stargate.mcp.auth.public-base-url` or the suffix, never both. `mp.jwt.verify.audiences` is not required with a suffix, and a value set there is checked in addition to the request host. The host is the one the request arrives with, after any forwarded-host handling enabled through `quarkus.http.proxy`, so the gateway must pass the public host through unchanged.

Unauthenticated MCP requests receive HTTP 401 with an absolute `WWW-Authenticate: Bearer resource_metadata="..."` URL. Send `Authorization: Bearer <access-token>` on every subsequent stateless HTTP request, including catalog requests. The validator checks the token before tool execution. Legacy MCP headers and invalid Bearer credentials cannot fall back to legacy authentication in OAuth mode. When OAuth mode is disabled, legacy MCP authentication keeps its existing precedence. An MCP access token alone does not authenticate an ordinary REST request.

OAuth tool calls forward the verified JWT to the database. REST keeps its configured credential resolver. Embedding and reranking calls can use separately supplied provider credentials. Stored credentials that require a credential-service token are unavailable in OAuth mode.

The shared `data-api-auth` HTTP permission selects the Data API authenticator for MCP transport and ordinary `v1` routes, including under strict inclusive authentication. Keep this permission in place when adding route policies. A competing policy that selects a different authenticator can cause requests on those routes to be denied. Public resource discovery remains available without credentials.

The token’s space-separated `scope` claim controls which tools it can call. `astra:db:read` covers reads, `astra:db:write` covers reads and data changes, `astra:db:admin` covers creating and altering schema, and `astra:db:drop` covers dropping a collection, table, index, type, or keyspace. The admin scope does not include drops. Scope checks run before argument inspection; missing scope returns HTTP 403 with an `insufficient_scope` Bearer challenge naming the required scope and a JSON-RPC error naming that scope. Database permission denials (`UNAUTHORIZED_ACCESS`) return HTTP 200 as a completed tool error (`isError: true`) without `WWW-Authenticate` so Streamable HTTP clients surface the error to the model without triggering OAuth re-auth loops. Database authentication rejections (`UNAUTHENTICATED_REQUEST`, such as a revoked or expired token) return HTTP 401 with a Bearer `resource_metadata` challenge so clients refresh credentials. By default, `scopes_supported` advertises all four `astra:db:*` scopes; set `stargate.mcp.auth.scopes-supported` to override that list.

A token without a `scope` claim can list its scopes in an `scp` array instead, which is what Okta sends by default. When a token has both, only `scope` counts.

A token may also carry an `astra_auth_details` claim. The claim narrows what the scopes grant and never adds to it. The server reads the entries whose `type` is `astra_database`, such as `{"type": "astra_database", "database_id": "<database id>", "keyspaces": ["ks1", "ks2"], "actions": ["read", "write"]}`. A tool call needs one entry that covers all of it. `database_id` must name the request's database, `keyspaces` must list the keyspace the tool acts on, and `actions` must list `read`, `write`, `admin`, or `drop` as the tool requires. The `write` action also covers reads. A field that an entry leaves out sets no limit, and a token without the claim is limited by its scopes alone. Authorization details checks run before command bean validation; when no entry covers the call, the server returns HTTP 200 as a completed tool error (`isError: true`) with error code `TOKEN_AUTHORIZATION_DETAILS_DENIED` naming the failing dimension without disclosing other permitted keyspaces or databases. `tools/list` hides tools disallowed by `astra_auth_details`, and `findKeyspaces` intersects returned keyspaces with the allowed `keyspaces` union when all matching read/write entries restrict keyspaces. `createKeyspace` and `dropKeyspace` are checked against the keyspace they name.

This endpoint is an OAuth protected resource, not an authorization server. Browser login, client registration, organization/role selection, and token issuance remain outside Data API. The backend must support the agreed JWT credential contract. Successful initialization or tool discovery does not prove authorized database execution.

Local verification used DSE 6.9.21's native OIDC authentication alongside internal password authentication. It required an OIDC issuer, the MCP resource audience, `allow_token_via_password_authentication=true`, and `token_username=token`. DSE mapped an issuer-signed claim to a restricted database role. The issuer derived that claim from validated organization membership and role selection. Internal password authentication alone cannot validate these JWT credentials. Each deployment needs matching issuer, audience, and database permission configuration.

The compatibility tests inspect the HTTP-to-command boundary with a processor test double. Validate real permitted and denied database calls against the deployment's backend as well. Migration work remains tracked in [#2643](https://github.com/stargate/data-api/issues/2643).

### Reusable OAuth smoke test

With OAuth and MCP enabled, use an existing collection and a known document to test the database path. Run from the repository root with Python 3.10 or later.

```sh
python3 docs/mcp/oauth_smoke.py \
  --endpoint https://api.example.com/v1/mcp \
  --keyspace demo_readonly --collection messages \
  --filter '{"id":"welcome"}' \
  --expect-document '{"id":"welcome","value":"hello"}' \
  --denied-keyspace demo_other_org
```

The [script](mcp/oauth_smoke.py) prompts for an access token without echoing it. Automation can supply `MCP_ACCESS_TOKEN` through the environment. Obtain the token from the deployment's authorization server for the exact MCP resource audience. The script consumes that token and does not perform browser login or token issuance.

It checks the unauthenticated HTTP 401 challenge, public resource metadata, authenticated tool catalog, and exact `findOne` document. It prints the available tool names and exits nonzero on HTTP, protocol, application, or document mismatches. The optional `--denied-keyspace` repeats the read against another existing keyspace and requires an HTTP 200 tool error (`isError: true`) with `UNAUTHORIZED_ACCESS` and no `WWW-Authenticate` challenge. No write tools are called. The script uses the stateless protocol version described above and does not test older session-based clients.

Run the script's focused tests with `python3 -B -m unittest discover -s docs/mcp -p 'test_*.py' -v`.

## Results and errors

A Data API command result is sent twice, as structured content and as the same JSON in the text content. MCP clients differ in which of the two they show their model. The result holds the documents, the status, and any errors. For example, `findKeyspaces` returns `{"status": {"keyspaces": [...]}}` and `find` returns `{"documents": [...], "nextPageState": null}`. For application errors `isError` is true and the result holds `errors`. When a command partly fails, the result holds the errors and the status, such as the inserted IDs. Status is also sent in `_meta.status` for clients that already read it there. No client we tested shows `_meta` to its model.

Unknown keyspaces and collections return application errors in a completed tool result. Unexpected setup failures return a generic message. Malformed JSON, unknown methods, and unknown tools remain JSON-RPC errors. Missing required tool arguments remain framework tool errors and can contain plain text without structured content. Authentication failures retain their HTTP handling.

## Command validation

MCP applies the same command validation annotations as HTTP before schema lookup or command execution. Invalid arguments return `COMMAND_FIELD_VALUE_INVALID` as an application error. Validation rules and configurable limits remain on the shared command models.

Argument names a tool does not declare are rejected with `COMMAND_FIELD_UNKNOWN`, as HTTP rejects unknown command fields. An argument that cannot be read returns the same error code and reason as HTTP. Both are checked before the tool runs, so their `errors` JSON is in the text content and there is no structured content.

The [endpoint comparison tests](../src/test/java/io/stargate/sgv2/jsonapi/api/v1/mcp/McpCommandValidationTest.java) cover empty and oversized insert batches, invalid nested find options, and skip without sort. Valid inputs at the batch limit and omitted, null, or empty optional arguments remain accepted.

Use the schemas returned by `tools/list` for accepted arguments. The [query specification](dataapi-spec.md) describes command semantics, and the [configuration guide](../CONFIGURATION.md#operations-configuration) records configurable operation limits.

## Request isolation and tracing

Send `Feature-Flag-request-tracing` with value `true` to include diagnostic events for a command. Each call has its own request context, generated request ID, and diagnostic trace. The [overlapping-call tests](../src/test/java/io/stargate/sgv2/jsonapi/api/v1/mcp/McpLoggingTest.java) check that callbacks and returned events stay with their original call. The [subscription cancellation test](../src/test/java/io/stargate/sgv2/jsonapi/api/v1/mcp/McpResourceTest.java) checks cleanup while another command remains active.

These diagnostic events are separate from distributed tracing. The current build does not include the OpenTelemetry extension. It does not import `traceparent`, `tracestate`, or `baggage` from request `_meta` or HTTP headers into a distributed trace. Those fields do not supply authentication or the generated request IDs.

Enabling distributed tracing and defining allowed baggage keys and size limits remain tracked in [#2629](https://github.com/stargate/data-api/issues/2629).

## Diagnostics

Follow [MCP logging](../CONFIGURATION.md#mcp-logging) for request correlation, redaction, and temporary diagnostics. That section also covers custom endpoint paths and log handlers.

## Agent memory

The Data API can also serve long-term memory for agents. Memory is a separate MCP server at `/v1/mcp/memory` with only five tools. The 35 data tools stay on `/v1/mcp`. Add the memory endpoint to an MCP client as its own server. It uses the same authentication as `/v1/mcp`: the `Token` header, or `Authorization: Bearer` in OAuth mode. It also accepts the same protocol versions. Like the default endpoint, its path follows the HTTP root, so a configured root such as `/service` gives `/service/v1/mcp/memory`.

### Enable it

Memory is off by default. Enable it with `stargate.feature.flags.mcp-memory=true`, or send `Feature-Flag-mcp-memory` with value `true` when the server has no configured override. This flag alone gates the memory tools. The `mcp` flag does not enable them, and the memory flag does not enable the `/v1/mcp` tools. With OAuth, each endpoint publishes its challenge and metadata only when its own flag is enabled in server configuration: `mcp` for `/v1/mcp` and `mcp-memory` for `/v1/mcp/memory` (see [OAuth deployments](#oauth-deployments) below).

Memory needs an embedding provider, because the server embeds text for you and clients never handle vectors. Set all three keys. For Astra, using the NVIDIA model that needs no API key:

```yaml
stargate:
  jsonapi:
    mcp:
      memory:
        vectorize:
          provider: nvidia
          model-name: NV-Embed-QA
          dimension: 1024
```

The same keys can be set as `stargate.jsonapi.mcp.memory.vectorize.provider`, `.model-name` and `.dimension` or through environment variables. Leave all three unset, or set all three with non-blank names and a positive dimension; setting only a subset or invalid values stops startup. When all three are unset, the first `store_memory` in a keyspace without the table returns `MCP_MEMORY_NOT_CONFIGURED`. Changing these values later does not change a table that already exists. See the [configuration guide](../CONFIGURATION.md#mcp-agent-memory-configuration).

With OAuth, memory with a provider that needs no API key, such as the NVIDIA model above, has not been verified yet. If your provider needs a key, send it in the `x-embedding-api-key` header.

### Tools

Every tool takes an optional `keyspace`, which defaults to `default_keyspace`. Every result is returned as a JSON text block and as structured content.

| Tool | Arguments | Result |
|------|-----------|--------|
| `store_memory` | `content` (required); `namespace` (default `default`); `metadata` (string to string map, optional) | `memory_id`, `namespace`, `created_at` |
| `search_memory` | `query` (required); `namespace` (default `default`); `top_k` (default 5, 1 to 50); `metadata` (optional, a memory must contain every entry) | `memories`, most similar first |
| `list_memories` | `namespace` (default `default`); `limit` (default 20, 1 to 100) | `memories`, newest first |
| `update_memory` | `memory_id` (required); `namespace` (default `default`); `content` and/or `metadata`, at least one | `memory_id`, `namespace`, `updated_at` |
| `delete_memory` | `memory_id` (required); `namespace` (default `default`) | `deleted`, `memory_id`, `namespace` |

Each memory in `memories` has `memory_id`, `namespace`, `content`, `metadata`, `created_at` and `updated_at`. Changing `content` with `update_memory` embeds it again. The tool descriptions tell the agent to keep each memory to one short fact, under about 300 words, and to take `memory_id` and `namespace` for an update or delete from a search or list result.

`search_memory` returns results most similar first but no `score` in this version. Data API tables drop `$similarity` when the sort is a text value that the server embeds, and a separate core fix will add it.

`update_memory` and `delete_memory` read the row first, so an unknown id never creates a row. An unknown id, or an id in another namespace, returns `MCP_MEMORY_NOT_FOUND`. One narrow race remains: if another client deletes the row between that read and the write, the update's upsert can recreate it with only the updated columns.

### Namespaces

A namespace is a label that groups memories. It is not access control. Anyone who can call the endpoint for a keyspace can read and change every namespace in it. An application with many end users can put the user's id in the namespace to keep their memories apart, but it must enforce who may use which namespace itself.

All memories of a namespace live in one partition. Plan for about 10,000 memories per namespace. Past that, a partition can grow beyond the usual guideline, so split large namespaces, for example by user and topic.

### Table layout

Memories are stored in a table named `agent_memory` in the requested keyspace. Other tools and SDKs can read it with ordinary `find` commands.

| Column | Type | Notes |
|--------|------|-------|
| `namespace` | `text` | Partition key |
| `memory_id` | `uuid` | Clustering key, newest first |
| `content` | `text` | |
| `content_vector` | `vector<float, N>` | Filled from `content` by the configured embedding service |
| `metadata` | `map<text, text>` | |
| `created_at` | `timestamp` | |
| `updated_at` | `timestamp` | |

The primary key is `((namespace), memory_id)` with `memory_id` sorted descending, so `list_memories` returns the newest memories first without sorting. The server generates each id as a UUIDv7, which sorts by creation time. It is stored in a `uuid` column because the Data API cannot create `timeuuid` columns.

The table has three indexes, created in this order: an index `agent_memory_metadata` on the entries of `metadata`, a text index `agent_memory_content_text` on `content`, and a vector index `agent_memory_content_vector` on `content_vector`. The vector index is last, so a table that has it has finished setup. The text index is for a later keyword search, and the tools do not use it yet. An error creating it, for example on a database without the lexical feature, does not stop setup.

If `search_memory` finds the table without its vector index, for example because an earlier setup stopped part way, it creates any missing index in the same order and runs the search once more. A second failure is returned as is.

### Setup on first use

There is no setup tool. The first `store_memory` call in a keyspace that finds no `agent_memory` table creates the table and its indexes, then stores the memory. The other tools never create the table. Before the first store, `search_memory` and `list_memories` return no memories, and `update_memory` and `delete_memory` return `MCP_MEMORY_NOT_FOUND`. Concurrent first calls are safe on a single database node. On a multi-node cluster, schema agreement between concurrent first calls has not been verified yet. The tools never create a keyspace, so the keyspace must already exist.

Under OAuth, that first store needs a token with the `astra:db:admin` scope, because it creates a table. A token without it receives HTTP 403 with an `insufficient_scope` challenge. After setup, `astra:db:read` is enough for `search_memory` and `list_memories`, and `astra:db:write` for `store_memory`, `update_memory` and `delete_memory`. Repairing missing indexes from `search_memory` also needs `astra:db:admin`. If the database denies the token permission to create the table or an index, the call returns `MCP_MEMORY_SETUP_NOT_ALLOWED`. Repeat the call with a token that can create tables and indexes, or create the table and its indexes yourself.

If the keyspace already has a collection named `agent_memory`, or a table by that name that lacks a memory column, the tools return `MCP_MEMORY_TABLE_INCOMPATIBLE` and leave it unchanged. The check goes by column names only. A table that has the memory column names but a different primary key or column types is not detected, and the tools may fail on it with other errors.

### OAuth deployments

The memory endpoint is its own protected resource, with its own challenge and metadata. Its resource URL is the public base URL plus the endpoint path, and its metadata is served at `/.well-known/oauth-protected-resource/v1/mcp/memory`. A memory token must carry exactly that URL in its `aud` claim. A token that names only one endpoint is rejected on the other with HTTP 401, and a token that names both works on both. List each published resource in the allowed audiences:

```properties
mp.jwt.verify.audiences=https://api.example.com/v1/mcp,https://api.example.com/v1/mcp/memory
```

Publication is decided per endpoint from server configuration. The memory endpoint publishes its challenge and metadata only when `stargate.feature.flags.mcp-memory=true`, whether or not `mcp` is enabled, and `/v1/mcp` only when `stargate.feature.flags.mcp=true`. An endpoint that is not published answers unauthenticated requests with HTTP 401 and no `resource_metadata`, and its metadata path returns 404. While either endpoint is published, the server URL and a public base URL or host suffix are required. With a fixed public base URL, the server refuses to start when a published endpoint's resource is missing from `mp.jwt.verify.audiences`, and the error names the missing resource. A deployment that serves only `/v1/mcp` leaves `mcp-memory` off and needs no memory audience. With `stargate.mcp.auth.public-host-suffix`, each request host is its own resource as described above, and the memory endpoint follows the same rule at its own path.

OAuth also requires the memory endpoint to have a dedicated path below the HTTP root that differs from the `/v1/mcp` path. Outside OAuth, a memory path outside the HTTP root stops startup with an error naming `quarkus.mcp.server.memory.http.root-path`.

### Memory error codes

| Code | Meaning |
|------|---------|
| `MCP_MEMORY_FEATURE_NOT_ENABLED` | The `mcp-memory` flag is off |
| `MCP_MEMORY_NOT_CONFIGURED` | The table must be created but provider, model name or dimension is not set |
| `MCP_MEMORY_SETUP_NOT_ALLOWED` | The token cannot create the `agent_memory` table or its indexes |
| `MCP_MEMORY_TABLE_INCOMPATIBLE` | A table or collection named `agent_memory` exists but is not the memory table; it was not changed |
| `MCP_MEMORY_NOT_FOUND` | No memory with that id in that namespace |
| `MCP_MEMORY_INVALID_ARGUMENT` | An argument is blank, out of range or not a memory id |

## Common tool sets

Some agents already know a memory tool set by name. The Data API can serve three of them, each as its own MCP server on its own path: `/v1/mcp/common/mem0`, `/v1/mcp/common/supermemory` and `/v1/mcp/common/mnemoverse`. The tool names and argument names follow those products, so an agent written for one can use the matching endpoint. The storage is this database. Authentication is the same as for `/v1/mcp`: the `Token` header, or `Authorization: Bearer` in OAuth mode. Like the other endpoints, each path follows the HTTP root.

These endpoints are not the originals. Nothing is extracted, summarized or rewritten, and there are no events, no background jobs and no asynchronous writes. A write is stored as given and is searchable when the call returns. See [Differences from the originals](#differences-from-the-originals).

### Turn them on

Each framework is off until you list it. Set `stargate.jsonapi.mcp.common.frameworks` to a list of ids. The accepted ids are `mem0`, `supermemory` and `mnemoverse`. The default is an empty list.

```yaml
stargate:
  feature:
    flags:
      mcp-memory: true
  jsonapi:
    mcp:
      common:
        frameworks: mem0,supermemory,mnemoverse
```

An unknown id stops startup with an error. Write the list without spaces: an entry such as ` supermemory`, with a leading space, is an unknown id.

The endpoint of a framework that is not listed answers HTTP 404 on every path below it. The endpoints also need the `mcp-memory` feature flag, the same one that gates `/v1/mcp/memory`. With the flag off, the tools return `MCP_MEMORY_FEATURE_NOT_ENABLED`, also before the first write. They embed text with the same `stargate.jsonapi.mcp.memory.vectorize.*` settings (see [Enable it](#enable-it)). With any of the three `vectorize` settings missing, the first write returns `MCP_MEMORY_NOT_CONFIGURED`. See the [configuration guide](../CONFIGURATION.md#mcp-agent-memory-configuration).

### Keyspaces and first use

Each framework writes to its own keyspace, in a table named `memories`:

| Framework | Endpoint | Keyspace |
|-----------|----------|----------|
| Mem0 | `/v1/mcp/common/mem0` | `mcp_mem0` |
| Supermemory | `/v1/mcp/common/supermemory` | `mcp_supermemory` |
| Mnemoverse | `/v1/mcp/common/mnemoverse` | `mcp_mnemoverse` |

Each endpoint accepts the same MCP protocol versions as `/v1/mcp`. Memories are not shared between frameworks, and not with `/v1/mcp/memory`. Each endpoint only sees its own keyspace; undeclared arguments such as `keyspace` are rejected with `COMMAND_FIELD_UNKNOWN`.

Only the first write creates anything. Reads, lists and deletes never create a keyspace or a table. Before the first write they return no memories.

- On a DSE or HCD database with one node, the first write creates the keyspace, then the table and its indexes.
- On Astra, the first write returns `MCP_MEMORY_KEYSPACE_MISSING` until you create the keyspace once, in the Astra Portal, the DevOps API or the Astra CLI. Repeat the same call after that.
- On a multi-node HCD or DSE cluster, create the keyspace yourself first, with the replication you want. Do not rely on the automatic creation: it uses the Data API default, simple replication with a factor of 1.

Under OAuth, the first write needs a token with the `astra:db:admin` scope, because it creates the table and its indexes, and outside Astra the keyspace. A token without the scope receives HTTP 403 with an `insufficient_scope` challenge. After that, `astra:db:read` covers the read tools and `astra:db:write` covers the write and delete tools, as for `/v1/mcp/memory`.

### OAuth audiences

Every endpoint is its own protected resource, with its own challenge, its own metadata and its own audience. The resource URL is the public base URL plus the endpoint path, and the metadata is served at `/.well-known/oauth-protected-resource` followed by that path, for example `/.well-known/oauth-protected-resource/v1/mcp/common/mem0`. A token must carry exactly that URL in its `aud` claim. A token that does not name the endpoint is rejected with HTTP 401, and a token that names several endpoints works on each of them. List each resource you turned on:

```properties
mp.jwt.verify.audiences=https://api.example.com/v1/mcp,https://api.example.com/v1/mcp/common/mem0,https://api.example.com/v1/mcp/common/supermemory
```

These endpoints publish their challenge and metadata under the same rule as `/v1/mcp/memory`: when `stargate.feature.flags.mcp-memory=true` in server configuration, and only for the frameworks you listed. With a fixed public base URL, the server refuses to start when a published endpoint is missing from `mp.jwt.verify.audiences`. See [OAuth deployments](#oauth-deployments).

### Mem0 tools

Endpoint `/v1/mcp/common/mem0`, keyspace `mcp_mem0`. A memory belongs to a scope made of `user_id`, `agent_id`, `app_id` and `run_id`. With none of `user_id`, `agent_id` or `run_id`, a write or read uses the user `mem0-mcp`. The id arguments match exactly, so a `user_id` argument of `"*"` reads only the user named `*`. Only inside `filters` is `"*"` refused.

| Tool | What it does |
|------|--------------|
| `add_memory` | Stores `text`, and each turn in `messages` except system turns, as separate memories. Takes `user_id`, `agent_id`, `app_id`, `run_id` and `metadata`. Returns the new ids. |
| `search_memories` | Finds the memories closest in meaning to `query`, most similar first. Takes `filters`, the id arguments, `top_k` (or `limit`, 1 to 100, default 10) and `threshold`. |
| `get_memories` | Lists memories newest first, one page at a time, with a count and the next and previous page numbers. Takes `filters`, the id arguments, `page`, `page_size` (1 to 100, default 10) and `top_k`. A `top_k` below `page_size` shortens each page, but `next` still moves by `page_size`, so the memories in between are skipped. Past the last page, `previous` is still the page before the one asked for. |
| `get_memory` | Returns one memory by `memory_id`. |
| `update_memory` | Changes the text (`text` or `data`), the metadata, or both. |
| `delete_memory` | Deletes one memory by `memory_id`. |
| `delete_all_memories` | Deletes every memory that matches all the given ids. At least one id is required. |

`filters` is an object. The keys are `user_id`, `agent_id`, `app_id` and `run_id` (a value, or `{"in": [...]}`), `created_at` and `updated_at` (with `gte`, `gt`, `lte` or `lt`) and `metadata` (exact values). Keys in one object must all match. `AND` and `OR` take lists of such objects, one level deep. Any branch with none of `user_id`, `agent_id` or `run_id` defaults to `user_id` `"mem0-mcp"`.

The scope limit is 10. A branch with one value for each id is one scope. With `in` lists, a branch counts the product of its list lengths, and the branches add up. So `{"user_id": {"in": ["a", "b", "c"]}, "agent_id": {"in": ["x", "y"]}}` is 6 scopes, and an `OR` of two such branches is 12 and is refused. A scope is a combination of ids, so a long `in` list on one key reaches the limit by itself. Filters that produce more filter conditions than the server's filter-property limit (64 by default) are also refused.

These forms in `filters` return `MCP_MEMORY_ARGUMENT_NOT_SUPPORTED`, and the error names the form:

- `AND` and `OR` in the same object, or either one nested inside a branch;
- `NOT` or any key other than the ones listed above;
- an operator other than `in` on an id, or other than `gte`, `gt`, `lte` and `lt` on `created_at` and `updated_at`;
- the wildcard `"*"` on an id, a timestamp or a metadata key;
- a metadata value that is an object with an operator key: `in`, `nin`, `ne`, `gt`, `gte`, `lt`, `lte`, `contains`, `icontains` or `eq`, even when the object is meant as a plain value. Metadata matches only exact values;
- more than 10 scopes or more conditions than the server's filter-property limit.

Malformed `filters` return `MCP_MEMORY_INVALID_ARGUMENT` instead: `filters` that is not an object, an empty or non-list `AND` or `OR`, an entry that is not an object, a blank or non-text id, an empty `in` list, a bad or out-of-range timestamp, or ids or metadata that conflict with each other.

Several scopes, an `OR` in `filters` or an `in` list, run as one combined database query. The result is the same set of memories as running each scope alone. Any `user_id`, `agent_id`, `app_id` or `run_id` argument next to `filters` is added to every branch.

A metadata filter compares each value's JSON text. So an object value matches only with its keys in the same order, and `1.0` does not match `1`.

`add_memory` takes at most 100 entries in `messages`, and at most 10,000 characters in `text` and in each stored (non-system) message's `content`. `search_memories` takes at most 10,000 characters in `query`, and `update_memory` takes at most 10,000 characters in `text` or `data`. Over any of these limits, the call changes nothing and returns `MCP_MEMORY_INVALID_ARGUMENT`.

`add_memory` stores the message `role`, and the message `name` as `actor_id`, in the metadata of each memory it creates from `messages`. A memory from `text` gets the role `user`. The stored role replaces a `role` key in the caller's `metadata`, and a message `name` replaces an `actor_id` key. `update_memory` replaces the whole metadata. After an update, `role` and `actor_id` are gone unless the caller passes them again in `metadata`. An empty `metadata` object removes all metadata.

### Supermemory tools

Endpoint `/v1/mcp/common/supermemory`, keyspace `mcp_supermemory`. Memories are grouped in containers. Name one with `namespace`, or with the older name `containerTag`. The default is `default`. If both are given, they must be equal. The container name has at most 128 characters.

| Tool | What it does |
|------|--------------|
| `add_memory` | Stores `content` (up to 200,000 characters) as one memory and returns its id. |
| `search_memory` | Finds up to `limit` memories (1 to 50, default 10) in one container closest in meaning to `query`, most similar first. `searchMode` accepts `"memories"` (default) and `"hybrid"` (`"chunks"` is not supported). `passages` in the result is always empty, because only memories are stored. |
| `list_memories` | Lists a container newest first. Takes `page` and `limit` (1 to 50, default 10). Returns the memories and a `pagination` block. |
| `forget_memory` | Deletes memories by `ids` (1 to 100), or without ids deletes the closest memory whose text equals `content` after stripping surrounding whitespace. When at least one memory is deleted, the result also includes a top-level `id` matching the first deleted memory. When nothing matches `content`, it deletes nothing and returns the closest memories as candidates. |

In the `pagination` block of `list_memories`, `totalItems` counts at most 10,000 memories, and `totalPages` follows from it. A page that starts at or past 10,000 has no entries, even if the container holds more.

In `forget_memory`, an id given twice is deleted once, and the repeat is reported as `MCP_MEMORY_NOT_FOUND` in `errors`. A `content` over 200,000 characters is refused even when `ids` are given.

### Mnemoverse tools

Endpoint `/v1/mcp/common/mnemoverse`, keyspace `mcp_mnemoverse`. Memories are grouped in domains. A domain is matched exactly, has at most 100 characters, and defaults to `general` for a write.

| Tool | What it does |
|------|--------------|
| `memory_write` | Stores `content` (up to 10,000 characters) in a domain and returns its `memory_id`. `concepts` keeps up to 256 non-blank keywords (up to 200 characters each) with the memory and returns them on reads, though search does not filter by them yet. `supersedes` lists 1 to 32 ids of memories this one replaces. |
| `memory_read` | Finds the memories closest in meaning to `query`, in one domain or in all. `top_k` is 1 to 100, default 5. `order_by` is `relevance` or `recency`. `since` and `until` limit by creation time. Replaced memories are left out unless `include_history` is true. |
| `memory_list_recent` | Pages through memories newest first, in one domain or in all, with no query. `time_basis` accepts `"added"` (default). Pass the `next_cursor` of a page as `cursor` to get the next page. |

A memory named in `supersedes` stays stored. It is marked with the id of its replacement, and `memory_read` hides it unless `include_history` is true. The ids may be in any domain, not only the domain of the new memory. Ids that match no memory, or that could not be marked, are named in the result, and the new memory is stored anyway.

Listing one domain has no cap. Listing all domains sorts in memory, so it returns an error when more than 10,000 memories match. When you list all domains page by page, keep `since` and `until` the same on every page. Changing them between pages can skip memories.

### Differences from the originals

- Nothing is extracted. The text you send is the memory. `infer` on Mem0 `add_memory` is accepted and changes nothing.
- There are no events, no background processing and no asynchronous writes. A write is complete when the call returns.
- Search results carry no similarity score yet, for the same reason as `/v1/mcp/memory`. Results come back most similar first. Because there is no score, Mem0 `threshold` accepts only `0` and `0.1`.
- Some arguments exist in the original but cannot be honored here. These are Mem0 `enable_graph` (only `false`), Mem0 `threshold` (see above), Supermemory `searchMode` `"chunks"`, `cursor`, `filter` and `namespaces`, and Mnemoverse `occurred_at`, `concept`, `time_basis` `"event"`, `diversity` (only `0`) and `exclude_author`. Mem0 `filters` forms that are not supported are listed under Mem0 tools. A call that sets one to a value this endpoint cannot honor returns `MCP_MEMORY_ARGUMENT_NOT_SUPPORTED`, which names the tool and the argument.
- Every argument an endpoint accepts is declared in its tool list. A call with any other argument fails with `COMMAND_FIELD_UNKNOWN`, and the error lists the arguments the tool accepts.
- Mem0 `add_memory` stores both `text` and non-system `messages` when both are provided (unlike upstream `mem0-mcp`, which ignores `text` when `messages` is non-empty), storing `role` and `actor_id` in metadata as described above.
- Mem0 `get_memories` returns integer page numbers (or `null`) for `next` and `previous`, rather than pagination URL strings.
- Companion non-memory tools from the upstream servers are omitted (for example Mem0 `list_entities`/`delete_entities`, Supermemory `list_spaces`/`get_profile`, and Mnemoverse `memory_feedback`/`memory_history`).
- Several Mem0 scopes run as one combined query, as described above.
- Counts and lists that cross partitions stop at 10,000. Mem0 `get_memories` sorts in memory and fails when more than 10,000 memories match (even on page 1); pages starting at or past 10,000 read no rows and cap `count` at 10,000. Mem0 `delete_all_memories` deletes at most 10,000 memories per call, then returns `MCP_MEMORY_DELETE_LIMIT_REACHED` with the number deleted. Call it again with the same arguments to delete the rest. Supermemory `totalItems` follows the same cap, and Mnemoverse `memory_list_recent` across all domains fails above it.

### Common memory error codes

These add to the [Memory error codes](#memory-error-codes) above.

| Code | Meaning |
|------|---------|
| `MCP_MEMORY_KEYSPACE_MISSING` | The framework's keyspace (`mcp_mem0`, `mcp_supermemory` or `mcp_mnemoverse`) does not exist and the first write could not create it. On Astra, create it in the Portal, the DevOps API or the CLI, then repeat the call |
| `MCP_MEMORY_ARGUMENT_NOT_SUPPORTED` | The call set an argument this endpoint accepts for compatibility but cannot honor |
| `MCP_MEMORY_DELETE_LIMIT_REACHED` | Mem0 `delete_all_memories` deleted 10,000 memories and more match. The result says how many were deleted. Call it again |
