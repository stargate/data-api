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
