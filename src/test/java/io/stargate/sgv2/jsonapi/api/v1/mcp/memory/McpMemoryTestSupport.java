package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import static org.assertj.core.api.Assertions.assertThat;

import io.quarkiverse.mcp.server.TextContent;
import io.quarkiverse.mcp.server.ToolResponse;
import io.quarkiverse.mcp.server.test.McpAssured;
import io.quarkiverse.mcp.server.test.McpAssured.McpStreamableTestClient;
import io.stargate.sgv2.jsonapi.api.model.command.CommandName;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpIntegrationTestBase;
import io.stargate.sgv2.jsonapi.service.embedding.operation.test.CustomITEmbeddingProvider;
import io.vertx.core.MultiMap;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.net.URI;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;

/**
 * Base class for the agent-memory integration tests. The inherited {@code mcpClient} talks to the
 * default MCP server at {@code /v1/mcp} (used to create keyspaces and to inspect tables); {@code
 * memoryClient} talks to the {@code memory} MCP server at {@code /v1/mcp/memory}.
 */
abstract class McpMemoryTestSupport extends McpIntegrationTestBase {
  protected static final String MEMORY_PATH = "/v1/mcp/memory";

  protected McpStreamableTestClient memoryClient;

  @BeforeAll
  void setUpMemoryClient() {
    memoryClient = newMemoryClient(true);
  }

  @AfterAll
  void tearDownMemoryClient() {
    if (memoryClient != null) {
      memoryClient.disconnect();
      memoryClient = null;
    }
  }

  /** Builds a client for the memory server; {@code withEmbeddingKey} adds the embedding header. */
  protected McpStreamableTestClient newMemoryClient(boolean withEmbeddingKey) {
    return newMemoryClient(withEmbeddingKey, authHeaders());
  }

  protected McpStreamableTestClient newMemoryClient(
      boolean withEmbeddingKey, MultiMap baseHeaders) {
    return McpAssured.newStreamableClient()
        .setStateless()
        .setBaseUri(URI.create(MCP_HOSTNAME + getTestPort()))
        .setMcpPath(MEMORY_PATH)
        .setAdditionalHeaders(
            msg -> {
              var headers = MultiMap.caseInsensitiveMultiMap().addAll(baseHeaders);
              if (withEmbeddingKey) {
                headers.add("x-embedding-api-key", CustomITEmbeddingProvider.TEST_API_KEY);
              }
              return headers;
            })
        .build()
        .connect();
  }

  protected static String randomName(String prefix) {
    return prefix + RandomStringUtils.insecure().nextAlphanumeric(8).toLowerCase();
  }

  /** Calls a tool on the memory server and returns its response. */
  protected ToolResponse call(String tool, Map<String, Object> args) {
    return call(memoryClient, tool, args);
  }

  protected static ToolResponse call(
      McpStreamableTestClient client, String tool, Map<String, Object> args) {
    var response = new AtomicReference<ToolResponse>();
    client.when().toolsCall(tool, args, response::set).thenAssertResults();
    return response.get();
  }

  /** Asserts the response is a success and returns its structured content. */
  protected static JsonObject ok(ToolResponse response) {
    assertThat(response.isError()).as("isError, content: %s", response.content()).isFalse();
    return structured(response);
  }

  /** Asserts the response is an error with this code. */
  protected static void assertErrorCode(ToolResponse response, String code) {
    assertThat(response.isError()).isTrue();
    JsonArray errors = structured(response).getJsonArray("errors");
    assertThat(errors).isNotEmpty();
    assertThat(errors.getJsonObject(0).getString("errorCode")).isEqualTo(code);
  }

  protected static JsonObject structured(ToolResponse response) {
    assertThat(response.structuredContent()).isNotNull();
    return (JsonObject) response.structuredContent();
  }

  /** Asserts, through the default MCP server, that the keyspace has no {@code agent_memory}. */
  protected void assertNoMemoryTable(String keyspace) {
    callToolAndAssert(
        CommandName.Names.LIST_TABLES,
        Map.of("keyspace", keyspace),
        assertStatusOnlyWithJson(
            status ->
                assertThat(status.getJsonArray("tables").getList())
                    .doesNotContain(MemoryCommands.TABLE)));
  }

  /** The one text content item parses to the structured content. */
  protected static void assertTextMatchesStructured(ToolResponse response) {
    assertThat(response.content()).hasSize(1);
    assertThat(response.content().get(0)).isInstanceOf(TextContent.class);
    var text = ((TextContent) response.content().get(0)).text();
    assertThat(new JsonObject(text)).isEqualTo(structured(response));
  }
}
