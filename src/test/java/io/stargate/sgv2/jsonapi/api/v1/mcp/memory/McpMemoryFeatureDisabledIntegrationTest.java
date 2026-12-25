package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import static io.stargate.sgv2.jsonapi.service.embedding.operation.test.CustomITEmbeddingProvider.SAMPLE_VECTORIZE_CONTENTS;
import static org.assertj.core.api.Assertions.assertThat;

import io.quarkiverse.mcp.server.test.McpAssured;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusIntegrationTest;
import io.stargate.sgv2.jsonapi.config.feature.ApiFeature;
import io.stargate.sgv2.jsonapi.service.embedding.operation.test.CustomITEmbeddingProvider;
import io.stargate.sgv2.jsonapi.testresource.DseTestResource;
import java.net.URI;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Verifies the {@code mcp-memory} feature flag. With the flag undefined the memory tools fail, and
 * a per-request header override enables them.
 */
@QuarkusIntegrationTest
@QuarkusTestResource(
    value = McpMemoryFeatureDisabledIntegrationTest.TestResource.class,
    restrictToAnnotatedClass = true)
class McpMemoryFeatureDisabledIntegrationTest extends McpMemoryTestSupport {

  /** Test resource that leaves the memory feature flag undefined. */
  public static class TestResource extends DseTestResource {
    public TestResource() {}

    @Override
    public String getFeatureFlagMcpMemory() {
      // A blank value leaves the feature "undefined": disabled unless a request header enables it.
      return " ";
    }
  }

  @BeforeAll
  void createKeyspaceForMemory() {
    createKeyspace(keyspaceName);
  }

  @AfterAll
  void dropKeyspaceForMemory() {
    dropKeyspace(keyspaceName);
  }

  @Test
  void allMemoryToolsFailWhenMemoryDisabled() {
    // A keyspace of its own: storeSucceedsWithHeaderEnable creates the table in the shared one.
    String keyspace = randomName("mcp_mem_off_");
    createKeyspace(keyspace);
    String id = com.fasterxml.uuid.Generators.timeBasedEpochGenerator().generate().toString();
    try {
      assertErrorCode(
          call(
              "store_memory",
              Map.of("keyspace", keyspace, "content", SAMPLE_VECTORIZE_CONTENTS.get(0))),
          "MCP_MEMORY_FEATURE_NOT_ENABLED");
      assertErrorCode(
          call(
              "search_memory",
              Map.of("keyspace", keyspace, "query", SAMPLE_VECTORIZE_CONTENTS.get(0))),
          "MCP_MEMORY_FEATURE_NOT_ENABLED");
      assertErrorCode(
          call("list_memories", Map.of("keyspace", keyspace)), "MCP_MEMORY_FEATURE_NOT_ENABLED");
      assertErrorCode(
          call("update_memory", Map.of("keyspace", keyspace, "memory_id", id, "content", "new")),
          "MCP_MEMORY_FEATURE_NOT_ENABLED");
      assertErrorCode(
          call("delete_memory", Map.of("keyspace", keyspace, "memory_id", id)),
          "MCP_MEMORY_FEATURE_NOT_ENABLED");
      assertNoMemoryTable(keyspace);
    } finally {
      dropKeyspace(keyspace);
    }
  }

  @Test
  void storeSucceedsWithHeaderEnable() {
    var client =
        McpAssured.newStreamableClient()
            .setStateless()
            .setBaseUri(URI.create(MCP_HOSTNAME + getTestPort()))
            .setMcpPath(MEMORY_PATH)
            .setAdditionalHeaders(
                msg ->
                    authHeaders()
                        .add(ApiFeature.MCP_MEMORY.httpHeaderName(), "true")
                        .add("x-embedding-api-key", CustomITEmbeddingProvider.TEST_API_KEY))
            .build()
            .connect();
    try {
      var response =
          call(
              client,
              "store_memory",
              Map.of("keyspace", keyspaceName, "content", SAMPLE_VECTORIZE_CONTENTS.get(0)));
      assertThat(response.isError()).as("%s", response.structuredContent()).isFalse();
      assertThat(structured(response).getString("memory_id")).isNotNull();
    } finally {
      client.disconnect();
    }
  }
}
