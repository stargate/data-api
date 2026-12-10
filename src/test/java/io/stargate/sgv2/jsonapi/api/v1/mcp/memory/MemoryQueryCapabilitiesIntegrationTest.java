package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import static io.stargate.sgv2.jsonapi.service.embedding.operation.test.CustomITEmbeddingProvider.SAMPLE_VECTORIZE_CONTENTS;
import static org.assertj.core.api.Assertions.assertThat;

import io.quarkiverse.mcp.server.MetaKey;
import io.quarkiverse.mcp.server.ToolResponse;
import io.quarkiverse.mcp.server.test.McpAssured;
import io.quarkiverse.mcp.server.test.McpAssured.McpStreamableTestClient;
import io.quarkus.test.common.WithTestResource;
import io.quarkus.test.junit.QuarkusIntegrationTest;
import io.stargate.sgv2.jsonapi.api.model.command.CommandName;
import io.stargate.sgv2.jsonapi.service.embedding.operation.test.CustomITEmbeddingProvider;
import io.stargate.sgv2.jsonapi.testresource.DseTestResource;
import io.vertx.core.MultiMap;
import io.vertx.core.json.JsonObject;
import java.net.URI;
import java.time.Instant;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

@QuarkusIntegrationTest
@WithTestResource(value = DseTestResource.class)
class MemoryQueryCapabilitiesIntegrationTest extends McpMemoryTestSupport {
  private String keyspace;
  private String between;
  private McpStreamableTestClient findClient;

  private static Map<String, Object> args(Object... keyValues) {
    Map<String, Object> map = new LinkedHashMap<>();
    for (int i = 0; i < keyValues.length; i += 2) {
      map.put((String) keyValues[i], keyValues[i + 1]);
    }
    return map;
  }

  @BeforeAll
  void seed() throws Exception {
    keyspace = randomName("mcp_cap_");
    createKeyspace(keyspace);
    findClient =
        McpAssured.newStreamableClient()
            .setStateless()
            .setBaseUri(URI.create(MCP_HOSTNAME + getTestPort()))
            .setMcpPath(MCP_PATH)
            .setAdditionalHeaders(
                msg ->
                    MultiMap.caseInsensitiveMultiMap()
                        .addAll(authHeaders())
                        .add("x-embedding-api-key", CustomITEmbeddingProvider.TEST_API_KEY))
            .build()
            .connect();
    String[] namespaces = {"a", "b", "c"};
    for (int i = 0; i < 6; i++) {
      store(namespaces[i % 3], i, i % 2 == 0);
    }
    Thread.sleep(50);
    between = Instant.now().toString();
    Thread.sleep(50);
    for (int i = 6; i < 12; i++) {
      store(namespaces[i % 3], i, i % 2 == 0);
    }
  }

  private void store(String ns, int i, boolean withMeta) {
    Map<String, Object> a =
        args(
            "keyspace",
            keyspace,
            "namespace",
            ns,
            "content",
            SAMPLE_VECTORIZE_CONTENTS.get(i % SAMPLE_VECTORIZE_CONTENTS.size()));
    if (withMeta) {
      a.put("metadata", Map.of("k", "x"));
    }
    ok(call("store_memory", a));
  }

  @AfterAll
  void cleanUp() {
    if (findClient != null) {
      findClient.disconnect();
    }
    if (keyspace != null) {
      dropKeyspace(keyspace);
    }
  }

  private ToolResponse find(Map<String, Object> filter, Map<String, Object> sort, int limit) {
    Map<String, Object> a = args("keyspace", keyspace, "collection", MemoryCommands.TABLE);
    if (filter != null) a.put("filter", filter);
    if (sort != null) a.put("sort", sort);
    a.put("options", Map.of("limit", limit));
    return call(findClient, CommandName.Names.FIND, a);
  }

  private static List<String> errorCodes(ToolResponse response) {
    return structured(response).getJsonArray("errors").stream()
        .map(o -> ((JsonObject) o).getString("errorCode"))
        .toList();
  }

  private static List<String> warningCodes(ToolResponse response) {
    var status = (JsonObject) response._meta().get(MetaKey.of("status"));
    if (status == null || !status.containsKey("warnings")) {
      return List.of();
    }
    return status.getJsonArray("warnings").stream()
        .map(o -> ((JsonObject) o).getString("errorCode"))
        .toList();
  }

  private static List<String> createdAts(ToolResponse response) {
    return ok(response).getJsonArray("documents").stream()
        .map(o -> ((JsonObject) o).getString("created_at"))
        .toList();
  }

  private static final Map<String, Object> VSORT =
      Map.of("content_vector", SAMPLE_VECTORIZE_CONTENTS.get(0));

  private static final Map<String, Object> NEWEST_FIRST = args("created_at", -1, "memory_id", -1);

  /** The database rejects ANN with an IN on the partition key. */
  @Test
  void capabilityVectorSortWithNamespaceIn() {
    var response = find(Map.of("namespace", Map.of("$in", List.of("a", "b"))), VSORT, 5);
    assertThat(response.isError()).isTrue();
    assertThat(errorCodes(response)).containsExactly("INVALID_DATABASE_QUERY");
    assertThat(warningCodes(response)).isEmpty();
  }

  /** The database rejects ANN with a range on a column that has no index. */
  @Test
  void capabilityVectorSortWithCreatedAtRange() {
    var response = find(Map.of("namespace", "a", "created_at", Map.of("$gte", between)), VSORT, 5);
    assertThat(response.isError()).isTrue();
    assertThat(errorCodes(response)).containsExactly("INVALID_DATABASE_QUERY");
    assertThat(warningCodes(response)).containsExactly("MISSING_INDEX");
  }

  /** A vector sort with no filter at all works and returns a warning-free page. */
  @Test
  void capabilityVectorSortWithoutNamespace() {
    var response = find(null, VSORT, 5);
    assertThat(createdAts(response)).hasSize(5);
    assertThat(warningCodes(response)).isEmpty();
  }

  /** A sort on non-clustering columns runs in memory, newest first, with two warnings. */
  @Test
  void capabilityCrossPartitionSortByCreatedAt() {
    var response = find(null, NEWEST_FIRST, 5);
    var created = createdAts(response);
    assertThat(created).hasSize(5).isSortedAccordingTo(Comparator.reverseOrder());
    assertThat(created.get(0)).isGreaterThan(between);
    assertThat(warningCodes(response))
        .containsExactlyInAnyOrder(
            "IN_MEMORY_SORTING_DUE_TO_NON_PARTITION_SORTING", "ZERO_FILTER_OPERATIONS");
  }

  /** A filter on created_at alone works, filtering and sorting in memory, with two warnings. */
  @Test
  void capabilityCrossPartitionFilterOnCreatedAt() {
    var response = find(Map.of("created_at", Map.of("$lte", between)), NEWEST_FIRST, 5);
    var created = createdAts(response);
    assertThat(created).hasSize(5).isSortedAccordingTo(Comparator.reverseOrder());
    assertThat(created).allSatisfy(c -> assertThat(c).isLessThanOrEqualTo(between));
    assertThat(warningCodes(response))
        .containsExactlyInAnyOrder(
            "IN_MEMORY_SORTING_DUE_TO_NON_PARTITION_SORTING", "MISSING_INDEX");
  }

  /** The metadata entries index serves a vector sort without a namespace. */
  @Test
  void capabilityVectorSortWithMetadataWithoutNamespace() {
    var response = find(Map.of("metadata", Map.of("$all", List.of(List.of("k", "x")))), VSORT, 5);
    var documents = ok(response).getJsonArray("documents");
    assertThat(documents).hasSize(5);
    assertThat(documents)
        .allSatisfy(
            d ->
                assertThat(((JsonObject) d).getJsonObject("metadata").getString("k"))
                    .isEqualTo("x"));
    assertThat(warningCodes(response)).isEmpty();
  }

  /** An argument the tool does not declare is dropped; the call succeeds as without it. */
  @Test
  void capabilityUndeclaredArgument() {
    var plain = ok(call("list_memories", args("keyspace", keyspace, "namespace", "a")));
    var withExtra =
        ok(call("list_memories", args("keyspace", keyspace, "namespace", "a", "bogus", 1)));
    assertThat(withExtra.getJsonArray("memories")).hasSize(4);
    assertThat(withExtra).isEqualTo(plain);
  }
}
