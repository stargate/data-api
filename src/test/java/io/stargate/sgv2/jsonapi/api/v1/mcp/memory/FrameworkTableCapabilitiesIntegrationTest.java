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
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Pins how Data API tables behave for the query shapes the Mem0, Supermemory and Mnemoverse memory
 * tables need. Every test records what the database does today, including failures, so later work
 * can branch on it.
 */
@QuarkusIntegrationTest
@WithTestResource(value = DseTestResource.class)
class FrameworkTableCapabilitiesIntegrationTest extends McpMemoryTestSupport {
  private static final String MEM0 = "mem0_like";
  private static final String MNEMO = "mnemo_like";
  private static final String[] MEM0_INDEX_COLUMNS = {
    "memory_vector",
    "user_id",
    "agent_id",
    "app_id",
    "run_id",
    "metadata",
    "created_at",
    "updated_at"
  };

  private String keyspace;

  /** Falls between the first six rows of each table and the last six. */
  private String between;

  private String middleMnemoId;
  private final Map<String, ToolResponse> mem0IndexResults = new LinkedHashMap<>();
  private final Map<String, ToolResponse> mnemoIndexResults = new LinkedHashMap<>();

  private static Map<String, Object> args(Object... keyValues) {
    Map<String, Object> map = new LinkedHashMap<>();
    for (int i = 0; i < keyValues.length; i += 2) {
      map.put((String) keyValues[i], keyValues[i + 1]);
    }
    return map;
  }

  private static String uuid(int i) {
    return String.format("00000000-0000-7000-8000-%012d", i);
  }

  @BeforeAll
  void seed() {
    keyspace = randomName("fw_caps_");
    createKeyspace(keyspace);
    var vectorService = Map.of("provider", "custom", "modelName", "text-embedding-ada-002");
    var vector = Map.of("type", "vector", "dimension", 5, "service", vectorService);
    createTable(
        keyspace,
        MEM0,
        Map.ofEntries(
            Map.entry(
                "columns",
                Map.ofEntries(
                    Map.entry("memory_id", "uuid"),
                    Map.entry("memory", "text"),
                    Map.entry("memory_vector", vector),
                    Map.entry("user_id", "text"),
                    Map.entry("agent_id", "text"),
                    Map.entry("app_id", "text"),
                    Map.entry("run_id", "text"),
                    Map.entry(
                        "metadata", Map.of("type", "map", "keyType", "text", "valueType", "text")),
                    Map.entry("created_at", "timestamp"),
                    Map.entry("updated_at", "timestamp"))),
            Map.entry("primaryKey", "memory_id")));
    createTable(
        keyspace,
        MNEMO,
        Map.of(
            "columns",
            Map.of(
                "domain", "text",
                "memory_id", "uuid",
                "content", "text",
                "content_vector", vector,
                "created_at", "timestamp"),
            "primaryKey",
            Map.of("partitionBy", List.of("domain"), "partitionSort", Map.of("memory_id", -1))));

    for (String column : MEM0_INDEX_COLUMNS) {
      mem0IndexResults.put(column, createIndex(MEM0, column));
    }
    for (String column : new String[] {"content_vector", "memory_id", "created_at"}) {
      mnemoIndexResults.put(column, createIndex(MNEMO, column));
    }

    Instant base = Instant.now().minus(1, ChronoUnit.HOURS).truncatedTo(ChronoUnit.SECONDS);
    between = base.plus(330, ChronoUnit.SECONDS).toString();
    middleMnemoId = uuid(6);
    List<Map<String, Object>> mem0Rows = new ArrayList<>();
    List<Map<String, Object>> mnemoRows = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      String text = SAMPLE_VECTORIZE_CONTENTS.get(i % SAMPLE_VECTORIZE_CONTENTS.size());
      String createdAt = base.plus(i * 60L, ChronoUnit.SECONDS).toString();
      mem0Rows.add(
          args(
              "memory_id",
              uuid(i),
              "memory",
              text,
              "memory_vector",
              text,
              "user_id",
              "u" + (i % 3 + 1),
              "agent_id",
              "a" + (i % 2 + 1),
              "app_id",
              "app1",
              "run_id",
              "r" + (i % 4),
              "metadata",
              Map.of("k", "x"),
              "created_at",
              createdAt,
              "updated_at",
              createdAt));
      mnemoRows.add(
          args(
              "domain", "d" + (i % 3 + 1),
              "memory_id", uuid(i),
              "content", text,
              "content_vector", text,
              "created_at", createdAt));
    }
    insertAll(MEM0, mem0Rows);
    insertAll(MNEMO, mnemoRows);
  }

  private ToolResponse createIndex(String table, String column) {
    String command =
        column.endsWith("_vector")
            ? CommandName.Names.CREATE_VECTOR_INDEX
            : CommandName.Names.CREATE_INDEX;
    return call(
        mcpClient,
        command,
        args(
            "keyspace",
            keyspace,
            "table",
            table,
            "indexName",
            table + "_" + column,
            "definition",
            Map.of("column", column)));
  }

  private void insertAll(String table, List<Map<String, Object>> rows) {
    var response =
        call(
            embeddingClient(),
            CommandName.Names.INSERT_MANY,
            args("keyspace", keyspace, "collection", table, "documents", rows));
    assertThat(response.isError())
        .as("insertMany into %s: %s", table, response.content())
        .isFalse();
  }

  private McpStreamableTestClient embedding;

  /** A client of the default MCP server that also sends the embedding key. */
  private McpStreamableTestClient embeddingClient() {
    if (embedding == null) {
      embedding =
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
    }
    return embedding;
  }

  @AfterAll
  void cleanUp() {
    if (embedding != null) {
      embedding.disconnect();
    }
    if (keyspace != null) {
      dropKeyspace(keyspace);
    }
  }

  private ToolResponse find(
      String table,
      Map<String, Object> filter,
      Map<String, Object> sort,
      Map<String, Object> options) {
    Map<String, Object> a = args("keyspace", keyspace, "collection", table);
    if (filter != null) a.put("filter", filter);
    if (sort != null) a.put("sort", sort);
    if (options != null) a.put("options", options);
    return call(embeddingClient(), CommandName.Names.FIND, a);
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

  private static List<JsonObject> documents(ToolResponse response) {
    return ok(response).getJsonArray("documents").stream().map(o -> (JsonObject) o).toList();
  }

  private static List<String> column(ToolResponse response, String name) {
    return documents(response).stream().map(d -> d.getString(name)).toList();
  }

  private static final String VQ = SAMPLE_VECTORIZE_CONTENTS.get(0);

  /** Eight indexes fit on one table, and so do the three Mnemoverse-style ones. */
  @Test
  void capabilityCreateAllMem0Indexes() {
    assertThat(mem0IndexResults.keySet()).containsExactly(MEM0_INDEX_COLUMNS);
    mem0IndexResults.forEach(
        (column, response) -> {
          assertThat(response.isError())
              .as("index on %s: %s", column, response.content())
              .isFalse();
          assertThat(warningCodes(response)).as("warnings for %s", column).isEmpty();
        });
    // Including an index on a clustering column (memory_id).
    mnemoIndexResults.forEach(
        (column, response) -> {
          assertThat(response.isError())
              .as("index on %s: %s", column, response.content())
              .isFalse();
          assertThat(warningCodes(response)).as("warnings for %s", column).isEmpty();
        });
  }

  /** A table command on a keyspace that does not exist fails with UNKNOWN_KEYSPACE. */
  @Test
  void capabilityTableCommandOnMissingKeyspace() {
    var response =
        call(
            embeddingClient(),
            CommandName.Names.FIND,
            args("keyspace", randomName("no_such_ks_"), "collection", "memories"));
    assertErrorCode(response, "UNKNOWN_KEYSPACE");
  }

  /** createKeyspace with no options succeeds without warnings. */
  @Test
  void capabilityCreateKeyspace() {
    String name = randomName("fw_ks_");
    try {
      var response = call(mcpClient, "createKeyspace", Map.of("name", name));
      assertThat(response.isError()).isFalse();
      assertThat(warningCodes(response)).isEmpty();
    } finally {
      dropKeyspace(name);
    }
  }

  /** An indexed equality filter works with a vector sort and returns every u1 row. */
  @Test
  void capabilityVectorSortWithIndexedEquality() {
    var response =
        find(MEM0, Map.of("user_id", "u1"), Map.of("memory_vector", VQ), Map.of("limit", 5));
    assertThat(column(response, "user_id")).hasSize(4).containsOnly("u1");
    assertThat(warningCodes(response)).isEmpty();
  }

  /** An $in on an indexed non-key column works with a vector sort. */
  @Test
  void capabilityVectorSortWithIndexedIn() {
    var response =
        find(
            MEM0,
            Map.of("user_id", Map.of("$in", List.of("u1", "u2"))),
            Map.of("memory_vector", VQ),
            Map.of("limit", 5));
    assertThat(column(response, "user_id")).hasSize(5).containsOnly("u1", "u2");
    assertThat(warningCodes(response)).isEmpty();
  }

  /** A range on the indexed created_at works with a vector sort; u1 has two rows after t. */
  @Test
  void capabilityVectorSortWithIndexedCreatedAtRange() {
    var response =
        find(
            MEM0,
            Map.of("user_id", "u1", "created_at", Map.of("$gte", between)),
            Map.of("memory_vector", VQ),
            Map.of("limit", 5));
    assertThat(column(response, "memory_id")).containsExactlyInAnyOrder(uuid(6), uuid(9));
    assertThat(column(response, "created_at"))
        .allSatisfy(c -> assertThat(c).isGreaterThan(between));
    assertThat(warningCodes(response)).isEmpty();
  }

  /** A $or across two indexed columns works with a vector sort, without warnings. */
  @Test
  void capabilityVectorSortWithOr() {
    var response =
        find(
            MEM0,
            Map.of("$or", List.of(Map.of("user_id", "u1"), Map.of("agent_id", "a1"))),
            Map.of("memory_vector", VQ),
            Map.of("limit", 5));
    var docs = documents(response);
    assertThat(docs).hasSize(5);
    assertThat(docs)
        .allSatisfy(
            d ->
                assertThat(
                        d.getString("user_id").equals("u1") || d.getString("agent_id").equals("a1"))
                    .isTrue());
    assertThat(warningCodes(response)).isEmpty();
  }

  /**
   * A cross-partition sort with skip works: u1 rows newest first are 9, 6, 3, 0, so skip 2 leaves 3
   * and 0. The sort and skip run in memory, with a warning.
   */
  @Test
  void capabilityCrossPartitionSortWithSkip() {
    var response =
        find(
            MEM0,
            Map.of("user_id", "u1"),
            args("created_at", -1, "memory_id", -1),
            Map.of("skip", 2, "limit", 3));
    assertThat(column(response, "memory_id")).containsExactly(uuid(3), uuid(0));
    assertThat(warningCodes(response)).containsExactly("IN_MEMORY_SORTING_DUE_SKIP_OPTIONS");
  }

  /** A filter on the indexed clustering column alone works, with an incomplete-key warning. */
  @Test
  void capabilityFilterOnIndexedClusteringColumn() {
    var response = find(MNEMO, Map.of("memory_id", middleMnemoId), null, null);
    assertThat(column(response, "memory_id")).containsExactly(middleMnemoId);
    assertThat(warningCodes(response)).containsExactly("INCOMPLETE_PRIMARY_KEY_FILTER");
  }

  /** A range on the clustering column within one partition works, newest first, with a warning. */
  @Test
  void capabilityPartitionRangeOnClusteringColumn() {
    var response =
        find(MNEMO, Map.of("domain", "d1", "memory_id", Map.of("$lt", uuid(9))), null, null);
    assertThat(column(response, "memory_id")).containsExactly(uuid(6), uuid(3), uuid(0));
    assertThat(warningCodes(response)).containsExactly("COMPARISON_FILTER_UNSUPPORTED_BY_INDEXING");
  }
}
