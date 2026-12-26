package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import static io.restassured.RestAssured.given;
import static io.stargate.sgv2.jsonapi.service.embedding.operation.test.CustomITEmbeddingProvider.SAMPLE_VECTORIZE_CONTENTS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.quarkus.test.common.WithTestResource;
import io.quarkus.test.junit.QuarkusIntegrationTest;
import io.stargate.sgv2.jsonapi.api.model.command.CommandName;
import io.stargate.sgv2.jsonapi.testresource.DseTestResource;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Integration tests for the agent-memory tools served at {@code /v1/mcp/memory}. The embedding
 * provider is the deterministic test provider configured in {@link DseTestResource}.
 */
@QuarkusIntegrationTest
@WithTestResource(value = DseTestResource.class)
class McpMemoryToolsIntegrationTest extends McpMemoryTestSupport {
  private static final Set<String> TOOL_NAMES =
      Set.of("store_memory", "search_memory", "list_memories", "update_memory", "delete_memory");

  private final List<String> createdKeyspaces = new ArrayList<>();

  /** Keyspace shared by most tests; each test uses its own namespace. */
  private String sharedKeyspace;

  @BeforeAll
  void createSharedKeyspace() {
    sharedKeyspace = newKeyspace();
  }

  @AfterAll
  void dropKeyspaces() {
    for (String keyspace : createdKeyspaces) {
      dropKeyspace(keyspace);
    }
  }

  private String newKeyspace() {
    String keyspace = randomName("mcp_mem_");
    createKeyspace(keyspace);
    createdKeyspaces.add(keyspace);
    return keyspace;
  }

  private static String content(int index) {
    return SAMPLE_VECTORIZE_CONTENTS.get(index);
  }

  private static Map<String, Object> args(Object... keyValues) {
    Map<String, Object> map = new LinkedHashMap<>();
    for (int i = 0; i < keyValues.length; i += 2) {
      map.put((String) keyValues[i], keyValues[i + 1]);
    }
    return map;
  }

  private String store(String keyspace, String namespace, String content) {
    return ok(call(
            "store_memory", args("keyspace", keyspace, "namespace", namespace, "content", content)))
        .getString("memory_id");
  }

  private JsonArray list(String keyspace, String namespace) {
    return ok(call("list_memories", args("keyspace", keyspace, "namespace", namespace)))
        .getJsonArray("memories");
  }

  private static List<String> ids(JsonArray memories) {
    List<String> ids = new ArrayList<>();
    for (int i = 0; i < memories.size(); i++) {
      ids.add(memories.getJsonObject(i).getString("memory_id"));
    }
    return ids;
  }

  @Test
  void toolsListShowsExactlyFiveMemoryTools() {
    memoryClient
        .when()
        .toolsList(
            page -> {
              Set<String> names = new HashSet<>();
              page.tools().forEach(t -> names.add(t.name()));
              assertThat(names).isEqualTo(TOOL_NAMES);
              assertThat(page.nextCursor()).isNull();
            })
        .thenAssertResults();
    // The default server does not serve the memory tools.
    mcpClient
        .when()
        .toolsList(
            page -> {
              Set<String> names = new HashSet<>();
              page.tools().forEach(t -> names.add(t.name()));
              assertThat(names).doesNotContainAnyElementsOf(TOOL_NAMES);
              assertThat(names).contains("find", "createKeyspace");
            })
        .thenAssertResults();
  }

  @ParameterizedTest
  @ValueSource(strings = {"2025-06-18", "2025-11-25"})
  void olderClientCanCallAToolWithoutAKnownSession(String version) {
    store(sharedKeyspace, "older-" + version, content(0));
    var request =
        given()
            .contentType("application/json")
            .accept("application/json, text/event-stream")
            .header("MCP-Protocol-Version", version)
            .header("Mcp-Session-Id", "session-from-another-instance");
    authHeaders().forEach(header -> request.header(header.getKey(), header.getValue()));
    var arguments = args("keyspace", sharedKeyspace, "namespace", "older-" + version);
    var params = args("name", "list_memories", "arguments", arguments);

    var response =
        request
            .body(args("jsonrpc", "2.0", "id", 1, "method", "tools/call", "params", params))
            .post(MEMORY_PATH);

    assertThat(response.statusCode()).as(response.asString()).isEqualTo(200);
    var result = new JsonObject(response.asString()).getJsonObject("result");
    assertThat(result.getJsonObject("structuredContent").getJsonArray("memories")).hasSize(1);
  }

  @Test
  void firstStoreCreatesTableAndIndexes() {
    String keyspace = newKeyspace();
    store(keyspace, "default", content(0));
    callToolAndAssert(
        CommandName.Names.LIST_INDEXES,
        Map.of("keyspace", keyspace, "table", MemoryCommands.TABLE),
        assertStatusOnlyWithJson(
            status -> {
              JsonArray indexes = status.getJsonArray("indexes");
              assertThat(indexes).isNotNull();
              assertThat(indexes.getList())
                  .contains(
                      MemoryCommands.VECTOR_INDEX,
                      MemoryCommands.TEXT_INDEX,
                      MemoryCommands.METADATA_INDEX);
            }));
  }

  @Test
  void readsOnAFreshKeyspaceCreateNothing() {
    String keyspace = newKeyspace();
    String unknown = com.fasterxml.uuid.Generators.timeBasedEpochGenerator().generate().toString();

    var searched = ok(call("search_memory", args("keyspace", keyspace, "query", content(0))));
    assertThat(searched.getJsonArray("memories")).isEmpty();
    var listed = ok(call("list_memories", args("keyspace", keyspace)));
    assertThat(listed.getJsonArray("memories")).isEmpty();
    assertErrorCode(
        call("update_memory", args("keyspace", keyspace, "memory_id", unknown, "content", "x")),
        "MCP_MEMORY_NOT_FOUND");
    assertErrorCode(
        call("delete_memory", args("keyspace", keyspace, "memory_id", unknown)),
        "MCP_MEMORY_NOT_FOUND");

    assertNoMemoryTable(keyspace);
  }

  @Test
  void storeThenSearchReturnsId() {
    String ns = randomName("ns_");
    String id = store(sharedKeyspace, ns, content(0));
    var memories =
        ok(call(
                "search_memory",
                args("keyspace", sharedKeyspace, "namespace", ns, "query", content(0))))
            .getJsonArray("memories");
    assertThat(memories).isNotEmpty();
    var first = memories.getJsonObject(0);
    assertEquals(id, first.getString("memory_id"));
    assertEquals(ns, first.getString("namespace"));
    assertEquals(content(0), first.getString("content"));
    // No score assertion: Data API tables drop $similarity when the sort is a text value that the
    // server embeds (a vectorize sort), so search_memory returns no score in this version.
  }

  @Test
  void defaultNamespaceIsDefault() {
    var stored = ok(call("store_memory", args("keyspace", sharedKeyspace, "content", content(1))));
    assertEquals("default", stored.getString("namespace"));
    assertThat(ids(list(sharedKeyspace, "default"))).contains(stored.getString("memory_id"));
  }

  @Test
  void listIsNewestFirst() {
    String ns = randomName("ns_");
    String a = store(sharedKeyspace, ns, content(0));
    String b = store(sharedKeyspace, ns, content(1));
    String c = store(sharedKeyspace, ns, content(2));
    assertThat(ids(list(sharedKeyspace, ns))).containsExactly(c, b, a);
  }

  @Test
  void listReadsPastOneDatabasePage() {
    // The table read page holds 50 rows, so 55 memories span two pages.
    String ns = randomName("ns_");
    List<String> stored = new ArrayList<>();
    for (int i = 0; i < 55; i++) {
      stored.add(store(sharedKeyspace, ns, content(i % SAMPLE_VECTORIZE_CONTENTS.size())));
    }
    List<String> newestFirst = new ArrayList<>(stored);
    java.util.Collections.reverse(newestFirst);

    var all =
        ok(call("list_memories", args("keyspace", sharedKeyspace, "namespace", ns, "limit", 55)))
            .getJsonArray("memories");
    assertThat(ids(all)).containsExactlyElementsOf(newestFirst);

    var newest =
        ok(call("list_memories", args("keyspace", sharedKeyspace, "namespace", ns, "limit", 20)))
            .getJsonArray("memories");
    assertThat(ids(newest)).containsExactlyElementsOf(newestFirst.subList(0, 20));
  }

  @Test
  void namespacesAreSeparate() {
    String nsA = randomName("a_");
    String nsB = randomName("b_");
    String id = store(sharedKeyspace, nsA, content(0));
    assertThat(ids(list(sharedKeyspace, nsA))).contains(id);
    assertThat(ids(list(sharedKeyspace, nsB))).doesNotContain(id);
    var searchB =
        ok(call(
                "search_memory",
                args("keyspace", sharedKeyspace, "namespace", nsB, "query", content(0))))
            .getJsonArray("memories");
    assertThat(ids(searchB)).doesNotContain(id);
  }

  @Test
  void metadataFilterMatchesAllEntries() {
    String ns = randomName("ns_");
    String x =
        ok(call(
                "store_memory",
                args(
                    "keyspace",
                    sharedKeyspace,
                    "namespace",
                    ns,
                    "content",
                    content(0),
                    "metadata",
                    Map.of("topic", "x"))))
            .getString("memory_id");
    String y =
        ok(call(
                "store_memory",
                args(
                    "keyspace",
                    sharedKeyspace,
                    "namespace",
                    ns,
                    "content",
                    content(1),
                    "metadata",
                    Map.of("topic", "y"))))
            .getString("memory_id");
    var memories =
        ok(call(
                "search_memory",
                args(
                    "keyspace",
                    sharedKeyspace,
                    "namespace",
                    ns,
                    "query",
                    content(0),
                    "metadata",
                    Map.of("topic", "x"))))
            .getJsonArray("memories");
    assertThat(ids(memories)).containsExactly(x);
    assertThat(ids(memories)).doesNotContain(y);
  }

  @Test
  void updateReembedsContent() {
    String ns = randomName("ns_");
    var stored =
        ok(
            call(
                "store_memory",
                args("keyspace", sharedKeyspace, "namespace", ns, "content", content(0))));
    String id = stored.getString("memory_id");
    // Another memory so that ranking is meaningful.
    store(sharedKeyspace, ns, content(1));
    ok(
        call(
            "update_memory",
            args(
                "keyspace", sharedKeyspace,
                "namespace", ns,
                "memory_id", id,
                "content", content(3))));
    var memories =
        ok(call(
                "search_memory",
                args("keyspace", sharedKeyspace, "namespace", ns, "query", content(3))))
            .getJsonArray("memories");
    var first = memories.getJsonObject(0);
    assertEquals(id, first.getString("memory_id"));
    assertEquals(content(3), first.getString("content"));
    assertThat(Instant.parse(first.getString("updated_at")))
        .isAfter(Instant.parse(first.getString("created_at")));
  }

  @Test
  void deleteRemovesMemory() {
    String ns = randomName("ns_");
    String id = store(sharedKeyspace, ns, content(0));
    var deleted =
        ok(
            call(
                "delete_memory",
                args("keyspace", sharedKeyspace, "namespace", ns, "memory_id", id)));
    assertEquals(true, deleted.getBoolean("deleted"));
    assertThat(ids(list(sharedKeyspace, ns))).doesNotContain(id);
  }

  @Test
  void unknownIdIsNotFoundAndCreatesNothing() {
    String ns = randomName("ns_");
    store(sharedKeyspace, ns, content(0));
    var before = ids(list(sharedKeyspace, ns));
    String unknown = com.fasterxml.uuid.Generators.timeBasedEpochGenerator().generate().toString();
    assertErrorCode(
        call(
            "update_memory",
            args(
                "keyspace", sharedKeyspace,
                "namespace", ns,
                "memory_id", unknown,
                "content", content(2))),
        "MCP_MEMORY_NOT_FOUND");
    assertThat(ids(list(sharedKeyspace, ns))).isEqualTo(before);
  }

  @Test
  void wrongNamespaceIsNotFound() {
    String ns = randomName("ns_");
    String id = store(sharedKeyspace, ns, content(0));
    assertErrorCode(
        call(
            "delete_memory",
            args(
                "keyspace", sharedKeyspace,
                "namespace", randomName("other_"),
                "memory_id", id)),
        "MCP_MEMORY_NOT_FOUND");
    assertThat(ids(list(sharedKeyspace, ns))).contains(id);
  }

  @Test
  void concurrentFirstCallsBothSucceed() throws Exception {
    String keyspace = newKeyspace();
    var clientA = newMemoryClient(true);
    var clientB = newMemoryClient(true);
    try {
      var futureA =
          CompletableFuture.supplyAsync(
              () ->
                  call(
                      clientA,
                      "store_memory",
                      args("keyspace", keyspace, "namespace", "race", "content", content(0))));
      var futureB =
          CompletableFuture.supplyAsync(
              () ->
                  call(
                      clientB,
                      "store_memory",
                      args("keyspace", keyspace, "namespace", "race", "content", content(1))));
      var a = futureA.get(120, TimeUnit.SECONDS);
      var b = futureB.get(120, TimeUnit.SECONDS);
      assertThat(a.isError()).as("first call: %s", a.structuredContent()).isFalse();
      assertThat(b.isError()).as("second call: %s", b.structuredContent()).isFalse();
      // Both memories were stored, not only reported as stored.
      assertThat(ids(list(keyspace, "race")))
          .containsExactlyInAnyOrder(
              structured(a).getString("memory_id"), structured(b).getString("memory_id"));
    } finally {
      clientA.disconnect();
      clientB.disconnect();
    }
  }

  @Test
  void incompatibleTableIsLeftAlone() {
    String keyspace = newKeyspace();
    createTable(
        keyspace,
        MemoryCommands.TABLE,
        Map.of(
            "columns", Map.of("id", "text"), "primaryKey", Map.of("partitionBy", List.of("id"))));
    assertErrorCode(
        call("store_memory", args("keyspace", keyspace, "content", content(0))),
        "MCP_MEMORY_TABLE_INCOMPATIBLE");
    callToolAndAssert(
        CommandName.Names.LIST_TABLES,
        Map.of("keyspace", keyspace, "options", Map.of("explain", true)),
        assertStatusOnlyWithJson(
            status -> {
              String tables = status.encode();
              assertThat(tables).contains(MemoryCommands.TABLE);
              assertThat(tables).doesNotContain(MemoryCommands.CONTENT_VECTOR);
              assertThat(tables).doesNotContain(MemoryCommands.MEMORY_ID);
            }));
  }

  @Test
  void searchOnIncompatibleTableWithUnindexedContentVectorDoesNotAddIndexes() {
    String keyspace = newKeyspace();
    createTable(
        keyspace,
        MemoryCommands.TABLE,
        Map.of(
            "columns",
            Map.of(
                "id",
                "text",
                MemoryCommands.CONTENT_VECTOR,
                Map.of("type", "vector", "dimension", 5)),
            "primaryKey",
            Map.of("partitionBy", List.of("id"))));
    var response = call("search_memory", args("keyspace", keyspace, "query", content(0)));
    assertErrorCode(response, "MCP_MEMORY_TABLE_INCOMPATIBLE");
    assertThat(structured(response).getJsonArray("errors").getJsonObject(0).getString("message"))
        .contains("Missing expected columns:");
    callToolAndAssert(
        CommandName.Names.LIST_INDEXES,
        Map.of("keyspace", keyspace, "table", MemoryCommands.TABLE),
        assertStatusOnlyWithJson(status -> assertThat(status.getJsonArray("indexes")).isEmpty()));
  }

  @Test
  void collectionNamedAgentMemoryIsLeftAlone() {
    String keyspace = newKeyspace();
    createCollection(keyspace, MemoryCommands.TABLE, Map.of());
    callToolAndAssert(
        CommandName.Names.INSERT_ONE,
        Map.of(
            "keyspace",
            keyspace,
            "collection",
            MemoryCommands.TABLE,
            "document",
            Map.of("_id", "1", "name", "kept")),
        assertStatusOnlyWithJson(
            status -> assertThat(status.getJsonArray("insertedIds")).contains("1")));
    assertErrorCode(
        call("store_memory", args("keyspace", keyspace, "content", content(0))),
        "MCP_MEMORY_TABLE_INCOMPATIBLE");
    callToolAndAssert(
        CommandName.Names.COUNT_DOCUMENTS,
        Map.of("keyspace", keyspace, "collection", MemoryCommands.TABLE, "filter", Map.of()),
        assertStatusOnlyWithJson(status -> assertEquals(1, status.getInteger("count"))));
  }

  @Test
  void everyResultHasTextContent() {
    String ns = randomName("ns_");
    var stored =
        call(
            "store_memory",
            args("keyspace", sharedKeyspace, "namespace", ns, "content", content(0)));
    ok(stored);
    assertTextMatchesStructured(stored);
    String id = structured(stored).getString("memory_id");

    var searched =
        call(
            "search_memory",
            args("keyspace", sharedKeyspace, "namespace", ns, "query", content(0)));
    ok(searched);
    assertTextMatchesStructured(searched);

    var listed = call("list_memories", args("keyspace", sharedKeyspace, "namespace", ns));
    ok(listed);
    assertTextMatchesStructured(listed);

    var updated =
        call(
            "update_memory",
            args(
                "keyspace", sharedKeyspace,
                "namespace", ns,
                "memory_id", id,
                "content", content(2)));
    ok(updated);
    assertTextMatchesStructured(updated);

    var deleted =
        call("delete_memory", args("keyspace", sharedKeyspace, "namespace", ns, "memory_id", id));
    ok(deleted);
    assertTextMatchesStructured(deleted);

    // Error responses carry the same text content.
    String unknown = UUID.randomUUID().toString();
    var invalidStore = call("store_memory", args("keyspace", sharedKeyspace, "content", " "));
    assertErrorCode(invalidStore, "MCP_MEMORY_INVALID_ARGUMENT");
    assertTextMatchesStructured(invalidStore);
    var invalidSearch =
        call("search_memory", args("keyspace", sharedKeyspace, "query", content(0), "top_k", 0));
    assertErrorCode(invalidSearch, "MCP_MEMORY_INVALID_ARGUMENT");
    assertTextMatchesStructured(invalidSearch);
    var invalidList = call("list_memories", args("keyspace", sharedKeyspace, "limit", 0));
    assertErrorCode(invalidList, "MCP_MEMORY_INVALID_ARGUMENT");
    assertTextMatchesStructured(invalidList);
    var invalidUpdate =
        call(
            "update_memory",
            args("keyspace", sharedKeyspace, "memory_id", unknown, "content", content(0)));
    assertErrorCode(invalidUpdate, "MCP_MEMORY_INVALID_ARGUMENT");
    assertTextMatchesStructured(invalidUpdate);
    var missingDelete =
        call("delete_memory", args("keyspace", sharedKeyspace, "namespace", ns, "memory_id", id));
    assertErrorCode(missingDelete, "MCP_MEMORY_NOT_FOUND");
    assertTextMatchesStructured(missingDelete);
  }

  @Test
  void undeclaredArgumentIsRejectedListingDeclaredArguments() {
    var response =
        call("list_memories", args("keyspace", sharedKeyspace, "namespace", "a", "bogus", 1));

    assertThat(response.isError()).isTrue();
    assertThat(((io.quarkiverse.mcp.server.TextContent) response.content().getFirst()).text())
        .contains("COMMAND_FIELD_UNKNOWN", "'bogus'", "('keyspace', 'limit', 'namespace')");
  }
}
