package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import static io.stargate.sgv2.jsonapi.service.embedding.operation.test.CustomITEmbeddingProvider.SAMPLE_VECTORIZE_CONTENTS;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.uuid.Generators;
import io.quarkiverse.mcp.server.ToolResponse;
import io.quarkiverse.mcp.server.test.McpAssured.McpStreamableTestClient;
import io.quarkiverse.mcp.server.test.McpAssured.ToolInfo;
import io.quarkus.test.common.WithTestResource;
import io.quarkus.test.junit.QuarkusIntegrationTest;
import io.stargate.sgv2.jsonapi.api.model.command.CommandName;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.MemoryFramework;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.supermemory.SupermemoryCommands;
import io.stargate.sgv2.jsonapi.testresource.DseTestResource;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Integration tests for the Supermemory-compatible tools at {@code /v1/mcp/common/supermemory}.
 * Every test is self-contained and independent of execution order.
 */
@QuarkusIntegrationTest
@WithTestResource(value = DseTestResource.class)
class McpSupermemoryIntegrationTest extends McpMemoryTestSupport {
  private static final String SUPERMEMORY_PATH = "/v1/mcp/common/supermemory";
  private static final String KEYSPACE = MemoryFramework.SUPERMEMORY.keyspace();
  private static final Set<String> TOOL_NAMES =
      Set.of("add_memory", "search_memory", "list_memories", "forget_memory");

  private McpStreamableTestClient supermemory;

  @BeforeAll
  void startWithoutTheKeyspace() {
    dropKeyspace(KEYSPACE);
    supermemory = newEmbeddingClient(SUPERMEMORY_PATH);
  }

  @AfterAll
  void cleanUp() {
    if (supermemory != null) {
      supermemory.disconnect();
    }
    dropKeyspace(KEYSPACE);
  }

  private ToolResponse callSupermemory(String tool, Map<String, Object> args) {
    return call(supermemory, tool, args);
  }

  private static String content(int index) {
    return SAMPLE_VECTORIZE_CONTENTS.get(index);
  }

  private String add(String container, String content) {
    return ok(callSupermemory("add_memory", toolArgs("content", content, "namespace", container)))
        .getString("id");
  }

  private JsonArray list(String container) {
    return ok(callSupermemory("list_memories", toolArgs("namespace", container)))
        .getJsonArray("memoryEntries");
  }

  private static List<String> ids(JsonArray entries) {
    List<String> ids = new ArrayList<>();
    for (int i = 0; i < entries.size(); i++) {
      ids.add(entries.getJsonObject(i).getString("id"));
    }
    return ids;
  }

  private static String newId() {
    return Generators.timeBasedEpochGenerator().generate().toString();
  }

  private void assertKeyspaceExists(boolean exists) {
    callToolAndAssert(
        CommandName.Names.FIND_KEYSPACES,
        Map.of(),
        assertStatusOnlyWithJson(
            status -> {
              var keyspaces = status.getJsonArray("keyspaces").getList();
              if (exists) {
                assertThat(keyspaces).contains(KEYSPACE);
              } else {
                assertThat(keyspaces).doesNotContain(KEYSPACE);
              }
            }));
  }

  @Test
  void coldStartReadsCreateNothingAndFirstWriteCreatesSchema() {
    dropKeyspace(KEYSPACE);

    var searched = ok(callSupermemory("search_memory", toolArgs("query", content(0))));
    assertThat(searched.getJsonArray("results")).isEmpty();
    assertThat(searched.getJsonArray("passages")).isEmpty();
    assertThat(searched.getInteger("total")).isZero();

    var listed = ok(callSupermemory("list_memories", Map.of()));
    assertThat(listed.getJsonArray("memoryEntries")).isEmpty();
    assertThat(listed.getJsonObject("pagination").getInteger("totalItems")).isZero();

    String unknown = newId();
    var byId = ok(callSupermemory("forget_memory", toolArgs("ids", List.of(unknown))));
    assertThat(byId.getBoolean("success")).isFalse();
    assertThat(byId.getJsonArray("forgotten")).isEmpty();
    assertThat(byId.getJsonArray("errors").getJsonObject(0).getString("id")).isEqualTo(unknown);
    assertThat(byId.getJsonArray("errors").getJsonObject(0).getString("error"))
        .contains("MCP_MEMORY_NOT_FOUND");

    var byContent = ok(callSupermemory("forget_memory", toolArgs("content", content(0))));
    assertThat(byContent.getBoolean("success")).isFalse();
    assertThat(byContent.getJsonArray("forgotten")).isEmpty();
    assertThat(byContent.getJsonArray("candidates")).isEmpty();

    assertKeyspaceExists(false);

    var response = callSupermemory("add_memory", toolArgs("content", content(0)));
    var added = ok(response);
    assertTextMatchesStructured(response);
    assertThat(added.getString("action")).isEqualTo("save");
    assertThat(added.getBoolean("success")).isTrue();
    assertThat(added.getString("namespace")).isEqualTo("default");
    assertThat(added.getString("containerTag")).isEqualTo("default");
    assertThat(added.getString("message")).isNotBlank();
    assertThat(added.getString("status")).isEqualTo("done");
    assertThat(UUID.fromString(added.getString("id")).version()).isEqualTo(7);

    assertKeyspaceExists(true);
    callToolAndAssert(
        CommandName.Names.LIST_TABLES,
        Map.of("keyspace", KEYSPACE),
        assertStatusOnlyWithJson(
            status ->
                assertThat(status.getJsonArray("tables").getList())
                    .containsExactly(SupermemoryCommands.TABLE)));
    callToolAndAssert(
        CommandName.Names.LIST_INDEXES,
        Map.of("keyspace", KEYSPACE, "table", SupermemoryCommands.TABLE),
        assertStatusOnlyWithJson(
            status ->
                assertThat(status.getJsonArray("indexes").getList())
                    .containsExactly(SupermemoryCommands.VECTOR_INDEX)));
    assertThat(ids(list("default"))).containsExactly(added.getString("id"));
  }

  @Test
  void addSearchListForgetRoundTrip() {
    String container = randomName("rt_");
    String a = add(container, content(0));
    String b = add(container, content(1));
    String c = add(container, content(2));
    String d = add(container, content(3));
    String e = add(container, content(4));

    var searchResponse =
        callSupermemory(
            "search_memory",
            toolArgs(
                "query", content(1), "namespace", container, "limit", 3, "searchMode", "hybrid"));
    var searched = ok(searchResponse);
    assertTextMatchesStructured(searchResponse);
    assertThat(searched.getString("query")).isEqualTo(content(1));
    assertThat(searched.getString("namespace")).isEqualTo(container);
    assertThat(searched.getString("containerTag")).isEqualTo(container);
    var results = searched.getJsonArray("results");
    assertThat(results).hasSize(3);
    assertThat(results.getJsonObject(0).fieldNames()).containsExactlyInAnyOrder("id", "text");
    assertThat(results.getJsonObject(0).getString("id")).isEqualTo(b);
    assertThat(results.getJsonObject(0).getString("text")).isEqualTo(content(1));
    assertThat(searched.getJsonArray("passages")).isEmpty();
    assertThat(searched.getInteger("total")).isEqualTo(3);
    assertThat(searched.getLong("timing")).isNotNegative();

    assertErrorCode(
        callSupermemory(
            "search_memory",
            toolArgs("query", content(1), "namespace", container, "searchMode", "chunks")),
        "MCP_MEMORY_ARGUMENT_NOT_SUPPORTED");

    // containerTag names the same container; another container sees none of these memories.
    var byTag =
        ok(
            callSupermemory(
                "search_memory", toolArgs("query", content(1), "containerTag", container)));
    assertThat(ids(byTag.getJsonArray("results"))).containsExactlyInAnyOrder(a, b, c, d, e);
    var other =
        ok(
            callSupermemory(
                "search_memory", toolArgs("query", content(1), "namespace", randomName("other_"))));
    assertThat(other.getJsonArray("results")).isEmpty();

    var listResponse = callSupermemory("list_memories", toolArgs("namespace", container));
    var listed = ok(listResponse);
    assertTextMatchesStructured(listResponse);
    var entries = listed.getJsonArray("memoryEntries");
    assertThat(ids(entries)).containsExactly(e, d, c, b, a);
    JsonObject newest = entries.getJsonObject(0);
    assertThat(newest.getString("memory")).isEqualTo(content(4));
    assertThat(newest.getInteger("version")).isEqualTo(1);
    assertThat(newest.getBoolean("isLatest")).isTrue();
    assertThat(newest.getBoolean("isForgotten")).isFalse();
    assertThat(Instant.parse(newest.getString("createdAt")))
        .isEqualTo(Instant.parse(newest.getString("updatedAt")));
    assertThat(listed.getJsonObject("pagination"))
        .isEqualTo(
            new JsonObject(
                Map.of("currentPage", 1, "limit", 10, "totalItems", 5, "totalPages", 1)));

    // 3-page walk: first (2), middle (2), partial-last (1), plus past-end (0).
    var pageOne =
        ok(
            callSupermemory(
                "list_memories", toolArgs("namespace", container, "page", 1, "limit", 2)));
    assertThat(ids(pageOne.getJsonArray("memoryEntries"))).containsExactly(e, d);
    assertThat(pageOne.getJsonObject("pagination"))
        .isEqualTo(
            new JsonObject(Map.of("currentPage", 1, "limit", 2, "totalItems", 5, "totalPages", 3)));
    var pageTwo =
        ok(
            callSupermemory(
                "list_memories", toolArgs("namespace", container, "page", 2, "limit", 2)));
    assertThat(ids(pageTwo.getJsonArray("memoryEntries"))).containsExactly(c, b);
    assertThat(pageTwo.getJsonObject("pagination"))
        .isEqualTo(
            new JsonObject(Map.of("currentPage", 2, "limit", 2, "totalItems", 5, "totalPages", 3)));
    var pageThree =
        ok(
            callSupermemory(
                "list_memories", toolArgs("namespace", container, "page", 3, "limit", 2)));
    assertThat(ids(pageThree.getJsonArray("memoryEntries"))).containsExactly(a);
    assertThat(pageThree.getJsonObject("pagination"))
        .isEqualTo(
            new JsonObject(Map.of("currentPage", 3, "limit", 2, "totalItems", 5, "totalPages", 3)));
    var pageFour =
        ok(
            callSupermemory(
                "list_memories", toolArgs("namespace", container, "page", 4, "limit", 2)));
    assertThat(pageFour.getJsonArray("memoryEntries")).isEmpty();

    String unknown = newId();
    var forgetResponse =
        callSupermemory(
            "forget_memory",
            toolArgs("ids", List.of(b, unknown, "not-a-uuid"), "namespace", container));
    var forgot = ok(forgetResponse);
    assertTextMatchesStructured(forgetResponse);
    assertThat(forgot.getString("action")).isEqualTo("forget");
    assertThat(forgot.getBoolean("success")).isTrue();
    assertThat(forgot.getString("id")).isEqualTo(b);
    assertThat(forgot.getString("namespace")).isEqualTo(container);
    assertThat(forgot.getJsonArray("forgotten"))
        .isEqualTo(new JsonArray().add(new JsonObject(Map.of("id", b, "memory", content(1)))));
    var errors = forgot.getJsonArray("errors");
    assertThat(errors).hasSize(2);
    assertThat(errors.getJsonObject(0).getString("id")).isEqualTo(unknown);
    assertThat(errors.getJsonObject(0).getString("error")).contains("MCP_MEMORY_NOT_FOUND");
    assertThat(errors.getJsonObject(1).getString("id")).isEqualTo("not-a-uuid");
    assertThat(errors.getJsonObject(1).getString("error")).contains("MCP_MEMORY_INVALID_ARGUMENT");
    assertThat(forgot.getJsonArray("candidates")).isEmpty();

    assertThat(ids(list(container))).containsExactly(e, d, c, a);
  }

  @Test
  void forgetByContent() {
    String container = randomName("fc_");
    String quilt = add(container, content(3));
    String display = add(container, content(4));

    var forgot =
        ok(
            callSupermemory(
                "forget_memory",
                toolArgs("content", "  " + content(3) + "\n", "namespace", container)));
    assertThat(forgot.getBoolean("success")).isTrue();
    assertThat(forgot.getJsonArray("forgotten"))
        .isEqualTo(new JsonArray().add(new JsonObject(Map.of("id", quilt, "memory", content(3)))));
    assertThat(forgot.getJsonArray("candidates")).isEmpty();
    assertThat(ids(list(container))).containsExactly(display);

    // No exact match: nothing is deleted and the closest memories come back as candidates.
    var missed =
        ok(
            callSupermemory(
                "forget_memory", toolArgs("content", content(5), "namespace", container)));
    assertThat(missed.getBoolean("success")).isFalse();
    assertThat(missed.getJsonArray("forgotten")).isEmpty();
    assertThat(missed.getJsonArray("candidates"))
        .isEqualTo(new JsonArray().add(new JsonObject(Map.of("id", display, "text", content(4)))));
    assertThat(ids(list(container))).containsExactly(display);
  }

  @Test
  void toolsListHasExactlyTheFourTools() {
    supermemory
        .when()
        .toolsList(
            page -> {
              Map<String, ToolInfo> tools = new HashMap<>();
              page.tools().forEach(t -> tools.put(t.name(), t));
              assertThat(tools.keySet()).isEqualTo(TOOL_NAMES);
              assertThat(page.nextCursor()).isNull();
              tools
                  .values()
                  .forEach(t -> assertThat(t.description()).contains("Supermemory-compatible"));

              assertArguments(tools.get("add_memory"), "content", "namespace", "containerTag");
              assertArguments(
                  tools.get("search_memory"),
                  "query",
                  "limit",
                  "searchMode",
                  "includeStructuredPassages",
                  "cursor",
                  "filter",
                  "namespaces",
                  "namespace",
                  "containerTag");
              assertArguments(
                  tools.get("list_memories"), "page", "limit", "namespace", "containerTag");
              assertArguments(
                  tools.get("forget_memory"), "ids", "content", "namespace", "containerTag");
              assertThat(tools.get("add_memory").inputSchema().getJsonArray("required"))
                  .containsExactly("content");
              assertThat(tools.get("search_memory").inputSchema().getJsonArray("required"))
                  .containsExactly("query");
              assertThat(
                      tools
                          .get("forget_memory")
                          .inputSchema()
                          .getJsonObject("properties")
                          .getJsonObject("ids")
                          .getString("type"))
                  .isEqualTo("array");

              var add = tools.get("add_memory").annotations().orElseThrow();
              assertThat(add.readOnlyHint()).isFalse();
              assertThat(add.destructiveHint()).isFalse();
              for (String read : List.of("search_memory", "list_memories")) {
                var hints = tools.get(read).annotations().orElseThrow();
                assertThat(hints.readOnlyHint()).as(read).isTrue();
                assertThat(hints.destructiveHint()).as(read).isFalse();
              }
              var forget = tools.get("forget_memory").annotations().orElseThrow();
              assertThat(forget.readOnlyHint()).isFalse();
              assertThat(forget.destructiveHint()).isTrue();
            })
        .thenAssertResults();
  }

  private static void assertArguments(ToolInfo tool, String... names) {
    assertThat(tool.inputSchema().getJsonObject("properties").fieldNames())
        .as(tool.name())
        .containsExactlyInAnyOrder(names);
  }
}
