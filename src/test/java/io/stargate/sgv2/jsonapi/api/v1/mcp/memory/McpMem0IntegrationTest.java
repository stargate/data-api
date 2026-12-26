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
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0.Mem0Commands;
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
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Integration tests for the Mem0-compatible tools at {@code /v1/mcp/common/mem0}. Every test is
 * self-contained and independent of execution order.
 */
@QuarkusIntegrationTest
@WithTestResource(value = DseTestResource.class)
class McpMem0IntegrationTest extends McpMemoryTestSupport {
  private static final String MEM0_PATH = "/v1/mcp/common/mem0";
  private static final String KEYSPACE = MemoryFramework.MEM0.keyspace();
  private static final Set<String> TOOL_NAMES =
      Set.of(
          "add_memory",
          "search_memories",
          "get_memories",
          "get_memory",
          "update_memory",
          "delete_memory",
          "delete_all_memories");

  private McpStreamableTestClient mem0;

  @BeforeAll
  void startWithoutTheKeyspace() {
    dropKeyspace(KEYSPACE);
    mem0 = newEmbeddingClient(MEM0_PATH);
  }

  @AfterAll
  void cleanUp() {
    if (mem0 != null) {
      mem0.disconnect();
    }
    dropKeyspace(KEYSPACE);
  }

  private ToolResponse callMem0(String tool, Map<String, Object> args) {
    return call(mem0, tool, args);
  }

  private static String content(int index) {
    return SAMPLE_VECTORIZE_CONTENTS.get(index);
  }

  /** Adds one memory and returns its id. */
  private String add(Map<String, Object> args) {
    var results = ok(callMem0("add_memory", args)).getJsonArray("results");
    assertThat(results).hasSize(1);
    return results.getJsonObject(0).getString("id");
  }

  private JsonArray search(Map<String, Object> args) {
    return ok(callMem0("search_memories", args)).getJsonArray("results");
  }

  private static List<String> ids(JsonArray results) {
    List<String> ids = new ArrayList<>();
    for (int i = 0; i < results.size(); i++) {
      ids.add(results.getJsonObject(i).getString("id"));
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

    assertThat(search(toolArgs("query", content(0), "user_id", "alice"))).isEmpty();
    assertThat(search(toolArgs("query", content(0)))).isEmpty();

    var listed = ok(callMem0("get_memories", Map.of()));
    assertThat(listed.getInteger("count")).isZero();
    assertThat(listed.getValue("next")).isNull();
    assertThat(listed.getValue("previous")).isNull();
    assertThat(listed.getJsonArray("results")).isEmpty();

    String missingId = newId();
    assertErrorCode(
        callMem0("get_memory", toolArgs("memory_id", missingId)), "MCP_MEMORY_NOT_FOUND");
    assertErrorCode(
        callMem0("update_memory", toolArgs("memory_id", missingId, "text", "x")),
        "MCP_MEMORY_NOT_FOUND");
    assertErrorCode(
        callMem0("delete_memory", toolArgs("memory_id", missingId)), "MCP_MEMORY_NOT_FOUND");
    assertThat(
            ok(callMem0("delete_all_memories", toolArgs("user_id", "alice"))).getInteger("deleted"))
        .isZero();

    assertKeyspaceExists(false);

    String user = randomName("first_");
    var response = callMem0("add_memory", toolArgs("text", content(0), "user_id", user));
    var added = ok(response);
    assertTextMatchesStructured(response);
    assertThat(added.fieldNames()).containsExactly("results");
    var item = added.getJsonArray("results").getJsonObject(0);
    assertThat(item.fieldNames())
        .containsExactlyInAnyOrder("id", "memory", "event", "actor_id", "role");
    assertThat(item.getString("memory")).isEqualTo(content(0));
    assertThat(item.getString("event")).isEqualTo("ADD");
    assertThat(item.getString("role")).isEqualTo("user");
    assertThat(item.getValue("actor_id")).isNull();
    String id = item.getString("id");
    assertThat(UUID.fromString(id).version()).isEqualTo(7);

    assertKeyspaceExists(true);
    callToolAndAssert(
        CommandName.Names.LIST_TABLES,
        Map.of("keyspace", KEYSPACE),
        assertStatusOnlyWithJson(
            status ->
                assertThat(status.getJsonArray("tables").getList())
                    .containsExactly(Mem0Commands.TABLE)));
    callToolAndAssert(
        CommandName.Names.LIST_INDEXES,
        Map.of("keyspace", KEYSPACE, "table", Mem0Commands.TABLE),
        assertStatusOnlyWithJson(
            status ->
                assertThat(status.getJsonArray("indexes").getList())
                    .containsExactlyInAnyOrder(
                        "memories_memory_vector",
                        "memories_user_id",
                        "memories_agent_id",
                        "memories_app_id",
                        "memories_run_id",
                        "memories_metadata",
                        "memories_created_at",
                        "memories_updated_at")));

    var stored = ok(callMem0("get_memory", toolArgs("memory_id", id)));
    assertThat(stored.fieldNames())
        .containsExactlyInAnyOrder(
            "id", "memory", "user_id", "metadata", "created_at", "updated_at");
    assertThat(stored.getString("user_id")).isEqualTo(user);
    assertThat(stored.getJsonObject("metadata")).isEqualTo(new JsonObject().put("role", "user"));
  }

  @Test
  void addThenSearchByUserId() {
    String user = randomName("alice_");
    String other = randomName("bob_");
    String text = add(toolArgs("text", content(0), "user_id", user));
    var fromMessages =
        ok(callMem0(
                "add_memory",
                toolArgs(
                    "messages",
                    List.of(
                        Map.of("role", "system", "content", "Be brief."),
                        Map.of("role", "user", "content", content(1), "name", "alice_k"),
                        Map.of("role", "assistant", "content", content(2))),
                    "user_id",
                    user)))
            .getJsonArray("results");
    assertThat(fromMessages).hasSize(2);
    assertThat(fromMessages.getJsonObject(0).getString("role")).isEqualTo("user");
    assertThat(fromMessages.getJsonObject(0).getString("actor_id")).isEqualTo("alice_k");
    assertThat(fromMessages.getJsonObject(1).getString("role")).isEqualTo("assistant");
    String userTurn = fromMessages.getJsonObject(0).getString("id");
    String assistantTurn = fromMessages.getJsonObject(1).getString("id");
    add(toolArgs("text", content(1), "user_id", other));

    // The top-level id.
    var response = callMem0("search_memories", toolArgs("query", content(1), "user_id", user));
    assertTextMatchesStructured(response);
    var byTopLevel = ok(response).getJsonArray("results");
    assertThat(ids(byTopLevel)).containsExactlyInAnyOrder(text, userTurn, assistantTurn);
    JsonObject best = byTopLevel.getJsonObject(0);
    assertThat(best.getString("id")).isEqualTo(userTurn);
    assertThat(best.fieldNames())
        .containsExactlyInAnyOrder(
            "id", "memory", "user_id", "metadata", "created_at", "updated_at");
    assertThat(best.getString("memory")).isEqualTo(content(1));
    assertThat(best.getJsonObject("metadata"))
        .isEqualTo(new JsonObject().put("role", "user").put("actor_id", "alice_k"));

    // The same scope as a Mem0 filter.
    var byFilter =
        search(
            toolArgs(
                "query", content(1), "filters", Map.of("AND", List.of(Map.of("user_id", user)))));
    assertThat(ids(byFilter)).containsExactlyElementsOf(ids(byTopLevel));

    assertThat(ids(search(toolArgs("query", content(1), "user_id", user, "top_k", 1))))
        .containsExactly(userTurn);
    assertThat(ids(search(toolArgs("query", content(1), "user_id", user, "limit", 2)))).hasSize(2);
  }

  @Test
  void searchByRunIdAlone() {
    String run = randomName("run_");
    String byUser = add(toolArgs("text", content(0), "user_id", randomName("u_"), "run_id", run));
    String byAgent = add(toolArgs("text", content(1), "agent_id", randomName("a_"), "run_id", run));
    add(toolArgs("text", content(2), "user_id", randomName("u_"), "run_id", randomName("run_")));

    assertThat(ids(search(toolArgs("query", content(0), "run_id", run))))
        .containsExactlyInAnyOrder(byUser, byAgent);
    var listed = ok(callMem0("get_memories", toolArgs("run_id", run)));
    assertThat(listed.getInteger("count")).isEqualTo(2);
    assertThat(ids(listed.getJsonArray("results"))).containsExactly(byAgent, byUser);
  }

  @Test
  void orAcrossUserAndAgent() {
    String user = randomName("u_");
    String agent = randomName("a_");
    String a = add(toolArgs("text", content(0), "user_id", user));
    String b = add(toolArgs("text", content(1), "agent_id", agent));
    add(toolArgs("text", content(2), "user_id", randomName("u_")));
    var either = Map.of("OR", List.of(Map.of("user_id", user), Map.of("agent_id", agent)));

    assertThat(ids(search(toolArgs("query", content(1), "filters", either)))).containsExactly(b, a);

    // A sorted list with the same $or.
    var listed = ok(callMem0("get_memories", toolArgs("filters", either)));
    assertThat(listed.getInteger("count")).isEqualTo(2);
    assertThat(ids(listed.getJsonArray("results"))).containsExactly(b, a);
  }

  @Test
  void getMemoriesPagesNewestFirst() {
    String user = randomName("pages_");
    String a = add(toolArgs("text", content(0), "user_id", user));
    String b = add(toolArgs("text", content(1), "user_id", user));
    String c = add(toolArgs("text", content(2), "user_id", user));
    String d = add(toolArgs("text", content(3), "user_id", user));
    String e = add(toolArgs("text", content(4), "user_id", user));

    // Three pages: first (2), middle (2), partial-last (1), plus past-end (0).
    var first = ok(callMem0("get_memories", toolArgs("user_id", user, "page_size", 2)));
    assertThat(first.fieldNames()).containsExactly("count", "next", "previous", "results");
    assertThat(first.getInteger("count")).isEqualTo(5);
    assertThat(first.getInteger("next")).isEqualTo(2);
    assertThat(first.getValue("previous")).isNull();
    assertThat(ids(first.getJsonArray("results"))).containsExactly(e, d);

    var second = ok(callMem0("get_memories", toolArgs("user_id", user, "page", 2, "page_size", 2)));
    assertThat(second.getInteger("count")).isEqualTo(5);
    assertThat(second.getInteger("next")).isEqualTo(3);
    assertThat(second.getInteger("previous")).isEqualTo(1);
    assertThat(ids(second.getJsonArray("results"))).containsExactly(c, b);

    var third = ok(callMem0("get_memories", toolArgs("user_id", user, "page", 3, "page_size", 2)));
    assertThat(third.getInteger("count")).isEqualTo(5);
    assertThat(third.getValue("next")).isNull();
    assertThat(third.getInteger("previous")).isEqualTo(2);
    assertThat(ids(third.getJsonArray("results"))).containsExactly(a);

    var past = ok(callMem0("get_memories", toolArgs("user_id", user, "page", 4, "page_size", 2)));
    assertThat(past.getInteger("count")).isEqualTo(5);
    assertThat(past.getValue("next")).isNull();
    assertThat(past.getInteger("previous")).isEqualTo(3);
    assertThat(past.getJsonArray("results")).isEmpty();

    var capped =
        ok(callMem0("get_memories", toolArgs("user_id", user, "page_size", 2, "top_k", 1)));
    assertThat(ids(capped.getJsonArray("results"))).containsExactly(e);
  }

  @Test
  void inFilterAndDefaultUserAppIdReadWorkEndToEnd() {
    String u1 = randomName("in1_");
    String u2 = randomName("in2_");
    String agent = randomName("ag_");
    String m1 = add(toolArgs("text", content(0), "user_id", u1, "agent_id", agent));
    String m2 = add(toolArgs("text", content(1), "user_id", u2, "agent_id", agent));
    add(toolArgs("text", content(2), "user_id", randomName("other_"), "agent_id", agent));

    var inFilter = Map.of("user_id", Map.of("in", List.of(u1, u2)), "agent_id", agent);
    assertThat(ids(search(toolArgs("query", content(0), "filters", inFilter))))
        .containsExactlyInAnyOrder(m1, m2);
    var listedIn = ok(callMem0("get_memories", toolArgs("filters", inFilter)));
    assertThat(listedIn.getInteger("count")).isEqualTo(2);
    assertThat(ids(listedIn.getJsonArray("results"))).containsExactly(m2, m1);

    // app_id-only write and read both scope to default user "mem0-mcp".
    String app = randomName("app_");
    String appMem = add(toolArgs("text", content(3), "app_id", app));
    assertThat(ids(search(toolArgs("query", content(3), "app_id", app)))).containsExactly(appMem);
    var appListed = ok(callMem0("get_memories", toolArgs("app_id", app)));
    assertThat(appListed.getInteger("count")).isEqualTo(1);
    assertThat(ids(appListed.getJsonArray("results"))).containsExactly(appMem);
  }

  @Test
  void metadataTypesRoundTripAndFilter() {
    String user = randomName("meta_");
    var metadata =
        new JsonObject()
            .put("s", "v")
            .put("n", 1)
            .put("b", true)
            .putNull("z")
            .put("o", new JsonObject().put("a", 1));
    String first = add(toolArgs("text", content(0), "user_id", user, "metadata", metadata));
    String second =
        add(toolArgs("text", content(1), "user_id", user, "metadata", Map.of("s", "w", "n", 1)));

    var stored = ok(callMem0("get_memory", toolArgs("memory_id", first)));
    assertThat(stored.getJsonObject("metadata")).isEqualTo(metadata.copy().put("role", "user"));

    // Inside a vector search.
    assertThat(
            ids(
                search(
                    toolArgs(
                        "query",
                        content(1),
                        "filters",
                        Map.of("user_id", user, "metadata", Map.of("s", "v"))))))
        .containsExactly(first);
    // Inside an $or branch of a vector search.
    assertThat(
            ids(
                search(
                    toolArgs(
                        "query",
                        content(1),
                        "filters",
                        Map.of(
                            "OR",
                            List.of(
                                Map.of("user_id", user, "metadata", Map.of("n", 1, "b", true)),
                                Map.of("user_id", randomName("none_"))))))))
        .containsExactly(first);
    // Inside a sorted list.
    var both =
        ok(
            callMem0(
                "get_memories",
                toolArgs("filters", Map.of("user_id", user, "metadata", Map.of("n", 1)))));
    assertThat(both.getInteger("count")).isEqualTo(2);
    assertThat(ids(both.getJsonArray("results"))).containsExactly(second, first);
    var objectValue =
        ok(
            callMem0(
                "get_memories",
                toolArgs(
                    "filters", Map.of("user_id", user, "metadata", Map.of("o", Map.of("a", 1))))));
    assertThat(ids(objectValue.getJsonArray("results"))).containsExactly(first);
  }

  /**
   * Every condition of an OR branch must hold. The Data API reads the keys of an object inside
   * {@code $or} as alternatives, so the adapter sends each branch as one {@code $and}; without it
   * these reads return other users' memories.
   */
  @Test
  void orBranchesKeepEveryCondition() {
    String user = randomName("branch_");
    String first =
        add(toolArgs("text", content(0), "user_id", user, "metadata", Map.of("n", 1, "b", true)));
    add(toolArgs("text", content(1), "user_id", user, "metadata", Map.of("n", 1)));
    var two = Map.of("n", 1, "b", true);
    var none = Map.of("user_id", randomName("none_"));
    var soft = new SoftAssertions();
    soft.assertThat(
            ids(
                search(
                    toolArgs(
                        "query", content(1), "filters", Map.of("user_id", user, "metadata", two)))))
        .as("vector search, two metadata entries")
        .containsExactly(first);
    soft.assertThat(
            ids(
                ok(callMem0(
                        "get_memories",
                        toolArgs("filters", Map.of("user_id", user, "metadata", two))))
                    .getJsonArray("results")))
        .as("sorted list, two metadata entries")
        .containsExactly(first);
    var orTwo = Map.of("OR", List.of(Map.of("user_id", user, "metadata", two), none));
    var listedOr = ok(callMem0("get_memories", toolArgs("filters", orTwo)));
    soft.assertThat(ids(listedOr.getJsonArray("results")))
        .as("sorted list, OR branch with two metadata entries")
        .containsExactly(first);
    soft.assertThat(listedOr.getInteger("count"))
        .as("count, OR branch with two metadata entries")
        .isEqualTo(1);
    soft.assertThat(ids(search(toolArgs("query", content(1), "filters", orTwo))))
        .as("vector search, OR branch with two metadata entries")
        .containsExactly(first);
    var orOne = Map.of("OR", List.of(Map.of("user_id", user, "metadata", Map.of("b", true)), none));
    soft.assertThat(ids(search(toolArgs("query", content(1), "filters", orOne))))
        .as("vector search, OR branch with user and one metadata entry")
        .containsExactly(first);
    // Ids only: another user's memory in the same run must not match the first branch.
    String run = randomName("run_");
    String mine = add(toolArgs("text", content(3), "user_id", user, "run_id", run));
    add(toolArgs("text", content(3), "user_id", randomName("other_"), "run_id", run));
    var idsOnly = Map.of("OR", List.of(Map.of("user_id", user, "run_id", run), none));
    soft.assertThat(ids(search(toolArgs("query", content(3), "filters", idsOnly))))
        .as("vector search, OR branch with two ids")
        .containsExactly(mine);
    soft.assertThat(
            ids(ok(callMem0("get_memories", toolArgs("filters", idsOnly))).getJsonArray("results")))
        .as("sorted list, OR branch with two ids")
        .containsExactly(mine);
    // A time range inside a branch: both bounds must hold.
    var range =
        Map.of(
            "OR",
            List.of(
                Map.of(
                    "user_id", user, "created_at", Map.of("gte", "2000-01-01", "lt", "2000-01-02")),
                none));
    soft.assertThat(
            ids(ok(callMem0("get_memories", toolArgs("filters", range))).getJsonArray("results")))
        .as("sorted list, OR branch with a time range")
        .isEmpty();
    soft.assertAll();
  }

  @Test
  void getUpdateDeleteById() {
    String user = randomName("crud_");
    String run = randomName("run_");
    String id = add(toolArgs("text", content(0), "user_id", user, "run_id", run));

    var stored = ok(callMem0("get_memory", toolArgs("memory_id", id)));
    assertThat(stored.fieldNames())
        .containsExactlyInAnyOrder(
            "id", "memory", "user_id", "run_id", "metadata", "created_at", "updated_at");
    Instant created = Instant.parse(stored.getString("created_at"));

    var byText = ok(callMem0("update_memory", toolArgs("memory_id", id, "text", content(1))));
    assertThat(byText.getString("id")).isEqualTo(id);
    assertThat(byText.getString("memory")).isEqualTo(content(1));
    assertThat(byText.getString("user_id")).isEqualTo(user);
    assertThat(byText.getString("run_id")).isEqualTo(run);
    assertThat(Instant.parse(byText.getString("updated_at"))).isAfterOrEqualTo(created);
    // The new text was embedded again.
    assertThat(ids(search(toolArgs("query", content(1), "user_id", user, "top_k", 1))))
        .containsExactly(id);

    var byData =
        ok(
            callMem0(
                "update_memory",
                toolArgs("memory_id", id, "data", content(2), "metadata", Map.of("k", "v"))));
    assertThat(byData.getString("memory")).isEqualTo(content(2));
    assertThat(byData.getJsonObject("metadata")).isEqualTo(new JsonObject().put("k", "v"));
    var reread = ok(callMem0("get_memory", toolArgs("memory_id", id)));
    assertThat(reread.getString("memory")).isEqualTo(content(2));
    assertThat(reread.getJsonObject("metadata")).isEqualTo(new JsonObject().put("k", "v"));
    assertThat(reread.getString("user_id")).isEqualTo(user);
    assertThat(reread.getString("run_id")).isEqualTo(run);
    assertThat(Instant.parse(reread.getString("created_at"))).isEqualTo(created);

    // Empty metadata clears stored metadata via $unset.
    var cleared = ok(callMem0("update_memory", toolArgs("memory_id", id, "metadata", Map.of())));
    assertThat(cleared.getJsonObject("metadata")).isEqualTo(new JsonObject());
    assertThat(ok(callMem0("get_memory", toolArgs("memory_id", id))).getJsonObject("metadata"))
        .isEqualTo(new JsonObject());

    assertErrorCode(
        callMem0("update_memory", toolArgs("memory_id", id, "text", "a", "data", "b")),
        "MCP_MEMORY_INVALID_ARGUMENT");
    assertErrorCode(
        callMem0("get_memory", toolArgs("memory_id", "not-a-uuid")), "MCP_MEMORY_INVALID_ARGUMENT");

    var deleted = ok(callMem0("delete_memory", toolArgs("memory_id", id)));
    assertThat(deleted).isEqualTo(new JsonObject().put("message", "Memory deleted successfully!"));
    assertErrorCode(callMem0("get_memory", toolArgs("memory_id", id)), "MCP_MEMORY_NOT_FOUND");
    assertErrorCode(callMem0("delete_memory", toolArgs("memory_id", id)), "MCP_MEMORY_NOT_FOUND");
  }

  @Test
  void deleteAllForRunKeepsOtherRuns() {
    String user = randomName("del_");
    String run = randomName("run_");
    // Delete >8 rows to exercise DELETE_CONCURRENCY = 8 against real CDI + database.
    for (int i = 0; i < 10; i++) {
      add(
          toolArgs(
              "text",
              content(i % SAMPLE_VECTORIZE_CONTENTS.size()),
              "user_id",
              user,
              "run_id",
              run));
    }
    String kept = add(toolArgs("text", content(2), "user_id", user, "run_id", randomName("run_")));

    var deleted = ok(callMem0("delete_all_memories", toolArgs("user_id", user, "run_id", run)));
    assertThat(deleted.fieldNames()).containsExactly("message", "deleted");
    assertThat(deleted.getInteger("deleted")).isEqualTo(10);

    var left = ok(callMem0("get_memories", toolArgs("user_id", user)));
    assertThat(left.getInteger("count")).isEqualTo(1);
    assertThat(ids(left.getJsonArray("results"))).containsExactly(kept);

    assertErrorCode(callMem0("delete_all_memories", Map.of()), "MCP_MEMORY_INVALID_ARGUMENT");
    assertThat(
            ok(callMem0("delete_all_memories", toolArgs("app_id", randomName("app_"))))
                .getInteger("deleted"))
        .isZero();
  }

  @Test
  void unsupportedArgumentsAtDefaultAreAccepted() {
    String user = randomName("compat_");
    add(toolArgs("text", content(0), "user_id", user, "infer", true, "enable_graph", false));
    assertThat(
            search(
                toolArgs(
                    "query", content(0), "user_id", user, "threshold", 0.1, "enable_graph", false)))
        .hasSize(1);
    assertErrorCode(
        callMem0(
            "search_memories", toolArgs("query", content(0), "user_id", user, "threshold", 0.5)),
        "MCP_MEMORY_ARGUMENT_NOT_SUPPORTED");
    assertErrorCode(
        callMem0("add_memory", toolArgs("text", "x", "user_id", user, "enable_graph", true)),
        "MCP_MEMORY_ARGUMENT_NOT_SUPPORTED");
  }

  @Test
  void toolsListHasExactlyTheSevenTools() {
    mem0.when()
        .toolsList(
            page -> {
              Map<String, ToolInfo> tools = new HashMap<>();
              page.tools().forEach(t -> tools.put(t.name(), t));
              assertThat(tools.keySet()).isEqualTo(TOOL_NAMES);
              assertThat(page.nextCursor()).isNull();
              tools.values().forEach(t -> assertThat(t.description()).contains("Mem0-compatible"));

              assertArguments(
                  tools.get("add_memory"),
                  "text",
                  "messages",
                  "user_id",
                  "agent_id",
                  "app_id",
                  "run_id",
                  "metadata",
                  "infer",
                  "enable_graph");
              assertArguments(
                  tools.get("search_memories"),
                  "query",
                  "filters",
                  "user_id",
                  "agent_id",
                  "app_id",
                  "run_id",
                  "top_k",
                  "limit",
                  "threshold",
                  "enable_graph");
              assertArguments(
                  tools.get("get_memories"),
                  "filters",
                  "user_id",
                  "agent_id",
                  "app_id",
                  "run_id",
                  "page",
                  "page_size",
                  "top_k",
                  "enable_graph");
              assertArguments(tools.get("get_memory"), "memory_id");
              assertArguments(tools.get("update_memory"), "memory_id", "text", "data", "metadata");
              assertArguments(tools.get("delete_memory"), "memory_id");
              assertArguments(
                  tools.get("delete_all_memories"), "user_id", "agent_id", "app_id", "run_id");

              for (String tool : List.of("add_memory", "get_memories", "delete_all_memories")) {
                JsonArray required = tools.get(tool).inputSchema().getJsonArray("required");
                assertThat(required == null || required.isEmpty()).as(tool).isTrue();
              }
              assertThat(tools.get("search_memories").inputSchema().getJsonArray("required"))
                  .containsExactly("query");
              for (String tool : List.of("get_memory", "update_memory", "delete_memory")) {
                assertThat(tools.get(tool).inputSchema().getJsonArray("required"))
                    .as(tool)
                    .containsExactly("memory_id");
              }
              assertThat(
                      tools
                          .get("add_memory")
                          .inputSchema()
                          .getJsonObject("properties")
                          .getJsonObject("messages")
                          .getString("type"))
                  .isEqualTo("array");

              var add = tools.get("add_memory").annotations().orElseThrow();
              assertThat(add.readOnlyHint()).isFalse();
              assertThat(add.destructiveHint()).isFalse();
              for (String read : List.of("search_memories", "get_memories", "get_memory")) {
                var hints = tools.get(read).annotations().orElseThrow();
                assertThat(hints.readOnlyHint()).as(read).isTrue();
                assertThat(hints.destructiveHint()).as(read).isFalse();
              }
              for (String delete : List.of("delete_memory", "delete_all_memories")) {
                var hints = tools.get(delete).annotations().orElseThrow();
                assertThat(hints.readOnlyHint()).as(delete).isFalse();
                assertThat(hints.destructiveHint()).as(delete).isTrue();
              }
            })
        .thenAssertResults();
  }

  private static void assertArguments(ToolInfo tool, String... names) {
    assertThat(tool.inputSchema().getJsonObject("properties").fieldNames())
        .as(tool.name())
        .containsExactlyInAnyOrder(names);
  }
}
