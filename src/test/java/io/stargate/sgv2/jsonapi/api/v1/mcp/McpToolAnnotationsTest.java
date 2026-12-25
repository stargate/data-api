package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.request;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.rpcPayload;
import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.stargate.sgv2.jsonapi.testresource.NoGlobalResourcesTestProfile;
import java.net.URI;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Checks the behavior hints clients receive from the registered tools over HTTP. */
@QuarkusTest
@TestProfile(McpToolAnnotationsTest.AllEndpointsProfile.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class McpToolAnnotationsTest {
  private final Map<String, Map<String, Object>> tools = new HashMap<>();
  private final Map<String, Map<String, Object>> memoryTools = new HashMap<>();
  private final Map<String, Map<String, Object>> mem0Tools = new HashMap<>();
  private final Map<String, Map<String, Object>> mnemoverseTools = new HashMap<>();
  private final Map<String, Map<String, Object>> supermemoryTools = new HashMap<>();

  @TestHTTPResource("/v1/mcp")
  URI endpoint;

  @TestHTTPResource("/v1/mcp/memory")
  URI memoryEndpoint;

  @TestHTTPResource("/v1/mcp/common/mem0")
  URI mem0Endpoint;

  @TestHTTPResource("/v1/mcp/common/mnemoverse")
  URI mnemoverseEndpoint;

  @TestHTTPResource("/v1/mcp/common/supermemory")
  URI supermemoryEndpoint;

  @BeforeAll
  void listTools() {
    listTools(endpoint, tools);
    listTools(memoryEndpoint, memoryTools);
    listTools(mem0Endpoint, mem0Tools);
    listTools(mnemoverseEndpoint, mnemoverseTools);
    listTools(supermemoryEndpoint, supermemoryTools);
  }

  private static void listTools(URI target, Map<String, Map<String, Object>> out) {
    List<Map<String, Object>> registeredTools =
        request("tools/list")
            .header("Token", "annotations-test-credential")
            .body(rpcPayload(1, "tools/list", Map.of()))
            .post(target)
            .then()
            .statusCode(200)
            .extract()
            .jsonPath()
            .getList("result.tools");
    for (var tool : registeredTools) {
      assertThat(out.put((String) tool.get("name"), tool)).isNull();
    }
  }

  @Test
  void registersOnlyTheReviewedTools() {
    assertThat(tools).hasSize(35);
    assertThat(memoryTools).hasSize(5);
    assertThat(mem0Tools).hasSize(7);
    assertThat(mnemoverseTools).hasSize(3);
    assertThat(supermemoryTools).hasSize(4);
  }

  @Test
  void everyRegisteredToolHasAnOAuthScope() {
    for (var catalog : List.of(tools, memoryTools, mem0Tools, mnemoverseTools, supermemoryTools)) {
      assertThat(catalog.keySet())
          .allSatisfy(name -> assertThat(McpOAuthScope.requiredForTool(name)).as(name).isPresent());
    }
  }

  @Test
  void toolsThatAcceptATableSaySo() {
    var shared =
        tools.values().stream()
            .filter(tool -> tool.get("inputSchema").toString().contains("collection or table"))
            .toList();
    assertThat(shared).hasSize(7);
    assertThat(shared)
        .allSatisfy(tool -> assertThat((String) tool.get("description")).contains("table"));
  }

  @Test
  void instructionsNameToolsThatExist() {
    String instructions =
        request("server/discover")
            .header("Token", "annotations-test-credential")
            .body(rpcPayload(1, "server/discover", Map.of()))
            .post(endpoint)
            .then()
            .statusCode(200)
            .extract()
            .path("result.instructions");
    for (var name : List.of("findKeyspaces", "findCollections", "listTables")) {
      assertThat(instructions).contains(name);
      assertThat(tools).containsKey(name);
    }
    assertThat(instructions).contains("{\"$date\": <milliseconds");
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource({
    "createKeyspace, false, false, true, false",
    "dropKeyspace, false, true, true, false",
    "findKeyspaces, true, false, true, false",
    "findEmbeddingProviders, true, false, true, false",
    "findRerankingProviders, true, false, true, false",
    "createCollection, false, false, true, false",
    "deleteCollection, false, true, true, false",
    "findCollections, true, false, true, false",
    "alterType, false, true, false, false",
    "createTable, false, false, true, false",
    "createType, false, false, true, false",
    "dropIndex, false, true, true, false",
    "dropTable, false, true, true, false",
    "dropType, false, true, true, false",
    "listTables, true, false, true, false",
    "listTypes, true, false, true, false",
    "alterTable, false, true, false, false",
    "countDocuments, true, false, true, false",
    "createIndex, false, false, true, false",
    "createTextIndex, false, false, true, false",
    "createVectorIndex, false, false, true, false",
    "deleteMany, false, true, false, false",
    "deleteOne, false, true, false, true",
    "estimatedDocumentCount, true, false, true, false",
    "findAndRerank, true, false, false, true",
    "find, true, false, false, true",
    "findOneAndDelete, false, true, false, true",
    "findOneAndReplace, false, true, false, true",
    "findOneAndUpdate, false, true, false, true",
    "findOne, true, false, false, true",
    "listIndexes, true, false, true, false",
    "insertMany, false, true, false, true",
    "insertOne, false, true, false, true",
    "updateMany, false, true, false, true",
    "updateOne, false, true, false, true"
  })
  void publishesReviewedBehaviorHints(
      String name, boolean readOnly, boolean destructive, boolean idempotent, boolean openWorld) {
    assertThat(tools).containsKey(name);
    assertThat(tools.get(name))
        .as("Behavior hints for %s", name)
        .containsEntry(
            "annotations",
            Map.of(
                "readOnlyHint", readOnly,
                "destructiveHint", destructive,
                "idempotentHint", idempotent,
                "openWorldHint", openWorld));
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource({
    "store_memory, false, false, false, false",
    "search_memory, true, false, true, false",
    "list_memories, true, false, true, false",
    "update_memory, false, true, true, false",
    "delete_memory, false, true, true, false"
  })
  void publishesReviewedMemoryBehaviorHints(
      String name, boolean readOnly, boolean destructive, boolean idempotent, boolean openWorld) {
    assertHints(memoryTools, name, readOnly, destructive, idempotent, openWorld);
  }

  @ParameterizedTest(name = "mem0/{0}")
  @CsvSource({
    "add_memory, false, false, false, false",
    "search_memories, true, false, true, false",
    "get_memories, true, false, true, false",
    "get_memory, true, false, true, false",
    "update_memory, false, true, true, false",
    "delete_memory, false, true, true, false",
    "delete_all_memories, false, true, true, false"
  })
  void publishesReviewedMem0BehaviorHints(
      String name, boolean readOnly, boolean destructive, boolean idempotent, boolean openWorld) {
    assertHints(mem0Tools, name, readOnly, destructive, idempotent, openWorld);
  }

  @ParameterizedTest(name = "mnemoverse/{0}")
  @CsvSource({
    "memory_write, false, false, false, false",
    "memory_read, true, false, true, false",
    "memory_list_recent, true, false, true, false"
  })
  void publishesReviewedMnemoverseBehaviorHints(
      String name, boolean readOnly, boolean destructive, boolean idempotent, boolean openWorld) {
    assertHints(mnemoverseTools, name, readOnly, destructive, idempotent, openWorld);
  }

  @ParameterizedTest(name = "supermemory/{0}")
  @CsvSource({
    "add_memory, false, false, false, false",
    "search_memory, true, false, true, false",
    "list_memories, true, false, true, false",
    "forget_memory, false, true, false, false"
  })
  void publishesReviewedSupermemoryBehaviorHints(
      String name, boolean readOnly, boolean destructive, boolean idempotent, boolean openWorld) {
    assertHints(supermemoryTools, name, readOnly, destructive, idempotent, openWorld);
  }

  private static void assertHints(
      Map<String, Map<String, Object>> catalog,
      String name,
      boolean readOnly,
      boolean destructive,
      boolean idempotent,
      boolean openWorld) {
    assertThat(catalog).containsKey(name);
    assertThat(catalog.get(name))
        .as("Behavior hints for %s", name)
        .containsEntry(
            "annotations",
            Map.of(
                "readOnlyHint", readOnly,
                "destructiveHint", destructive,
                "idempotentHint", idempotent,
                "openWorldHint", openWorld));
  }

  public static class AllEndpointsProfile implements NoGlobalResourcesTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(McpMemoryEndpoints.FRAMEWORKS, "mem0,supermemory,mnemoverse");
    }
  }
}
