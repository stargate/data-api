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
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mnemoverse.MnemoverseCommands;
import io.stargate.sgv2.jsonapi.testresource.DseTestResource;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Integration tests for the Mnemoverse-compatible tools at {@code /v1/mcp/common/mnemoverse}. Every
 * test is self-contained and independent of execution order.
 */
@QuarkusIntegrationTest
@WithTestResource(value = DseTestResource.class)
class McpMnemoverseIntegrationTest extends McpMemoryTestSupport {
  private static final String MNEMOVERSE_PATH = "/v1/mcp/common/mnemoverse";
  private static final String KEYSPACE = MemoryFramework.MNEMOVERSE.keyspace();
  private static final Set<String> TOOL_NAMES =
      Set.of("memory_write", "memory_read", "memory_list_recent");

  private McpStreamableTestClient mnemoverse;

  @BeforeAll
  void startWithoutTheKeyspace() {
    dropKeyspace(KEYSPACE);
    mnemoverse = newEmbeddingClient(MNEMOVERSE_PATH);
  }

  @AfterAll
  void cleanUp() {
    if (mnemoverse != null) {
      mnemoverse.disconnect();
    }
    dropKeyspace(KEYSPACE);
  }

  private ToolResponse callMnemoverse(String tool, Map<String, Object> args) {
    return call(mnemoverse, tool, args);
  }

  private static String content(int index) {
    return SAMPLE_VECTORIZE_CONTENTS.get(index);
  }

  private String write(String domain, String content) {
    var written =
        ok(callMnemoverse("memory_write", toolArgs("content", content, "domain", domain)));
    assertThat(written.getBoolean("stored")).isTrue();
    return written.getString("memory_id");
  }

  private JsonArray read(Map<String, Object> args) {
    return ok(callMnemoverse("memory_read", args)).getJsonArray("items");
  }

  private static List<String> ids(JsonArray items) {
    List<String> ids = new ArrayList<>();
    for (int i = 0; i < items.size(); i++) {
      ids.add(items.getJsonObject(i).getString("memory_id"));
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

    assertThat(read(toolArgs("query", content(0)))).isEmpty();
    assertThat(read(toolArgs("query", content(0), "domain", "general"))).isEmpty();

    var acrossDomains = ok(callMnemoverse("memory_list_recent", Map.of()));
    assertThat(acrossDomains.getJsonArray("items")).isEmpty();
    assertThat(acrossDomains.getString("next_cursor")).isNull();
    var inDomain = ok(callMnemoverse("memory_list_recent", toolArgs("domain", "general")));
    assertThat(inDomain.getJsonArray("items")).isEmpty();
    assertThat(inDomain.getString("next_cursor")).isNull();

    assertKeyspaceExists(false);

    var response = callMnemoverse("memory_write", toolArgs("content", content(0)));
    var written = ok(response);
    assertTextMatchesStructured(response);
    assertThat(written.fieldNames()).containsExactlyInAnyOrder("stored", "memory_id", "superseded");
    assertThat(written.getBoolean("stored")).isTrue();
    assertThat(written.getJsonArray("superseded")).isEmpty();
    String id = written.getString("memory_id");
    assertThat(UUID.fromString(id).version()).isEqualTo(7);

    assertKeyspaceExists(true);
    callToolAndAssert(
        CommandName.Names.LIST_TABLES,
        Map.of("keyspace", KEYSPACE),
        assertStatusOnlyWithJson(
            status ->
                assertThat(status.getJsonArray("tables").getList())
                    .containsExactly(MnemoverseCommands.TABLE)));
    callToolAndAssert(
        CommandName.Names.LIST_INDEXES,
        Map.of("keyspace", KEYSPACE, "table", MnemoverseCommands.TABLE),
        assertStatusOnlyWithJson(
            status ->
                assertThat(status.getJsonArray("indexes").getList())
                    .containsExactlyInAnyOrder(
                        MnemoverseCommands.VECTOR_INDEX,
                        MnemoverseCommands.MEMORY_ID_INDEX,
                        MnemoverseCommands.CREATED_AT_INDEX)));

    // Without a domain the memory went to "general".
    var listed = ok(callMnemoverse("memory_list_recent", toolArgs("domain", "general")));
    assertThat(ids(listed.getJsonArray("items"))).containsExactly(id);
    assertThat(listed.getJsonArray("items").getJsonObject(0).getString("domain"))
        .isEqualTo("general");
  }

  @Test
  void writeReadListRoundTrip() {
    String domain = randomName("rt_");
    String a = write(domain, content(0));
    String b = write(domain, content(1));
    String c = write(domain, content(2));

    var readResponse =
        callMnemoverse("memory_read", toolArgs("query", content(1), "domain", domain));
    var readResult = ok(readResponse);
    assertTextMatchesStructured(readResponse);
    assertThat(readResult.fieldNames()).containsExactly("items");
    var items = readResult.getJsonArray("items");
    assertThat(ids(items)).containsExactlyInAnyOrder(a, b, c);
    JsonObject best = items.getJsonObject(0);
    assertThat(best.fieldNames())
        .containsExactlyInAnyOrder("memory_id", "content", "domain", "created_at");
    assertThat(best.getString("memory_id")).isEqualTo(b);
    assertThat(best.getString("content")).isEqualTo(content(1));
    assertThat(best.getString("domain")).isEqualTo(domain);
    Instant bCreated = Instant.parse(best.getString("created_at"));

    // Without a domain the search covers every domain; only this domain holds content(1).
    var acrossDomains = read(toolArgs("query", content(1), "top_k", 10));
    assertThat(acrossDomains.getJsonObject(0).getString("memory_id")).isEqualTo(b);
    assertThat(acrossDomains.getJsonObject(0).getString("domain")).isEqualTo(domain);
    assertThat(read(toolArgs("query", content(1), "domain", randomName("other_")))).isEmpty();

    // The same matches, newest first.
    assertThat(
            ids(
                read(
                    toolArgs(
                        "query", content(1), "domain", domain, "order_by", "recency", "top_k", 3))))
        .containsExactly(c, b, a);
    assertThat(ids(read(toolArgs("query", content(1), "domain", domain, "top_k", 1))))
        .containsExactly(b);

    var listResponse = callMnemoverse("memory_list_recent", toolArgs("domain", domain));
    var listed = ok(listResponse);
    assertTextMatchesStructured(listResponse);
    assertThat(ids(listed.getJsonArray("items"))).containsExactly(c, b, a);
    assertThat(listed.getJsonArray("items").getJsonObject(0).fieldNames())
        .containsExactlyInAnyOrder("memory_id", "content", "domain", "created_at");
    assertThat(listed.getString("next_cursor")).isNull();

    // since and until bound created_at, both ends included. Two writes can share a millisecond,
    // so the expected rows come from the stored times.
    Map<String, Instant> created = new HashMap<>();
    listed
        .getJsonArray("items")
        .forEach(
            o -> {
              var item = (JsonObject) o;
              created.put(item.getString("memory_id"), Instant.parse(item.getString("created_at")));
            });
    List<String> newest = List.of(c, b, a);
    assertThat(
            ids(
                ok(callMnemoverse(
                        "memory_list_recent",
                        toolArgs("domain", domain, "since", bCreated.toString())))
                    .getJsonArray("items")))
        .contains(c, b)
        .isEqualTo(newest.stream().filter(id -> !created.get(id).isBefore(bCreated)).toList());
    assertThat(
            ids(
                ok(callMnemoverse(
                        "memory_list_recent",
                        toolArgs("domain", domain, "until", bCreated.toString())))
                    .getJsonArray("items")))
        .contains(b, a)
        .isEqualTo(newest.stream().filter(id -> !created.get(id).isAfter(bCreated)).toList());
    assertThat(
            ids(
                read(
                    toolArgs(
                        "query",
                        content(1),
                        "domain",
                        domain,
                        "since",
                        bCreated.toString(),
                        "until",
                        bCreated.toString()))))
        .contains(b)
        .containsExactlyInAnyOrderElementsOf(
            newest.stream().filter(id -> created.get(id).equals(bCreated)).toList());
  }

  @Test
  void supersedesHidesOldUntilIncludeHistory() {
    String domain = randomName("ss_");
    String old = write(domain, content(3));
    String kept = write(domain, content(4));
    String unknown = newId();

    var response =
        callMnemoverse(
            "memory_write",
            toolArgs(
                "content",
                content(5),
                "domain",
                domain,
                "concepts",
                List.of("data"),
                "supersedes",
                List.of(old, unknown, "not-a-uuid")));
    var written = ok(response);
    assertThat(written.getBoolean("stored")).isTrue();
    String replacement = written.getString("memory_id");
    assertThat(written.getJsonArray("superseded").getList()).containsExactly(old);
    assertThat(written.getString("reason")).contains(unknown).contains("not-a-uuid");

    var current = read(toolArgs("query", content(3), "domain", domain));
    assertThat(ids(current)).containsExactlyInAnyOrder(kept, replacement);
    for (int i = 0; i < current.size(); i++) {
      assertThat(current.getJsonObject(i).containsKey("superseded_by")).isFalse();
    }

    var history = read(toolArgs("query", content(3), "domain", domain, "include_history", true));
    assertThat(ids(history)).containsExactlyInAnyOrder(old, kept, replacement);
    JsonObject replaced = history.getJsonObject(0);
    assertThat(replaced.getString("memory_id")).isEqualTo(old);
    assertThat(replaced.getString("superseded_by")).isEqualTo(replacement);

    // The listing still shows every memory and returns stored concepts.
    var listedItems =
        ok(callMnemoverse("memory_list_recent", toolArgs("domain", domain))).getJsonArray("items");
    assertThat(ids(listedItems)).containsExactly(replacement, kept, old);
    assertThat(listedItems.getJsonObject(0).getJsonArray("concepts").getList())
        .containsExactly("data");
    var readReplacement =
        read(toolArgs("query", content(5), "domain", domain, "top_k", 1)).getJsonObject(0);
    assertThat(readReplacement.getString("memory_id")).isEqualTo(replacement);
    assertThat(readReplacement.getJsonArray("concepts").getList()).containsExactly("data");
  }

  @Test
  void listRecentCursorWalksPagesWithAndWithoutDomain() {
    // Write across two domains so cross-domain pagination actually merges multiple partitions.
    String domainA = randomName("walk_a_");
    String domainB = randomName("walk_b_");
    Set<String> domainAIds = new HashSet<>();
    Set<String> allWritten = new HashSet<>();
    for (int i = 0; i < 25; i++) {
      String id = write(domainA, "walk row a " + i);
      domainAIds.add(id);
      allWritten.add(id);
    }
    for (int i = 0; i < 6; i++) {
      allWritten.add(write(domainB, "walk row b " + i));
    }

    List<List<String>> inDomain = walk(toolArgs("domain", domainA, "limit", 10));
    assertThat(inDomain).extracting(List::size).containsExactly(10, 10, 5);
    List<String> domainIds = inDomain.stream().flatMap(List::stream).toList();
    assertThat(new HashSet<>(domainIds)).isEqualTo(domainAIds).hasSize(25);
    // Newest first: ids are UUIDv7, so in one domain they fall from page to page.
    for (int i = 1; i < domainIds.size(); i++) {
      assertThat(UUID.fromString(domainIds.get(i)))
          .isLessThan(UUID.fromString(domainIds.get(i - 1)));
    }

    // Use the server-recorded created_at of the oldest row written in this test to scope the
    // cross-domain walk without relying on Thread.sleep or local clock alignment.
    List<JsonObject> domainARows = new ArrayList<>();
    walk(toolArgs("domain", domainA, "limit", 25), domainARows);
    String oldestCreatedAt = domainARows.getLast().getString("created_at");

    List<JsonObject> rows = new ArrayList<>();
    List<List<String>> acrossDomains =
        walk(toolArgs("since", oldestCreatedAt, "time_basis", "added", "limit", 10), rows);
    List<String> acrossIds = acrossDomains.stream().flatMap(List::stream).toList();
    assertThat(acrossIds).containsAll(allWritten).doesNotHaveDuplicates();
    assertThat(acrossDomains.size()).isGreaterThanOrEqualTo(3);
    assertThat(rows.stream().map(r -> r.getString("domain")).distinct().toList())
        .contains(domainA, domainB);
    for (int i = 1; i < rows.size(); i++) {
      assertThat(Instant.parse(rows.get(i).getString("created_at")))
          .isBeforeOrEqualTo(Instant.parse(rows.get(i - 1).getString("created_at")));
    }

    // A cursor from one domain does not continue a listing of every domain.
    String cursor =
        ok(callMnemoverse("memory_list_recent", toolArgs("domain", domainA, "limit", 10)))
            .getString("next_cursor");
    assertThat(cursor).isNotNull();
    assertErrorCode(
        callMnemoverse("memory_list_recent", toolArgs("cursor", cursor)),
        "MCP_MEMORY_INVALID_ARGUMENT");
    assertErrorCode(
        callMnemoverse("memory_list_recent", toolArgs("time_basis", "event")),
        "MCP_MEMORY_ARGUMENT_NOT_SUPPORTED");
  }

  /** Lists every page, following next_cursor; returns each page's ids. */
  private List<List<String>> walk(Map<String, Object> args) {
    return walk(args, new ArrayList<>());
  }

  private List<List<String>> walk(Map<String, Object> args, List<JsonObject> rows) {
    List<List<String>> pages = new ArrayList<>();
    String cursor = null;
    do {
      Map<String, Object> pageArgs = new HashMap<>(args);
      if (cursor != null) {
        pageArgs.put("cursor", cursor);
      }
      var page = ok(callMnemoverse("memory_list_recent", pageArgs));
      var items = page.getJsonArray("items");
      for (int i = 0; i < items.size(); i++) {
        rows.add(items.getJsonObject(i));
      }
      pages.add(ids(items));
      cursor = page.getString("next_cursor");
      assertThat(pages).as("pages before the listing ends").hasSizeLessThan(10);
    } while (cursor != null);
    return pages;
  }

  @Test
  void toolsListHasExactlyTheThreeTools() {
    mnemoverse
        .when()
        .toolsList(
            page -> {
              Map<String, ToolInfo> tools = new HashMap<>();
              page.tools().forEach(t -> tools.put(t.name(), t));
              assertThat(tools.keySet()).isEqualTo(TOOL_NAMES);
              assertThat(page.nextCursor()).isNull();
              tools
                  .values()
                  .forEach(t -> assertThat(t.description()).contains("Mnemoverse-compatible"));

              assertArguments(
                  tools.get("memory_write"),
                  "content",
                  "concepts",
                  "domain",
                  "supersedes",
                  "occurred_at");
              assertArguments(
                  tools.get("memory_read"),
                  "query",
                  "top_k",
                  "domain",
                  "concept",
                  "order_by",
                  "since",
                  "until",
                  "include_history",
                  "diversity",
                  "exclude_author");
              assertArguments(
                  tools.get("memory_list_recent"),
                  "domain",
                  "concept",
                  "since",
                  "until",
                  "time_basis",
                  "limit",
                  "cursor",
                  "exclude_author");
              assertThat(tools.get("memory_write").inputSchema().getJsonArray("required"))
                  .containsExactly("content");
              assertThat(tools.get("memory_read").inputSchema().getJsonArray("required"))
                  .containsExactly("query");
              JsonArray listRequired =
                  tools.get("memory_list_recent").inputSchema().getJsonArray("required");
              assertThat(listRequired == null || listRequired.isEmpty()).isTrue();
              for (String list : List.of("concepts", "supersedes")) {
                assertThat(
                        tools
                            .get("memory_write")
                            .inputSchema()
                            .getJsonObject("properties")
                            .getJsonObject(list)
                            .getString("type"))
                    .as(list)
                    .isEqualTo("array");
              }

              var write = tools.get("memory_write").annotations().orElseThrow();
              assertThat(write.readOnlyHint()).isFalse();
              assertThat(write.destructiveHint()).isFalse();
              for (String read : List.of("memory_read", "memory_list_recent")) {
                var hints = tools.get(read).annotations().orElseThrow();
                assertThat(hints.readOnlyHint()).as(read).isTrue();
                assertThat(hints.destructiveHint()).as(read).isFalse();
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
