package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.supermemory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.quarkiverse.mcp.server.TextContent;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.ResponseData;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthScope;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryOutcome;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryResults;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableRunner;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableSpec;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
import io.stargate.sgv2.jsonapi.exception.ServerException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class SupermemoryAdapterTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String KS = "mcp_supermemory";
  private static final MemoryTableSpec SPEC = SupermemoryCommands.SPEC;
  private static final String CREATED = "2026-12-10T10:00:00.000Z";

  private MemoryTableRunner tables;
  private SupermemoryAdapter adapter;

  @BeforeEach
  void setUp() {
    tables = mock(MemoryTableRunner.class);
    when(tables.checkAccess(eq(KS), any())).thenReturn(Optional.empty());
    adapter = new SupermemoryAdapter(tables);
  }

  private void verifyNoDatabaseCalls() {
    verify(tables, never()).write(any(), any(), any());
    verify(tables, never()).read(any(), any(), any());
    verify(tables, never()).runIfExists(any(), any(), any());
    verify(tables, never()).search(any(), any(), any());
  }

  private static ToolResponse await(Uni<ToolResponse> uni) {
    return uni.await().indefinitely();
  }

  private Uni<ToolResponse> search(
      String query, Boolean includeStructuredPassages, String namespace, String containerTag) {
    return adapter.search(
        query, null, null, includeStructuredPassages, null, null, null, namespace, containerTag);
  }

  /**
   * Asserts a success whose one text block holds the same JSON as the structured content, and
   * returns that JSON. Both sides are parsed from text, so a long and an int of equal value match.
   */
  private static JsonNode payload(ToolResponse response) {
    assertThat(response.isError()).as("%s", response.structuredContent()).isFalse();
    return tree(response);
  }

  private static JsonNode tree(ToolResponse response) {
    assertThat(response.content()).hasSize(1);
    try {
      JsonNode tree = MAPPER.readTree(MAPPER.writeValueAsString(response.structuredContent()));
      assertThat(MAPPER.readTree(((TextContent) response.content().get(0)).text())).isEqualTo(tree);
      return tree;
    } catch (JsonProcessingException e) {
      throw new AssertionError(e);
    }
  }

  private static void assertError(ToolResponse response, String code, String... fragments) {
    assertThat(response.isError()).isTrue();
    JsonNode tree = MAPPER.valueToTree(response.structuredContent());
    assertThat(tree.at("/errors/0/errorCode").asText()).isEqualTo(code);
    if (fragments.length > 0) {
      assertThat(tree.at("/errors/0/message").asText()).contains(fragments);
    }
  }

  private static void assertInvalid(ToolResponse response, String... fragments) {
    assertError(response, "MCP_MEMORY_INVALID_ARGUMENT", fragments);
  }

  private static void assertNotSupported(ToolResponse response, String... fragments) {
    assertError(response, "MCP_MEMORY_ARGUMENT_NOT_SUPPORTED", fragments);
  }

  private static JsonNode json(String text) {
    try {
      return MAPPER.readTree(text);
    } catch (JsonProcessingException e) {
      throw new AssertionError(e);
    }
  }

  private static List<String> fieldNames(JsonNode node) {
    List<String> names = new ArrayList<>();
    node.fieldNames().forEachRemaining(names::add);
    return names;
  }

  private static String uuid(int i) {
    return String.format("0193b2c4-0000-7000-8000-%012d", i);
  }

  private static ObjectNode row(String id, String content) {
    ObjectNode row = MAPPER.createObjectNode();
    row.put("container_tag", "default");
    row.put("memory_id", id);
    row.put("content", content);
    row.put("created_at", CREATED);
    row.put("updated_at", CREATED);
    return row;
  }

  private static CommandResult rows(String nextPageState, List<? extends JsonNode> docs) {
    return new CommandResult(
        new ResponseData.MultiResponseData(new ArrayList<>(docs), nextPageState), null, null);
  }

  private static CommandResult single(JsonNode doc) {
    return new CommandResult(new ResponseData.SingleResponseData(doc), null, null);
  }

  private static CommandResult ok() {
    return new CommandResult(null, null, null);
  }

  private static Uni<MemoryOutcome<Optional<CommandResult>>> found(CommandResult result) {
    return Uni.createFrom().item(MemoryOutcome.ok(Optional.of(result)));
  }

  private static Uni<MemoryOutcome<Optional<CommandResult>>> missing() {
    return Uni.createFrom().item(MemoryOutcome.ok(Optional.empty()));
  }

  private void writesSucceed() {
    when(tables.write(eq(KS), same(SPEC), any()))
        .thenReturn(Uni.createFrom().item(MemoryOutcome.ok(ok())));
  }

  private List<ObjectNode> capturedReads(int times) {
    ArgumentCaptor<ObjectNode> commands = ArgumentCaptor.forClass(ObjectNode.class);
    verify(tables, times(times)).read(eq(KS), same(SPEC), commands.capture());
    return commands.getAllValues();
  }

  private List<ObjectNode> capturedMutations(int times) {
    ArgumentCaptor<ObjectNode> commands = ArgumentCaptor.forClass(ObjectNode.class);
    verify(tables, times(times)).runIfExists(eq(KS), same(SPEC), commands.capture());
    return commands.getAllValues();
  }

  private static boolean isIdCount(ObjectNode command) {
    return command.has("find") && command.get("find").get("projection").size() == 1;
  }

  private static String pageState(ObjectNode command) {
    JsonNode state = command.get("find").path("options").path("pageState");
    return state.isMissingNode() ? null : state.asText();
  }

  private static List<String> ids(JsonNode entries) {
    List<String> ids = new ArrayList<>();
    entries.forEach(e -> ids.add(e.get("id").asText()));
    return ids;
  }

  /** Every tool, called with otherwise valid arguments and these container arguments. */
  private List<ToolResponse> everyTool(String namespace, String containerTag) {
    return List.of(
        await(adapter.add("x", namespace, containerTag)),
        await(search("x", null, namespace, containerTag)),
        await(adapter.list(null, null, namespace, containerTag)),
        await(adapter.forget(List.of(uuid(1)), null, namespace, containerTag)),
        await(adapter.forget(null, "x", namespace, containerTag)));
  }

  @Test
  void addReturnsSaveShapeWithStatusDone() {
    writesSucceed();

    JsonNode result = payload(await(adapter.add("I drink green tea", "work", null)));

    assertThat(fieldNames(result))
        .containsExactly(
            "action", "success", "namespace", "containerTag", "message", "id", "status");
    assertThat(result.get("action").asText()).isEqualTo("save");
    assertThat(result.get("success").asBoolean()).isTrue();
    assertThat(result.get("namespace").asText()).isEqualTo("work");
    assertThat(result.get("containerTag").asText()).isEqualTo("work");
    assertThat(result.get("message").asText()).isNotBlank();
    assertThat(result.get("status").asText()).isEqualTo("done");
    String id = result.get("id").asText();
    assertThat(UUID.fromString(id).version()).isEqualTo(7);

    ArgumentCaptor<ObjectNode> command = ArgumentCaptor.forClass(ObjectNode.class);
    verify(tables).write(eq(KS), same(SPEC), command.capture());
    JsonNode document = command.getValue().get("insertOne").get("document");
    assertThat(document.get("container_tag").asText()).isEqualTo("work");
    assertThat(document.get("memory_id").asText()).isEqualTo(id);
    assertThat(document.get("content").asText()).isEqualTo("I drink green tea");
    assertThat(document.get("content_vector").asText()).isEqualTo("I drink green tea");
    assertThat(document.get("created_at").asText())
        .isNotBlank()
        .isEqualTo(document.get("updated_at").asText());
  }

  @Test
  void containerFallsBackToContainerTagThenDefault() {
    writesSucceed();

    assertThat(payload(await(adapter.add("x", null, "tagged"))).get("namespace").asText())
        .isEqualTo("tagged");
    assertThat(payload(await(adapter.add("x", null, null))).get("containerTag").asText())
        .isEqualTo("default");
    assertThat(payload(await(adapter.add("x", "same", "same"))).get("namespace").asText())
        .isEqualTo("same");

    ArgumentCaptor<ObjectNode> commands = ArgumentCaptor.forClass(ObjectNode.class);
    verify(tables, times(3)).write(eq(KS), same(SPEC), commands.capture());
    assertThat(commands.getAllValues())
        .extracting(c -> c.at("/insertOne/document/container_tag").asText())
        .containsExactly("tagged", "default", "same");
  }

  @Test
  void namespaceAndContainerTagConflict() {
    for (ToolResponse response : everyTool("a", "b")) {
      assertInvalid(response, "namespace", "containerTag");
    }
    verifyNoDatabaseCalls();
  }

  @Test
  void blankContainerIsInvalid() {
    for (ToolResponse response : everyTool(" ", null)) {
      assertInvalid(response, "namespace");
    }
    for (ToolResponse response : everyTool(null, "\t")) {
      assertInvalid(response, "containerTag");
    }
    for (ToolResponse response : everyTool("", null)) {
      assertInvalid(response, "namespace");
    }
    verifyNoDatabaseCalls();
  }

  @Test
  void containerOver128IsInvalid() {
    for (ToolResponse response : everyTool("n".repeat(129), null)) {
      assertInvalid(response, "namespace", "128");
    }
    for (ToolResponse response : everyTool(null, "t".repeat(129))) {
      assertInvalid(response, "containerTag", "128");
    }
    verifyNoDatabaseCalls();

    writesSucceed();
    assertThat(payload(await(adapter.add("x", "n".repeat(128), null))).get("namespace").asText())
        .hasSize(128);
  }

  @Test
  void searchReturnsIdAndTextWithEmptyPassages() {
    when(tables.search(eq(KS), same(SPEC), any()))
        .thenReturn(
            found(rows(null, List.of(row(uuid(1), "green tea"), row(uuid(2), "black tea")))));

    JsonNode result = payload(await(search("tea", true, "work", null)));

    assertThat(fieldNames(result))
        .containsExactly(
            "query", "namespace", "containerTag", "results", "passages", "total", "timing");
    assertThat(result.get("query").asText()).isEqualTo("tea");
    assertThat(result.get("namespace").asText()).isEqualTo("work");
    assertThat(result.get("containerTag").asText()).isEqualTo("work");
    assertThat(result.get("results"))
        .isEqualTo(
            json(
                "[{\"id\":\""
                    + uuid(1)
                    + "\",\"text\":\"green tea\"},{\"id\":\""
                    + uuid(2)
                    + "\",\"text\":\"black tea\"}]"));
    assertThat(result.get("passages")).isEqualTo(json("[]"));
    assertThat(result.get("total").asInt()).isEqualTo(2);
    assertThat(result.get("timing").isNumber()).isTrue();
    assertThat(result.get("timing").asLong()).isNotNegative();

    ArgumentCaptor<ObjectNode> command = ArgumentCaptor.forClass(ObjectNode.class);
    verify(tables).search(eq(KS), same(SPEC), command.capture());
    assertThat(command.getValue()).isEqualTo(SupermemoryCommands.search("work", "tea", 10));
  }

  @Test
  void searchHonorsLimitAndSearchModeAndRejectsUnsupportedArgs() {
    when(tables.search(eq(KS), same(SPEC), any())).thenReturn(found(rows(null, List.of())));

    payload(await(adapter.search("tea", 25, "memories", null, null, null, null, "work", null)));
    payload(await(adapter.search("tea", 50, "hybrid", null, null, null, null, "work", null)));

    ArgumentCaptor<ObjectNode> commands = ArgumentCaptor.forClass(ObjectNode.class);
    verify(tables, times(2)).search(eq(KS), same(SPEC), commands.capture());
    assertThat(commands.getAllValues())
        .extracting(c -> c.at("/find/options/limit").asInt())
        .containsExactly(25, 50);

    assertInvalid(
        await(adapter.search("tea", 0, null, null, null, null, null, null, null)), "limit", "50");
    assertInvalid(
        await(adapter.search("tea", 51, null, null, null, null, null, null, null)), "limit", "50");
    assertInvalid(
        await(adapter.search("tea", null, "bogus", null, null, null, null, null, null)),
        "searchMode");
    assertNotSupported(
        await(adapter.search("tea", null, "chunks", null, null, null, null, null, null)),
        "search_memory",
        "searchMode");
    assertNotSupported(
        await(adapter.search("tea", null, null, null, "cur1", null, null, null, null)),
        "search_memory",
        "cursor");
    assertNotSupported(
        await(
            adapter.search(
                "tea", null, null, null, null, json("{\"tag\":\"x\"}"), null, null, null)),
        "search_memory",
        "filter");
    assertNotSupported(
        await(adapter.search("tea", null, null, null, null, null, List.of("a", "b"), null, null)),
        "search_memory",
        "namespaces");
  }

  @Test
  void searchAndForgetContentFollowNextPageState() {
    when(tables.search(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              ObjectNode cmd = invocation.getArgument(2);
              return pageState(cmd) == null
                  ? found(rows("p2", List.of(row(uuid(1), "first tea"), row(uuid(2), "second"))))
                  : found(rows(null, List.of(row(uuid(3), "exact tea"), row(uuid(4), "fourth"))));
            });
    when(tables.runIfExists(eq(KS), same(SPEC), any())).thenReturn(found(ok()));

    JsonNode searched =
        payload(await(adapter.search("tea", 3, null, null, null, null, null, "work", null)));
    assertThat(ids(searched.get("results"))).containsExactly(uuid(1), uuid(2), uuid(3));
    assertThat(searched.get("total").asInt()).isEqualTo(3);

    JsonNode forgotten = payload(await(adapter.forget(null, "exact tea", "work", null)));
    assertThat(forgotten.get("success").asBoolean()).isTrue();
    assertThat(forgotten.get("id").asText()).isEqualTo(uuid(3));
    assertThat(forgotten.get("forgotten"))
        .isEqualTo(json("[{\"id\":\"" + uuid(3) + "\",\"memory\":\"exact tea\"}]"));
  }

  @Test
  void readsOnMissingTableFindNothing() {
    when(tables.search(eq(KS), same(SPEC), any())).thenReturn(missing());
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(missing());

    JsonNode searched = payload(await(search("tea", null, null, null)));
    assertThat(searched.get("results")).isEmpty();
    assertThat(searched.get("total").asInt()).isZero();

    JsonNode listed = payload(await(adapter.list(null, null, null, null)));
    assertThat(listed.get("memoryEntries")).isEmpty();
    assertThat(listed.get("pagination"))
        .isEqualTo(json("{\"currentPage\":1,\"limit\":10,\"totalItems\":0,\"totalPages\":0}"));

    JsonNode byId = payload(await(adapter.forget(List.of(uuid(1)), null, null, null)));
    assertThat(byId.get("success").asBoolean()).isFalse();
    assertThat(byId.has("id")).isFalse();
    assertThat(byId.get("forgotten")).isEmpty();
    assertThat(byId.at("/errors/0/id").asText()).isEqualTo(uuid(1));
    assertThat(byId.at("/errors/0/error").asText())
        .contains("MCP_MEMORY_NOT_FOUND", "in container 'default'");

    JsonNode byContent = payload(await(adapter.forget(null, "tea", null, null)));
    assertThat(byContent.get("success").asBoolean()).isFalse();
    assertThat(byContent.get("forgotten")).isEmpty();
    assertThat(byContent.get("candidates")).isEmpty();

    verify(tables, never()).write(any(), any(), any());
  }

  @Test
  void listPageTwoOfTwentyFiveRunsSinglePass() {
    List<ObjectNode> all =
        IntStream.rangeClosed(1, 25).mapToObj(i -> row(uuid(i), "memory " + i)).toList();
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              ObjectNode command = invocation.getArgument(2);
              return pageState(command) == null
                  ? found(rows("p2", all.subList(0, 15)))
                  : found(rows(null, all.subList(15, 25)));
            });

    JsonNode result = payload(await(adapter.list(2, 10, null, null)));

    assertThat(fieldNames(result)).containsExactly("memoryEntries", "pagination");
    assertThat(ids(result.get("memoryEntries")))
        .containsExactlyElementsOf(IntStream.rangeClosed(11, 20).mapToObj(i -> uuid(i)).toList());
    JsonNode first = result.get("memoryEntries").get(0);
    assertThat(fieldNames(first))
        .containsExactly(
            "id", "memory", "version", "isLatest", "isForgotten", "createdAt", "updatedAt");
    assertThat(first.get("memory").asText()).isEqualTo("memory 11");
    assertThat(first.get("version").asInt()).isEqualTo(1);
    assertThat(first.get("isLatest").asBoolean()).isTrue();
    assertThat(first.get("isForgotten").asBoolean()).isFalse();
    assertThat(first.get("createdAt").asText()).isEqualTo(CREATED);
    assertThat(first.get("updatedAt").asText()).isEqualTo(CREATED);
    assertThat(result.get("pagination"))
        .isEqualTo(json("{\"currentPage\":2,\"limit\":10,\"totalItems\":25,\"totalPages\":3}"));

    // Single pass: no separate id-count scan.
    assertThat(capturedReads(2))
        .containsExactly(
            SupermemoryCommands.list("default", SupermemoryCommands.COUNT_CAP, null),
            SupermemoryCommands.list("default", SupermemoryCommands.COUNT_CAP, "p2"));
  }

  @Test
  void pagePastTheEndIsEmpty() {
    List<ObjectNode> all =
        IntStream.rangeClosed(1, 25).mapToObj(i -> row(uuid(i), "memory " + i)).toList();
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(found(rows(null, all)));

    JsonNode result = payload(await(adapter.list(4, 10, null, null)));

    assertThat(result.get("memoryEntries")).isEmpty();
    assertThat(result.get("pagination"))
        .isEqualTo(json("{\"currentPage\":4,\"limit\":10,\"totalItems\":25,\"totalPages\":3}"));
  }

  /** Realistic 50-row pages matching application.conf table-read page size. */
  @Test
  void totalItemsStopsAtTenThousandWithFiftyRowPages() {
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              String state = pageState(invocation.getArgument(2));
              int start = state == null ? 0 : Integer.parseInt(state);
              List<ObjectNode> page =
                  IntStream.range(start, start + 50)
                      .mapToObj(i -> row(uuid(i + 1), "memory " + (i + 1)))
                      .toList();
              return found(rows(String.valueOf(start + 50), page));
            });

    JsonNode result = payload(await(adapter.list(null, null, null, null)));

    assertThat(ids(result.get("memoryEntries")))
        .containsExactlyElementsOf(IntStream.rangeClosed(1, 10).mapToObj(i -> uuid(i)).toList());
    assertThat(result.get("pagination"))
        .isEqualTo(
            json("{\"currentPage\":1,\"limit\":10,\"totalItems\":10000,\"totalPages\":1000}"));
    // 10,000 / 50 = 200 single-pass reads (never double-scanned).
    assertThat(capturedReads(200)).noneMatch(SupermemoryAdapterTest::isIdCount);
  }

  @Test
  void pagePastTheCapAndMaxIntPageReadIdsOnly() {
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              String state = pageState(invocation.getArgument(2));
              int start = state == null ? 0 : Integer.parseInt(state);
              List<ObjectNode> ids =
                  IntStream.range(start, start + 50)
                      .mapToObj(i -> MAPPER.createObjectNode().put("memory_id", uuid(i + 1)))
                      .toList();
              return found(rows(String.valueOf(start + 50), ids));
            });

    JsonNode result = payload(await(adapter.list(201, 50, null, null)));
    assertThat(result.get("memoryEntries")).isEmpty();
    assertThat(result.get("pagination"))
        .isEqualTo(
            json("{\"currentPage\":201,\"limit\":50,\"totalItems\":10000,\"totalPages\":200}"));
    assertThat(capturedReads(200)).allMatch(SupermemoryAdapterTest::isIdCount);

    JsonNode overflowSafe = payload(await(adapter.list(Integer.MAX_VALUE, 50, null, null)));
    assertThat(overflowSafe.get("memoryEntries")).isEmpty();
    assertThat(overflowSafe.at("/pagination/currentPage").asInt()).isEqualTo(Integer.MAX_VALUE);
  }

  @Test
  void lastPageStopsAtTheCap() {
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              String state = pageState(invocation.getArgument(2));
              int start = state == null ? 0 : Integer.parseInt(state);
              List<ObjectNode> page =
                  IntStream.range(start, start + 50)
                      .mapToObj(i -> row(uuid(i + 1), "memory " + (i + 1)))
                      .toList();
              return found(rows(String.valueOf(start + 50), page));
            });

    // Page 334 of 30 starts at row 9,990; the cap leaves it 10 rows.
    JsonNode result = payload(await(adapter.list(334, 30, null, null)));

    assertThat(ids(result.get("memoryEntries")))
        .containsExactlyElementsOf(
            IntStream.rangeClosed(9_991, 10_000).mapToObj(i -> uuid(i)).toList());
    assertThat(result.get("pagination"))
        .isEqualTo(
            json("{\"currentPage\":334,\"limit\":30,\"totalItems\":10000,\"totalPages\":334}"));
    assertThat(capturedReads(200)).noneMatch(SupermemoryAdapterTest::isIdCount);
  }

  /**
   * Pages of one row each: follows 5,000 pages iteratively without growing the call stack, keeping
   * only the requested page's rows.
   */
  @Test
  void listFollowsThousandsOfPagesAndKeepsOnlyThePage() {
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              String state = pageState(invocation.getArgument(2));
              int n = state == null ? 0 : Integer.parseInt(state);
              return found(
                  rows(
                      n + 1 < 5_000 ? String.valueOf(n + 1) : null,
                      List.of(row(uuid(n + 1), "memory " + (n + 1)))));
            });

    JsonNode result = payload(await(adapter.list(7, 50, null, null)));

    assertThat(ids(result.get("memoryEntries")))
        .containsExactlyElementsOf(IntStream.rangeClosed(301, 350).mapToObj(i -> uuid(i)).toList());
    assertThat(result.get("pagination"))
        .isEqualTo(json("{\"currentPage\":7,\"limit\":50,\"totalItems\":5000,\"totalPages\":100}"));
    capturedReads(5_000);
  }

  @Test
  void limitAbove50IsInvalid() {
    assertInvalid(await(adapter.list(1, 51, null, null)), "limit", "50");
    assertInvalid(await(adapter.list(1, 0, null, null)), "limit");
    assertInvalid(await(adapter.list(0, 10, null, null)), "page");
    verifyNoDatabaseCalls();
  }

  @Test
  void forgetByIdsReportsTopLevelIdForgottenAndErrors() {
    String existing = uuid(1);
    String unknown = uuid(2);
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              String id =
                  ((ObjectNode) invocation.getArgument(2)).at("/findOne/filter/memory_id").asText();
              return found(single(id.equals(existing) ? row(existing, "old fact") : null));
            });
    when(tables.runIfExists(eq(KS), same(SPEC), any())).thenReturn(found(ok()));

    JsonNode result =
        payload(
            await(adapter.forget(List.of(existing, unknown, "not-a-uuid"), null, "work", null)));

    assertThat(fieldNames(result))
        .containsExactly(
            "action",
            "success",
            "namespace",
            "containerTag",
            "message",
            "id",
            "forgotten",
            "errors",
            "candidates");
    assertThat(result.get("action").asText()).isEqualTo("forget");
    assertThat(result.get("success").asBoolean()).isTrue();
    assertThat(result.get("id").asText()).isEqualTo(existing);
    assertThat(result.get("namespace").asText()).isEqualTo("work");
    assertThat(result.get("containerTag").asText()).isEqualTo("work");
    assertThat(result.get("message").asText()).isNotBlank();
    assertThat(result.get("forgotten"))
        .isEqualTo(json("[{\"id\":\"" + existing + "\",\"memory\":\"old fact\"}]"));
    JsonNode errors = result.get("errors");
    assertThat(errors).hasSize(2);
    assertThat(fieldNames(errors.get(0))).containsExactly("id", "error");
    assertThat(errors.get(0).get("id").asText()).isEqualTo(unknown);
    assertThat(errors.get(0).get("error").asText())
        .contains("MCP_MEMORY_NOT_FOUND", unknown, "in container 'work'");
    assertThat(errors.get(1).get("id").asText()).isEqualTo("not-a-uuid");
    assertThat(errors.get(1).get("error").asText())
        .contains("MCP_MEMORY_INVALID_ARGUMENT", "not-a-uuid");
    assertThat(result.get("candidates")).isEmpty();

    assertThat(capturedReads(2))
        .containsExactly(
            SupermemoryCommands.findByKey("work", UUID.fromString(existing)),
            SupermemoryCommands.findByKey("work", UUID.fromString(unknown)));
    assertThat(capturedMutations(1))
        .containsExactly(SupermemoryCommands.delete("work", UUID.fromString(existing)));
    verify(tables, never()).search(any(), any(), any());
    verify(tables, never()).write(any(), any(), any());
  }

  @Test
  void forgetByIdsDuplicateIdAndAllFailReturnExpectedResults() {
    String id = uuid(1);
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenReturn(found(single(row(id, "fact"))))
        .thenReturn(found(single(null)));
    when(tables.runIfExists(eq(KS), same(SPEC), any())).thenReturn(found(ok()));

    JsonNode dup = payload(await(adapter.forget(List.of(id, id), null, "work", null)));
    assertThat(dup.get("success").asBoolean()).isTrue();
    assertThat(dup.get("id").asText()).isEqualTo(id);
    assertThat(dup.get("forgotten")).hasSize(1);
    assertThat(dup.get("errors")).hasSize(1);
    assertThat(dup.at("/errors/0/error").asText()).contains("MCP_MEMORY_NOT_FOUND");

    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(found(single(null)));
    JsonNode allFail = payload(await(adapter.forget(List.of(uuid(2), "bad"), null, "work", null)));
    assertThat(allFail.get("success").asBoolean()).isFalse();
    assertThat(allFail.has("id")).isFalse();
    assertThat(allFail.get("forgotten")).isEmpty();
    assertThat(allFail.get("errors")).hasSize(2);
  }

  @Test
  void forgetByIdsPreservesPartialDeletionsOnMidBatchRunnerFailure() {
    ToolResponse failure =
        MemoryResults.error(
            ServerException.Code.MCP_MEMORY_NOT_CONFIGURED.get("table", "memories"));
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenReturn(found(single(row(uuid(1), "first"))))
        .thenReturn(Uni.createFrom().item(MemoryOutcome.failed(failure)));
    when(tables.runIfExists(eq(KS), same(SPEC), any())).thenReturn(found(ok()));

    ToolResponse response = await(adapter.forget(List.of(uuid(1), uuid(2)), null, "work", null));

    assertError(response, "MCP_MEMORY_NOT_CONFIGURED", "memories");
    JsonNode body = tree(response);
    assertThat(body.get("namespace").asText()).isEqualTo("work");
    assertThat(body.get("forgotten"))
        .isEqualTo(json("[{\"id\":\"" + uuid(1) + "\",\"memory\":\"first\"}]"));
  }

  @Test
  void forgetByContentDeletesExactStrippedMatchIncludingUnicodeWhitespace() {
    when(tables.search(eq(KS), same(SPEC), any()))
        .thenReturn(
            found(
                rows(
                    null,
                    List.of(
                        row(uuid(1), "green tea is my favorite"),
                        row(uuid(2), "\u2003green tea\u2003\n"),
                        row(uuid(3), "green tea")))));
    when(tables.runIfExists(eq(KS), same(SPEC), any())).thenReturn(found(ok()));

    JsonNode result = payload(await(adapter.forget(null, "\u2003green tea  ", null, null)));

    assertThat(result.get("success").asBoolean()).isTrue();
    assertThat(result.get("id").asText()).isEqualTo(uuid(2));
    assertThat(result.get("forgotten"))
        .isEqualTo(json("[{\"id\":\"" + uuid(2) + "\",\"memory\":\"\u2003green tea\u2003\\n\"}]"));
    assertThat(result.get("errors")).isEmpty();
    assertThat(result.get("candidates")).isEmpty();

    ArgumentCaptor<ObjectNode> search = ArgumentCaptor.forClass(ObjectNode.class);
    verify(tables).search(eq(KS), same(SPEC), search.capture());
    assertThat(search.getValue()).isEqualTo(SupermemoryCommands.search("default", "green tea", 10));
    assertThat(capturedMutations(1))
        .containsExactly(SupermemoryCommands.delete("default", UUID.fromString(uuid(2))));
  }

  @Test
  void forgetByContentWithDroppedTableReturnsEmptyCandidates() {
    when(tables.search(eq(KS), same(SPEC), any()))
        .thenReturn(found(rows(null, List.of(row(uuid(1), "green tea")))));
    when(tables.runIfExists(eq(KS), same(SPEC), any())).thenReturn(missing());

    JsonNode result = payload(await(adapter.forget(null, "green tea", null, null)));

    assertThat(result.get("success").asBoolean()).isFalse();
    assertThat(result.get("forgotten")).isEmpty();
    assertThat(result.get("candidates")).isEmpty();
    assertThat(result.get("message").asText()).doesNotContain("candidates");
  }

  @Test
  void forgetByContentWithoutMatchReturnsCandidates() {
    when(tables.search(eq(KS), same(SPEC), any()))
        .thenReturn(
            found(
                rows(
                    null,
                    List.of(row(uuid(1), "green tea is my favorite"), row(uuid(2), "black tea")))));

    JsonNode result = payload(await(adapter.forget(null, "green tea", null, null)));

    assertThat(result.get("success").asBoolean()).isFalse();
    assertThat(result.has("id")).isFalse();
    assertThat(result.get("message").asText()).isNotBlank();
    assertThat(result.get("forgotten")).isEmpty();
    assertThat(result.get("errors")).isEmpty();
    assertThat(result.get("candidates"))
        .isEqualTo(
            json(
                "[{\"id\":\""
                    + uuid(1)
                    + "\",\"text\":\"green tea is my favorite\"},{\"id\":\""
                    + uuid(2)
                    + "\",\"text\":\"black tea\"}]"));
    verify(tables, never()).runIfExists(any(), any(), any());
  }

  @Test
  void idsWinOverContent() {
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(found(single(row(uuid(1), "fact"))));
    when(tables.runIfExists(eq(KS), same(SPEC), any())).thenReturn(found(ok()));

    JsonNode result =
        payload(await(adapter.forget(List.of(uuid(1)), "something else", null, null)));

    assertThat(result.get("id").asText()).isEqualTo(uuid(1));
    assertThat(result.get("forgotten"))
        .isEqualTo(json("[{\"id\":\"" + uuid(1) + "\",\"memory\":\"fact\"}]"));
    verify(tables, never()).search(any(), any(), any());
  }

  @Test
  void contentOver200000IsInvalid() {
    String tooLong = "a".repeat(200_001);
    assertInvalid(await(adapter.add(tooLong, null, null)), "content", "200000");
    assertInvalid(await(adapter.forget(null, tooLong, null, null)), "content", "200000");
    assertInvalid(await(adapter.forget(List.of(uuid(1)), tooLong, null, null)), "content");
    verifyNoDatabaseCalls();

    writesSucceed();
    payload(await(adapter.add("a".repeat(200_000), null, null)));
  }

  @Test
  void blankContentOrQueryIsInvalid() {
    assertInvalid(await(adapter.add(null, null, null)), "content");
    assertInvalid(await(adapter.add(" \n", null, null)), "content");
    assertInvalid(await(search(null, null, null, null)), "query");
    assertInvalid(await(search("  ", null, null, null)), "query");
    verifyNoDatabaseCalls();
  }

  @Test
  void queryOver1000IsInvalid() {
    assertInvalid(await(search("q".repeat(1_001), null, null, null)), "query", "1000");
    verifyNoDatabaseCalls();
  }

  @Test
  void forgetNeedsOneTo100NonBlankBoundedIdsOrContent() {
    assertInvalid(await(adapter.forget(null, null, null, null)), "ids", "content");
    assertInvalid(await(adapter.forget(null, "  ", null, null)), "ids", "content");
    assertInvalid(await(adapter.forget(List.of(), null, null, null)), "ids");
    List<String> tooMany = IntStream.range(0, 101).mapToObj(i -> uuid(i)).toList();
    assertInvalid(await(adapter.forget(tooMany, null, null, null)), "ids", "100");
    assertInvalid(await(adapter.forget(List.of(uuid(1), " "), null, null, null)), "ids");
    assertInvalid(await(adapter.forget(Arrays.asList(uuid(1), null), null, null, null)), "ids");
    assertInvalid(await(adapter.forget(List.of("x".repeat(129)), null, null, null)), "ids", "128");
    verifyNoDatabaseCalls();
  }

  @Test
  void runnerFailureIsReturned() {
    ToolResponse failure =
        MemoryResults.error(
            ServerException.Code.MCP_MEMORY_NOT_CONFIGURED.get("table", "memories"));
    when(tables.write(eq(KS), same(SPEC), any()))
        .thenReturn(Uni.createFrom().item(MemoryOutcome.failed(failure)));
    when(tables.search(eq(KS), same(SPEC), any()))
        .thenReturn(Uni.createFrom().item(MemoryOutcome.failed(failure)));
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenReturn(Uni.createFrom().item(MemoryOutcome.failed(failure)));

    assertThat(await(adapter.add("x", null, null))).isSameAs(failure);
    assertThat(await(search("x", null, null, null))).isSameAs(failure);
    assertThat(await(adapter.list(null, null, null, null))).isSameAs(failure);
    assertThat(await(adapter.forget(List.of(uuid(1)), null, null, null))).isSameAs(failure);
  }

  @Test
  void accessDenialStopsEveryToolIncludingNonUuidForget() {
    ToolResponse denied =
        MemoryResults.error(SchemaException.Code.MCP_MEMORY_FEATURE_NOT_ENABLED.get());
    when(tables.checkAccess(eq(KS), any())).thenReturn(Optional.of(denied));

    for (ToolResponse response :
        List.of(
            await(adapter.add("", null, null)),
            await(search("", null, null, null)),
            await(adapter.list(0, 0, null, null)),
            await(adapter.forget(List.of("not-a-uuid"), null, null, null)))) {
      assertThat(response).isSameAs(denied);
    }
    verifyNoDatabaseCalls();
    verify(tables, times(2)).checkAccess(KS, McpOAuthScope.READ);
    verify(tables, times(2)).checkAccess(KS, McpOAuthScope.WRITE);
  }
}
