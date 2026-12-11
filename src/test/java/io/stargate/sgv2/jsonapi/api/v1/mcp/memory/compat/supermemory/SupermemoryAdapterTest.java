package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.supermemory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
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
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryOutcome;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryResults;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableRunner;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableSpec;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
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
    adapter = new SupermemoryAdapter(tables);
  }

  private static ToolResponse await(Uni<ToolResponse> uni) {
    return uni.await().indefinitely();
  }

  /**
   * Asserts a success whose one text block holds the same JSON as the structured content, and
   * returns that JSON. Both sides are parsed from text, so a long and an int of equal value match.
   */
  private static JsonNode payload(ToolResponse response) {
    assertThat(response.isError()).as("%s", response.structuredContent()).isFalse();
    assertThat(response.content()).hasSize(1);
    try {
      JsonNode tree = MAPPER.readTree(MAPPER.writeValueAsString(response.structuredContent()));
      assertThat(MAPPER.readTree(((TextContent) response.content().get(0)).text())).isEqualTo(tree);
      return tree;
    } catch (JsonProcessingException e) {
      throw new AssertionError(e);
    }
  }

  private static void assertInvalid(ToolResponse response, String... fragments) {
    assertThat(response.isError()).isTrue();
    JsonNode tree = MAPPER.valueToTree(response.structuredContent());
    assertThat(tree.at("/errors/0/errorCode").asText()).isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
    assertThat(tree.at("/errors/0/message").asText()).contains(fragments);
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
        await(adapter.search("x", null, namespace, containerTag)),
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
    verifyNoInteractions(tables);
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
    verifyNoInteractions(tables);
  }

  @Test
  void containerOver128IsInvalid() {
    for (ToolResponse response : everyTool("n".repeat(129), null)) {
      assertInvalid(response, "namespace", "128");
    }
    for (ToolResponse response : everyTool(null, "t".repeat(129))) {
      assertInvalid(response, "containerTag", "128");
    }
    verifyNoInteractions(tables);

    writesSucceed();
    assertThat(payload(await(adapter.add("x", "n".repeat(128), null))).get("namespace").asText())
        .hasSize(128);
  }

  @Test
  void searchReturnsIdAndTextWithEmptyPassages() {
    when(tables.search(eq(KS), same(SPEC), any()))
        .thenReturn(
            found(rows(null, List.of(row(uuid(1), "green tea"), row(uuid(2), "black tea")))));

    JsonNode result = payload(await(adapter.search("tea", true, "work", null)));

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
  void readsOnMissingTableFindNothing() {
    when(tables.search(eq(KS), same(SPEC), any())).thenReturn(missing());
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(missing());

    JsonNode searched = payload(await(adapter.search("tea", null, null, null)));
    assertThat(searched.get("results")).isEmpty();
    assertThat(searched.get("total").asInt()).isZero();

    JsonNode listed = payload(await(adapter.list(null, null, null, null)));
    assertThat(listed.get("memoryEntries")).isEmpty();
    assertThat(listed.get("pagination"))
        .isEqualTo(json("{\"currentPage\":1,\"limit\":10,\"totalItems\":0,\"totalPages\":0}"));

    JsonNode byId = payload(await(adapter.forget(List.of(uuid(1)), null, null, null)));
    assertThat(byId.get("success").asBoolean()).isFalse();
    assertThat(byId.get("forgotten")).isEmpty();
    assertThat(byId.at("/errors/0/id").asText()).isEqualTo(uuid(1));
    assertThat(byId.at("/errors/0/error").asText()).contains("MCP_MEMORY_NOT_FOUND");

    JsonNode byContent = payload(await(adapter.forget(null, "tea", null, null)));
    assertThat(byContent.get("success").asBoolean()).isFalse();
    assertThat(byContent.get("forgotten")).isEmpty();
    assertThat(byContent.get("candidates")).isEmpty();

    verify(tables, never()).write(any(), any(), any());
  }

  @Test
  void listPageTwoOfTwentyFive() {
    List<ObjectNode> all =
        IntStream.rangeClosed(1, 25).mapToObj(i -> row(uuid(i), "memory " + i)).toList();
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              ObjectNode command = invocation.getArgument(2);
              boolean firstPage = pageState(command) == null;
              if (isIdCount(command)) {
                return firstPage
                    ? found(rows("ids-2", all.subList(0, 20)))
                    : found(rows(null, all.subList(20, 25)));
              }
              return firstPage
                  ? found(rows("rows-2", all.subList(0, 15)))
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

    // Rows: page × limit = 20 of them, following the page state. Count: ids only, every page.
    assertThat(capturedReads(4))
        .containsExactlyInAnyOrder(
            SupermemoryCommands.list("default", 20, null),
            SupermemoryCommands.list("default", 20, "rows-2"),
            SupermemoryCommands.listIds("default", null),
            SupermemoryCommands.listIds("default", "ids-2"));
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

  @Test
  void totalItemsStopsAtTenThousand() {
    List<ObjectNode> idPage =
        IntStream.range(0, 5_000)
            .mapToObj(i -> MAPPER.createObjectNode().put("memory_id", uuid(i)))
            .toList();
    List<ObjectNode> newest =
        IntStream.rangeClosed(1, 10).mapToObj(i -> row(uuid(i), "memory " + i)).toList();
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation ->
                isIdCount(invocation.getArgument(2))
                    ? found(rows("always-more", idPage))
                    : found(rows("more-rows", newest)));

    JsonNode result = payload(await(adapter.list(null, null, null, null)));

    assertThat(result.get("memoryEntries")).hasSize(10);
    assertThat(result.get("pagination"))
        .isEqualTo(
            json("{\"currentPage\":1,\"limit\":10,\"totalItems\":10000,\"totalPages\":1000}"));
    // One read of rows, then two pages of ids reach the cap.
    assertThat(capturedReads(3)).filteredOn(SupermemoryAdapterTest::isIdCount).hasSize(2);
  }

  /** Id pages of 5,000 with a next page every time, so the count always reaches the cap. */
  private static CommandResult idPageOf5000() {
    return rows(
        "always-more",
        IntStream.range(0, 5_000)
            .mapToObj(i -> MAPPER.createObjectNode().put("memory_id", uuid(i)))
            .toList());
  }

  @Test
  void pagePastTheCapReadsNoRows() {
    CommandResult ids = idPageOf5000();
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(found(ids));

    JsonNode result = payload(await(adapter.list(201, 50, null, null)));

    assertThat(result.get("memoryEntries")).isEmpty();
    assertThat(result.get("pagination"))
        .isEqualTo(
            json("{\"currentPage\":201,\"limit\":50,\"totalItems\":10000,\"totalPages\":200}"));
    // Only the count reads: page 201 starts at row 10,000, the cap.
    assertThat(capturedReads(2)).allMatch(SupermemoryAdapterTest::isIdCount);
  }

  @Test
  void lastPageStopsAtTheCap() {
    CommandResult ids = idPageOf5000();
    List<ObjectNode> all =
        IntStream.rangeClosed(1, 10_000).mapToObj(i -> row(uuid(i), "memory " + i)).toList();
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              ObjectNode command = invocation.getArgument(2);
              if (isIdCount(command)) {
                return found(ids);
              }
              return pageState(command) == null
                  ? found(rows("rows-2", all.subList(0, 5_000)))
                  : found(rows("rows-3", all.subList(5_000, 10_000)));
            });

    // Page 334 of 30 starts at row 9,990; the cap leaves it 10 rows.
    JsonNode result = payload(await(adapter.list(334, 30, null, null)));

    assertThat(ids(result.get("memoryEntries")))
        .containsExactlyElementsOf(
            IntStream.rangeClosed(9_991, 10_000).mapToObj(i -> uuid(i)).toList());
    assertThat(result.get("pagination"))
        .isEqualTo(
            json("{\"currentPage\":334,\"limit\":30,\"totalItems\":10000,\"totalPages\":334}"));
    assertThat(capturedReads(4))
        .filteredOn(command -> !isIdCount(command))
        .containsExactly(
            SupermemoryCommands.list("default", 10_000, null),
            SupermemoryCommands.list("default", 10_000, "rows-2"));
  }

  /**
   * Pages of one row each: the row read follows 350 pages and the count 5,000, which a call stack
   * growing with every page could not survive. Only the requested page's rows are returned.
   */
  @Test
  void listFollowsThousandsOfPagesAndKeepsOnlyThePage() {
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              ObjectNode command = invocation.getArgument(2);
              String state = pageState(command);
              int n = state == null ? 0 : Integer.parseInt(state);
              if (isIdCount(command)) {
                ObjectNode id = MAPPER.createObjectNode().put("memory_id", uuid(n + 1));
                return found(rows(n + 1 < 5_000 ? String.valueOf(n + 1) : null, List.of(id)));
              }
              return found(
                  rows(String.valueOf(n + 1), List.of(row(uuid(n + 1), "memory " + (n + 1)))));
            });

    JsonNode result = payload(await(adapter.list(7, 50, null, null)));

    assertThat(ids(result.get("memoryEntries")))
        .containsExactlyElementsOf(IntStream.rangeClosed(301, 350).mapToObj(i -> uuid(i)).toList());
    assertThat(result.get("pagination"))
        .isEqualTo(json("{\"currentPage\":7,\"limit\":50,\"totalItems\":5000,\"totalPages\":100}"));
    List<ObjectNode> reads = capturedReads(5_350);
    assertThat(reads).filteredOn(SupermemoryAdapterTest::isIdCount).hasSize(5_000);
  }

  @Test
  void limitAbove50IsInvalid() {
    assertInvalid(await(adapter.list(1, 51, null, null)), "limit", "50");
    assertInvalid(await(adapter.list(1, 0, null, null)), "limit");
    assertInvalid(await(adapter.list(0, 10, null, null)), "page");
    verifyNoInteractions(tables);
  }

  @Test
  void forgetByIdsReportsForgottenAndErrors() {
    String existing = uuid(1);
    String unknown = uuid(2);
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              ObjectNode command = invocation.getArgument(2);
              if (command.has("findOne")) {
                String id = command.at("/findOne/filter/memory_id").asText();
                return found(single(id.equals(existing) ? row(existing, "old fact") : null));
              }
              return found(ok());
            });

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
            "forgotten",
            "errors",
            "candidates");
    assertThat(result.get("action").asText()).isEqualTo("forget");
    assertThat(result.get("success").asBoolean()).isTrue();
    assertThat(result.get("namespace").asText()).isEqualTo("work");
    assertThat(result.get("containerTag").asText()).isEqualTo("work");
    assertThat(result.get("message").asText()).isNotBlank();
    assertThat(result.get("forgotten"))
        .isEqualTo(json("[{\"id\":\"" + existing + "\",\"memory\":\"old fact\"}]"));
    JsonNode errors = result.get("errors");
    assertThat(errors).hasSize(2);
    assertThat(fieldNames(errors.get(0))).containsExactly("id", "error");
    assertThat(errors.get(0).get("id").asText()).isEqualTo(unknown);
    assertThat(errors.get(0).get("error").asText()).contains("MCP_MEMORY_NOT_FOUND", unknown);
    assertThat(errors.get(1).get("id").asText()).isEqualTo("not-a-uuid");
    assertThat(errors.get(1).get("error").asText())
        .contains("MCP_MEMORY_INVALID_ARGUMENT", "not-a-uuid");
    assertThat(result.get("candidates")).isEmpty();

    // Each UUID is looked up by its full key; only the existing one is deleted.
    assertThat(capturedReads(3))
        .containsExactly(
            SupermemoryCommands.findByKey("work", UUID.fromString(existing)),
            SupermemoryCommands.delete("work", UUID.fromString(existing)),
            SupermemoryCommands.findByKey("work", UUID.fromString(unknown)));
    verify(tables, never()).search(any(), any(), any());
    verify(tables, never()).write(any(), any(), any());
  }

  @Test
  void forgetByContentDeletesExactTrimmedMatch() {
    when(tables.search(eq(KS), same(SPEC), any()))
        .thenReturn(
            found(
                rows(
                    null,
                    List.of(
                        row(uuid(1), "green tea is my favorite"),
                        row(uuid(2), " green tea \n"),
                        row(uuid(3), "green tea")))));
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(found(ok()));

    JsonNode result = payload(await(adapter.forget(null, "  green tea  ", null, null)));

    assertThat(result.get("success").asBoolean()).isTrue();
    assertThat(result.get("forgotten"))
        .isEqualTo(json("[{\"id\":\"" + uuid(2) + "\",\"memory\":\" green tea \\n\"}]"));
    assertThat(result.get("errors")).isEmpty();
    assertThat(result.get("candidates")).isEmpty();

    ArgumentCaptor<ObjectNode> search = ArgumentCaptor.forClass(ObjectNode.class);
    verify(tables).search(eq(KS), same(SPEC), search.capture());
    assertThat(search.getValue()).isEqualTo(SupermemoryCommands.search("default", "green tea", 10));
    assertThat(capturedReads(1))
        .containsExactly(SupermemoryCommands.delete("default", UUID.fromString(uuid(2))));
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
    verify(tables, never()).read(any(), any(), any());
  }

  @Test
  void idsWinOverContent() {
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation ->
                ((ObjectNode) invocation.getArgument(2)).has("findOne")
                    ? found(single(row(uuid(1), "fact")))
                    : found(ok()));

    JsonNode result =
        payload(await(adapter.forget(List.of(uuid(1)), "something else", null, null)));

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
    verifyNoInteractions(tables);

    writesSucceed();
    payload(await(adapter.add("a".repeat(200_000), null, null)));
  }

  @Test
  void blankContentOrQueryIsInvalid() {
    assertInvalid(await(adapter.add(null, null, null)), "content");
    assertInvalid(await(adapter.add(" \n", null, null)), "content");
    assertInvalid(await(adapter.search(null, null, null, null)), "query");
    assertInvalid(await(adapter.search("  ", null, null, null)), "query");
    verifyNoInteractions(tables);
  }

  @Test
  void queryOver1000IsInvalid() {
    assertInvalid(await(adapter.search("q".repeat(1_001), null, null, null)), "query", "1000");
    verifyNoInteractions(tables);
  }

  @Test
  void forgetNeedsOneTo100NonBlankIdsOrContent() {
    assertInvalid(await(adapter.forget(null, null, null, null)), "ids", "content");
    assertInvalid(await(adapter.forget(null, "  ", null, null)), "ids", "content");
    assertInvalid(await(adapter.forget(List.of(), null, null, null)), "ids");
    List<String> tooMany = IntStream.range(0, 101).mapToObj(i -> uuid(i)).toList();
    assertInvalid(await(adapter.forget(tooMany, null, null, null)), "ids", "100");
    assertInvalid(await(adapter.forget(List.of(uuid(1), " "), null, null, null)), "ids");
    assertInvalid(await(adapter.forget(Arrays.asList(uuid(1), null), null, null, null)), "ids");
    verifyNoInteractions(tables);
  }

  @Test
  void runnerFailureIsReturned() {
    ToolResponse failure =
        MemoryResults.error(
            SchemaException.Code.MCP_MEMORY_NOT_CONFIGURED.get("table", "memories"));
    when(tables.write(eq(KS), same(SPEC), any()))
        .thenReturn(Uni.createFrom().item(MemoryOutcome.failed(failure)));
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenReturn(Uni.createFrom().item(MemoryOutcome.failed(failure)));

    assertThat(await(adapter.add("x", null, null))).isSameAs(failure);
    assertThat(await(adapter.list(null, null, null, null))).isSameAs(failure);
    assertThat(await(adapter.forget(List.of(uuid(1)), null, null, null))).isSameAs(failure);
  }
}
