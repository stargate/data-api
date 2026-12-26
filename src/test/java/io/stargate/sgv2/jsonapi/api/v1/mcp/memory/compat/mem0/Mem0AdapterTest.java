package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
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
import io.smallrye.mutiny.subscription.UniEmitter;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.CommandStatus;
import io.stargate.sgv2.jsonapi.api.model.command.ResponseData;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthScope;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryOutcome;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryResults;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableRunner;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableSpec;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0.Mem0Adapter.Ids;
import io.stargate.sgv2.jsonapi.config.OperationsConfig;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
import io.stargate.sgv2.jsonapi.exception.ServerException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class Mem0AdapterTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String KS = "mcp_mem0";
  private static final MemoryTableSpec SPEC = Mem0Commands.SPEC;
  private static final String CREATED = "2026-12-10T10:00:00.000Z";
  private static final int PAGE_SIZE = 50;

  private MemoryTableRunner tables;
  private Mem0Adapter adapter;

  @BeforeEach
  void setUp() {
    tables = mock(MemoryTableRunner.class);
    when(tables.checkAccess(eq(KS), any())).thenReturn(Optional.empty());
    OperationsConfig operations = mock(OperationsConfig.class);
    when(operations.defaultPageSize()).thenReturn(PAGE_SIZE);
    when(operations.maxFilterObjectProperties()).thenReturn(64);
    adapter = new Mem0Adapter(tables, operations);
  }

  private void verifyNoDatabaseCalls() {
    verify(tables, never()).write(any(), any(), any());
    verify(tables, never()).read(any(), any(), any());
    verify(tables, never()).runIfExists(any(), any(), any());
    verify(tables, never()).search(any(), any(), any());
  }

  // ---- helpers ----

  private static ToolResponse await(Uni<ToolResponse> uni) {
    return uni.await().indefinitely();
  }

  /**
   * Asserts a success whose one text block holds the same JSON as the structured content, and
   * returns that JSON.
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
    assertThat(response.isError()).as("%s", response.structuredContent()).isTrue();
    JsonNode tree = MAPPER.valueToTree(response.structuredContent());
    assertThat(tree.at("/errors/0/errorCode").asText()).isEqualTo(code);
    for (String fragment : fragments) {
      assertThat(tree.at("/errors/0/message").asText()).contains(fragment);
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

  private static Ids user(String userId) {
    return new Ids(userId, null, null, null);
  }

  private static JsonNode message(String role, String content) {
    return MAPPER.createObjectNode().put("role", role).put("content", content);
  }

  private static JsonNode message(String role, String content, String name) {
    return ((ObjectNode) message(role, content)).put("name", name);
  }

  private static ObjectNode row(int i, String userId) {
    ObjectNode row = MAPPER.createObjectNode();
    row.put("memory_id", uuid(i));
    row.put("memory", "memory " + i);
    if (userId != null) {
      row.put("user_id", userId);
    }
    row.put("created_at", CREATED);
    row.put("updated_at", CREATED);
    return row;
  }

  private static ObjectNode idRow(int i) {
    return MAPPER.createObjectNode().put("memory_id", uuid(i));
  }

  private static CommandResult rows(String nextPageState, List<? extends JsonNode> docs) {
    return new CommandResult(
        new ResponseData.MultiResponseData(new ArrayList<>(docs), nextPageState), null, null);
  }

  private static CommandResult sortedRowsResult(int sortedRowCount, List<? extends JsonNode> docs) {
    return new CommandResult(
        new ResponseData.MultiResponseData(new ArrayList<>(docs), null),
        Map.of(CommandStatus.SORTED_ROW_COUNT, sortedRowCount),
        null);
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

  private static ToolResponse notConfigured() {
    return MemoryResults.error(
        ServerException.Code.MCP_MEMORY_NOT_CONFIGURED.get("table", "memories"));
  }

  private void writesSucceed() {
    when(tables.write(eq(KS), same(SPEC), any()))
        .thenReturn(Uni.createFrom().item(MemoryOutcome.ok(ok())));
  }

  private List<JsonNode> writtenDocuments(int times) {
    ArgumentCaptor<ObjectNode> commands = ArgumentCaptor.forClass(ObjectNode.class);
    verify(tables, times(times)).write(eq(KS), same(SPEC), commands.capture());
    return commands.getAllValues().stream().map(c -> c.at("/insertOne/document")).toList();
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

  private ObjectNode capturedSearch() {
    ArgumentCaptor<ObjectNode> command = ArgumentCaptor.forClass(ObjectNode.class);
    verify(tables).search(eq(KS), same(SPEC), command.capture());
    return command.getValue();
  }

  private static boolean isIdList(ObjectNode command) {
    return command.has("find") && command.at("/find/projection").size() == 1;
  }

  private static String pageState(ObjectNode command) {
    JsonNode state = command.at("/find/options/pageState");
    return state.isMissingNode() ? null : state.asText();
  }

  private static ObjectNode filterFor(String tool, JsonNode filters, Ids ids) {
    MemoryOutcome<List<Mem0Scope>> scopes = Mem0Filters.parse(tool, filters, ids.asMap());
    assertThat(scopes.isFailed()).isFalse();
    return Mem0Filters.toSingleFilter(scopes.value());
  }

  private static List<String> ids(JsonNode results) {
    List<String> ids = new ArrayList<>();
    results.forEach(r -> ids.add(r.get("id").asText()));
    return ids;
  }

  /** Answers list reads with a slice of {@code all} and id reads with pages of 20 ids. */
  private void tableHolds(List<ObjectNode> all) {
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              ObjectNode command = invocation.getArgument(2);
              if (isIdList(command)) {
                int from = pageState(command) == null ? 0 : Integer.parseInt(pageState(command));
                int to = Math.min(from + 20, all.size());
                List<ObjectNode> ids =
                    all.subList(from, to).stream()
                        .map(r -> MAPPER.createObjectNode().set("memory_id", r.get("memory_id")))
                        .map(ObjectNode.class::cast)
                        .toList();
                return found(rows(to < all.size() ? String.valueOf(to) : null, ids));
              }
              int skip = command.at("/find/options/skip").asInt(0);
              int limit = command.at("/find/options/limit").asInt();
              int from = Math.min(skip, all.size());
              int to = Math.min(from + Math.min(limit, PAGE_SIZE), all.size());
              return found(sortedRowsResult(all.size(), all.subList(from, to)));
            });
  }

  private static List<ObjectNode> rowsFor(String userId, int count) {
    return IntStream.rangeClosed(1, count).mapToObj(i -> row(i, userId)).toList();
  }

  // ---- add_memory ----

  @Test
  void addTextStoresOneUserMemory() {
    writesSucceed();

    JsonNode result =
        payload(
            await(
                adapter.add(
                    "I like green tea",
                    null,
                    new Ids("alice", null, null, "r1"),
                    json("{\"source\":\"chat\"}"),
                    null,
                    null)));

    assertThat(fieldNames(result)).containsExactly("results");
    assertThat(result.get("results")).hasSize(1);
    JsonNode item = result.get("results").get(0);
    assertThat(fieldNames(item)).containsExactly("id", "memory", "event", "actor_id", "role");
    String id = item.get("id").asText();
    assertThat(UUID.fromString(id).version()).isEqualTo(7);
    assertThat(item.get("memory").asText()).isEqualTo("I like green tea");
    assertThat(item.get("event").asText()).isEqualTo("ADD");
    assertThat(item.get("actor_id").isNull()).isTrue();
    assertThat(item.get("role").asText()).isEqualTo("user");

    JsonNode document = writtenDocuments(1).get(0);
    assertThat(document.get("memory_id").asText()).isEqualTo(id);
    assertThat(document.get("memory").asText()).isEqualTo("I like green tea");
    assertThat(document.get("memory_vector").asText()).isEqualTo("I like green tea");
    assertThat(document.get("user_id").asText()).isEqualTo("alice");
    assertThat(document.get("run_id").asText()).isEqualTo("r1");
    assertThat(document.has("agent_id")).isFalse();
    assertThat(document.has("app_id")).isFalse();
    assertThat(document.get("metadata"))
        .isEqualTo(json("{\"source\":\"\\\"chat\\\"\",\"role\":\"\\\"user\\\"\"}"));
    assertThat(document.get("created_at").asText())
        .isNotBlank()
        .isEqualTo(document.get("updated_at").asText());
  }

  @Test
  void addMessagesSkipsSystemAndKeepsRoleAndName() {
    writesSucceed();

    JsonNode result =
        payload(
            await(
                adapter.add(
                    null,
                    List.of(
                        message("system", "Be brief."),
                        message("user", "I live in Paris", "alice_k"),
                        message("assistant", "Noted")),
                    user("alice"),
                    null,
                    null,
                    null)));

    JsonNode items = result.get("results");
    assertThat(items).hasSize(2);
    assertThat(items.get(0).get("memory").asText()).isEqualTo("I live in Paris");
    assertThat(items.get(0).get("role").asText()).isEqualTo("user");
    assertThat(items.get(0).get("actor_id").asText()).isEqualTo("alice_k");
    assertThat(items.get(0).get("event").asText()).isEqualTo("ADD");
    assertThat(items.get(1).get("memory").asText()).isEqualTo("Noted");
    assertThat(items.get(1).get("role").asText()).isEqualTo("assistant");
    assertThat(items.get(1).get("actor_id").isNull()).isTrue();

    List<JsonNode> documents = writtenDocuments(2);
    assertThat(documents.get(0).get("memory").asText()).isEqualTo("I live in Paris");
    assertThat(documents.get(0).get("metadata"))
        .isEqualTo(json("{\"role\":\"\\\"user\\\"\",\"actor_id\":\"\\\"alice_k\\\"\"}"));
    assertThat(documents.get(1).get("metadata"))
        .isEqualTo(json("{\"role\":\"\\\"assistant\\\"\"}"));
    assertThat(documents.get(0).get("memory_id").asText())
        .isEqualTo(items.get(0).get("id").asText());
    assertThat(documents.get(1).get("memory_id").asText())
        .isEqualTo(items.get(1).get("id").asText());
    assertThat(documents).allSatisfy(d -> assertThat(d.get("user_id").asText()).isEqualTo("alice"));
  }

  @Test
  void addTextAndMessagesStoresTextFirst() {
    writesSucceed();

    JsonNode result =
        payload(
            await(
                adapter.add(
                    "summary",
                    List.of(message("user", "first"), message("assistant", "second")),
                    user("alice"),
                    json("{\"k\":1}"),
                    false,
                    false)));

    assertThat(result.get("results"))
        .extracting(i -> i.get("memory").asText())
        .containsExactly("summary", "first", "second");
    List<JsonNode> documents = writtenDocuments(3);
    assertThat(documents)
        .extracting(d -> d.get("memory").asText())
        .containsExactly("summary", "first", "second");
    // The caller's metadata goes with every memory.
    assertThat(documents).allSatisfy(d -> assertThat(d.at("/metadata/k").asText()).isEqualTo("1"));
    // Each memory gets its own UUIDv7, in the order stored.
    List<String> stored = ids(result.get("results"));
    assertThat(new HashSet<>(stored)).hasSize(3);
    assertThat(UUID.fromString(stored.get(0))).isLessThan(UUID.fromString(stored.get(2)));
  }

  @Test
  void addWithNeitherIsInvalid() {
    assertInvalid(await(adapter.add(null, null, user("a"), null, null, null)), "text", "messages");
    assertInvalid(
        await(adapter.add(null, List.of(), user("a"), null, null, null)), "text", "messages");
    assertInvalid(await(adapter.add("  ", null, user("a"), null, null, null)), "text");
    verifyNoDatabaseCalls();
  }

  @Test
  void addWithOnlySystemMessagesIsInvalid() {
    assertInvalid(
        await(adapter.add(null, List.of(message("system", "x")), user("a"), null, null, null)),
        "messages",
        "system");
    verifyNoDatabaseCalls();
  }

  @Test
  void addSkipsContentLengthCapForDiscardedSystemMessages() {
    writesSucceed();
    String longSystemPrompt = "s".repeat(15_000);

    JsonNode result =
        payload(
            await(
                adapter.add(
                    null,
                    List.of(message("system", longSystemPrompt), message("user", "kept")),
                    user("a"),
                    null,
                    null,
                    null)));

    assertThat(result.get("results")).hasSize(1);
    assertThat(writtenDocuments(1))
        .extracting(d -> d.get("memory").asText())
        .containsExactly("kept");
  }

  @Test
  void malformedMessagesAreInvalid() {
    List<JsonNode> bad =
        List.of(
            json("\"just text\""),
            json("{\"content\":\"no role\"}"),
            json("{\"role\":\" \",\"content\":\"blank role\"}"),
            json("{\"role\":\"user\"}"),
            json("{\"role\":\"user\",\"content\":\"  \"}"),
            json("{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"x\"}]}"),
            json("{\"role\":\"user\",\"content\":\"x\",\"name\":7}"),
            json("{\"role\":\"user\",\"content\":\"x\",\"name\":\" \"}"));
    for (JsonNode entry : bad) {
      assertInvalid(
          await(
              adapter.add(
                  "fine", List.of(message("user", "ok"), entry), user("a"), null, null, null)),
          "messages[1]");
    }
    verifyNoDatabaseCalls();
  }

  @Test
  void addWithoutIdsUsesDefaultUser() {
    writesSucceed();

    payload(await(adapter.add("x", null, Ids.NONE, null, null, null)));
    payload(await(adapter.add("x", null, new Ids(null, null, "app1", null), null, null, null)));
    payload(await(adapter.add("x", null, new Ids(null, "planner", null, null), null, null, null)));

    List<JsonNode> documents = writtenDocuments(3);
    assertThat(documents.get(0).get("user_id").asText()).isEqualTo("mem0-mcp");
    // app_id alone cannot be read back, so the default user is added beside it.
    assertThat(documents.get(1).get("user_id").asText()).isEqualTo("mem0-mcp");
    assertThat(documents.get(1).get("app_id").asText()).isEqualTo("app1");
    assertThat(documents.get(2).has("user_id")).isFalse();
    assertThat(documents.get(2).get("agent_id").asText()).isEqualTo("planner");
  }

  @Test
  void inferTrueAndFalseAreAccepted() {
    writesSucceed();

    for (Boolean infer : new Boolean[] {true, false, null}) {
      assertThat(
              payload(await(adapter.add("x", null, user("a"), null, infer, null))).get("results"))
          .hasSize(1);
    }
    writtenDocuments(3);
  }

  @Test
  void enableGraphTrueIsNotSupported() {
    assertNotSupported(
        await(adapter.add("x", null, user("a"), null, null, true)), "add_memory", "enable_graph");
    assertNotSupported(
        await(adapter.search("q", null, user("a"), null, null, null, true)),
        "search_memories",
        "enable_graph");
    assertNotSupported(
        await(adapter.list(null, user("a"), null, null, null, true)),
        "get_memories",
        "enable_graph");
    verifyNoDatabaseCalls();

    writesSucceed();
    payload(await(adapter.add("x", null, user("a"), null, null, false)));
  }

  @Test
  void blankIdsAreInvalid() {
    Ids blankUser = new Ids(" ", null, null, null);
    Ids blankRun = new Ids("a", null, null, "");
    assertInvalid(await(adapter.add("x", null, blankUser, null, null, null)), "user_id");
    assertInvalid(await(adapter.add("x", null, blankRun, null, null, null)), "run_id");
    assertInvalid(await(adapter.search("q", null, blankUser, null, null, null, null)), "user_id");
    assertInvalid(await(adapter.list(null, blankRun, null, null, null, null)), "run_id");
    assertInvalid(await(adapter.deleteAll(blankUser)), "user_id");
    assertInvalid(await(adapter.deleteAll(new Ids(null, "\t", null, null))), "agent_id");
    verifyNoDatabaseCalls();
  }

  @Test
  void metadataMustBeAnObject() {
    assertInvalid(await(adapter.add("x", null, user("a"), json("[1]"), null, null)), "metadata");
    assertInvalid(await(adapter.add("x", null, user("a"), json("\"x\""), null, null)), "metadata");
    assertInvalid(await(adapter.update(uuid(1), null, null, json("3"))), "metadata");
    verifyNoDatabaseCalls();
  }

  @Test
  void addFirstInsertFailureIsReturned() {
    ToolResponse failure = notConfigured();
    when(tables.write(eq(KS), same(SPEC), any()))
        .thenReturn(Uni.createFrom().item(MemoryOutcome.failed(failure)));

    assertThat(await(adapter.add("x", List.of(message("user", "y")), user("a"), null, null, null)))
        .isSameAs(failure);
    // The first failure ends the call.
    writtenDocuments(1);
  }

  @Test
  void addReportsStoredMemoriesWhenALaterInsertFails() {
    ToolResponse failure = notConfigured();
    when(tables.write(eq(KS), same(SPEC), any()))
        .thenReturn(Uni.createFrom().item(MemoryOutcome.ok(ok())))
        .thenReturn(Uni.createFrom().item(MemoryOutcome.failed(failure)));

    ToolResponse response =
        await(
            adapter.add(
                "first",
                List.of(message("user", "second"), message("user", "third")),
                user("a"),
                null,
                null,
                null));

    assertError(response, "MCP_MEMORY_NOT_CONFIGURED");
    JsonNode result = tree(response);
    assertThat(fieldNames(result)).containsExactly("errors", "message", "results");
    assertThat(result.get("message").asText()).contains("1 of 3");
    List<JsonNode> documents = writtenDocuments(2);
    assertThat(result.get("results")).hasSize(1);
    assertThat(result.at("/results/0/id").asText())
        .isEqualTo(documents.get(0).get("memory_id").asText());
    assertThat(result.at("/results/0/memory").asText()).isEqualTo("first");
  }

  @Test
  void addFailedUniPropagates() {
    RuntimeException challenge = new IllegalStateException("token refused");
    when(tables.write(eq(KS), same(SPEC), any()))
        .thenReturn(Uni.createFrom().item(MemoryOutcome.ok(ok())))
        .thenReturn(Uni.createFrom().failure(challenge));

    assertThatThrownBy(
            () ->
                await(
                    adapter.add(
                        "first",
                        List.of(message("user", "second"), message("user", "third")),
                        user("a"),
                        null,
                        null,
                        null)))
        .isSameAs(challenge);
    writtenDocuments(2);
  }

  private static List<JsonNode> userMessages(int count) {
    return IntStream.range(0, count).mapToObj(i -> message("user", "turn " + i)).toList();
  }

  @Test
  void addAcceptsAtMost100Messages() {
    writesSucceed();

    assertThat(
            payload(await(adapter.add(null, userMessages(100), user("a"), null, null, null)))
                .get("results"))
        .hasSize(100);
    writtenDocuments(100);
  }

  @Test
  void addRefuses101MessagesAndStoresNothing() {
    writesSucceed();

    assertInvalid(
        await(adapter.add(null, userMessages(101), user("a"), null, null, null)),
        "'messages'",
        "100");
    // System turns count too: the limit is on the entries of messages.
    List<JsonNode> withSystem = new ArrayList<>(userMessages(100));
    withSystem.add(0, message("system", "Be brief."));
    assertInvalid(
        await(adapter.add(null, withSystem, user("a"), null, null, null)), "'messages'", "100");
    verify(tables, never()).write(any(), any(), any());
  }

  @Test
  void addAcceptsTextAndContentOf10000Characters() {
    writesSucceed();
    String longest = "x".repeat(10_000);

    payload(
        await(
            adapter.add(longest, List.of(message("user", longest)), user("a"), null, null, null)));

    assertThat(writtenDocuments(2))
        .allSatisfy(d -> assertThat(d.get("memory").asText()).hasSize(10_000));
  }

  @Test
  void addRefusesTextOrContentOver10000CharactersAndStoresNothing() {
    writesSucceed();
    String tooLong = "x".repeat(10_001);

    assertInvalid(
        await(adapter.add(tooLong, null, user("a"), null, null, null)), "'text'", "10000");
    assertInvalid(
        await(
            adapter.add(
                "fine",
                List.of(message("user", "ok"), message("assistant", tooLong)),
                user("a"),
                null,
                null,
                null)),
        "'messages[1].content'",
        "10000");
    verify(tables, never()).write(any(), any(), any());
  }

  // ---- search_memories ----

  private void searchReturns(List<ObjectNode> docs) {
    when(tables.search(eq(KS), same(SPEC), any())).thenReturn(found(rows(null, docs)));
  }

  @Test
  void searchAcceptsTopKOrLimit() {
    searchReturns(List.of());
    JsonNode filter = filterFor("search_memories", null, user("a"));

    for (Integer[] topKLimit :
        new Integer[][] {{3, null}, {null, 4}, {5, 5}, {null, null}, {100, null}, {1, null}}) {
      payload(
          await(adapter.search("tea", null, user("a"), topKLimit[0], topKLimit[1], null, null)));
    }

    ArgumentCaptor<ObjectNode> commands = ArgumentCaptor.forClass(ObjectNode.class);
    verify(tables, times(6)).search(eq(KS), same(SPEC), commands.capture());
    assertThat(commands.getAllValues())
        .extracting(c -> c.at("/find/options/limit").asInt())
        .containsExactly(3, 4, 5, 10, 100, 1);
    assertThat(commands.getAllValues().get(0))
        .isEqualTo(Mem0Commands.search((ObjectNode) filter, "tea", 3, null));

    assertInvalid(await(adapter.search("tea", null, user("a"), 0, null, null, null)), "top_k");
    assertInvalid(await(adapter.search("tea", null, user("a"), 101, null, null, null)), "top_k");
    assertInvalid(await(adapter.search("tea", null, user("a"), null, 101, null, null)), "limit");
  }

  @Test
  void topKAndLimitConflict() {
    assertInvalid(
        await(adapter.search("tea", null, user("a"), 3, 4, null, null)), "top_k", "limit");
    verifyNoDatabaseCalls();
  }

  @Test
  void thresholdSetIsNotSupported() {
    assertNotSupported(
        await(adapter.search("tea", null, user("a"), null, null, 0.5, null)),
        "search_memories",
        "threshold");
    assertNotSupported(
        await(adapter.search("tea", null, user("a"), null, null, 1.0, null)), "threshold");
    verifyNoDatabaseCalls();

    // 0.1 is Mem0's default and 0 turns the cutoff off, which is what this endpoint does.
    searchReturns(List.of());
    payload(await(adapter.search("tea", null, user("a"), null, null, 0.1, null)));
    payload(await(adapter.search("tea", null, user("a"), null, null, 0.0, null)));
  }

  @Test
  void blankOrOversizedQueryIsInvalid() {
    assertInvalid(await(adapter.search(null, null, user("a"), null, null, null, null)), "query");
    assertInvalid(await(adapter.search(" \n", null, user("a"), null, null, null, null)), "query");
    assertInvalid(
        await(adapter.search("q".repeat(10_001), null, user("a"), null, null, null, null)),
        "query",
        "10000");
    verifyNoDatabaseCalls();
  }

  @Test
  void searchResultShowsIdsAndDecodedMetadata() {
    ObjectNode first = row(1, "alice");
    first.put("run_id", "r1");
    first.set(
        "metadata",
        json(
            "{\"s\":\"\\\"v\\\"\",\"n\":\"1\",\"b\":\"true\",\"z\":\"null\","
                + "\"o\":\"{\\\"a\\\":[1,2]}\"}"));
    ObjectNode second = row(2, null);
    second.put("agent_id", "planner");
    second.put("app_id", "app1");
    searchReturns(List.of(first, second));

    JsonNode result =
        payload(await(adapter.search("tea", null, user("alice"), null, null, null, null)));

    assertThat(fieldNames(result)).containsExactly("results");
    JsonNode a = result.get("results").get(0);
    assertThat(fieldNames(a))
        .containsExactly(
            "id", "memory", "user_id", "run_id", "metadata", "created_at", "updated_at");
    assertThat(a.get("id").asText()).isEqualTo(uuid(1));
    assertThat(a.get("memory").asText()).isEqualTo("memory 1");
    assertThat(a.get("user_id").asText()).isEqualTo("alice");
    assertThat(a.get("run_id").asText()).isEqualTo("r1");
    assertThat(a.get("metadata"))
        .isEqualTo(json("{\"s\":\"v\",\"n\":1,\"b\":true,\"z\":null,\"o\":{\"a\":[1,2]}}"));
    assertThat(a.get("created_at").asText()).isEqualTo(CREATED);
    assertThat(a.get("updated_at").asText()).isEqualTo(CREATED);
    JsonNode b = result.get("results").get(1);
    assertThat(fieldNames(b))
        .containsExactly(
            "id", "memory", "agent_id", "app_id", "metadata", "created_at", "updated_at");
    assertThat(b.get("metadata")).isEqualTo(json("{}"));

    assertThat(capturedSearch())
        .isEqualTo(
            Mem0Commands.search(
                filterFor("search_memories", null, user("alice")), "tea", 10, null));
  }

  @Test
  void searchWithoutScopeUsesTheDefaultUser() {
    searchReturns(List.of());

    payload(await(adapter.search("tea", null, Ids.NONE, null, null, null, null)));

    assertThat(capturedSearch().at("/find/filter")).isEqualTo(json("{\"user_id\":\"mem0-mcp\"}"));
  }

  @Test
  void searchKeepsTopKDistinctIdsAcrossPages() {
    when(tables.search(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation ->
                pageState(invocation.getArgument(2)) == null
                    ? found(rows("p2", List.of(row(1, "a"), row(2, "a"))))
                    : found(rows("p3", List.of(row(2, "a"), row(3, "a"), row(4, "a")))));

    JsonNode result = payload(await(adapter.search("tea", null, user("a"), 3, null, null, null)));

    assertThat(ids(result.get("results"))).containsExactly(uuid(1), uuid(2), uuid(3));
    // The third page is never read: three memories were kept on the second.
    ArgumentCaptor<ObjectNode> commands = ArgumentCaptor.forClass(ObjectNode.class);
    verify(tables, times(2)).search(eq(KS), same(SPEC), commands.capture());
    assertThat(commands.getAllValues())
        .extracting(Mem0AdapterTest::pageState)
        .containsExactly(null, "p2");
  }

  @Test
  void severalScopesRunOneQueryWithOr() {
    JsonNode filters = json("{\"OR\":[{\"user_id\":\"alice\"},{\"agent_id\":\"planner\"}]}");
    ObjectNode expected = filterFor("search_memories", filters, Ids.NONE);
    assertThat(expected.has("$or")).isTrue();
    searchReturns(List.of(row(1, "alice")));
    tableHolds(rowsFor("alice", 3));

    payload(await(adapter.search("tea", filters, Ids.NONE, null, null, null, null)));
    JsonNode listed = payload(await(adapter.list(filters, Ids.NONE, null, null, null, null)));

    assertThat(capturedSearch()).isEqualTo(Mem0Commands.search(expected, "tea", 10, null));
    assertThat(listed.get("count").asInt()).isEqualTo(3);
    // One sorted read carrying SORTED_ROW_COUNT; no separate id-count scan is needed.
    assertThat(capturedReads(1)).containsExactly(Mem0Commands.list(expected, 0, 10));
  }

  @Test
  void severalScopesWithSeveralIdsAreAndedPerBranch() {
    searchReturns(List.of());
    JsonNode filters = json("{\"OR\":[{\"agent_id\":\"planner\"},{\"run_id\":\"r1\"}]}");

    payload(await(adapter.search("tea", filters, user("alice"), null, null, null, null)));

    assertThat(capturedSearch().at("/find/filter"))
        .isEqualTo(
            json(
                "{\"$or\":[{\"$and\":[{\"user_id\":\"alice\"},{\"agent_id\":\"planner\"}]},"
                    + "{\"$and\":[{\"user_id\":\"alice\"},{\"run_id\":\"r1\"}]}]}"));
  }

  @Test
  void filterErrorsComeFromMem0Filters() {
    assertNotSupported(
        await(
            adapter.search(
                "tea", json("{\"user_id\":{\"ne\":\"x\"}}"), Ids.NONE, null, null, null, null)),
        "search_memories",
        "ne");
    assertInvalid(
        await(adapter.list(json("{\"user_id\":\"bob\"}"), user("alice"), null, null, null, null)),
        "user_id");
    verifyNoDatabaseCalls();
  }

  // ---- get_memories ----

  @Test
  void getMemoriesPagesWithCountNextPrevious() {
    List<ObjectNode> all = rowsFor("alice", 25);
    tableHolds(all);

    JsonNode first = payload(await(adapter.list(null, user("alice"), null, null, null, null)));
    JsonNode second = payload(await(adapter.list(null, user("alice"), 2, 10, null, null)));
    JsonNode third = payload(await(adapter.list(null, user("alice"), 3, 10, null, null)));
    JsonNode past = payload(await(adapter.list(null, user("alice"), 4, 10, null, null)));

    assertThat(fieldNames(first)).containsExactly("count", "next", "previous", "results");
    assertThat(first.get("count").asInt()).isEqualTo(25);
    assertThat(first.get("next").asInt()).isEqualTo(2);
    assertThat(first.get("previous").isNull()).isTrue();
    assertThat(ids(first.get("results")))
        .containsExactlyElementsOf(IntStream.rangeClosed(1, 10).mapToObj(i -> uuid(i)).toList());
    assertThat(fieldNames(first.get("results").get(0)))
        .containsExactly("id", "memory", "user_id", "metadata", "created_at", "updated_at");

    assertThat(second.get("count").asInt()).isEqualTo(25);
    assertThat(second.get("next").asInt()).isEqualTo(3);
    assertThat(second.get("previous").asInt()).isEqualTo(1);
    assertThat(ids(second.get("results")))
        .containsExactlyElementsOf(IntStream.rangeClosed(11, 20).mapToObj(i -> uuid(i)).toList());

    assertThat(third.get("next").isNull()).isTrue();
    assertThat(third.get("previous").asInt()).isEqualTo(2);
    assertThat(ids(third.get("results")))
        .containsExactlyElementsOf(IntStream.rangeClosed(21, 25).mapToObj(i -> uuid(i)).toList());

    assertThat(past.get("results")).isEmpty();
    assertThat(past.get("next").isNull()).isTrue();
    assertThat(past.get("previous").asInt()).isEqualTo(3);

    // One sorted read per page; count comes from SORTED_ROW_COUNT with zero id-count scans.
    ObjectNode filter = filterFor("get_memories", null, user("alice"));
    List<ObjectNode> reads = capturedReads(4);
    assertThat(reads).noneMatch(Mem0AdapterTest::isIdList);
    assertThat(reads).contains(Mem0Commands.list(filter, 10, 10));
  }

  @Test
  void getMemoriesTopKCapsThePage() {
    tableHolds(rowsFor("alice", 25));

    JsonNode result = payload(await(adapter.list(null, user("alice"), 2, 10, 3, null)));

    assertThat(ids(result.get("results"))).containsExactly(uuid(11), uuid(12), uuid(13));
    assertThat(result.get("count").asInt()).isEqualTo(25);
    assertThat(result.get("next").asInt()).isEqualTo(3);
    assertThat(capturedReads(1))
        .containsExactly(Mem0Commands.list(filterFor("get_memories", null, user("alice")), 10, 3));
  }

  @Test
  void getMemoriesReadsInChunksOfThePageSize() {
    tableHolds(rowsFor("alice", 260));

    JsonNode result = payload(await(adapter.list(null, user("alice"), 2, 100, null, null)));

    assertThat(ids(result.get("results")))
        .containsExactlyElementsOf(IntStream.rangeClosed(101, 200).mapToObj(i -> uuid(i)).toList());
    ObjectNode filter = filterFor("get_memories", null, user("alice"));
    assertThat(capturedReads(2))
        .containsExactly(Mem0Commands.list(filter, 100, 50), Mem0Commands.list(filter, 150, 50));
  }

  @Test
  void getMemoriesStopsAtAShortChunk() {
    tableHolds(rowsFor("alice", 70));

    JsonNode result = payload(await(adapter.list(null, user("alice"), 1, 100, null, null)));

    assertThat(result.get("results")).hasSize(70);
    assertThat(result.get("count").asInt()).isEqualTo(70);
    assertThat(result.get("next").isNull()).isTrue();
    ObjectNode filter = filterFor("get_memories", null, user("alice"));
    assertThat(capturedReads(2))
        .containsExactly(Mem0Commands.list(filter, 0, 50), Mem0Commands.list(filter, 50, 50));
  }

  @Test
  void getMemoriesDeduplicatesOverlappingRowsAcrossChunks() {
    List<ObjectNode> chunk1 = rowsFor("alice", 50);
    List<ObjectNode> chunk2 = new ArrayList<>();
    chunk2.add(row(50, "alice")); // duplicate shifted by concurrent write
    chunk2.add(row(51, "alice"));
    chunk2.add(row(52, "alice"));
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenReturn(found(sortedRowsResult(52, chunk1)))
        .thenReturn(found(sortedRowsResult(52, chunk2)));

    JsonNode result = payload(await(adapter.list(null, user("alice"), 1, 100, null, null)));

    assertThat(ids(result.get("results")))
        .hasSize(52)
        .doesNotHaveDuplicates()
        .endsWith(uuid(50), uuid(51), uuid(52));
  }

  @Test
  void getMemoriesFailsWhenTableDropsMidRead() {
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenReturn(found(sortedRowsResult(100, rowsFor("alice", 50))))
        .thenReturn(missing());

    assertError(
        await(adapter.list(null, user("alice"), 1, 100, null, null)),
        "UNEXPECTED_SERVER_ERROR",
        "unavailable");
  }

  /** Id pages of 5,000 with a next page every time, so a count always reaches the cap. */
  private static CommandResult idPageOf5000(int page) {
    return rows(
        "page-" + (page + 1),
        IntStream.range(page * 5_000, (page + 1) * 5_000).mapToObj(i -> idRow(i)).toList());
  }

  @Test
  void getMemoriesPastTheCapReadsNoRowsButCounts() {
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              String state = pageState(invocation.getArgument(2));
              int page = state == null ? 0 : Integer.parseInt(state.substring(5));
              return found(idPageOf5000(page));
            });

    JsonNode result = payload(await(adapter.list(null, user("alice"), 1001, 10, null, null)));

    assertThat(result.get("results")).isEmpty();
    assertThat(result.get("count").asInt()).isEqualTo(10_000);
    assertThat(result.get("next").isNull()).isTrue();
    assertThat(result.get("previous").asInt()).isEqualTo(1000);
    // Page 1001 starts at row 10,000, the cap: only the count reads, two pages of ids.
    assertThat(capturedReads(2)).allMatch(Mem0AdapterTest::isIdList);
  }

  @Test
  void getMemoriesLastPageBeforeTheCap() {
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenReturn(found(sortedRowsResult(10_000, rowsFor("alice", 10))));

    // Page 334 of 30 starts at row 9,990; the cap leaves it 10 rows.
    JsonNode result = payload(await(adapter.list(null, user("alice"), 334, 30, null, null)));

    assertThat(result.get("results")).hasSize(10);
    assertThat(result.get("count").asInt()).isEqualTo(10_000);
    assertThat(result.get("next").isNull()).isTrue();
    assertThat(capturedReads(1))
        .containsExactly(
            Mem0Commands.list(filterFor("get_memories", null, user("alice")), 9_990, 10));
  }

  @Test
  void getMemoriesReturnsRowOrCountFailureUnchanged() {
    ToolResponse failure = notConfigured();
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenReturn(Uni.createFrom().item(MemoryOutcome.failed(failure)));
    assertThat(await(adapter.list(null, user("a"), null, null, null, null))).isSameAs(failure);

    // Fallback id-count failure when SORTED_ROW_COUNT is absent
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation ->
                isIdList(invocation.getArgument(2))
                    ? Uni.createFrom().item(MemoryOutcome.failed(failure))
                    : found(rows(null, List.of(row(1, "a")))));
    assertThat(await(adapter.list(null, user("a"), null, null, null, null))).isSameAs(failure);
  }

  @Test
  void getMemoriesPageAndPageSizeLimits() {
    assertInvalid(await(adapter.list(null, user("a"), 0, null, null, null)), "page");
    assertInvalid(await(adapter.list(null, user("a"), null, 0, null, null)), "page_size");
    assertInvalid(await(adapter.list(null, user("a"), null, 101, null, null)), "page_size", "100");
    assertInvalid(await(adapter.list(null, user("a"), null, null, 0, null)), "top_k");
    assertInvalid(await(adapter.list(null, user("a"), null, null, 101, null)), "top_k");
    verifyNoDatabaseCalls();
  }

  // ---- get_memory, update_memory, delete_memory ----

  @Test
  void getMemoryNonUuidIsInvalid() {
    for (String bad : new String[] {"not-a-uuid", "1-1-1-1-1", " ", "", null}) {
      assertInvalid(await(adapter.get(bad)), "memory_id");
      assertInvalid(await(adapter.update(bad, "x", null, null)), "memory_id");
      assertInvalid(await(adapter.delete(bad)), "memory_id");
    }
    verifyNoDatabaseCalls();
  }

  @Test
  void getMemoryUnknownIsNotFoundWithoutLeakingKeyspace() {
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(found(single(null)));

    ToolResponse response = await(adapter.get(uuid(1)));
    assertError(response, "MCP_MEMORY_NOT_FOUND", uuid(1), "in this memory store");
    assertThat(tree(response).at("/errors/0/message").asText()).doesNotContain(KS);
    assertThat(capturedReads(1)).containsExactly(Mem0Commands.findById(UUID.fromString(uuid(1))));
  }

  @Test
  void getMemoryReturnsTheItem() {
    ObjectNode stored = row(1, "alice");
    stored.set("metadata", json("{\"k\":\"[1,2]\"}"));
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(found(single(stored)));

    JsonNode result = payload(await(adapter.get(" " + uuid(1) + " ")));

    assertThat(fieldNames(result))
        .containsExactly("id", "memory", "user_id", "metadata", "created_at", "updated_at");
    assertThat(result.get("id").asText()).isEqualTo(uuid(1));
    assertThat(result.get("metadata")).isEqualTo(json("{\"k\":[1,2]}"));
  }

  private void rowExists(ObjectNode stored) {
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(found(single(stored)));
    when(tables.runIfExists(eq(KS), same(SPEC), any())).thenReturn(found(ok()));
  }

  @Test
  void updateAcceptsTextOrData() {
    ObjectNode stored = row(1, "alice");
    stored.put("run_id", "r1");
    stored.set("metadata", json("{\"k\":\"1\"}"));
    rowExists(stored);

    JsonNode byText = payload(await(adapter.update(uuid(1), "new text", null, null)));
    JsonNode byData = payload(await(adapter.update(uuid(1), null, "newer text", null)));
    JsonNode both = payload(await(adapter.update(uuid(1), "same", "same", null)));

    assertThat(byText.get("memory").asText()).isEqualTo("new text");
    assertThat(byData.get("memory").asText()).isEqualTo("newer text");
    assertThat(both.get("memory").asText()).isEqualTo("same");
    for (JsonNode item : List.of(byText, byData, both)) {
      assertThat(fieldNames(item))
          .containsExactly(
              "id", "memory", "user_id", "run_id", "metadata", "created_at", "updated_at");
      assertThat(item.get("id").asText()).isEqualTo(uuid(1));
      assertThat(item.get("user_id").asText()).isEqualTo("alice");
      assertThat(item.get("metadata")).isEqualTo(json("{\"k\":1}"));
      assertThat(item.get("created_at").asText()).isEqualTo(CREATED);
      assertThat(item.get("updated_at").asText()).isNotEqualTo(CREATED);
    }

    assertThat(capturedReads(3))
        .allMatch(c -> c.equals(Mem0Commands.findById(UUID.fromString(uuid(1)))));
    List<ObjectNode> mutations = capturedMutations(3);
    JsonNode set = mutations.get(0).at("/updateOne/update/$set");
    assertThat(fieldNames(set)).containsExactly("memory", "memory_vector", "updated_at");
    assertThat(set.get("memory").asText()).isEqualTo("new text");
    assertThat(set.get("memory_vector").asText()).isEqualTo("new text");
    assertThat(set.get("updated_at").asText()).isEqualTo(byText.get("updated_at").asText());
    assertThat(mutations.get(1).at("/updateOne/update/$set/memory").asText())
        .isEqualTo("newer text");
  }

  @Test
  void updateReplacesMetadataAndNeverTouchesIds() {
    ObjectNode stored = row(1, "alice");
    stored.set("metadata", json("{\"old\":\"1\"}"));
    rowExists(stored);

    JsonNode replaced = payload(await(adapter.update(uuid(1), null, null, json("{\"n\":2}"))));
    JsonNode cleared = payload(await(adapter.update(uuid(1), null, null, json("{}"))));

    assertThat(replaced.get("memory").asText()).isEqualTo("memory 1");
    assertThat(replaced.get("metadata")).isEqualTo(json("{\"n\":2}"));
    assertThat(cleared.get("metadata")).isEqualTo(json("{}"));
    List<ObjectNode> mutations = capturedMutations(2);
    JsonNode update = mutations.get(0).at("/updateOne/update");
    assertThat(fieldNames(update.get("$set"))).containsExactly("metadata", "updated_at");
    assertThat(update.at("/$set/metadata")).isEqualTo(json("{\"n\":\"2\"}"));
    assertThat(mutations.get(1).at("/updateOne/update/$unset"))
        .isEqualTo(json("{\"metadata\":\"\"}"));
  }

  @Test
  void updateEnforcesTextAndDataLengthCap() {
    String tooLong = "x".repeat(10_001);
    assertInvalid(await(adapter.update(uuid(1), tooLong, null, null)), "'text'", "10000");
    assertInvalid(await(adapter.update(uuid(1), null, tooLong, null)), "'data'", "10000");
    verifyNoDatabaseCalls();

    rowExists(row(1, "alice"));
    payload(await(adapter.update(uuid(1), "x".repeat(10_000), null, null)));
  }

  @Test
  void updateAndDeleteReturnNotFoundIfTableDropsAfterLookup() {
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(found(single(row(1, "alice"))));
    when(tables.runIfExists(eq(KS), same(SPEC), any())).thenReturn(missing());

    assertError(await(adapter.update(uuid(1), "new", null, null)), "MCP_MEMORY_NOT_FOUND", uuid(1));
    assertError(await(adapter.delete(uuid(1))), "MCP_MEMORY_NOT_FOUND", uuid(1));
  }

  @Test
  void textAndDataConflict() {
    assertInvalid(await(adapter.update(uuid(1), "a", "b", null)), "text", "data");
    verifyNoDatabaseCalls();
  }

  @Test
  void updateNeedsTextDataOrMetadata() {
    assertInvalid(await(adapter.update(uuid(1), null, null, null)), "text", "metadata");
    assertInvalid(await(adapter.update(uuid(1), null, null, json("null"))), "text", "metadata");
    assertInvalid(await(adapter.update(uuid(1), " ", null, null)), "text");
    assertInvalid(await(adapter.update(uuid(1), null, "", null)), "data");
    verifyNoDatabaseCalls();
  }

  @Test
  void updateUnknownIsNotFoundAndWritesNothing() {
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(found(single(null)));

    assertError(await(adapter.update(uuid(1), "x", null, null)), "MCP_MEMORY_NOT_FOUND", uuid(1));
    // An updateOne on a missing key would insert a row, so it is never sent.
    assertThat(capturedReads(1)).allMatch(c -> c.has("findOne"));
    verify(tables, never()).runIfExists(any(), any(), any());
  }

  @Test
  void deleteMemoryDeletesByKey() {
    rowExists(row(1, "alice"));

    JsonNode result = payload(await(adapter.delete(uuid(1))));

    assertThat(result).isEqualTo(json("{\"message\":\"Memory deleted successfully!\"}"));
    assertThat(capturedReads(1)).containsExactly(Mem0Commands.findById(UUID.fromString(uuid(1))));
    assertThat(capturedMutations(1)).containsExactly(Mem0Commands.delete(UUID.fromString(uuid(1))));
  }

  @Test
  void deleteUnknownIsNotFound() {
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(found(single(null)));

    assertError(await(adapter.delete(uuid(1))), "MCP_MEMORY_NOT_FOUND", uuid(1));
    assertThat(capturedReads(1)).allMatch(c -> c.has("findOne"));
    verify(tables, never()).runIfExists(any(), any(), any());
  }

  // ---- delete_all_memories ----

  @Test
  void deleteAllWithoutIdsIsInvalid() {
    assertInvalid(await(adapter.deleteAll(Ids.NONE)), "user_id", "agent_id", "app_id", "run_id");
    assertInvalid(await(adapter.deleteAll(null)), "user_id");
    verifyNoDatabaseCalls();
  }

  @Test
  void deleteAllDeletesEveryMatchingId() {
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation ->
                pageState(invocation.getArgument(2)) == null
                    ? found(rows("p2", List.of(idRow(1), idRow(2))))
                    : found(rows(null, List.of(idRow(3)))));
    when(tables.runIfExists(eq(KS), same(SPEC), any())).thenReturn(found(ok()));

    JsonNode result = payload(await(adapter.deleteAll(new Ids("alice", null, "app1", "r1"))));

    assertThat(fieldNames(result)).containsExactly("message", "deleted");
    assertThat(result.get("deleted").asInt()).isEqualTo(3);
    assertThat(result.get("message").asText()).contains("3");
    ObjectNode filter =
        (ObjectNode) json("{\"user_id\":\"alice\",\"app_id\":\"app1\",\"run_id\":\"r1\"}");
    // It lists ids only, never whole rows, and deletes each by its key.
    assertThat(capturedReads(2))
        .containsExactly(
            Mem0Commands.listIds(filter, Mem0Commands.ID_CAP + 1, null),
            Mem0Commands.listIds(filter, Mem0Commands.ID_CAP + 1, "p2"));
    assertThat(capturedMutations(3))
        .containsExactly(
            Mem0Commands.delete(UUID.fromString(uuid(1))),
            Mem0Commands.delete(UUID.fromString(uuid(2))),
            Mem0Commands.delete(UUID.fromString(uuid(3))));
  }

  @Test
  void deleteAllAppIdAloneIsEnough() {
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(found(rows(null, List.of())));

    JsonNode result = payload(await(adapter.deleteAll(new Ids(null, null, "app1", null))));

    assertThat(result.get("deleted").asInt()).isZero();
    assertThat(capturedReads(1))
        .containsExactly(
            Mem0Commands.listIds(
                (ObjectNode) json("{\"app_id\":\"app1\"}"), Mem0Commands.ID_CAP + 1, null));
  }

  @Test
  void deleteAllStopsAt10000WithError() {
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              String state = pageState(invocation.getArgument(2));
              int page = state == null ? 0 : Integer.parseInt(state.substring(5));
              return found(idPageOf5000(page));
            });
    when(tables.runIfExists(eq(KS), same(SPEC), any())).thenReturn(found(ok()));

    ToolResponse response = await(adapter.deleteAll(user("alice")));

    assertError(response, "MCP_MEMORY_DELETE_LIMIT_REACHED", "10000");
    assertThat(tree(response).get("deleted").asInt()).isEqualTo(10_000);
    // Three pages of ids: the third shows that more remain. Then the first 10,000 are deleted.
    assertThat(capturedReads(3)).allMatch(Mem0AdapterTest::isIdList);
    List<String> deleted =
        capturedMutations(10_000).stream()
            .map(c -> c.at("/deleteOne/filter/memory_id").asText())
            .toList();
    assertThat(deleted)
        .containsExactlyElementsOf(IntStream.range(0, 10_000).mapToObj(i -> uuid(i)).toList());
  }

  @Test
  void deleteAllTableDropDuringCapDeleteDoesNotReportLimitReached() {
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              String state = pageState(invocation.getArgument(2));
              int page = state == null ? 0 : Integer.parseInt(state.substring(5));
              return found(idPageOf5000(page));
            });
    when(tables.runIfExists(eq(KS), same(SPEC), any())).thenReturn(missing());

    JsonNode result = payload(await(adapter.deleteAll(user("alice"))));

    assertThat(result.get("deleted").asInt()).isZero();
  }

  @Test
  void deleteAllExactly10000IsNotAnError() {
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              String state = pageState(invocation.getArgument(2));
              int page = state == null ? 0 : Integer.parseInt(state.substring(5));
              CommandResult ids = idPageOf5000(page);
              return page == 0 ? found(ids) : found(rows(null, ids.data().getResponseDocuments()));
            });
    when(tables.runIfExists(eq(KS), same(SPEC), any())).thenReturn(found(ok()));

    JsonNode result = payload(await(adapter.deleteAll(user("alice"))));

    assertThat(result.get("deleted").asInt()).isEqualTo(10_000);
    capturedReads(2);
    capturedMutations(10_000);
  }

  @Test
  void deleteAllReportsDeletedCountWhenADeleteFails() {
    ToolResponse failure = notConfigured();
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenReturn(found(rows(null, List.of(idRow(1), idRow(2), idRow(3)))));
    when(tables.runIfExists(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation ->
                ((ObjectNode) invocation.getArgument(2))
                        .at("/deleteOne/filter/memory_id")
                        .asText()
                        .equals(uuid(2))
                    ? Uni.createFrom().item(MemoryOutcome.failed(failure))
                    : found(ok()));

    ToolResponse response = await(adapter.deleteAll(user("alice")));

    assertError(response, "MCP_MEMORY_NOT_CONFIGURED");
    assertThat(tree(response).get("deleted").asInt()).isEqualTo(1);
    // The first failure ends the call.
    capturedReads(1);
    capturedMutations(2);
  }

  /**
   * Answers the id list with {@code count} ids, and holds every delete open until the test
   * completes it from {@code running}, oldest first.
   */
  private void deletesWaitFor(
      int count, Deque<UniEmitter<? super MemoryOutcome<Optional<CommandResult>>>> running) {
    List<ObjectNode> ids = IntStream.range(0, count).mapToObj(Mem0AdapterTest::idRow).toList();
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(found(rows(null, ids)));
    when(tables.runIfExists(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation ->
                Uni.createFrom().<MemoryOutcome<Optional<CommandResult>>>emitter(running::add));
  }

  @Test
  void deleteAllRunsAtMostEightDeletesAtOnce() {
    Deque<UniEmitter<? super MemoryOutcome<Optional<CommandResult>>>> running = new ArrayDeque<>();
    deletesWaitFor(30, running);
    AtomicInteger mostAtOnce = new AtomicInteger();

    CompletableFuture<ToolResponse> call =
        adapter.deleteAll(user("alice")).subscribeAsCompletionStage();
    while (!call.isDone()) {
      mostAtOnce.accumulateAndGet(running.size(), Math::max);
      assertThat(running).as("a delete is running while the call is open").isNotEmpty();
      running.poll().complete(MemoryOutcome.ok(Optional.of(ok())));
    }

    assertThat(mostAtOnce.get()).isEqualTo(8);
    assertThat(payload(call.join()).get("deleted").asInt()).isEqualTo(30);
    capturedReads(1);
    capturedMutations(30);
  }

  @Test
  void deleteAllFailureStopsNewDeletesAndCountsTheRunningOnes() {
    Deque<UniEmitter<? super MemoryOutcome<Optional<CommandResult>>>> running = new ArrayDeque<>();
    deletesWaitFor(30, running);
    ToolResponse failure = notConfigured();

    CompletableFuture<ToolResponse> call =
        adapter.deleteAll(user("alice")).subscribeAsCompletionStage();
    assertThat(running).hasSize(8);
    running.poll().complete(MemoryOutcome.failed(failure));
    // No delete starts after the failure. The seven already running finish and are counted.
    assertThat(running).hasSize(7);
    while (!running.isEmpty()) {
      running.poll().complete(MemoryOutcome.ok(Optional.of(ok())));
    }

    assertThat(call).isDone();
    ToolResponse response = call.join();
    assertError(response, "MCP_MEMORY_NOT_CONFIGURED");
    assertThat(tree(response).get("deleted").asInt()).isEqualTo(7);
    capturedReads(1);
    capturedMutations(8);
  }

  @Test
  void deleteAllFailedUniPropagates() {
    RuntimeException challenge = new IllegalStateException("token refused");
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenReturn(found(rows(null, List.of(idRow(1), idRow(2), idRow(3)))));
    when(tables.runIfExists(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation ->
                ((ObjectNode) invocation.getArgument(2))
                        .at("/deleteOne/filter/memory_id")
                        .asText()
                        .equals(uuid(2))
                    ? Uni.createFrom().failure(challenge)
                    : found(ok()));

    assertThatThrownBy(() -> await(adapter.deleteAll(user("alice")))).isSameAs(challenge);
  }

  // ---- shared ----

  @Test
  void accessDenialStopsEveryToolBeforeArgumentsAndDatabase() {
    ToolResponse denied =
        MemoryResults.error(SchemaException.Code.MCP_MEMORY_FEATURE_NOT_ENABLED.get());
    when(tables.checkAccess(eq(KS), any())).thenReturn(Optional.of(denied));

    for (ToolResponse response :
        List.of(
            await(adapter.add("", null, Ids.NONE, null, null, true)),
            await(adapter.search("", null, Ids.NONE, 0, null, 0.5, true)),
            await(adapter.list(null, Ids.NONE, 0, 0, 0, true)),
            await(adapter.get("not-a-uuid")),
            await(adapter.update("not-a-uuid", null, null, null)),
            await(adapter.delete("not-a-uuid")),
            await(adapter.deleteAll(Ids.NONE)))) {
      assertThat(response).isSameAs(denied);
    }
    verifyNoDatabaseCalls();
    verify(tables, times(3)).checkAccess(KS, McpOAuthScope.READ);
    verify(tables, times(4)).checkAccess(KS, McpOAuthScope.WRITE);
  }

  @Test
  void readsOnMissingTableFindNothing() {
    when(tables.search(eq(KS), same(SPEC), any())).thenReturn(missing());
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(missing());

    assertThat(
            payload(await(adapter.search("tea", null, user("a"), null, null, null, null)))
                .get("results"))
        .isEmpty();
    assertThat(payload(await(adapter.list(null, user("a"), null, null, null, null))))
        .isEqualTo(json("{\"count\":0,\"next\":null,\"previous\":null,\"results\":[]}"));
    assertError(await(adapter.get(uuid(1))), "MCP_MEMORY_NOT_FOUND");
    assertError(await(adapter.update(uuid(1), "x", null, null)), "MCP_MEMORY_NOT_FOUND");
    assertError(await(adapter.delete(uuid(1))), "MCP_MEMORY_NOT_FOUND");
    assertThat(payload(await(adapter.deleteAll(user("a")))).get("deleted").asInt()).isZero();

    verify(tables, never()).write(any(), any(), any());
  }

  @Test
  void runnerFailureIsReturned() {
    ToolResponse failure = notConfigured();
    Uni<MemoryOutcome<Optional<CommandResult>>> failed =
        Uni.createFrom().item(MemoryOutcome.failed(failure));
    when(tables.search(eq(KS), same(SPEC), any())).thenReturn(failed);
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(failed);

    assertThat(await(adapter.search("tea", null, user("a"), null, null, null, null)))
        .isSameAs(failure);
    assertThat(await(adapter.get(uuid(1)))).isSameAs(failure);
    assertThat(await(adapter.update(uuid(1), "x", null, null))).isSameAs(failure);
    assertThat(await(adapter.delete(uuid(1)))).isSameAs(failure);
    assertThat(await(adapter.deleteAll(user("a")))).isSameAs(failure);
  }
}
