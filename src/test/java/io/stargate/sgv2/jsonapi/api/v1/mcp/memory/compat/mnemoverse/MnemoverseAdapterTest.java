package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mnemoverse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.inOrder;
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
import io.stargate.sgv2.jsonapi.config.OperationsConfig;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
import io.stargate.sgv2.jsonapi.exception.ServerException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

class MnemoverseAdapterTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String KS = "mcp_mnemoverse";
  private static final MemoryTableSpec SPEC = MnemoverseCommands.SPEC;
  private static final int PAGE_SIZE = 50;
  private static final Instant T0 = Instant.parse("2026-12-10T10:00:00Z");

  private MemoryTableRunner tables;
  private OperationsConfig operations;
  private MnemoverseAdapter adapter;

  @BeforeEach
  void setUp() {
    tables = mock(MemoryTableRunner.class);
    when(tables.checkAccess(eq(KS), any())).thenReturn(Optional.empty());
    operations = mock(OperationsConfig.class);
    when(operations.defaultPageSize()).thenReturn(PAGE_SIZE);
    when(operations.maxDocumentSortCount()).thenReturn(10_000);
    adapter = new MnemoverseAdapter(tables, operations, MAPPER);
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

  /**
   * Asserts a success whose one text block holds the same JSON as the structured content, and
   * returns that JSON.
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

  private static void assertError(ToolResponse response, String code, String... fragments) {
    assertThat(response.isError()).as("%s", response.structuredContent()).isTrue();
    JsonNode tree = MAPPER.valueToTree(response.structuredContent());
    assertThat(tree.at("/errors/0/errorCode").asText()).isEqualTo(code);
    assertThat(tree.at("/errors/0/message").asText()).contains(fragments);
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

  private static ObjectNode row(String domain, int id, Instant createdAt) {
    ObjectNode row = MAPPER.createObjectNode();
    row.put("domain", domain);
    row.put("memory_id", uuid(id));
    row.put("content", "memory " + id);
    row.put("created_at", createdAt.toString());
    return row;
  }

  private static ObjectNode superseded(ObjectNode row, int by) {
    return row.put("superseded_by", uuid(by));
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

  private JsonNode capturedWrite() {
    ArgumentCaptor<ObjectNode> command = ArgumentCaptor.forClass(ObjectNode.class);
    verify(tables).write(eq(KS), same(SPEC), command.capture());
    return command.getValue().get("insertOne").get("document");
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

  private void searchReturns(List<ObjectNode> docs) {
    when(tables.search(eq(KS), same(SPEC), any())).thenReturn(found(rows(null, docs)));
  }

  private static List<String> ids(JsonNode items) {
    List<String> ids = new ArrayList<>();
    items.forEach(item -> ids.add(item.get("memory_id").asText()));
    return ids;
  }

  private static List<String> uuids(int... ids) {
    return Arrays.stream(ids).mapToObj(MnemoverseAdapterTest::uuid).toList();
  }

  private static String cursor(String json) {
    return Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(json.getBytes(StandardCharsets.UTF_8));
  }

  private ToolResponse read(String query, Integer topK, String domain) {
    return await(adapter.read(query, topK, domain, null, null, null, null, null, null, null));
  }

  private ToolResponse list(String domain, Integer limit, String cursor) {
    return await(adapter.listRecent(domain, null, null, null, null, limit, cursor, null));
  }

  /** Every tool, called with otherwise valid arguments and this domain. */
  private List<ToolResponse> everyTool(String domain) {
    return List.of(
        await(adapter.write("x", null, domain, null, null)),
        read("x", null, domain),
        list(domain, null, null));
  }

  /**
   * Answers list reads the way the table does, from the rows it holds. A read in one domain follows
   * the clustering order (newest id first) and returns database pages with page states. A read
   * across domains sorts in memory, newest first, applies the skip and returns at most the page
   * size, with no page state.
   */
  private static final class FakeTable {
    private static final Comparator<JsonNode> NEWEST_FIRST =
        Comparator.comparing((JsonNode r) -> Instant.parse(r.get("created_at").asText()))
            .thenComparing(r -> UUID.fromString(r.get("memory_id").asText()))
            .reversed();
    private static final Comparator<JsonNode> NEWEST_ID_FIRST =
        Comparator.comparing((JsonNode r) -> UUID.fromString(r.get("memory_id").asText()))
            .reversed();

    private final List<ObjectNode> rows = new ArrayList<>();
    private final int driverPage;
    private final int sortPage;

    private FakeTable(int driverPage, int sortPage) {
      this.driverPage = driverPage;
      this.sortPage = sortPage;
    }

    private Uni<MemoryOutcome<Optional<CommandResult>>> answer(ObjectNode command) {
      JsonNode find = command.get("find");
      JsonNode options = find.get("options");
      int limit = options.get("limit").asInt();
      List<ObjectNode> matching =
          rows.stream().filter(r -> matches(r, find.get("filter"))).toList();
      if (find.has("sort")) {
        List<ObjectNode> sorted = matching.stream().sorted(NEWEST_FIRST).toList();
        int from = Math.min(options.path("skip").asInt(0), sorted.size());
        int to = Math.min(sorted.size(), from + Math.min(limit, sortPage));
        return found(rows(null, sorted.subList(from, to)));
      }
      List<ObjectNode> ordered = matching.stream().sorted(NEWEST_ID_FIRST).toList();
      int total = Math.min(limit, ordered.size());
      int from = options.has("pageState") ? Integer.parseInt(options.get("pageState").asText()) : 0;
      int to = Math.min(total, from + driverPage);
      return found(rows(to < total ? String.valueOf(to) : null, ordered.subList(from, to)));
    }

    private static boolean matches(JsonNode row, JsonNode filter) {
      if (filter.has("domain") && !filter.get("domain").equals(row.get("domain"))) {
        return false;
      }
      JsonNode before = filter.path("memory_id").path("$lt");
      if (!before.isMissingNode()
          && UUID.fromString(row.get("memory_id").asText())
                  .compareTo(UUID.fromString(before.asText()))
              >= 0) {
        return false;
      }
      Instant created = Instant.parse(row.get("created_at").asText());
      JsonNode since = filter.path("created_at").path("$gte");
      JsonNode until = filter.path("created_at").path("$lte");
      return (since.isMissingNode() || !created.isBefore(Instant.parse(since.asText())))
          && (until.isMissingNode() || !created.isAfter(Instant.parse(until.asText())));
    }
  }

  private FakeTable fakeTable(int driverPage) {
    FakeTable table = new FakeTable(driverPage, PAGE_SIZE);
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(invocation -> table.answer(invocation.getArgument(2)));
    return table;
  }

  /** Walks every page; returns the ids of each page, in order. */
  private List<List<String>> walk(String domain, int limit) {
    List<List<String>> pages = new ArrayList<>();
    String next = null;
    do {
      JsonNode page = payload(list(domain, limit, next));
      assertThat(fieldNames(page)).containsExactly("items", "next_cursor");
      pages.add(ids(page.get("items")));
      next = page.get("next_cursor").isNull() ? null : page.get("next_cursor").asText();
    } while (next != null && pages.size() < 100);
    return pages;
  }

  @Test
  void writeDefaultsToGeneral() {
    writesSucceed();

    JsonNode result = payload(await(adapter.write("I drink green tea", null, null, null, null)));

    assertThat(fieldNames(result)).containsExactly("stored", "memory_id", "superseded");
    assertThat(result.get("stored").asBoolean()).isTrue();
    String id = result.get("memory_id").asText();
    assertThat(UUID.fromString(id).version()).isEqualTo(7);
    assertThat(result.get("superseded")).isEqualTo(json("[]"));

    JsonNode document = capturedWrite();
    assertThat(document.get("domain").asText()).isEqualTo("general");
    assertThat(document.get("memory_id").asText()).isEqualTo(id);
    assertThat(document.get("content").asText()).isEqualTo("I drink green tea");
    assertThat(document.get("content_vector").asText()).isEqualTo("I drink green tea");
    assertThat(document.has("concepts")).isFalse();
    assertThat(document.get("created_at").asText())
        .isNotBlank()
        .isEqualTo(document.get("updated_at").asText());
    verify(tables, never()).read(any(), any(), any());
  }

  @Test
  void blankDomainIsInvalid() {
    for (String blank : List.of("", " ", "\t\n")) {
      for (ToolResponse response : everyTool(blank)) {
        assertInvalid(response, "domain");
      }
    }
    for (ToolResponse response : everyTool("d".repeat(101))) {
      assertInvalid(response, "domain", "100");
    }
    verifyNoDatabaseCalls();

    writesSucceed();
    payload(await(adapter.write("x", null, "d".repeat(100), null, null)));
  }

  @Test
  void writeStoresConcepts() {
    writesSucceed();

    payload(
        await(
            adapter.write(
                "deploys happen on Fridays", List.of("deploy", "friday"), "work", null, null)));

    JsonNode document = capturedWrite();
    assertThat(document.get("domain").asText()).isEqualTo("work");
    assertThat(document.get("concepts")).isEqualTo(json("[\"deploy\",\"friday\"]"));
  }

  @Test
  void conceptsAreAtMost256NonBlankAndBounded() {
    List<String> tooMany = IntStream.range(0, 257).mapToObj(i -> "c" + i).toList();
    assertInvalid(await(adapter.write("x", tooMany, null, null, null)), "concepts", "256");
    assertInvalid(
        await(adapter.write("x", Arrays.asList("a", null), null, null, null)), "concepts");
    assertInvalid(await(adapter.write("x", List.of("a", "   "), null, null, null)), "concepts");
    assertInvalid(
        await(adapter.write("x", List.of("c".repeat(201)), null, null, null)), "concepts", "200");
    verifyNoDatabaseCalls();
  }

  @Test
  void occurredAtConceptAndTimeBasisParityArgumentsAreHandled() {
    assertNotSupported(
        await(adapter.write("x", null, null, null, "2026-01-01T00:00:00Z")),
        "memory_write",
        "occurred_at");
    assertNotSupported(
        await(adapter.read("q", null, null, "deploy", null, null, null, null, null, null)),
        "memory_read",
        "concept");
    assertNotSupported(
        await(adapter.listRecent(null, "deploy", null, null, null, null, null, null)),
        "memory_list_recent",
        "concept");
    assertNotSupported(
        await(adapter.listRecent(null, null, null, null, "event", null, null, null)),
        "memory_list_recent",
        "time_basis");
    assertInvalid(
        await(adapter.listRecent(null, null, null, null, "unknown", null, null, null)),
        "time_basis");
    verifyNoDatabaseCalls();

    fakeTable(PAGE_SIZE);
    payload(await(adapter.listRecent(null, null, null, null, "added", 5, null, null)));
  }

  @Test
  void supersedesMarksOldRows() {
    String work = uuid(1);
    String home = uuid(2);
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              String id =
                  ((ObjectNode) invocation.getArgument(2)).at("/findOne/filter/memory_id").asText();
              return found(
                  single(row(id.equals(work) ? "work" : "home", id.equals(work) ? 1 : 2, T0)));
            });
    when(tables.runIfExists(eq(KS), same(SPEC), any())).thenReturn(found(ok()));
    writesSucceed();

    // A repeated id, in any case, is marked once.
    JsonNode result =
        payload(
            await(
                adapter.write(
                    "the new fact",
                    null,
                    "work",
                    List.of(work, home.toUpperCase(), " " + work),
                    null)));

    assertThat(fieldNames(result)).containsExactly("stored", "memory_id", "superseded");
    assertThat(result.get("stored").asBoolean()).isTrue();
    assertThat(result.get("superseded")).isEqualTo(json("[\"" + work + "\",\"" + home + "\"]"));

    UUID newId = UUID.fromString(result.get("memory_id").asText());
    Instant now = Instant.parse(capturedWrite().get("created_at").asText());
    // Each id is looked up by memory_id alone before the write, then updated on its full key.
    InOrder order = inOrder(tables);
    order.verify(tables).read(KS, SPEC, MnemoverseCommands.findById(UUID.fromString(work)));
    order.verify(tables).read(KS, SPEC, MnemoverseCommands.findById(UUID.fromString(home)));
    order.verify(tables).write(eq(KS), same(SPEC), any());
    order
        .verify(tables)
        .runIfExists(
            KS, SPEC, MnemoverseCommands.supersede("work", UUID.fromString(work), newId, now));
    order
        .verify(tables)
        .runIfExists(
            KS, SPEC, MnemoverseCommands.supersede("home", UUID.fromString(home), newId, now));
    capturedReads(2);
    capturedMutations(2);
  }

  @Test
  void supersedesWithUnknownOrBadIdReportsReason() {
    String unknown = uuid(7);
    String onMissingTable = uuid(8);
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              String id =
                  ((ObjectNode) invocation.getArgument(2)).at("/findOne/filter/memory_id").asText();
              return id.equals(unknown) ? found(single(null)) : missing();
            });
    writesSucceed();

    JsonNode result =
        payload(
            await(
                adapter.write(
                    "the new fact",
                    null,
                    null,
                    List.of(unknown, "not-a-uuid", onMissingTable),
                    null)));

    assertThat(fieldNames(result)).containsExactly("stored", "memory_id", "reason", "superseded");
    assertThat(result.get("stored").asBoolean()).isTrue();
    assertThat(result.get("superseded")).isEqualTo(json("[]"));
    assertThat(result.get("reason").asText()).contains(unknown, "not-a-uuid", onMissingTable);

    // Only the UUIDs are looked up, and nothing is updated.
    assertThat(capturedReads(2))
        .containsExactly(
            MnemoverseCommands.findById(UUID.fromString(unknown)),
            MnemoverseCommands.findById(UUID.fromString(onMissingTable)));
    verify(tables).write(eq(KS), same(SPEC), any());
    verify(tables, never()).runIfExists(any(), any(), any());
  }

  /** Both ids are found; the update of the first one returns {@code update}. */
  private void supersedeWorkAndHome(Uni<MemoryOutcome<Optional<CommandResult>>> update) {
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              String id =
                  ((ObjectNode) invocation.getArgument(2)).at("/findOne/filter/memory_id").asText();
              return found(
                  single(
                      row(id.equals(uuid(1)) ? "work" : "home", id.equals(uuid(1)) ? 1 : 2, T0)));
            });
    when(tables.runIfExists(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation ->
                ((ObjectNode) invocation.getArgument(2))
                        .at("/updateOne/filter/memory_id")
                        .asText()
                        .equals(uuid(1))
                    ? update
                    : found(ok()));
    writesSucceed();
  }

  @Test
  void supersedesUpdateFailureIsReportedInReason() {
    ToolResponse failure =
        MemoryResults.error(
            ServerException.Code.MCP_MEMORY_NOT_CONFIGURED.get("table", "memories"));
    supersedeWorkAndHome(Uni.createFrom().item(MemoryOutcome.failed(failure)));

    JsonNode result =
        payload(
            await(adapter.write("the new fact", null, "work", List.of(uuid(1), uuid(2)), null)));

    // The memory is stored, so the agent gets its id; only the second id was marked.
    assertThat(fieldNames(result)).containsExactly("stored", "memory_id", "reason", "superseded");
    assertThat(result.get("stored").asBoolean()).isTrue();
    assertThat(result.get("memory_id").asText())
        .isEqualTo(capturedWrite().get("memory_id").asText());
    assertThat(result.get("superseded")).isEqualTo(json("[\"" + uuid(2) + "\"]"));
    assertThat(result.get("reason").asText())
        .contains(uuid(1), "MCP_MEMORY_NOT_CONFIGURED")
        .doesNotContain(uuid(2));
    // Both lookups, then both updates: a failed update does not stop the next one.
    capturedReads(2);
    capturedMutations(2);
  }

  @Test
  void supersedesUpdateExceptionPropagates() {
    RuntimeException challenge = new IllegalStateException("token refused");
    supersedeWorkAndHome(Uni.createFrom().failure(challenge));

    assertThatThrownBy(
            () ->
                await(adapter.write("the new fact", null, "work", List.of(uuid(1), uuid(2)), null)))
        .isSameAs(challenge);
    // The memory was written; the failed Uni ended the call before the second update.
    verify(tables).write(eq(KS), same(SPEC), any());
    capturedReads(2);
    capturedMutations(1);
  }

  @Test
  void supersedesHoldsOneTo32NonBlankBoundedIds() {
    assertInvalid(await(adapter.write("x", null, null, List.of(), null)), "supersedes", "32");
    List<String> tooMany = IntStream.range(0, 33).mapToObj(MnemoverseAdapterTest::uuid).toList();
    assertInvalid(await(adapter.write("x", null, null, tooMany, null)), "supersedes", "32");
    assertInvalid(await(adapter.write("x", null, null, List.of(uuid(1), " "), null)), "supersedes");
    assertInvalid(
        await(adapter.write("x", null, null, Arrays.asList(uuid(1), null), null)), "supersedes");
    assertInvalid(
        await(adapter.write("x", null, null, List.of("x".repeat(129)), null)), "supersedes", "128");
    verifyNoDatabaseCalls();
  }

  @Test
  void contentOver10000IsInvalid() {
    assertInvalid(
        await(adapter.write("a".repeat(10_001), null, null, null, null)), "content", "10000");
    assertInvalid(await(adapter.write(null, null, null, null, null)), "content");
    assertInvalid(await(adapter.write(" \n", null, null, null, null)), "content");
    verifyNoDatabaseCalls();

    writesSucceed();
    payload(await(adapter.write("a".repeat(10_000), null, null, null, null)));
  }

  @Test
  void queryIsRequiredAndAtMost5000() {
    assertInvalid(read(null, null, null), "query");
    assertInvalid(read("  ", null, null), "query");
    assertInvalid(read("q".repeat(5_001), null, null), "query", "5000");
    verifyNoDatabaseCalls();
  }

  @Test
  void readAndListEmitConceptsWhenPresent() {
    ObjectNode withConcepts = row("work", 1, T0);
    withConcepts.putArray("concepts").add("deploy").add("friday");
    ObjectNode withoutConcepts = row("home", 2, T0.plusSeconds(1));
    searchReturns(List.of(withConcepts, withoutConcepts));

    JsonNode readResult = payload(read("tea", null, null));
    assertThat(readResult.at("/items/0/concepts")).isEqualTo(json("[\"deploy\",\"friday\"]"));
    assertThat(readResult.get("items").get(1).has("concepts")).isFalse();

    FakeTable table = fakeTable(PAGE_SIZE);
    table.rows.add(withConcepts);
    table.rows.add(withoutConcepts);
    JsonNode listResult = payload(list("work", 10, null));
    assertThat(listResult.at("/items/0/concepts")).isEqualTo(json("[\"deploy\",\"friday\"]"));
  }

  @Test
  void readWithoutDomainHasNoDomainFilter() {
    searchReturns(List.of(row("work", 1, T0), row("home", 2, T0.plusSeconds(1))));

    JsonNode result = payload(read("tea", null, null));

    assertThat(fieldNames(result)).containsExactly("items");
    assertThat(result.get("items"))
        .isEqualTo(
            json(
                "[{\"memory_id\":\""
                    + uuid(1)
                    + "\",\"content\":\"memory 1\",\"domain\":\"work\","
                    + "\"created_at\":\"2026-12-10T10:00:00Z\"},"
                    + "{\"memory_id\":\""
                    + uuid(2)
                    + "\",\"content\":\"memory 2\",\"domain\":\"home\","
                    + "\"created_at\":\"2026-12-10T10:00:01Z\"}]"));
    // Twice top_k (5 by default) is read, with no domain in the filter.
    assertThat(capturedSearch())
        .isEqualTo(MnemoverseCommands.search(null, "tea", null, null, 10, null));
    assertThat(capturedSearch().at("/find/filter").has("domain")).isFalse();
  }

  @Test
  void readInDomainFiltersOnIt() {
    searchReturns(List.of(row("work", 1, T0)));

    payload(read("tea", 3, "work"));

    assertThat(capturedSearch())
        .isEqualTo(MnemoverseCommands.search("work", "tea", null, null, 6, null));
  }

  @Test
  void readDropsSupersededUnlessIncludeHistory() {
    searchReturns(
        List.of(
            superseded(row("work", 1, T0), 9),
            row("work", 2, T0),
            superseded(row("work", 3, T0), 9),
            row("work", 4, T0)));

    JsonNode current =
        payload(await(adapter.read("tea", 2, "work", null, null, null, null, null, null, null)));
    assertThat(ids(current.get("items"))).containsExactlyElementsOf(uuids(2, 4));
    current.get("items").forEach(item -> assertThat(item.has("superseded_by")).isFalse());

    JsonNode history =
        payload(await(adapter.read("tea", 2, "work", null, null, null, null, true, null, null)));
    assertThat(ids(history.get("items"))).containsExactlyElementsOf(uuids(1, 2));
    assertThat(history.at("/items/0/superseded_by").asText()).isEqualTo(uuid(9));
    assertThat(history.get("items").get(1).has("superseded_by")).isFalse();
    // With include_history=true, nothing is filtered out so limit equals top_k (not 2 * top_k).
    ArgumentCaptor<ObjectNode> searches = ArgumentCaptor.forClass(ObjectNode.class);
    verify(tables, times(2)).search(eq(KS), same(SPEC), searches.capture());
    assertThat(searches.getAllValues().get(0).at("/find/options/limit").asInt()).isEqualTo(4);
    assertThat(searches.getAllValues().get(1).at("/find/options/limit").asInt()).isEqualTo(2);
  }

  @Test
  void readFollowsPageStatesUntilTopKAreKept() {
    when(tables.search(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              ObjectNode command = invocation.getArgument(2);
              boolean first = !command.at("/find/options").has("pageState");
              return first
                  ? found(
                      rows(
                          "p2",
                          List.of(
                              superseded(row("work", 1, T0), 9),
                              row("work", 2, T0),
                              superseded(row("work", 3, T0), 9))))
                  : found(rows("p3", List.of(row("work", 4, T0), row("work", 5, T0))));
            });

    JsonNode result = payload(read("tea", 2, "work"));

    assertThat(ids(result.get("items"))).containsExactlyElementsOf(uuids(2, 4));
    ArgumentCaptor<ObjectNode> commands = ArgumentCaptor.forClass(ObjectNode.class);
    verify(tables, times(2)).search(eq(KS), same(SPEC), commands.capture());
    assertThat(commands.getAllValues())
        .containsExactly(
            MnemoverseCommands.search("work", "tea", null, null, 4, null),
            MnemoverseCommands.search("work", "tea", null, null, 4, "p2"));
  }

  @Test
  void recencyReordersNewestFirst() {
    // Relevance order: oldest, newest, middle. Only the two most relevant are the matched set.
    searchReturns(
        List.of(
            row("work", 1, T0),
            row("work", 3, T0.plusSeconds(20)),
            row("work", 2, T0.plusSeconds(10))));

    JsonNode two =
        payload(
            await(adapter.read("tea", 2, "work", null, "recency", null, null, null, null, null)));
    assertThat(ids(two.get("items"))).containsExactlyElementsOf(uuids(3, 1));

    JsonNode three =
        payload(
            await(adapter.read("tea", 3, "work", null, "recency", null, null, null, null, null)));
    assertThat(ids(three.get("items"))).containsExactlyElementsOf(uuids(3, 2, 1));

    JsonNode relevance =
        payload(
            await(adapter.read("tea", 3, "work", null, "relevance", null, null, null, null, null)));
    assertThat(ids(relevance.get("items"))).containsExactlyElementsOf(uuids(1, 3, 2));

    assertInvalid(
        await(adapter.read("tea", 3, "work", null, "newest", null, null, null, null, null)),
        "order_by",
        "relevance",
        "recency");
  }

  @Test
  void sinceUntilBecomeCreatedAtRange() {
    searchReturns(List.of());

    payload(
        await(
            adapter.read(
                "tea",
                null,
                null,
                null,
                null,
                "2026-12-01T02:00:00.123500+02:00",
                "2026-12-09T08:00:00.123456",
                null,
                null,
                null)));

    // Sub-millisecond since rounds UP so memories strictly before since are excluded; until
    // truncates down to milliseconds.
    assertThat(capturedSearch().at("/find/filter"))
        .isEqualTo(
            json(
                "{\"created_at\":{\"$gte\":\"2026-12-01T00:00:00.124Z\","
                    + "\"$lte\":\"2026-12-09T08:00:00.123Z\"}}"));

    fakeTable(PAGE_SIZE);
    payload(
        await(adapter.listRecent("work", null, "2026-12-01T00:00:00Z", null, null, 5, null, null)));
    payload(
        await(adapter.listRecent(null, null, null, "2026-12-09T00:00:00Z", null, 5, null, null)));
    assertThat(capturedReads(2))
        .containsExactly(
            MnemoverseCommands.listInDomain(
                "work", null, Instant.parse("2026-12-01T00:00:00Z"), null, 6, null),
            MnemoverseCommands.listAcrossDomains(
                null, Instant.parse("2026-12-09T00:00:00Z"), 0, 6));

    for (String bad :
        List.of(
            "yesterday",
            "2026-12-01",
            " ",
            "2026-12-01T00:00:00Z".repeat(3),
            "+999999999-01-01T00:00:00Z")) {
      assertInvalid(
          await(adapter.read("tea", null, null, null, null, bad, null, null, null, null)), "since");
      assertInvalid(
          await(adapter.listRecent(null, null, null, bad, null, null, null, null)), "until");
    }
  }

  @Test
  void diversitySetIsNotSupported() {
    assertNotSupported(
        await(adapter.read("tea", null, null, null, null, null, null, null, 0.5, null)),
        "memory_read",
        "diversity");
    assertNotSupported(
        await(adapter.read("tea", null, null, null, null, null, null, null, -1.0, null)),
        "diversity");
    verifyNoDatabaseCalls();

    searchReturns(List.of());
    payload(await(adapter.read("tea", null, null, null, null, null, null, null, 0.0, null)));
  }

  @Test
  void excludeAuthorIsNotSupported() {
    assertNotSupported(
        await(adapter.read("tea", null, null, null, null, null, null, null, null, "agent-7")),
        "memory_read",
        "exclude_author");
    assertNotSupported(
        await(adapter.listRecent(null, null, null, null, null, null, null, "agent-7")),
        "memory_list_recent",
        "exclude_author");
    assertNotSupported(
        await(adapter.listRecent(null, null, null, null, null, null, null, "")), "exclude_author");
    verifyNoDatabaseCalls();
  }

  @Test
  void topKAbove100IsInvalid() {
    assertInvalid(read("tea", 101, null), "top_k", "100");
    assertInvalid(read("tea", 0, null), "top_k");
    verifyNoDatabaseCalls();

    searchReturns(List.of());
    payload(read("tea", 100, null));
    // At most 200 rows are read.
    assertThat(capturedSearch().at("/find/options/limit").asInt()).isEqualTo(200);
  }

  @Test
  void limitIsOneTo100() {
    assertInvalid(list(null, 101, null), "limit", "100");
    assertInvalid(list("work", 0, null), "limit");
    verifyNoDatabaseCalls();
  }

  @Test
  void readsOnMissingTableFindNothing() {
    when(tables.search(eq(KS), same(SPEC), any())).thenReturn(missing());
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(missing());

    assertThat(payload(read("tea", null, null))).isEqualTo(json("{\"items\":[]}"));
    assertThat(payload(list(null, null, null)))
        .isEqualTo(json("{\"items\":[],\"next_cursor\":null}"));
    assertThat(payload(list("work", null, null)))
        .isEqualTo(json("{\"items\":[],\"next_cursor\":null}"));
    verify(tables, never()).write(any(), any(), any());
  }

  @Test
  void listRecentReturnsNextCursor() {
    FakeTable table = fakeTable(4);
    for (int i = 1; i <= 25; i++) {
      table.rows.add(row("work", i, T0.plusSeconds(i)));
    }
    table.rows.add(row("home", 30, T0.plusSeconds(30)));

    JsonNode first = payload(list("work", 10, null));
    assertThat(ids(first.get("items")))
        .containsExactlyElementsOf(
            IntStream.iterate(25, i -> i - 1).limit(10).mapToObj(i -> uuid(i)).toList());
    JsonNode item = first.at("/items/0");
    assertThat(fieldNames(item)).containsExactly("memory_id", "content", "domain", "created_at");
    assertThat(item.get("domain").asText()).isEqualTo("work");
    String cursor = first.get("next_cursor").asText();
    assertThat(cursor).isNotBlank();

    // The next page starts below the last id, reading one row past the page to see if more exist.
    payload(list("work", 10, cursor));
    List<ObjectNode> reads = capturedReads(6);
    assertThat(reads.get(0))
        .isEqualTo(MnemoverseCommands.listInDomain("work", null, null, null, 11, null));
    assertThat(reads.get(1))
        .isEqualTo(MnemoverseCommands.listInDomain("work", null, null, null, 11, "4"));
    assertThat(reads.get(3))
        .isEqualTo(
            MnemoverseCommands.listInDomain(
                "work", UUID.fromString(uuid(16)), null, null, 11, null));

    assertThat(walk("work", 10))
        .containsExactly(
            IntStream.iterate(25, i -> i - 1).limit(10).mapToObj(i -> uuid(i)).toList(),
            IntStream.iterate(15, i -> i - 1).limit(10).mapToObj(i -> uuid(i)).toList(),
            IntStream.iterate(5, i -> i - 1).limit(5).mapToObj(i -> uuid(i)).toList());
    // A full last page has no next cursor.
    assertThat(walk("work", 5)).hasSize(5);

    assertInvalid(list(null, 10, cursor), "cursor", "domain");
    assertInvalid(list("home", 10, cursor), "cursor", "domain");
  }

  @Test
  void crossDomainListWalksEveryDomainNewestFirst() {
    FakeTable table = fakeTable(PAGE_SIZE);
    for (int i = 1; i <= 25; i++) {
      table.rows.add(row(i % 2 == 0 ? "work" : "home", i, T0.plusSeconds(i)));
    }

    List<List<String>> pages = walk(null, 10);

    assertThat(pages)
        .containsExactly(
            IntStream.iterate(25, i -> i - 1).limit(10).mapToObj(i -> uuid(i)).toList(),
            IntStream.iterate(15, i -> i - 1).limit(10).mapToObj(i -> uuid(i)).toList(),
            IntStream.iterate(5, i -> i - 1).limit(5).mapToObj(i -> uuid(i)).toList());
  }

  @Test
  void crossDomainCursorHandlesTiedCreatedAt() {
    FakeTable table = fakeTable(PAGE_SIZE);
    Instant tied = T0.plusSeconds(2);
    table.rows.add(row("a", 1, T0));
    table.rows.add(row("b", 2, T0.plusSeconds(1)));
    for (int i = 3; i <= 6; i++) {
      table.rows.add(row(i % 2 == 0 ? "a" : "b", i, tied));
    }
    table.rows.add(row("a", 7, T0.plusSeconds(3)));

    assertThat(walk(null, 2)).containsExactly(uuids(7, 6), uuids(5, 4), uuids(3, 2), uuids(1));

    // Each page after the first ends the range at the last time it returned and skips the rows
    // at that time it already returned. It reads one row past the page to see if more exist.
    assertThat(capturedReads(4))
        .containsExactly(
            MnemoverseCommands.listAcrossDomains(null, null, 0, 3),
            MnemoverseCommands.listAcrossDomains(null, tied, 1, 3),
            MnemoverseCommands.listAcrossDomains(null, tied, 3, 3),
            MnemoverseCommands.listAcrossDomains(null, T0.plusSeconds(1), 1, 3));
  }

  @Test
  void crossDomainCursorDropsRowsUpToTheCursorId() {
    FakeTable table = fakeTable(PAGE_SIZE);
    Instant tied = T0.plusSeconds(2);
    table.rows.add(row("a", 1, T0));
    for (int i = 2; i <= 4; i++) {
      table.rows.add(row("a", i, tied));
    }
    table.rows.add(row("a", 5, T0.plusSeconds(3)));

    JsonNode first = payload(list(null, 2, null));
    assertThat(ids(first.get("items"))).containsExactlyElementsOf(uuids(5, 4));

    // A row at the tied time with a higher id than the cursor's appears after the first page, so
    // skipping the one tied row returned lands on the cursor row itself. It is dropped and
    // next_cursor.tied accounts for it so page 3 skips straight to row 1 without re-reading rows.
    table.rows.add(row("b", 40, tied));
    JsonNode second = payload(list(null, 2, first.get("next_cursor").asText()));
    assertThat(ids(second.get("items"))).containsExactlyElementsOf(uuids(3, 2));
    String secondCursor = second.get("next_cursor").asText();
    JsonNode decoded =
        json(new String(Base64.getUrlDecoder().decode(secondCursor), StandardCharsets.UTF_8));
    assertThat(decoded.get("tied").asInt()).isEqualTo(4);
    JsonNode third = payload(list(null, 2, secondCursor));
    assertThat(ids(third.get("items"))).containsExactlyElementsOf(uuids(1));
    assertThat(third.get("next_cursor").isNull()).isTrue();
  }

  @Test
  void crossDomainConcurrentWriteNewerThanBoundaryDoesNotInflateTied() {
    FakeTable table = fakeTable(PAGE_SIZE);
    for (int i = 1; i <= 60; i++) {
      table.rows.add(row(i % 2 == 0 ? "a" : "b", i, T0.plusSeconds(i)));
    }
    int[] readCount = {0};
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(
            invocation -> {
              if (++readCount[0] == 2) {
                // Concurrent write newer than page 1's boundary (T0+11) shifts row 11 into chunk 2.
                table.rows.add(row("a", 99, T0.plusSeconds(100)));
              }
              return table.answer(invocation.getArgument(2));
            });

    JsonNode first = payload(list(null, 50, null));
    assertThat(ids(first.get("items")))
        .containsExactlyElementsOf(
            IntStream.iterate(60, i -> i - 1).limit(50).mapToObj(i -> uuid(i)).toList());
    String cursor = first.get("next_cursor").asText();
    JsonNode decoded =
        json(new String(Base64.getUrlDecoder().decode(cursor), StandardCharsets.UTF_8));
    assertThat(decoded.get("tied").asInt()).isEqualTo(1);

    JsonNode second = payload(list(null, 50, cursor));
    assertThat(ids(second.get("items")))
        .containsExactlyElementsOf(
            IntStream.iterate(10, i -> i - 1).limit(10).mapToObj(i -> uuid(i)).toList());
    assertThat(second.get("next_cursor").isNull()).isTrue();
  }

  @Test
  void crossDomainListFailsWhenTableDropsMidRead() {
    List<ObjectNode> chunk1 =
        IntStream.iterate(60, i -> i - 1)
            .limit(50)
            .mapToObj(i -> row("a", i, T0.plusSeconds(i)))
            .toList();
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenReturn(found(rows(null, chunk1)))
        .thenReturn(missing());

    assertError(list(null, 50, null), "UNEXPECTED_SERVER_ERROR", "unavailable");
  }

  @Test
  void crossDomainCursorWithEarlierUntilResetsOffset() {
    FakeTable table = fakeTable(PAGE_SIZE);
    table.rows.add(row("a", 1, T0));
    table.rows.add(row("b", 2, T0.plusSeconds(1)));
    table.rows.add(row("a", 3, T0.plusSeconds(5)));

    String cur =
        cursor(
            "{\"created_at\":\""
                + T0.plusSeconds(5)
                + "\",\"memory_id\":\""
                + uuid(3)
                + "\",\"tied\":2}");
    JsonNode page =
        payload(
            await(
                adapter.listRecent(
                    null, null, null, T0.plusSeconds(1).toString(), null, 5, cur, null)));
    // Must not skip row 2 using the cursor's tied=2 offset when until < cursor.createdAt.
    assertThat(ids(page.get("items"))).containsExactlyElementsOf(uuids(2, 1));
  }

  @Test
  void crossDomainListReadsInChunksOfThePageSize() {
    when(operations.defaultPageSize()).thenReturn(2);
    adapter = new MnemoverseAdapter(tables, operations, MAPPER);
    FakeTable table = new FakeTable(2, 2);
    when(tables.read(eq(KS), same(SPEC), any()))
        .thenAnswer(invocation -> table.answer(invocation.getArgument(2)));
    for (int i = 1; i <= 5; i++) {
      table.rows.add(row("a", i, T0.plusSeconds(i)));
    }

    JsonNode first = payload(list(null, 4, null));

    assertThat(ids(first.get("items"))).containsExactlyElementsOf(uuids(5, 4, 3, 2));
    assertThat(first.get("next_cursor").isNull()).isFalse();
    // Chunks of at most the page size; the last chunk reads the one row past the page.
    assertThat(capturedReads(3))
        .containsExactly(
            MnemoverseCommands.listAcrossDomains(null, null, 0, 2),
            MnemoverseCommands.listAcrossDomains(null, null, 2, 2),
            MnemoverseCommands.listAcrossDomains(null, null, 4, 1));

    assertThat(walk(null, 4)).containsExactly(uuids(5, 4, 3, 2), uuids(1));
  }

  @Test
  void badCursorIsInvalid() {
    String id = uuid(1);
    List<String> bad =
        List.of(
            "%%%",
            cursor("[1]"),
            cursor("\"plain\""),
            cursor("{\"domain\":\"work\"}"),
            cursor("{\"domain\":\"work\",\"memory_id\":\"nope\"}"),
            cursor("{\"domain\":\"work\",\"memory_id\":\"" + id + "\",\"extra\":1}"),
            cursor("{\"created_at\":\"soon\",\"memory_id\":\"" + id + "\",\"tied\":1}"),
            cursor("{\"created_at\":\"" + T0 + "\",\"memory_id\":\"" + id + "\",\"tied\":0}"),
            cursor("{\"created_at\":\"" + T0 + "\",\"memory_id\":\"" + id + "\",\"tied\":10001}"),
            cursor(
                "{\"created_at\":\""
                    + T0
                    + "\",\"memory_id\":\""
                    + id
                    + "\",\"tied\":"
                    + Integer.MAX_VALUE
                    + "}"),
            cursor(
                "{\"created_at\":\"+999999999-01-01T00:00:00Z\",\"memory_id\":\""
                    + id
                    + "\",\"tied\":1}"),
            cursor("{\"created_at\":\"" + T0 + "\",\"memory_id\":\"" + id + "\",\"tied\":\"1\"}"),
            "a".repeat(513));
    for (String c : bad) {
      assertInvalid(list("work", null, c), "cursor");
      assertInvalid(list(null, null, c), "cursor");
    }

    // A cursor made across every domain cannot continue a listing of one domain.
    String across =
        cursor("{\"created_at\":\"" + T0 + "\",\"memory_id\":\"" + id + "\",\"tied\":1}");
    assertInvalid(list("work", null, across), "cursor", "domain");
    verifyNoDatabaseCalls();
  }

  @Test
  void runnerFailureIsReturned() {
    ToolResponse failure =
        MemoryResults.error(
            ServerException.Code.MCP_MEMORY_NOT_CONFIGURED.get("table", "memories"));
    Uni<MemoryOutcome<Optional<CommandResult>>> failed =
        Uni.createFrom().item(MemoryOutcome.failed(failure));
    when(tables.write(eq(KS), same(SPEC), any()))
        .thenReturn(Uni.createFrom().item(MemoryOutcome.failed(failure)));
    when(tables.read(eq(KS), same(SPEC), any())).thenReturn(failed);
    when(tables.search(eq(KS), same(SPEC), any())).thenReturn(failed);

    assertThat(await(adapter.write("x", null, null, null, null))).isSameAs(failure);
    assertThat(read("tea", null, null)).isSameAs(failure);
    assertThat(list(null, null, null)).isSameAs(failure);
    assertThat(list("work", null, null)).isSameAs(failure);
    // A failed lookup ends the write before anything is stored.
    assertThat(await(adapter.write("x", null, null, List.of(uuid(1)), null))).isSameAs(failure);
    verify(tables, times(1)).write(any(), any(), any());
    assertThat(capturedReads(3))
        .containsExactly(
            MnemoverseCommands.listAcrossDomains(null, null, 0, 21),
            MnemoverseCommands.listInDomain("work", null, null, null, 21, null),
            MnemoverseCommands.findById(UUID.fromString(uuid(1))));
  }

  @Test
  void accessDenialStopsEveryToolBeforeArgumentsAndDatabase() {
    ToolResponse denied =
        MemoryResults.error(SchemaException.Code.MCP_MEMORY_FEATURE_NOT_ENABLED.get());
    when(tables.checkAccess(eq(KS), any())).thenReturn(Optional.of(denied));

    for (ToolResponse response :
        List.of(
            await(adapter.write("", null, null, null, "2026-01-01T00:00:00Z")),
            await(adapter.read("", 0, null, "c", "bad", "bad", "bad", null, 1.0, "a")),
            await(adapter.listRecent(" ", "c", "bad", "bad", "event", 0, "bad", "a")))) {
      assertThat(response).isSameAs(denied);
    }
    verifyNoDatabaseCalls();
    verify(tables, times(2)).checkAccess(KS, McpOAuthScope.READ);
    verify(tables, times(1)).checkAccess(KS, McpOAuthScope.WRITE);
  }
}
