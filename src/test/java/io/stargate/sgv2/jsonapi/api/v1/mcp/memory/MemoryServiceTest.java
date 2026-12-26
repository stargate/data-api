package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.uuid.Generators;
import io.quarkiverse.mcp.server.TextContent;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CollectionCommand;
import io.stargate.sgv2.jsonapi.api.model.command.CommandError;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.KeyspaceCommand;
import io.stargate.sgv2.jsonapi.api.model.command.ResponseData;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateIndexCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateTableCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateTextIndexCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateVectorIndexCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.DeleteOneCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.FindCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.FindOneCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.InsertOneCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.UpdateOneCommand;
import io.stargate.sgv2.jsonapi.api.model.command.tracing.RequestTracing;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthScope;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpResource;
import io.stargate.sgv2.jsonapi.config.DatabaseType;
import io.stargate.sgv2.jsonapi.config.McpMemoryConfig;
import io.stargate.sgv2.jsonapi.config.OperationsConfig;
import io.stargate.sgv2.jsonapi.config.feature.ApiFeature;
import io.stargate.sgv2.jsonapi.exception.APIException;
import io.stargate.sgv2.jsonapi.exception.APISecurityException;
import io.stargate.sgv2.jsonapi.exception.FilterException;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
import jakarta.ws.rs.core.Response;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;

class MemoryServiceTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String KS = "default_keyspace";

  private McpResource runner;
  private McpMemoryConfig config;
  private McpMemoryConfig.Vectorize vectorize;
  private MemoryService service;

  @BeforeEach
  void setUp() {
    runner = mock(McpResource.class);
    config = mock(McpMemoryConfig.class);
    vectorize = mock(McpMemoryConfig.Vectorize.class);
    when(config.vectorize()).thenReturn(vectorize);
    when(vectorize.provider()).thenReturn(Optional.of("openai"));
    when(vectorize.modelName()).thenReturn(Optional.of("text-embedding-3-small"));
    when(vectorize.dimension()).thenReturn(Optional.of(1536));
    OperationsConfig operations = mock(OperationsConfig.class);
    OperationsConfig.DatabaseConfig databaseConfig = mock(OperationsConfig.DatabaseConfig.class);
    when(operations.databaseConfig()).thenReturn(databaseConfig);
    when(databaseConfig.type()).thenReturn(DatabaseType.CASSANDRA);
    service = new MemoryService(new MemoryTableRunner(runner, config, operations, MAPPER));
  }

  private static CommandResult ok() {
    return new CommandResult(null, null, null);
  }

  private static CommandResult failing(APIException e) {
    return CommandResult.statusOnlyBuilder(RequestTracing.NO_OP).addThrowable(e).build();
  }

  /** A result with one error carrying only {@code code}, for codes whose template is irrelevant. */
  private static CommandResult failingWithCode(String code) {
    var error =
        CommandError.builder()
            .id(UUID.randomUUID())
            .family("REQUEST")
            .scope("SCHEMA")
            .errorCode(code)
            .title("title of " + code)
            .message("message of " + code)
            .httpStatus(Response.Status.OK)
            .build();
    return new CommandResult(null, null, List.of(error));
  }

  private static CommandResult vectorNotIndexed() {
    return failingWithCode("CANNOT_VECTOR_SORT_NON_INDEXED_VECTOR_COLUMNS");
  }

  private static CommandResult rows(String... ids) throws Exception {
    List<JsonNode> docs = new java.util.ArrayList<>();
    for (String id : ids) {
      docs.add(MAPPER.readTree("{\"memory_id\":\"" + id + "\",\"namespace\":\"default\"}"));
    }
    return new CommandResult(new ResponseData.MultiResponseData(docs, null), null, null);
  }

  private void indexCommandsReturn(CommandResult result) {
    for (Class<? extends CollectionCommand> type :
        List.of(
            CreateVectorIndexCommand.class,
            CreateIndexCommand.class,
            CreateTextIndexCommand.class)) {
      when(runner.runTableCommand(anyString(), anyString(), isA(type), any(), anyBoolean(), any()))
          .thenReturn(Uni.createFrom().item(result));
    }
  }

  private void searchReturns(boolean forceSchemaRefresh, CommandResult result) {
    when(runner.runTableCommand(
            anyString(), anyString(), isA(FindCommand.class), any(), eq(forceSchemaRefresh), any()))
        .thenReturn(Uni.createFrom().item(result));
  }

  private static CommandResult tableMissing() {
    return failing(
        SchemaException.Code.UNKNOWN_COLLECTION_OR_TABLE.get(
            "keyspace", KS, "table", "agent_memory", "allTables", "none"));
  }

  private static CommandResult row() throws Exception {
    JsonNode doc = MAPPER.readTree("{\"memory_id\":\"x\",\"namespace\":\"default\"}");
    return new CommandResult(new ResponseData.SingleResponseData(doc), null, null);
  }

  private static CommandResult noRow() {
    return new CommandResult(new ResponseData.SingleResponseData(null), null, null);
  }

  private void tableCommandsReturn(CommandResult result) {
    when(runner.runTableCommand(
            anyString(), anyString(), any(CollectionCommand.class), any(), anyBoolean(), any()))
        .thenReturn(Uni.createFrom().item(result));
  }

  private void keyspaceCommandsReturn(CommandResult result) {
    when(runner.runKeyspaceCommand(anyString(), any(KeyspaceCommand.class), any()))
        .thenReturn(Uni.createFrom().item(result));
  }

  private void verifyNoCommandsRun() {
    verify(runner, never())
        .runTableCommand(anyString(), anyString(), any(), any(), anyBoolean(), any());
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
  }

  private static ToolResponse await(Uni<ToolResponse> uni) {
    return uni.await().indefinitely();
  }

  private static String errorCode(ToolResponse response) {
    assertThat(response.isError()).isTrue();
    JsonNode tree = MAPPER.valueToTree(response.structuredContent());
    return tree.at("/errors/0/errorCode").asText();
  }

  private static String errorMessage(ToolResponse response) {
    return MAPPER.valueToTree(response.structuredContent()).at("/errors/0/message").asText();
  }

  private static String newId() {
    return Generators.timeBasedEpochGenerator().generate().toString();
  }

  @Test
  void storeOnMissingTableCreatesThenRetries() {
    when(runner.runTableCommand(
            anyString(), anyString(), isA(InsertOneCommand.class), any(), eq(false), any()))
        .thenReturn(Uni.createFrom().item(tableMissing()));
    when(runner.runTableCommand(
            anyString(), anyString(), isA(InsertOneCommand.class), any(), eq(true), any()))
        .thenReturn(Uni.createFrom().item(ok()));
    when(runner.runTableCommand(
            anyString(),
            anyString(),
            isA(CreateVectorIndexCommand.class),
            any(),
            anyBoolean(),
            any()))
        .thenReturn(Uni.createFrom().item(ok()));
    when(runner.runTableCommand(
            anyString(),
            anyString(),
            isA(CreateTextIndexCommand.class),
            any(),
            anyBoolean(),
            any()))
        .thenReturn(Uni.createFrom().item(ok()));
    when(runner.runTableCommand(
            anyString(), anyString(), isA(CreateIndexCommand.class), any(), anyBoolean(), any()))
        .thenReturn(Uni.createFrom().item(ok()));
    keyspaceCommandsReturn(ok());

    ToolResponse response = await(service.store(null, null, "hello", Map.of("k", "v")));

    assertThat(response.isError()).isFalse();
    JsonNode body = MAPPER.valueToTree(response.structuredContent());
    assertThat(body.get("namespace").asText()).isEqualTo("default");
    assertThat(UUID.fromString(body.get("memory_id").asText()).version()).isEqualTo(7);
    assertThat(body.get("created_at").asText()).isNotBlank();

    InOrder order = inOrder(runner);
    order.verify(runner).checkToolAccess(KS, ApiFeature.MCP_MEMORY, McpOAuthScope.WRITE);
    order
        .verify(runner)
        .runTableCommand(
            eq(KS),
            eq("agent_memory"),
            isA(InsertOneCommand.class),
            eq(ApiFeature.MCP_MEMORY),
            eq(false),
            eq(MemoryCommands.COLUMNS));
    order
        .verify(runner)
        .runKeyspaceCommand(eq(KS), isA(CreateTableCommand.class), eq(ApiFeature.MCP_MEMORY));
    // Metadata, then the optional text index, then the vector index last.
    order
        .verify(runner)
        .runTableCommand(
            eq(KS),
            eq("agent_memory"),
            isA(CreateIndexCommand.class),
            eq(ApiFeature.MCP_MEMORY),
            anyBoolean(),
            eq(MemoryCommands.COLUMNS));
    order
        .verify(runner)
        .runTableCommand(
            eq(KS),
            eq("agent_memory"),
            isA(CreateTextIndexCommand.class),
            eq(ApiFeature.MCP_MEMORY),
            anyBoolean(),
            eq(MemoryCommands.COLUMNS));
    order
        .verify(runner)
        .runTableCommand(
            eq(KS),
            eq("agent_memory"),
            isA(CreateVectorIndexCommand.class),
            eq(ApiFeature.MCP_MEMORY),
            anyBoolean(),
            eq(MemoryCommands.COLUMNS));
    order
        .verify(runner)
        .runTableCommand(
            eq(KS),
            eq("agent_memory"),
            isA(InsertOneCommand.class),
            eq(ApiFeature.MCP_MEMORY),
            eq(true),
            eq(MemoryCommands.COLUMNS));
    order.verifyNoMoreInteractions();
  }

  /** The next search creates the missing indexes only if there is no vector index. */
  @Test
  void setupThatStopsPartWayCreatesNoVectorIndex() {
    when(runner.runTableCommand(
            anyString(), anyString(), isA(InsertOneCommand.class), any(), anyBoolean(), any()))
        .thenReturn(Uni.createFrom().item(tableMissing()));
    keyspaceCommandsReturn(ok());
    indexCommandsReturn(ok());
    when(runner.runTableCommand(
            anyString(), anyString(), isA(CreateIndexCommand.class), any(), anyBoolean(), any()))
        .thenReturn(Uni.createFrom().item(failingWithCode("INDEX_TIMEOUT")));

    ToolResponse response = await(service.store(null, null, "hello", null));

    assertThat(errorCode(response)).isEqualTo("INDEX_TIMEOUT");
    verify(runner, never())
        .runTableCommand(
            anyString(),
            anyString(),
            isA(CreateVectorIndexCommand.class),
            any(),
            anyBoolean(),
            any());
  }

  @Test
  void missingProviderStopsBeforeDdl() {
    when(vectorize.provider()).thenReturn(Optional.empty());
    tableCommandsReturn(tableMissing());

    ToolResponse response = await(service.store(null, null, "hello", null));

    assertThat(errorCode(response)).isEqualTo("MCP_MEMORY_NOT_CONFIGURED");
    assertThat(errorMessage(response))
        .contains("agent_memory")
        .doesNotContain("stargate.jsonapi.mcp.memory.vectorize");
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
    verify(runner).runTableCommand(anyString(), anyString(), any(), any(), anyBoolean(), any());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "LEXICAL_FEATURE_NOT_ENABLED",
        "UNSUPPORTED_TEXT_INDEX_FOR_DATA_TYPES",
        "UNAUTHORIZED_ACCESS"
      })
  void textIndexErrorDoesNotBlockSetup(String code) {
    when(runner.runTableCommand(
            anyString(), anyString(), isA(InsertOneCommand.class), any(), eq(false), any()))
        .thenReturn(Uni.createFrom().item(tableMissing()));
    when(runner.runTableCommand(
            anyString(), anyString(), isA(InsertOneCommand.class), any(), eq(true), any()))
        .thenReturn(Uni.createFrom().item(ok()));
    when(runner.runTableCommand(
            anyString(),
            anyString(),
            isA(CreateTextIndexCommand.class),
            any(),
            anyBoolean(),
            any()))
        .thenReturn(Uni.createFrom().item(failingWithCode(code)));
    when(runner.runTableCommand(
            anyString(),
            anyString(),
            isA(CreateVectorIndexCommand.class),
            any(),
            anyBoolean(),
            any()))
        .thenReturn(Uni.createFrom().item(ok()));
    when(runner.runTableCommand(
            anyString(), anyString(), isA(CreateIndexCommand.class), any(), anyBoolean(), any()))
        .thenReturn(Uni.createFrom().item(ok()));
    keyspaceCommandsReturn(ok());

    ToolResponse response = await(service.store(null, null, "hello", null));

    assertThat(response.isError()).as("%s", response.structuredContent()).isFalse();
    verify(runner)
        .runTableCommand(
            anyString(), anyString(), isA(InsertOneCommand.class), any(), eq(true), any());
  }

  @Test
  void unauthorizedSetupNamesTheTable() {
    tableCommandsReturn(tableMissing());
    keyspaceCommandsReturn(
        failing(
            APISecurityException.Code.UNAUTHORIZED_ACCESS.get(
                "keyspace", KS, "table", "agent_memory")));

    ToolResponse response = await(service.store(null, null, "hello", null));

    assertThat(errorCode(response)).isEqualTo("MCP_MEMORY_SETUP_NOT_ALLOWED");
    assertThat(errorMessage(response)).contains("agent_memory");
    verify(runner, never())
        .runTableCommand(
            anyString(),
            anyString(),
            isA(CreateVectorIndexCommand.class),
            any(),
            anyBoolean(),
            any());
  }

  @Test
  void toolAccessDenialStopsBeforeArgumentsAndDatabase() {
    when(runner.checkToolAccess(eq(KS), eq(ApiFeature.MCP_MEMORY), any()))
        .thenReturn(Optional.of(SchemaException.Code.MCP_MEMORY_FEATURE_NOT_ENABLED.get()));

    for (ToolResponse response :
        List.of(
            await(service.store(null, null, "", null)),
            await(service.search(null, null, "", 0, null)),
            await(service.list(null, null, 0)),
            await(service.update(null, null, "bad", null, null)),
            await(service.delete(null, null, "bad")))) {
      assertThat(errorCode(response)).isEqualTo("MCP_MEMORY_FEATURE_NOT_ENABLED");
    }
    verifyNoCommandsRun();
  }

  @Test
  void otherSetupErrorIsReturnedAsIs() {
    tableCommandsReturn(tableMissing());
    keyspaceCommandsReturn(
        failing(SchemaException.Code.UNKNOWN_KEYSPACE.get("keyspace", KS, "allKeyspaces", "shop")));

    ToolResponse response = await(service.store(null, null, "hello", null));

    assertThat(errorCode(response)).isEqualTo("UNKNOWN_KEYSPACE");
  }

  @Test
  void retryThatStillFailsIsReturnedWithoutSecondSetup() {
    tableCommandsReturn(tableMissing());
    keyspaceCommandsReturn(ok());

    ToolResponse response = await(service.store(null, null, "hello", null));

    assertThat(errorCode(response)).isEqualTo("UNKNOWN_COLLECTION_OR_TABLE");
    verify(runner, org.mockito.Mockito.times(1))
        .runKeyspaceCommand(anyString(), any(KeyspaceCommand.class), any());
  }

  @Test
  void incompatibleTableIsReportedNotChanged() {
    tableCommandsReturn(
        failing(
            FilterException.Code.UNKNOWN_TABLE_COLUMNS.get(
                "keyspace",
                KS,
                "table",
                "agent_memory",
                "allColumns",
                "a",
                "unknownColumns",
                "content_vector")));

    ToolResponse response = await(service.store(null, null, "hello", null));

    assertThat(errorCode(response)).isEqualTo("MCP_MEMORY_TABLE_INCOMPATIBLE");
    assertThat(errorMessage(response))
        .contains(
            KS
                + ".agent_memory exists but is not the MCP memory table. MCP memory did not"
                + " change it.")
        .contains("Use a different keyspace")
        .doesNotContain("Resend the command");
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
    verify(runner).runTableCommand(anyString(), anyString(), any(), any(), anyBoolean(), any());
  }

  @Test
  void collectionNamedAgentMemoryIsReported() {
    tableCommandsReturn(
        failing(
            SchemaException.Code.MCP_MEMORY_TABLE_INCOMPATIBLE.get(
                "keyspace",
                KS,
                "table",
                "agent_memory",
                "detail",
                "It is a collection, not a table.")));

    ToolResponse response = await(service.store(null, null, "hello", null));

    assertThat(errorCode(response)).isEqualTo("MCP_MEMORY_TABLE_INCOMPATIBLE");
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
    verify(runner).runTableCommand(anyString(), anyString(), any(), any(), anyBoolean(), any());
  }

  @Test
  void deleteUnknownIdIsNotFound() {
    when(runner.runTableCommand(
            anyString(), anyString(), isA(FindOneCommand.class), any(), anyBoolean(), any()))
        .thenReturn(Uni.createFrom().item(noRow()));

    ToolResponse response = await(service.delete(null, null, newId()));

    assertThat(errorCode(response)).isEqualTo("MCP_MEMORY_NOT_FOUND");
    assertThat(errorMessage(response)).contains(KS, "default", "list or search");
    verify(runner, never())
        .runTableCommand(
            anyString(), anyString(), isA(DeleteOneCommand.class), any(), anyBoolean(), any());
  }

  @Test
  void updateNeverUpserts() {
    when(runner.runTableCommand(
            anyString(), anyString(), isA(FindOneCommand.class), any(), anyBoolean(), any()))
        .thenReturn(Uni.createFrom().item(noRow()));

    ToolResponse response = await(service.update(null, null, newId(), "new", null));

    assertThat(errorCode(response)).isEqualTo("MCP_MEMORY_NOT_FOUND");
    verify(runner, never())
        .runTableCommand(
            anyString(), anyString(), isA(UpdateOneCommand.class), any(), anyBoolean(), any());
  }

  @Test
  void deleteAndUpdateRunAfterTheRowIsFound() throws Exception {
    String id = newId();
    when(runner.runTableCommand(
            anyString(), anyString(), isA(FindOneCommand.class), any(), anyBoolean(), any()))
        .thenReturn(Uni.createFrom().item(row()));
    when(runner.runTableCommand(
            anyString(), anyString(), isA(DeleteOneCommand.class), any(), anyBoolean(), any()))
        .thenReturn(Uni.createFrom().item(ok()));
    when(runner.runTableCommand(
            anyString(), anyString(), isA(UpdateOneCommand.class), any(), anyBoolean(), any()))
        .thenReturn(Uni.createFrom().item(ok()));

    JsonNode deleted =
        MAPPER.valueToTree(await(service.delete("ks", "ns", id)).structuredContent());
    assertThat(deleted.get("deleted").asBoolean()).isTrue();
    assertThat(deleted.get("memory_id").asText()).isEqualTo(id);
    assertThat(deleted.get("namespace").asText()).isEqualTo("ns");

    JsonNode updated =
        MAPPER.valueToTree(await(service.update("ks", "ns", id, "c", null)).structuredContent());
    assertThat(updated.get("memory_id").asText()).isEqualTo(id);
    assertThat(updated.get("updated_at").asText()).isNotBlank();
  }

  @Test
  void updateAndDeleteReturnNotFoundWhenTableDropsAfterLookup() throws Exception {
    String id = newId();
    when(runner.runTableCommand(
            anyString(), anyString(), isA(FindOneCommand.class), any(), anyBoolean(), any()))
        .thenReturn(Uni.createFrom().item(row()));
    when(runner.runTableCommand(
            anyString(), anyString(), isA(UpdateOneCommand.class), any(), anyBoolean(), any()))
        .thenReturn(Uni.createFrom().item(tableMissing()));
    when(runner.runTableCommand(
            anyString(), anyString(), isA(DeleteOneCommand.class), any(), anyBoolean(), any()))
        .thenReturn(Uni.createFrom().item(tableMissing()));

    assertThat(errorCode(await(service.update("ks", "ns", id, "c", null))))
        .isEqualTo("MCP_MEMORY_NOT_FOUND");
    assertThat(errorCode(await(service.delete("ks", "ns", id)))).isEqualTo("MCP_MEMORY_NOT_FOUND");
  }

  @Test
  void malformedIdIsInvalidArgument() {
    String v4 = UUID.randomUUID().toString();
    for (String bad : new String[] {"not-a-uuid", v4, "0-0-7000-8000-1"}) {
      assertThat(errorCode(await(service.delete(null, null, bad))))
          .isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
      assertThat(errorCode(await(service.update(null, null, bad, "c", null))))
          .isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
    }
    for (String blank : new String[] {null, "", "  "}) {
      ToolResponse deleted = await(service.delete(null, null, blank));
      assertThat(errorCode(deleted)).isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
      assertThat(errorMessage(deleted)).isEqualTo("memory_id must not be blank");
    }
    verifyNoCommandsRun();
  }

  @Test
  void searchOutOfRangeTopKIsInvalidArgument() {
    assertThat(errorCode(await(service.search(null, null, "q", 0, null))))
        .isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
    assertThat(errorCode(await(service.search(null, null, "q", 51, null))))
        .isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
    verifyNoCommandsRun();
  }

  @Test
  void otherArgumentChecksRunNoCommands() {
    assertThat(errorCode(await(service.store(null, null, "  ", null))))
        .isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
    assertThat(errorCode(await(service.store(null, " ", "c", null))))
        .isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
    assertThat(errorCode(await(service.search(null, null, "", 5, null))))
        .isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
    assertThat(errorCode(await(service.list(null, null, 0))))
        .isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
    assertThat(errorCode(await(service.list(null, null, 101))))
        .isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
    assertThat(errorCode(await(service.update(null, null, newId(), null, null))))
        .isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
    assertThat(errorCode(await(service.update(null, null, newId(), "  ", Map.of("k", "v")))))
        .isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
    verifyNoCommandsRun();
  }

  @Test
  void nullMetadataKeyOrValueIsInvalidArgument() {
    Map<String, String> nullValue = new java.util.HashMap<>();
    nullValue.put("k", null);
    Map<String, String> nullKey = new java.util.HashMap<>();
    nullKey.put(null, "v");
    String id = newId();
    for (Map<String, String> bad : List.of(nullValue, nullKey)) {
      assertThat(errorCode(await(service.store(null, null, "c", bad))))
          .isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
      assertThat(errorCode(await(service.search(null, null, "q", 5, bad))))
          .isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
      assertThat(errorCode(await(service.update(null, null, id, "c", bad))))
          .isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
    }
    verifyNoCommandsRun();
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "  "})
  void blankKeyspaceIsInvalidArgument(String keyspace) {
    String id = newId();
    for (ToolResponse response :
        List.of(
            await(service.store(keyspace, null, "c", null)),
            await(service.search(keyspace, null, "q", 5, null)),
            await(service.list(keyspace, null, 10)),
            await(service.update(keyspace, null, id, "c", null)),
            await(service.delete(keyspace, null, id)))) {
      assertThat(errorCode(response)).isEqualTo("MCP_MEMORY_INVALID_ARGUMENT");
      assertThat(errorMessage(response)).contains("keyspace must not be blank");
    }
    verifyNoCommandsRun();
  }

  @Test
  void listReturnsMemories() throws Exception {
    JsonNode doc =
        MAPPER.readTree(
            "{\"memory_id\":\"a\",\"namespace\":\"default\",\"content\":\"c\",\"metadata\":{}}");
    tableCommandsReturn(
        new CommandResult(new ResponseData.MultiResponseData(List.of(doc), null), null, null));

    ToolResponse response = await(service.list(null, null, 10));

    assertThat(response.isError()).isFalse();
    assertThat(MAPPER.valueToTree(response.structuredContent()).at("/memories/0/content").asText())
        .isEqualTo("c");
  }

  /** Asserts the response is {@code {"memories": []}} in both its structured and text content. */
  private static void assertNoMemories(ToolResponse response) {
    assertThat(response.isError()).as("%s", response.structuredContent()).isFalse();
    assertThat(MAPPER.<JsonNode>valueToTree(response.structuredContent()).toString())
        .isEqualTo("{\"memories\":[]}");
    assertThat(response.content()).hasSize(1);
    assertThat(((TextContent) response.content().get(0)).text()).isEqualTo("{\"memories\":[]}");
  }

  private void verifyNoDdl() {
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
    verify(runner, never())
        .runTableCommand(
            anyString(),
            anyString(),
            isA(CreateVectorIndexCommand.class),
            any(),
            anyBoolean(),
            any());
    verify(runner, never())
        .runTableCommand(
            anyString(),
            anyString(),
            isA(CreateTextIndexCommand.class),
            any(),
            anyBoolean(),
            any());
    verify(runner, never())
        .runTableCommand(
            anyString(), anyString(), isA(CreateIndexCommand.class), any(), anyBoolean(), any());
  }

  @Test
  void searchOnMissingTableReturnsNoMemoriesWithoutDdl() {
    tableCommandsReturn(tableMissing());
    keyspaceCommandsReturn(ok());

    assertNoMemories(await(service.search(null, null, "hello", 5, null)));
    verifyNoDdl();
  }

  @Test
  void listOnMissingTableReturnsNoMemoriesWithoutDdl() {
    tableCommandsReturn(tableMissing());
    keyspaceCommandsReturn(ok());

    assertNoMemories(await(service.list(null, null, 10)));
    verifyNoDdl();
  }

  @Test
  void updateOnMissingTableIsNotFoundWithoutDdl() {
    tableCommandsReturn(tableMissing());
    keyspaceCommandsReturn(ok());

    ToolResponse response = await(service.update(null, "ns", newId(), "new", null));

    assertThat(errorCode(response)).isEqualTo("MCP_MEMORY_NOT_FOUND");
    assertThat(errorMessage(response)).contains("ns", KS);
    verifyNoDdl();
    verify(runner, never())
        .runTableCommand(
            anyString(), anyString(), isA(UpdateOneCommand.class), any(), anyBoolean(), any());
  }

  @Test
  void deleteOnMissingTableIsNotFoundWithoutDdl() {
    tableCommandsReturn(tableMissing());
    keyspaceCommandsReturn(ok());

    ToolResponse response = await(service.delete(null, "ns", newId()));

    assertThat(errorCode(response)).isEqualTo("MCP_MEMORY_NOT_FOUND");
    verifyNoDdl();
    verify(runner, never())
        .runTableCommand(
            anyString(), anyString(), isA(DeleteOneCommand.class), any(), anyBoolean(), any());
  }

  @Test
  void searchRepairsMissingIndexesThenRetriesOnce() throws Exception {
    searchReturns(false, vectorNotIndexed());
    searchReturns(true, rows("m1"));
    indexCommandsReturn(ok());

    ToolResponse response = await(service.search(null, null, "hello", 5, null));

    assertThat(response.isError()).as("%s", response.structuredContent()).isFalse();
    assertThat(
            MAPPER.valueToTree(response.structuredContent()).at("/memories/0/memory_id").asText())
        .isEqualTo("m1");
    InOrder order = inOrder(runner);
    order.verify(runner).checkToolAccess(KS, ApiFeature.MCP_MEMORY, McpOAuthScope.READ);
    order
        .verify(runner)
        .runTableCommand(
            eq(KS),
            eq("agent_memory"),
            isA(FindCommand.class),
            eq(ApiFeature.MCP_MEMORY),
            eq(false),
            eq(MemoryCommands.COLUMNS));
    order
        .verify(runner)
        .runTableCommand(
            eq(KS),
            eq("agent_memory"),
            isA(CreateIndexCommand.class),
            eq(ApiFeature.MCP_MEMORY),
            anyBoolean(),
            eq(MemoryCommands.COLUMNS));
    order
        .verify(runner)
        .runTableCommand(
            eq(KS),
            eq("agent_memory"),
            isA(CreateTextIndexCommand.class),
            eq(ApiFeature.MCP_MEMORY),
            anyBoolean(),
            eq(MemoryCommands.COLUMNS));
    order
        .verify(runner)
        .runTableCommand(
            eq(KS),
            eq("agent_memory"),
            isA(CreateVectorIndexCommand.class),
            eq(ApiFeature.MCP_MEMORY),
            anyBoolean(),
            eq(MemoryCommands.COLUMNS));
    order
        .verify(runner)
        .runTableCommand(
            eq(KS),
            eq("agent_memory"),
            isA(FindCommand.class),
            eq(ApiFeature.MCP_MEMORY),
            eq(true),
            eq(MemoryCommands.COLUMNS));
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
  }

  @Test
  void searchRepairIgnoresATextIndexError() throws Exception {
    searchReturns(false, vectorNotIndexed());
    searchReturns(true, rows("m1"));
    indexCommandsReturn(ok());
    when(runner.runTableCommand(
            anyString(),
            anyString(),
            isA(CreateTextIndexCommand.class),
            any(),
            anyBoolean(),
            any()))
        .thenReturn(
            Uni.createFrom().item(failingWithCode("UNSUPPORTED_TEXT_INDEX_FOR_DATA_TYPES")));

    ToolResponse response = await(service.search(null, null, "hello", 5, null));

    assertThat(response.isError()).as("%s", response.structuredContent()).isFalse();
    verify(runner)
        .runTableCommand(anyString(), anyString(), isA(FindCommand.class), any(), eq(true), any());
  }

  @Test
  void searchRepairDeniedIsSetupNotAllowed() {
    searchReturns(false, vectorNotIndexed());
    var denied =
        failing(
            APISecurityException.Code.UNAUTHORIZED_ACCESS.get(
                "keyspace", KS, "table", "agent_memory"));
    indexCommandsReturn(denied);

    ToolResponse response = await(service.search(null, null, "hello", 5, null));

    assertThat(errorCode(response)).isEqualTo("MCP_MEMORY_SETUP_NOT_ALLOWED");
    verify(runner, never())
        .runTableCommand(
            anyString(),
            anyString(),
            isA(CreateVectorIndexCommand.class),
            any(),
            anyBoolean(),
            any());
    verify(runner, never())
        .runTableCommand(anyString(), anyString(), isA(FindCommand.class), any(), eq(true), any());
  }

  @Test
  void searchRepairErrorIsReturnedWithoutRetry() {
    searchReturns(false, vectorNotIndexed());
    indexCommandsReturn(ok());
    when(runner.runTableCommand(
            anyString(), anyString(), isA(CreateIndexCommand.class), any(), anyBoolean(), any()))
        .thenReturn(Uni.createFrom().item(failingWithCode("UNKNOWN_INDEX_COLUMN")));

    ToolResponse response = await(service.search(null, null, "hello", 5, null));

    assertThat(errorCode(response)).isEqualTo("UNKNOWN_INDEX_COLUMN");
    verify(runner, never())
        .runTableCommand(
            anyString(),
            anyString(),
            isA(CreateTextIndexCommand.class),
            any(),
            anyBoolean(),
            any());
    verify(runner, never())
        .runTableCommand(anyString(), anyString(), isA(FindCommand.class), any(), eq(true), any());
  }

  @Test
  void searchRetryFailureIsReturnedWithoutSecondRepair() {
    searchReturns(false, vectorNotIndexed());
    searchReturns(true, vectorNotIndexed());
    indexCommandsReturn(ok());

    ToolResponse response = await(service.search(null, null, "hello", 5, null));

    assertThat(errorCode(response)).isEqualTo("CANNOT_VECTOR_SORT_NON_INDEXED_VECTOR_COLUMNS");
    verify(runner, times(1))
        .runTableCommand(
            anyString(),
            anyString(),
            isA(CreateVectorIndexCommand.class),
            any(),
            anyBoolean(),
            any());
    verify(runner, times(2))
        .runTableCommand(
            anyString(), anyString(), isA(FindCommand.class), any(), anyBoolean(), any());
  }

  private static CommandResult page(String nextPageState, String... ids) throws Exception {
    List<JsonNode> docs = new java.util.ArrayList<>();
    for (String id : ids) {
      docs.add(MAPPER.readTree("{\"memory_id\":\"" + id + "\",\"namespace\":\"default\"}"));
    }
    return new CommandResult(new ResponseData.MultiResponseData(docs, nextPageState), null, null);
  }

  private static List<String> memoryIds(ToolResponse response) {
    assertThat(response.isError()).as("%s", response.structuredContent()).isFalse();
    List<String> ids = new java.util.ArrayList<>();
    MAPPER
        .<JsonNode>valueToTree(response.structuredContent())
        .get("memories")
        .forEach(m -> ids.add(m.get("memory_id").asText()));
    return ids;
  }

  /** Serves pages keyed by the request's page state: none, then "p1", then "p2". */
  private void listPagesReturn(CommandResult first, CommandResult second, CommandResult third) {
    when(runner.runTableCommand(
            anyString(), anyString(), isA(FindCommand.class), any(), anyBoolean(), any()))
        .thenAnswer(
            invocation -> {
              FindCommand find = invocation.getArgument(2);
              String pageState = find.options() == null ? null : find.options().pageState();
              CommandResult result =
                  pageState == null ? first : "p1".equals(pageState) ? second : third;
              return Uni.createFrom().item(result);
            });
  }

  @Test
  void listFollowsPagesUntilTheLimit() throws Exception {
    listPagesReturn(page("p1", "m1", "m2"), page("p2", "m3", "m4"), page(null, "m5"));

    ToolResponse response = await(service.list(null, null, 3));

    assertThat(memoryIds(response)).containsExactly("m1", "m2", "m3");
    var commands = org.mockito.ArgumentCaptor.forClass(CollectionCommand.class);
    verify(runner, times(2))
        .runTableCommand(anyString(), anyString(), commands.capture(), any(), anyBoolean(), any());
    FindCommand first = (FindCommand) commands.getAllValues().get(0);
    FindCommand second = (FindCommand) commands.getAllValues().get(1);
    assertThat(first.options().limit()).isEqualTo(3);
    assertThat(second.options().pageState()).isEqualTo("p1");
    assertThat(second.options().limit()).isEqualTo(3);
  }

  @Test
  void listReadsEveryPageWhenTheLimitIsNotReached() throws Exception {
    listPagesReturn(page("p1", "m1", "m2"), page("p2", "m3", "m4"), page(null, "m5"));

    ToolResponse response = await(service.list(null, null, 10));

    assertThat(memoryIds(response)).containsExactly("m1", "m2", "m3", "m4", "m5");
    verify(runner, times(3))
        .runTableCommand(
            anyString(), anyString(), isA(FindCommand.class), any(), anyBoolean(), any());
  }

  @Test
  void listSkipsEmptyMiddlePageAndCanBeResubscribed() throws Exception {
    listPagesReturn(page("p1", "m1"), page("p2"), page(null, "m2"));

    Uni<ToolResponse> uni = service.list(null, null, 5);
    assertThat(memoryIds(await(uni))).containsExactly("m1", "m2");
    assertThat(memoryIds(await(uni))).containsExactly("m1", "m2");
  }

  @Test
  void listFailsWhenTableDropsOnContinuationPage() throws Exception {
    listPagesReturn(page("p1", "m1"), tableMissing(), tableMissing());

    ToolResponse response = await(service.list(null, null, 5));

    assertThat(errorCode(response)).isEqualTo("UNEXPECTED_SERVER_ERROR");
  }

  @Test
  void listFailsWhenPageStateRepeats() throws Exception {
    listPagesReturn(page("p1", "m1"), page("p1"), page("p1"));

    ToolResponse response = await(service.list(null, null, 5));

    assertThat(errorCode(response)).isEqualTo("UNEXPECTED_SERVER_ERROR");
  }

  @Test
  void listStopsWhenThereIsNoNextPage() throws Exception {
    listPagesReturn(page(null, "m1", "m2"), page(null, "never"), page(null, "never"));

    ToolResponse response = await(service.list(null, null, 10));

    assertThat(memoryIds(response)).containsExactly("m1", "m2");
    verify(runner, times(1))
        .runTableCommand(
            anyString(), anyString(), isA(FindCommand.class), any(), anyBoolean(), any());
  }

  @Test
  void listPageErrorIsReturned() throws Exception {
    var denied =
        failing(
            APISecurityException.Code.UNAUTHORIZED_ACCESS.get(
                "keyspace", KS, "table", "agent_memory"));
    listPagesReturn(page("p1", "m1"), denied, denied);

    ToolResponse response = await(service.list(null, null, 10));

    assertThat(errorCode(response)).isEqualTo("UNAUTHORIZED_ACCESS");
  }

  @Test
  void runnerFailurePropagates() {
    when(runner.runTableCommand(anyString(), anyString(), any(), any(), anyBoolean(), any()))
        .thenReturn(Uni.createFrom().failure(new IllegalStateException("scope")));

    var failure =
        service
            .store(null, null, "hello", null)
            .subscribe()
            .withSubscriber(io.smallrye.mutiny.helpers.test.UniAssertSubscriber.create());

    failure.awaitFailure().assertFailedWith(IllegalStateException.class, "scope");
  }
}
