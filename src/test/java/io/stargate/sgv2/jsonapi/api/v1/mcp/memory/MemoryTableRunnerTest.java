package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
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
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CollectionCommand;
import io.stargate.sgv2.jsonapi.api.model.command.CommandError;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.GeneralCommand;
import io.stargate.sgv2.jsonapi.api.model.command.KeyspaceCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateIndexCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateKeyspaceCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateTableCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateTextIndexCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateVectorIndexCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.FindCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.InsertOneCommand;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpResource;
import io.stargate.sgv2.jsonapi.config.DatabaseType;
import io.stargate.sgv2.jsonapi.config.McpMemoryConfig;
import io.stargate.sgv2.jsonapi.config.OperationsConfig;
import io.stargate.sgv2.jsonapi.config.feature.ApiFeature;
import jakarta.ws.rs.core.Response;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

class MemoryTableRunnerTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String KS = "mcp_test";
  private static final String TABLE = "framework_memory";

  /** A table spec that may create its keyspace; the commands are the agent-memory ones. */
  private static final MemoryTableSpec SPEC =
      new MemoryTableSpec(
          TABLE,
          (provider, model, dimension) -> {
            ObjectNode command = MemoryCommands.createTable(provider, model, dimension);
            ((ObjectNode) command.get("createTable")).put("name", TABLE);
            return command;
          },
          MemoryCommands.createIndexes(),
          Set.of("createTextIndex"),
          true);

  private McpResource runner;
  private McpMemoryConfig.Vectorize vectorize;
  private OperationsConfig.DatabaseConfig databaseConfig;
  private MemoryTableRunner tables;

  @BeforeEach
  void setUp() {
    runner = mock(McpResource.class);
    McpMemoryConfig config = mock(McpMemoryConfig.class);
    vectorize = mock(McpMemoryConfig.Vectorize.class);
    when(config.vectorize()).thenReturn(vectorize);
    when(vectorize.provider()).thenReturn(Optional.of("openai"));
    when(vectorize.modelName()).thenReturn(Optional.of("text-embedding-3-small"));
    when(vectorize.dimension()).thenReturn(Optional.of(1536));
    OperationsConfig operations = mock(OperationsConfig.class);
    databaseConfig = mock(OperationsConfig.DatabaseConfig.class);
    when(operations.databaseConfig()).thenReturn(databaseConfig);
    when(databaseConfig.type()).thenReturn(DatabaseType.CASSANDRA);
    when(runner.isFeatureEnabled(ApiFeature.MCP_MEMORY)).thenReturn(true);
    tables = new MemoryTableRunner(runner, config, operations, MAPPER);
  }

  private static ObjectNode insert() {
    return MemoryCommands.insert("default", UUID.randomUUID(), "text", null, Instant.now());
  }

  private static ObjectNode list() {
    return MemoryCommands.list("default", 5);
  }

  private static ObjectNode search() {
    return MemoryCommands.search("default", "query", 5, null);
  }

  private static CommandResult ok() {
    return new CommandResult(null, null, null);
  }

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

  private static CommandResult tableMissing() {
    return failingWithCode("UNKNOWN_COLLECTION_OR_TABLE");
  }

  private static CommandResult keyspaceMissing() {
    return failingWithCode("UNKNOWN_KEYSPACE");
  }

  private void tableCommandReturns(
      Class<? extends CollectionCommand> type, boolean force, CommandResult r) {
    when(runner.runTableCommand(anyString(), anyString(), isA(type), any(), eq(force)))
        .thenReturn(Uni.createFrom().item(r));
  }

  private void indexCommandsReturn(CommandResult result) {
    for (Class<? extends CollectionCommand> type :
        List.of(
            CreateVectorIndexCommand.class,
            CreateIndexCommand.class,
            CreateTextIndexCommand.class)) {
      when(runner.runTableCommand(anyString(), anyString(), isA(type), any(), anyBoolean()))
          .thenReturn(Uni.createFrom().item(result));
    }
  }

  private void keyspaceCommandsReturn(CommandResult result) {
    when(runner.runKeyspaceCommand(anyString(), any(KeyspaceCommand.class), any()))
        .thenReturn(Uni.createFrom().item(result));
  }

  private void databaseCommandsReturn(CommandResult result) {
    when(runner.runDatabaseCommand(any(GeneralCommand.class), any()))
        .thenReturn(Uni.createFrom().item(result));
  }

  private static String errorCode(ToolResponse response) {
    assertThat(response.isError()).isTrue();
    JsonNode tree = MAPPER.valueToTree(response.structuredContent());
    return tree.at("/errors/0/errorCode").asText();
  }

  private static String errorMessage(ToolResponse response) {
    return MAPPER.valueToTree(response.structuredContent()).at("/errors/0/message").asText();
  }

  @Test
  void writeCreatesTableThenIndexesThenRetriesOnce() {
    tableCommandReturns(InsertOneCommand.class, false, tableMissing());
    tableCommandReturns(InsertOneCommand.class, true, ok());
    keyspaceCommandsReturn(ok());
    indexCommandsReturn(ok());

    MemoryOutcome<CommandResult> outcome = tables.write(KS, SPEC, insert()).await().indefinitely();

    assertThat(outcome.isFailed()).isFalse();
    InOrder order = inOrder(runner);
    order
        .verify(runner)
        .runTableCommand(
            eq(KS), eq(TABLE), isA(InsertOneCommand.class), eq(ApiFeature.MCP_MEMORY), eq(false));
    order
        .verify(runner)
        .runKeyspaceCommand(eq(KS), isA(CreateTableCommand.class), eq(ApiFeature.MCP_MEMORY));
    order
        .verify(runner)
        .runTableCommand(eq(KS), eq(TABLE), isA(CreateVectorIndexCommand.class), any(), eq(true));
    order
        .verify(runner)
        .runTableCommand(eq(KS), eq(TABLE), isA(CreateIndexCommand.class), any(), eq(true));
    order
        .verify(runner)
        .runTableCommand(eq(KS), eq(TABLE), isA(CreateTextIndexCommand.class), any(), eq(true));
    order
        .verify(runner)
        .runTableCommand(eq(KS), eq(TABLE), isA(InsertOneCommand.class), any(), eq(true));
    verify(runner, never()).runDatabaseCommand(any(), any());
  }

  @Test
  void writeOnMissingKeyspaceCreatesKeyspaceFirst() {
    tableCommandReturns(InsertOneCommand.class, false, keyspaceMissing());
    tableCommandReturns(InsertOneCommand.class, true, ok());
    databaseCommandsReturn(ok());
    keyspaceCommandsReturn(ok());
    indexCommandsReturn(ok());

    MemoryOutcome<CommandResult> outcome = tables.write(KS, SPEC, insert()).await().indefinitely();

    assertThat(outcome.isFailed()).isFalse();
    InOrder order = inOrder(runner);
    order
        .verify(runner)
        .runDatabaseCommand(isA(CreateKeyspaceCommand.class), eq(ApiFeature.MCP_MEMORY));
    order
        .verify(runner)
        .runKeyspaceCommand(eq(KS), isA(CreateTableCommand.class), eq(ApiFeature.MCP_MEMORY));
    order
        .verify(runner)
        .runTableCommand(eq(KS), eq(TABLE), isA(InsertOneCommand.class), any(), eq(true));
  }

  @Test
  void writeOnAstraReturnsKeyspaceMissingWithoutCreateKeyspace() {
    when(databaseConfig.type()).thenReturn(DatabaseType.ASTRA);
    tableCommandReturns(InsertOneCommand.class, false, keyspaceMissing());

    MemoryOutcome<CommandResult> outcome = tables.write(KS, SPEC, insert()).await().indefinitely();

    assertThat(outcome.isFailed()).isTrue();
    assertThat(errorCode(outcome.failure())).isEqualTo("MCP_MEMORY_KEYSPACE_MISSING");
    assertThat(errorMessage(outcome.failure())).contains(KS).contains("Astra");
    verify(runner, never()).runDatabaseCommand(any(), any());
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
  }

  @Test
  void refusedCreateKeyspaceReturnsKeyspaceMissingWithDetail() {
    tableCommandReturns(InsertOneCommand.class, false, keyspaceMissing());
    databaseCommandsReturn(failingWithCode("UNAUTHORIZED_ACCESS"));

    MemoryOutcome<CommandResult> outcome = tables.write(KS, SPEC, insert()).await().indefinitely();

    assertThat(errorCode(outcome.failure())).isEqualTo("MCP_MEMORY_KEYSPACE_MISSING");
    assertThat(errorMessage(outcome.failure()))
        .contains(KS)
        .contains("message of UNAUTHORIZED_ACCESS");
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
  }

  /**
   * The feature check runs after the keyspace is resolved, so with the feature off the first error
   * a write on a missing keyspace meets is the keyspace creation's. It is reported as is.
   */
  @Test
  void createKeyspaceWithFeatureOffReturnsFeatureNotEnabled() {
    tableCommandReturns(InsertOneCommand.class, false, keyspaceMissing());
    databaseCommandsReturn(failingWithCode("MCP_MEMORY_FEATURE_NOT_ENABLED"));

    MemoryOutcome<CommandResult> outcome = tables.write(KS, SPEC, insert()).await().indefinitely();

    assertThat(errorCode(outcome.failure())).isEqualTo("MCP_MEMORY_FEATURE_NOT_ENABLED");
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
  }

  /** A failure other than a refusal, such as a timeout, is not a reason to create the keyspace. */
  @Test
  void otherCreateKeyspaceErrorPassesThroughUnchanged() {
    tableCommandReturns(InsertOneCommand.class, false, keyspaceMissing());
    databaseCommandsReturn(failingWithCode("TIMEOUT_WRITING_DATA"));

    MemoryOutcome<CommandResult> outcome = tables.write(KS, SPEC, insert()).await().indefinitely();

    assertThat(errorCode(outcome.failure())).isEqualTo("TIMEOUT_WRITING_DATA");
    assertThat(errorMessage(outcome.failure())).isEqualTo("message of TIMEOUT_WRITING_DATA");
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
  }

  /**
   * The feature check runs after the keyspace and table are resolved, so a write on a missing one
   * would otherwise meet the Astra or configuration error first. A framework write reports the
   * disabled feature before any setup.
   */
  @Test
  void frameworkWriteOnAstraWithFeatureOffIsFeatureNotEnabled() {
    when(databaseConfig.type()).thenReturn(DatabaseType.ASTRA);
    when(runner.isFeatureEnabled(ApiFeature.MCP_MEMORY)).thenReturn(false);
    tableCommandReturns(InsertOneCommand.class, false, keyspaceMissing());

    MemoryOutcome<CommandResult> outcome = tables.write(KS, SPEC, insert()).await().indefinitely();

    assertThat(errorCode(outcome.failure())).isEqualTo("MCP_MEMORY_FEATURE_NOT_ENABLED");
    assertThat(errorMessage(outcome.failure()))
        .isEqualTo(McpResource.featureNotEnabled(ApiFeature.MCP_MEMORY).body);
    verify(runner, never()).runDatabaseCommand(any(), any());
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
  }

  @Test
  void frameworkWriteWithoutVectorizeAndFeatureOffIsFeatureNotEnabled() {
    when(vectorize.provider()).thenReturn(Optional.empty());
    when(runner.isFeatureEnabled(ApiFeature.MCP_MEMORY)).thenReturn(false);
    for (CommandResult missing : List.of(keyspaceMissing(), tableMissing())) {
      tableCommandReturns(InsertOneCommand.class, false, missing);

      MemoryOutcome<CommandResult> outcome =
          tables.write(KS, SPEC, insert()).await().indefinitely();

      assertThat(errorCode(outcome.failure())).isEqualTo("MCP_MEMORY_FEATURE_NOT_ENABLED");
      assertThat(errorMessage(outcome.failure()))
          .isEqualTo(McpResource.featureNotEnabled(ApiFeature.MCP_MEMORY).body);
    }
    verify(runner, never()).runDatabaseCommand(any(), any());
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
  }

  /** {@code agent_memory} keeps its setup: the table creation is what reports the feature. */
  @Test
  void agentMemoryWriteWithFeatureOffStillRunsItsSetup() {
    when(runner.isFeatureEnabled(ApiFeature.MCP_MEMORY)).thenReturn(false);
    tableCommandReturns(InsertOneCommand.class, false, tableMissing());
    keyspaceCommandsReturn(failingWithCode("MCP_MEMORY_FEATURE_NOT_ENABLED"));

    MemoryOutcome<CommandResult> outcome =
        tables.write(KS, MemoryCommands.AGENT_MEMORY, insert()).await().indefinitely();

    assertThat(errorCode(outcome.failure())).isEqualTo("MCP_MEMORY_FEATURE_NOT_ENABLED");
    verify(runner, never()).isFeatureEnabled(any());
    verify(runner)
        .runKeyspaceCommand(eq(KS), isA(CreateTableCommand.class), eq(ApiFeature.MCP_MEMORY));
  }

  @Test
  void specWithoutCreatesKeyspaceNeverCreatesOne() {
    tableCommandReturns(InsertOneCommand.class, false, keyspaceMissing());

    MemoryOutcome<CommandResult> write =
        tables.write(KS, MemoryCommands.AGENT_MEMORY, insert()).await().indefinitely();
    MemoryOutcome<Optional<CommandResult>> read =
        tables.read(KS, MemoryCommands.AGENT_MEMORY, insert()).await().indefinitely();

    assertThat(errorCode(write.failure())).isEqualTo("UNKNOWN_KEYSPACE");
    assertThat(errorCode(read.failure())).isEqualTo("UNKNOWN_KEYSPACE");
    verify(runner, never()).runDatabaseCommand(any(), any());
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
  }

  @Test
  void readOnMissingKeyspaceOrTableIsEmptyWithoutDdl() {
    for (CommandResult missing : List.of(keyspaceMissing(), tableMissing())) {
      when(runner.runTableCommand(
              anyString(), anyString(), isA(FindCommand.class), any(), anyBoolean()))
          .thenReturn(Uni.createFrom().item(missing));

      MemoryOutcome<Optional<CommandResult>> read =
          tables.read(KS, SPEC, list()).await().indefinitely();
      MemoryOutcome<Optional<CommandResult>> found =
          tables.search(KS, SPEC, search()).await().indefinitely();

      assertThat(read.isFailed()).isFalse();
      assertThat(read.value()).isEmpty();
      assertThat(found.isFailed()).isFalse();
      assertThat(found.value()).isEmpty();
    }
    verify(runner, never()).runDatabaseCommand(any(), any());
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
    verify(runner, never())
        .runTableCommand(
            anyString(), anyString(), isA(CreateVectorIndexCommand.class), any(), anyBoolean());
  }

  private void findCommandsReturn(CommandResult result) {
    when(runner.runTableCommand(
            anyString(), anyString(), isA(FindCommand.class), any(), anyBoolean()))
        .thenReturn(Uni.createFrom().item(result));
  }

  /**
   * The feature check runs after the keyspace and table are resolved, so a read on a missing one
   * never reaches it. For a framework table, whose keyspace the runner may create, the runner
   * reports the disabled feature itself.
   */
  @Test
  void frameworkReadOnMissingTableWithFeatureOffIsFeatureNotEnabled() {
    when(runner.isFeatureEnabled(ApiFeature.MCP_MEMORY)).thenReturn(false);
    for (CommandResult missing : List.of(keyspaceMissing(), tableMissing())) {
      findCommandsReturn(missing);

      MemoryOutcome<Optional<CommandResult>> read =
          tables.read(KS, SPEC, list()).await().indefinitely();
      MemoryOutcome<Optional<CommandResult>> found =
          tables.search(KS, SPEC, search()).await().indefinitely();

      for (MemoryOutcome<Optional<CommandResult>> outcome : List.of(read, found)) {
        assertThat(outcome.isFailed()).isTrue();
        assertThat(errorCode(outcome.failure())).isEqualTo("MCP_MEMORY_FEATURE_NOT_ENABLED");
        assertThat(errorMessage(outcome.failure()))
            .isEqualTo(McpResource.featureNotEnabled(ApiFeature.MCP_MEMORY).body);
      }
    }
    verify(runner, never()).runDatabaseCommand(any(), any());
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
    verify(runner, never())
        .runTableCommand(
            anyString(), anyString(), isA(CreateVectorIndexCommand.class), any(), anyBoolean());
  }

  @Test
  void frameworkReadOnMissingTableWithFeatureOnIsEmpty() {
    findCommandsReturn(tableMissing());

    MemoryOutcome<Optional<CommandResult>> read =
        tables.read(KS, SPEC, list()).await().indefinitely();
    MemoryOutcome<Optional<CommandResult>> found =
        tables.search(KS, SPEC, search()).await().indefinitely();

    assertThat(read.isFailed()).isFalse();
    assertThat(read.value()).isEmpty();
    assertThat(found.isFailed()).isFalse();
    assertThat(found.value()).isEmpty();
    verify(runner, times(2)).isFeatureEnabled(ApiFeature.MCP_MEMORY);
  }

  @Test
  void agentMemoryReadOnMissingTableWithFeatureOffIsStillEmpty() {
    when(runner.isFeatureEnabled(ApiFeature.MCP_MEMORY)).thenReturn(false);
    findCommandsReturn(tableMissing());

    MemoryOutcome<Optional<CommandResult>> read =
        tables.read(KS, MemoryCommands.AGENT_MEMORY, list()).await().indefinitely();
    MemoryOutcome<Optional<CommandResult>> found =
        tables.search(KS, MemoryCommands.AGENT_MEMORY, search()).await().indefinitely();

    assertThat(read.isFailed()).isFalse();
    assertThat(read.value()).isEmpty();
    assertThat(found.isFailed()).isFalse();
    assertThat(found.value()).isEmpty();
    verify(runner, never()).isFeatureEnabled(any());
  }

  @Test
  void searchRepairsMissingVectorIndexOnce() {
    when(runner.runTableCommand(anyString(), anyString(), isA(FindCommand.class), any(), eq(false)))
        .thenReturn(
            Uni.createFrom()
                .item(failingWithCode("CANNOT_VECTOR_SORT_NON_INDEXED_VECTOR_COLUMNS")));
    when(runner.runTableCommand(anyString(), anyString(), isA(FindCommand.class), any(), eq(true)))
        .thenReturn(Uni.createFrom().item(ok()));
    indexCommandsReturn(ok());

    MemoryOutcome<Optional<CommandResult>> outcome =
        tables.search(KS, SPEC, search()).await().indefinitely();

    assertThat(outcome.isFailed()).isFalse();
    assertThat(outcome.value()).isPresent();
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
    verify(runner)
        .runTableCommand(eq(KS), eq(TABLE), isA(CreateVectorIndexCommand.class), any(), eq(true));
    verify(runner, times(1))
        .runTableCommand(eq(KS), eq(TABLE), isA(FindCommand.class), any(), eq(true));
  }

  @Test
  void optionalIndexFailureIsNotFatal() {
    tableCommandReturns(InsertOneCommand.class, false, tableMissing());
    tableCommandReturns(InsertOneCommand.class, true, ok());
    keyspaceCommandsReturn(ok());
    tableCommandReturns(CreateVectorIndexCommand.class, true, ok());
    tableCommandReturns(CreateIndexCommand.class, true, ok());
    tableCommandReturns(CreateTextIndexCommand.class, true, failingWithCode("LEXICAL_NOT_ENABLED"));

    MemoryOutcome<CommandResult> outcome = tables.write(KS, SPEC, insert()).await().indefinitely();

    assertThat(outcome.isFailed()).isFalse();
    verify(runner, times(1))
        .runTableCommand(eq(KS), eq(TABLE), isA(InsertOneCommand.class), any(), eq(true));
  }

  @Test
  void deniedTableCreationIsSetupNotAllowed() {
    tableCommandReturns(InsertOneCommand.class, false, tableMissing());
    keyspaceCommandsReturn(failingWithCode("UNAUTHORIZED_ACCESS"));

    MemoryOutcome<CommandResult> outcome = tables.write(KS, SPEC, insert()).await().indefinitely();

    assertThat(errorCode(outcome.failure())).isEqualTo("MCP_MEMORY_SETUP_NOT_ALLOWED");
    assertThat(errorMessage(outcome.failure())).contains(KS + "." + TABLE);
  }

  @Test
  void missingVectorizeSettingsIsNotConfigured() {
    when(vectorize.provider()).thenReturn(Optional.empty());
    tableCommandReturns(InsertOneCommand.class, false, keyspaceMissing());

    MemoryOutcome<CommandResult> outcome = tables.write(KS, SPEC, insert()).await().indefinitely();

    assertThat(errorCode(outcome.failure())).isEqualTo("MCP_MEMORY_NOT_CONFIGURED");
    assertThat(errorMessage(outcome.failure())).contains(TABLE);
    verify(runner, never()).runDatabaseCommand(any(), any());
    verify(runner, never()).runKeyspaceCommand(anyString(), any(), any());
  }

  @Test
  void everyCommandIsChallenged() {
    tableCommandReturns(InsertOneCommand.class, false, keyspaceMissing());
    tableCommandReturns(InsertOneCommand.class, true, ok());
    databaseCommandsReturn(ok());
    keyspaceCommandsReturn(ok());
    indexCommandsReturn(ok());

    tables.write(KS, SPEC, insert()).await().indefinitely();

    // insert, createKeyspace, createTable, three indexes, retried insert
    verify(runner, times(7)).challengeIfUnauthorized(any(CommandResult.class));
  }

  @Test
  void failedUniIsNotRecovered() {
    IllegalStateException failure = new IllegalStateException("insufficient scope");
    when(runner.runTableCommand(
            anyString(), anyString(), any(CollectionCommand.class), any(), anyBoolean()))
        .thenReturn(Uni.createFrom().failure(failure));

    assertThatThrownBy(() -> tables.write(KS, SPEC, insert()).await().indefinitely())
        .isSameAs(failure);
    assertThatThrownBy(() -> tables.read(KS, SPEC, list()).await().indefinitely())
        .isSameAs(failure);
    assertThatThrownBy(() -> tables.search(KS, SPEC, search()).await().indefinitely())
        .isSameAs(failure);

    // The same holds when the failing command is the keyspace creation.
    tableCommandReturns(InsertOneCommand.class, false, keyspaceMissing());
    when(runner.runDatabaseCommand(any(GeneralCommand.class), any()))
        .thenReturn(Uni.createFrom().failure(failure));
    assertThatThrownBy(() -> tables.write(KS, SPEC, insert()).await().indefinitely())
        .isSameAs(failure);
  }
}
