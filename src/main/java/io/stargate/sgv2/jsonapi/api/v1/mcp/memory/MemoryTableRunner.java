package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.quarkiverse.mcp.server.ToolResponse;
import io.quarkus.runtime.Startup;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CollectionCommand;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.KeyspaceCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateKeyspaceCommand;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthScope;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpResource;
import io.stargate.sgv2.jsonapi.config.DatabaseType;
import io.stargate.sgv2.jsonapi.config.McpMemoryConfig;
import io.stargate.sgv2.jsonapi.config.OperationsConfig;
import io.stargate.sgv2.jsonapi.config.feature.ApiFeature;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
import io.stargate.sgv2.jsonapi.exception.ServerException;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.List;
import java.util.Optional;

/**
 * Runs commands on a server-managed memory table described by a {@link MemoryTableSpec}. Only
 * {@link #write} runs setup: when the command fails because the table (or, for a spec that {@link
 * MemoryTableSpec#createsKeyspace() creates its keyspace}, the keyspace) does not exist, it creates
 * what is missing and retries the command once. {@link #read}, {@link #runIfExists}, and {@link
 * #search} never run setup; a missing table or creatable keyspace returns an empty value. {@link
 * #search} also repairs a missing vector index after verifying the table has the spec's required
 * columns.
 *
 * <p>For a spec that does not create its keyspace, a missing-keyspace error is an ordinary error
 * and passes through unchanged.
 *
 * <p>Only {@link CommandResult#errors()} is inspected. A failed {@link Uni} from the command runner
 * (for example an OAuth scope failure) is never recovered, so it reaches the MCP transport as is.
 */
@ApplicationScoped
public class MemoryTableRunner {
  private static final ApiFeature FEATURE = ApiFeature.MCP_MEMORY;
  private static final String TABLE_MISSING = "UNKNOWN_COLLECTION_OR_TABLE";
  private static final String KEYSPACE_MISSING = "UNKNOWN_KEYSPACE";
  // Returned when the vector index is missing, for example after a setup that stopped part way.
  private static final String VECTOR_NOT_INDEXED = "CANNOT_VECTOR_SORT_NON_INDEXED_VECTOR_COLUMNS";
  private static final String UNAUTHORIZED = "UNAUTHORIZED_ACCESS";
  // Codes returned when the existing table lacks a column the memory commands use.
  private static final List<String> INCOMPATIBLE_CODES = List.of("UNKNOWN_TABLE_COLUMNS");

  private final McpResource runner;
  private final McpMemoryConfig config;
  private final OperationsConfig operations;
  private final ObjectMapper objectMapper;

  @Inject
  public MemoryTableRunner(
      McpResource runner,
      McpMemoryConfig config,
      OperationsConfig operations,
      ObjectMapper objectMapper) {
    this.runner = runner;
    this.config = config;
    this.operations = operations;
    this.objectMapper = objectMapper;
  }

  @Startup
  void validateConfig() {
    McpMemoryConfig.validate(config.vectorize());
  }

  /**
   * Checks authorization details and the {@code mcp-memory} feature flag before a tool validates
   * arguments or runs preliminary reads.
   */
  public Optional<ToolResponse> checkAccess(String keyspace, McpOAuthScope requiredScope) {
    return runner.checkToolAccess(keyspace, FEATURE, requiredScope).map(MemoryResults::error);
  }

  /** Runs a command, creating what is missing on first use and retrying once. */
  public Uni<MemoryOutcome<CommandResult>> write(
      String keyspace, MemoryTableSpec spec, ObjectNode command) {
    return tableCommand(keyspace, spec, command, false)
        .flatMap(
            first -> {
              boolean keyspaceMissing = spec.createsKeyspace() && isKeyspaceMissing(first);
              if (!keyspaceMissing && !isTableMissing(first)) {
                return Uni.createFrom().item(classify(keyspace, spec, first));
              }
              return setup(keyspace, spec, keyspaceMissing)
                  .flatMap(
                      failure ->
                          failure.isPresent()
                              ? Uni.createFrom()
                                  .item(MemoryOutcome.<CommandResult>failed(failure.get()))
                              : tableCommand(keyspace, spec, command, true)
                                  .map(retry -> classify(keyspace, spec, retry)));
            });
  }

  /**
   * Runs a read command; the item is empty when the table (or a creatable keyspace) does not exist.
   */
  public Uni<MemoryOutcome<Optional<CommandResult>>> read(
      String keyspace, MemoryTableSpec spec, ObjectNode command) {
    return executeIfExists(keyspace, spec, command);
  }

  /**
   * Runs a mutation command ({@code updateOne}, {@code deleteOne}) without creating a missing table
   * or keyspace; the item is empty when the table (or a creatable keyspace) does not exist.
   */
  public Uni<MemoryOutcome<Optional<CommandResult>>> runIfExists(
      String keyspace, MemoryTableSpec spec, ObjectNode command) {
    return executeIfExists(keyspace, spec, command);
  }

  private Uni<MemoryOutcome<Optional<CommandResult>>> executeIfExists(
      String keyspace, MemoryTableSpec spec, ObjectNode command) {
    return tableCommand(keyspace, spec, command, false)
        .map(
            result ->
                isMissing(spec, result)
                    ? MemoryOutcome.ok(Optional.empty())
                    : classify(keyspace, spec, result).map(Optional::of));
  }

  /**
   * Runs a search. When the table exists (with all required columns) but its vector index does not,
   * for example because an earlier setup stopped part way, it creates the missing indexes and
   * retries the search once. The table itself is never created here.
   */
  public Uni<MemoryOutcome<Optional<CommandResult>>> search(
      String keyspace, MemoryTableSpec spec, ObjectNode command) {
    return tableCommand(keyspace, spec, command, false)
        .flatMap(
            first -> {
              if (isMissing(spec, first)) {
                return Uni.createFrom().item(MemoryOutcome.ok(Optional.empty()));
              }
              if (!VECTOR_NOT_INDEXED.equals(MemoryResults.firstErrorCode(first).orElse(null))) {
                return Uni.createFrom().item(classify(keyspace, spec, first).map(Optional::of));
              }
              return createIndexes(keyspace, spec)
                  .flatMap(
                      failure ->
                          failure.isPresent()
                              ? Uni.createFrom()
                                  .item(
                                      MemoryOutcome.<Optional<CommandResult>>failed(failure.get()))
                              : tableCommand(keyspace, spec, command, true)
                                  .map(retry -> classify(keyspace, spec, retry).map(Optional::of)));
            });
  }

  /** Runs a command on the memory table. */
  private Uni<CommandResult> tableCommand(
      String keyspace, MemoryTableSpec spec, ObjectNode command, boolean forceSchemaRefresh) {
    return runner.runTableCommand(
        keyspace,
        spec.table(),
        collectionCommand(command),
        FEATURE,
        forceSchemaRefresh,
        spec.columns());
  }

  private MemoryOutcome<CommandResult> classify(
      String keyspace, MemoryTableSpec spec, CommandResult result) {
    if (result.errors().isEmpty()) {
      return MemoryOutcome.ok(result);
    }
    var first = result.errors().get(0);
    if (INCOMPATIBLE_CODES.contains(first.errorCode())) {
      return MemoryOutcome.failed(
          MemoryResults.error(
              SchemaException.Code.MCP_MEMORY_TABLE_INCOMPATIBLE.get(
                  "keyspace",
                  keyspace,
                  "table",
                  spec.table(),
                  "detail",
                  "The table does not have the expected MCP memory columns.")));
    }
    return MemoryOutcome.failed(MemoryResults.error(result));
  }

  /**
   * Creates the keyspace when it is missing and the spec may create it, then the table, then its
   * indexes. The item is the tool response that ends the operation, or empty when setup succeeded.
   */
  private Uni<Optional<ToolResponse>> setup(
      String keyspace, MemoryTableSpec spec, boolean keyspaceMissing) {
    McpMemoryConfig.Vectorize vectorize = config.vectorize();
    if (!McpMemoryConfig.isConfigured(vectorize)) {
      return Uni.createFrom()
          .item(
              Optional.of(
                  MemoryResults.error(
                      ServerException.Code.MCP_MEMORY_NOT_CONFIGURED.get("table", spec.table()))));
    }
    Uni<Optional<ToolResponse>> keyspaceStep =
        keyspaceMissing
            ? createKeyspace(keyspace)
            : Uni.createFrom().item(Optional.<ToolResponse>empty());
    return keyspaceStep
        .flatMap(
            failure ->
                failure.isPresent()
                    ? Uni.createFrom().item(failure)
                    : runner
                        .runKeyspaceCommand(
                            keyspace,
                            keyspaceCommand(
                                spec.createTable()
                                    .create(
                                        vectorize.provider().get(),
                                        vectorize.modelName().get(),
                                        vectorize.dimension().get())),
                            FEATURE)
                        .map(result -> setupFailure(keyspace, spec, result)))
        .flatMap(
            failure ->
                failure.isPresent()
                    ? Uni.createFrom().item(failure)
                    : createIndexes(keyspace, spec));
  }

  /**
   * Creates a missing keyspace. On Astra the Data API does not create keyspaces, so it asks for the
   * keyspace to be created there instead of sending the command. A refused creation gets non-Astra
   * guidance; any other error, such as a timeout or the disabled feature, is returned unchanged.
   */
  private Uni<Optional<ToolResponse>> createKeyspace(String keyspace) {
    if (operations.databaseConfig().type() == DatabaseType.ASTRA) {
      return Uni.createFrom()
          .item(
              Optional.of(
                  keyspaceMissing(
                      keyspace,
                      "The Data API does not create keyspaces on Astra. Create '"
                          + keyspace
                          + "' once in the Astra Portal, the DevOps API, or the Astra CLI, then"
                          + " repeat the call.")));
    }
    return runner
        .runDatabaseCommand(new CreateKeyspaceCommand(keyspace, null), FEATURE)
        .map(
            result -> {
              if (result.errors().isEmpty()) {
                return Optional.<ToolResponse>empty();
              }
              if (UNAUTHORIZED.equals(MemoryResults.firstErrorCode(result).orElse(null))) {
                return Optional.of(
                    keyspaceMissing(
                        keyspace,
                        "This token cannot create keyspaces. Repeat the call with a token that can"
                            + " create keyspaces, or create '"
                            + keyspace
                            + "' yourself and retry."));
              }
              return Optional.of(MemoryResults.error(result));
            });
  }

  private static ToolResponse keyspaceMissing(String keyspace, String action) {
    return MemoryResults.error(
        SchemaException.Code.MCP_MEMORY_KEYSPACE_MISSING.get(
            "keyspace", keyspace, "action", action));
  }

  /**
   * Creates the indexes in the order of {@link MemoryTableSpec#indexes()}, stopping at the first
   * failure. Every command uses {@code ifNotExists}, so indexes that already exist are kept. The
   * item is the tool response that ends the operation, or empty when the indexes exist.
   */
  private Uni<Optional<ToolResponse>> createIndexes(String keyspace, MemoryTableSpec spec) {
    Uni<Optional<ToolResponse>> chain = Uni.createFrom().item(Optional.empty());
    for (ObjectNode index : spec.indexes()) {
      // Any error creating an optional index, such as a database without the lexical feature, is
      // not fatal.
      boolean optional = spec.optionalIndexCommands().stream().anyMatch(index::has);
      chain =
          chain.flatMap(
              failure ->
                  failure.isPresent()
                      ? Uni.createFrom().item(failure)
                      : tableCommand(keyspace, spec, index, true)
                          .map(
                              result ->
                                  optional
                                      ? Optional.empty()
                                      : setupFailure(keyspace, spec, result)));
    }
    return chain;
  }

  private Optional<ToolResponse> setupFailure(
      String keyspace, MemoryTableSpec spec, CommandResult result) {
    if (result.errors().isEmpty()) {
      return Optional.empty();
    }
    if (UNAUTHORIZED.equals(MemoryResults.firstErrorCode(result).orElse(""))) {
      return Optional.of(
          MemoryResults.error(
              SchemaException.Code.MCP_MEMORY_SETUP_NOT_ALLOWED.get(
                  "keyspace", keyspace, "table", spec.table())));
    }
    return Optional.of(MemoryResults.error(result));
  }

  /** A read finds nothing when the table is missing, or the keyspace is and the spec creates it. */
  private static boolean isMissing(MemoryTableSpec spec, CommandResult result) {
    return isTableMissing(result) || (spec.createsKeyspace() && isKeyspaceMissing(result));
  }

  private static boolean isTableMissing(CommandResult result) {
    return TABLE_MISSING.equals(MemoryResults.firstErrorCode(result).orElse(null));
  }

  private static boolean isKeyspaceMissing(CommandResult result) {
    return KEYSPACE_MISSING.equals(MemoryResults.firstErrorCode(result).orElse(null));
  }

  private CollectionCommand collectionCommand(ObjectNode node) {
    try {
      return objectMapper.treeToValue(node, CollectionCommand.class);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Could not build memory command " + node, e);
    }
  }

  private KeyspaceCommand keyspaceCommand(ObjectNode node) {
    try {
      return objectMapper.treeToValue(node, KeyspaceCommand.class);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Could not build memory command " + node, e);
    }
  }
}
