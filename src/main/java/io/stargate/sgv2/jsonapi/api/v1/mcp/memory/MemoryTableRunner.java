package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CollectionCommand;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.KeyspaceCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateKeyspaceCommand;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpResource;
import io.stargate.sgv2.jsonapi.config.DatabaseType;
import io.stargate.sgv2.jsonapi.config.McpMemoryConfig;
import io.stargate.sgv2.jsonapi.config.OperationsConfig;
import io.stargate.sgv2.jsonapi.config.feature.ApiFeature;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.List;
import java.util.Optional;

/**
 * Runs commands on a server-managed memory table described by a {@link MemoryTableSpec}. Only
 * {@link #write} runs setup: when the command fails because the table (or, for a spec that {@link
 * MemoryTableSpec#createsKeyspace() creates its keyspace}, the keyspace) does not exist, it creates
 * what is missing and retries the command once. {@link #read} and {@link #search} never run setup;
 * a missing table or keyspace means there are no memories, except that a framework table reports a
 * disabled memory feature (see {@link #missing}). {@link #search} also repairs a missing vector
 * index. A write on a framework table reports a disabled memory feature before any setup.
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
  private static final String FEATURE_NOT_ENABLED =
      SchemaException.Code.MCP_MEMORY_FEATURE_NOT_ENABLED.name();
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
              Optional<ToolResponse> featureOff = frameworkFeatureOff(spec);
              if (featureOff.isPresent()) {
                return Uni.createFrom().item(MemoryOutcome.<CommandResult>failed(featureOff.get()));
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
   * Runs a read; the item is empty when the table (or a creatable keyspace) does not exist, unless
   * {@link #missing} reports the disabled feature instead.
   */
  public Uni<MemoryOutcome<Optional<CommandResult>>> read(
      String keyspace, MemoryTableSpec spec, ObjectNode command) {
    return tableCommand(keyspace, spec, command, false)
        .map(
            result ->
                isMissing(spec, result)
                    ? missing(spec)
                    : classify(keyspace, spec, result).map(Optional::of));
  }

  /**
   * Runs a search. When the table exists but its vector index does not, for example because an
   * earlier setup stopped part way, it creates the missing indexes and retries the search once. The
   * table itself is never created here.
   */
  public Uni<MemoryOutcome<Optional<CommandResult>>> search(
      String keyspace, MemoryTableSpec spec, ObjectNode command) {
    return tableCommand(keyspace, spec, command, false)
        .flatMap(
            first -> {
              if (isMissing(spec, first)) {
                return Uni.createFrom().item(missing(spec));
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

  /**
   * The outcome of a read on a missing table: no memories. The feature check runs only after the
   * keyspace and table are resolved, so a read on a missing one never meets it. For a framework
   * table (one whose spec creates its keyspace), a disabled feature is reported here instead, with
   * the same error a command would return. {@code agent_memory} reads keep their empty result.
   */
  private MemoryOutcome<Optional<CommandResult>> missing(MemoryTableSpec spec) {
    return frameworkFeatureOff(spec)
        .map(MemoryOutcome::<Optional<CommandResult>>failed)
        .orElseGet(() -> MemoryOutcome.ok(Optional.empty()));
  }

  /**
   * The disabled-feature error for a framework table (one whose spec creates its keyspace), or
   * empty. A command on a missing keyspace or table never reaches the feature check, so without
   * this a write would report the Astra keyspace advice or the missing configuration instead.
   * {@code agent_memory} is not checked here: its setup commands report the feature themselves.
   */
  private Optional<ToolResponse> frameworkFeatureOff(MemoryTableSpec spec) {
    if (spec.createsKeyspace() && !runner.isFeatureEnabled(FEATURE)) {
      return Optional.of(MemoryResults.error(McpResource.featureNotEnabled(FEATURE)));
    }
    return Optional.empty();
  }

  /** Runs a command on the memory table; a database denial also challenges the HTTP request. */
  private Uni<CommandResult> tableCommand(
      String keyspace, MemoryTableSpec spec, ObjectNode command, boolean forceSchemaRefresh) {
    return runner
        .runTableCommand(
            keyspace, spec.table(), collectionCommand(command), FEATURE, forceSchemaRefresh)
        .invoke(runner::challengeIfUnauthorized);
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
                  "keyspace", keyspace, "table", spec.table(), "detail", first.message())));
    }
    return MemoryOutcome.failed(MemoryResults.error(result));
  }

  /**
   * Creates the keyspace when it is missing and the spec may create it, then the table, then its
   * indexes. The item is the tool response that ends the operation, or empty when setup succeeded.
   */
  private Uni<Optional<ToolResponse>> setup(
      String keyspace, MemoryTableSpec spec, boolean keyspaceMissing) {
    Optional<String> provider = config.vectorize().provider();
    Optional<String> model = config.vectorize().modelName();
    Optional<Integer> dimension = config.vectorize().dimension();
    if (provider.isEmpty() || model.isEmpty() || dimension.isEmpty()) {
      return Uni.createFrom()
          .item(
              Optional.of(
                  MemoryResults.error(
                      SchemaException.Code.MCP_MEMORY_NOT_CONFIGURED.get("table", spec.table()))));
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
                                    .create(provider.get(), model.get(), dimension.get())),
                            FEATURE)
                        .invoke(runner::challengeIfUnauthorized)
                        .map(result -> setupFailure(keyspace, spec, result)))
        .flatMap(
            failure ->
                failure.isPresent()
                    ? Uni.createFrom().item(failure)
                    : createIndexes(keyspace, spec));
  }

  /**
   * Creates a missing keyspace. On Astra the Data API does not create keyspaces, so it asks for the
   * keyspace to be created there instead of sending the command.
   */
  private Uni<Optional<ToolResponse>> createKeyspace(String keyspace) {
    if (operations.databaseConfig().type() == DatabaseType.ASTRA) {
      return Uni.createFrom()
          .item(
              Optional.of(
                  keyspaceMissing(keyspace, "The Data API does not create keyspaces on Astra.")));
    }
    return runner
        .runDatabaseCommand(new CreateKeyspaceCommand(keyspace, null), FEATURE)
        .invoke(runner::challengeIfUnauthorized)
        .map(
            result -> {
              if (result.errors().isEmpty()) {
                return Optional.<ToolResponse>empty();
              }
              // The feature check runs after the keyspace lookup, so with the feature off this is
              // the first command that reports it. Say that, not that the keyspace is missing.
              if (FEATURE_NOT_ENABLED.equals(MemoryResults.firstErrorCode(result).orElse(null))) {
                return Optional.of(MemoryResults.error(result));
              }
              return Optional.of(keyspaceMissing(keyspace, result.errors().get(0).message()));
            });
  }

  private static ToolResponse keyspaceMissing(String keyspace, String detail) {
    return MemoryResults.error(
        SchemaException.Code.MCP_MEMORY_KEYSPACE_MISSING.get(
            "keyspace", keyspace, "detail", detail));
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
