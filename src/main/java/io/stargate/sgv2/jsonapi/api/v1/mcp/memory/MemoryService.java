package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.uuid.Generators;
import com.fasterxml.uuid.NoArgGenerator;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CollectionCommand;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.KeyspaceCommand;
import io.stargate.sgv2.jsonapi.api.model.command.ResponseData;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpResource;
import io.stargate.sgv2.jsonapi.config.McpMemoryConfig;
import io.stargate.sgv2.jsonapi.config.feature.ApiFeature;
import io.stargate.sgv2.jsonapi.exception.DocumentException;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Runs the agent-memory operations against the server-managed {@code agent_memory} table. Only
 * {@code store_memory} creates the table: when its insert fails because the table does not exist,
 * the service runs the setup commands once and retries the insert once. The other tools never run
 * setup; on a missing table, searches and lists return no memories, and updates and deletes report
 * the memory as not found. Updates and deletes read the row first, so they never upsert and an
 * unknown id is reported as not found.
 *
 * <p>Only {@link CommandResult#errors()} is inspected. A failed {@link Uni} from the command runner
 * (for example an OAuth scope failure) is never recovered, so it reaches the MCP transport as is.
 */
@ApplicationScoped
public class MemoryService {
  private static final NoArgGenerator UUID_V7_GENERATOR = Generators.timeBasedEpochGenerator();
  private static final ApiFeature FEATURE = ApiFeature.MCP_MEMORY;
  private static final String TABLE_MISSING = "UNKNOWN_COLLECTION_OR_TABLE";
  // Returned when the vector index is missing, for example after a setup that stopped part way.
  private static final String VECTOR_NOT_INDEXED = "CANNOT_VECTOR_SORT_NON_INDEXED_VECTOR_COLUMNS";
  private static final String UNAUTHORIZED = "UNAUTHORIZED_ACCESS";
  // Codes returned when the existing table lacks a column the memory commands use.
  private static final List<String> INCOMPATIBLE_CODES = List.of("UNKNOWN_TABLE_COLUMNS");
  private static final int MAX_TOP_K = 50;
  private static final int MAX_LIMIT = 100;

  private final McpResource runner;
  private final McpMemoryConfig config;
  private final ObjectMapper objectMapper;

  @Inject
  public MemoryService(McpResource runner, McpMemoryConfig config, ObjectMapper objectMapper) {
    this.runner = runner;
    this.config = config;
    this.objectMapper = objectMapper;
  }

  /** Either a successful command result or the tool response that ends the operation. */
  private record Outcome(CommandResult result, ToolResponse failure) {
    static Outcome ok(CommandResult result) {
      return new Outcome(result, null);
    }

    static Outcome failed(ToolResponse failure) {
      return new Outcome(null, failure);
    }
  }

  public Uni<ToolResponse> store(
      String keyspace, String namespace, String content, Map<String, String> metadata) {
    String ks = keyspace(keyspace);
    String ns = namespace(namespace);
    if (isBlank(ks)) {
      return invalid("keyspace must not be blank");
    }
    if (isBlank(ns)) {
      return invalid("namespace must not be blank");
    }
    if (isBlank(content)) {
      return invalid("content must not be blank");
    }
    UUID id = UUID_V7_GENERATOR.generate();
    Instant now = now();
    return runWithSetup(ks, MemoryCommands.insert(ns, id, content, metadata, now))
        .map(
            o ->
                o.failure() != null
                    ? o.failure()
                    : MemoryResults.success(
                        fields(
                            "memory_id",
                            id.toString(),
                            "namespace",
                            ns,
                            "created_at",
                            now.toString())));
  }

  public Uni<ToolResponse> search(
      String keyspace, String namespace, String query, int topK, Map<String, String> metadata) {
    String ks = keyspace(keyspace);
    String ns = namespace(namespace);
    if (isBlank(ks)) {
      return invalid("keyspace must not be blank");
    }
    if (isBlank(ns)) {
      return invalid("namespace must not be blank");
    }
    if (isBlank(query)) {
      return invalid("query must not be blank");
    }
    if (topK < 1 || topK > MAX_TOP_K) {
      return invalid("top_k must be between 1 and " + MAX_TOP_K);
    }
    return searchWithRepair(ks, MemoryCommands.search(ns, query, topK, metadata));
  }

  public Uni<ToolResponse> list(String keyspace, String namespace, int limit) {
    String ks = keyspace(keyspace);
    String ns = namespace(namespace);
    if (isBlank(ks)) {
      return invalid("keyspace must not be blank");
    }
    if (isBlank(ns)) {
      return invalid("namespace must not be blank");
    }
    if (limit < 1 || limit > MAX_LIMIT) {
      return invalid("limit must be between 1 and " + MAX_LIMIT);
    }
    return listPages(ks, ns, limit, null, new ArrayList<>());
  }

  public Uni<ToolResponse> update(
      String keyspace,
      String namespace,
      String memoryId,
      String content,
      Map<String, String> metadata) {
    String ks = keyspace(keyspace);
    String ns = namespace(namespace);
    if (isBlank(ks)) {
      return invalid("keyspace must not be blank");
    }
    if (isBlank(ns)) {
      return invalid("namespace must not be blank");
    }
    if (content == null && metadata == null) {
      return invalid("update needs content, metadata or both");
    }
    if (content != null && content.isBlank()) {
      return invalid("content must not be blank");
    }
    Optional<UUID> id = parseId(memoryId);
    if (id.isEmpty()) {
      return invalid(invalidIdDetail(memoryId));
    }
    Instant now = now();
    return readThen(
        ks,
        ns,
        id.get(),
        () ->
            tableCommand(ks, MemoryCommands.update(ns, id.get(), content, metadata, now), false)
                .map(r -> classify(ks, r))
                .map(
                    o ->
                        o.failure() != null
                            ? o.failure()
                            : MemoryResults.success(
                                fields(
                                    "memory_id",
                                    id.get().toString(),
                                    "namespace",
                                    ns,
                                    "updated_at",
                                    now.toString()))));
  }

  public Uni<ToolResponse> delete(String keyspace, String namespace, String memoryId) {
    String ks = keyspace(keyspace);
    String ns = namespace(namespace);
    if (isBlank(ks)) {
      return invalid("keyspace must not be blank");
    }
    if (isBlank(ns)) {
      return invalid("namespace must not be blank");
    }
    Optional<UUID> id = parseId(memoryId);
    if (id.isEmpty()) {
      return invalid(invalidIdDetail(memoryId));
    }
    return readThen(
        ks,
        ns,
        id.get(),
        () ->
            tableCommand(ks, MemoryCommands.delete(ns, id.get()), false)
                .map(r -> classify(ks, r))
                .map(
                    o -> {
                      if (o.failure() != null) {
                        return o.failure();
                      }
                      Map<String, Object> payload = new LinkedHashMap<>();
                      payload.put("deleted", true);
                      payload.put("memory_id", id.get().toString());
                      payload.put("namespace", ns);
                      return MemoryResults.success(payload);
                    }));
  }

  /**
   * Reads the newest {@code limit} memories of a namespace. One table read returns at most one
   * database page, so this follows {@code nextPageState} until it has {@code limit} memories or
   * there is no next page. It never creates the table: when the table does not exist there are no
   * memories.
   */
  private Uni<ToolResponse> listPages(
      String keyspace,
      String namespace,
      int limit,
      String pageState,
      List<MemoryRecord> collected) {
    return tableCommand(keyspace, MemoryCommands.list(namespace, limit, pageState), false)
        .flatMap(
            result -> {
              if (isTableMissing(result)) {
                return Uni.createFrom().item(memories(collected));
              }
              Outcome o = classify(keyspace, result);
              if (o.failure() != null) {
                return Uni.createFrom().item(o.failure());
              }
              collected.addAll(MemoryResults.records(result));
              Optional<String> next = nextPageState(result);
              if (collected.size() >= limit || next.isEmpty()) {
                return Uni.createFrom()
                    .item(memories(collected.subList(0, Math.min(limit, collected.size()))));
              }
              return listPages(keyspace, namespace, limit, next.get(), collected);
            });
  }

  /**
   * Looks the row up first; runs {@code next} only when it exists. A missing table means the row
   * does not exist, so it is reported as not found without creating the table.
   */
  private Uni<ToolResponse> readThen(
      String keyspace, String namespace, UUID id, Supplier<Uni<ToolResponse>> next) {
    return tableCommand(keyspace, MemoryCommands.findByKey(namespace, id), false)
        .flatMap(
            result -> {
              if (isTableMissing(result)) {
                return Uni.createFrom().item(notFound(namespace, id));
              }
              Outcome o = classify(keyspace, result);
              if (o.failure() != null) {
                return Uni.createFrom().item(o.failure());
              }
              if (!found(o.result())) {
                return Uni.createFrom().item(notFound(namespace, id));
              }
              return next.get();
            });
  }

  /**
   * Runs a search. When the table exists but its vector index does not, for example because an
   * earlier setup stopped part way, it creates the missing indexes and retries the search once. The
   * table itself is never created here.
   */
  private Uni<ToolResponse> searchWithRepair(String keyspace, ObjectNode command) {
    return tableCommand(keyspace, command, false)
        .flatMap(
            first -> {
              if (isTableMissing(first)) {
                return Uni.createFrom().item(noMemories());
              }
              if (!VECTOR_NOT_INDEXED.equals(MemoryResults.firstErrorCode(first).orElse(null))) {
                return Uni.createFrom().item(memories(classify(keyspace, first)));
              }
              return createIndexes(keyspace)
                  .flatMap(
                      failure ->
                          failure.isPresent()
                              ? Uni.createFrom().item(failure.get())
                              : tableCommand(keyspace, command, true)
                                  .map(retry -> memories(classify(keyspace, retry))));
            });
  }

  /** Runs a table command, creating the table on first use and retrying once. */
  private Uni<Outcome> runWithSetup(String keyspace, ObjectNode command) {
    return tableCommand(keyspace, command, false)
        .flatMap(
            first -> {
              if (!isTableMissing(first)) {
                return Uni.createFrom().item(classify(keyspace, first));
              }
              return setup(keyspace)
                  .flatMap(
                      failure ->
                          failure.isPresent()
                              ? Uni.createFrom().item(Outcome.failed(failure.get()))
                              : tableCommand(keyspace, command, true)
                                  .map(retry -> classify(keyspace, retry)));
            });
  }

  /** Runs a command on the memory table; a database denial also challenges the HTTP request. */
  private Uni<CommandResult> tableCommand(
      String keyspace, ObjectNode command, boolean forceSchemaRefresh) {
    return runner
        .runTableCommand(
            keyspace, MemoryCommands.TABLE, collectionCommand(command), FEATURE, forceSchemaRefresh)
        .invoke(runner::challengeIfUnauthorized);
  }

  private Outcome classify(String keyspace, CommandResult result) {
    if (result.errors().isEmpty()) {
      return Outcome.ok(result);
    }
    var first = result.errors().get(0);
    if (INCOMPATIBLE_CODES.contains(first.errorCode())) {
      return Outcome.failed(
          MemoryResults.error(
              SchemaException.Code.MCP_MEMORY_TABLE_INCOMPATIBLE.get(
                  "keyspace", keyspace, "table", MemoryCommands.TABLE, "detail", first.message())));
    }
    return Outcome.failed(MemoryResults.error(result));
  }

  /**
   * Creates the table, then its indexes. The item is the tool response that ends the operation, or
   * empty when setup succeeded.
   */
  private Uni<Optional<ToolResponse>> setup(String keyspace) {
    Optional<String> provider = config.vectorize().provider();
    Optional<String> model = config.vectorize().modelName();
    Optional<Integer> dimension = config.vectorize().dimension();
    if (provider.isEmpty() || model.isEmpty() || dimension.isEmpty()) {
      return Uni.createFrom()
          .item(
              Optional.of(
                  MemoryResults.error(
                      SchemaException.Code.MCP_MEMORY_NOT_CONFIGURED.get(
                          "table", MemoryCommands.TABLE))));
    }
    return runner
        .runKeyspaceCommand(
            keyspace,
            keyspaceCommand(
                MemoryCommands.createTable(provider.get(), model.get(), dimension.get())),
            FEATURE)
        .invoke(runner::challengeIfUnauthorized)
        .map(result -> setupFailure(keyspace, result))
        .flatMap(
            failure ->
                failure.isPresent() ? Uni.createFrom().item(failure) : createIndexes(keyspace));
  }

  /**
   * Creates the indexes in the order of {@link MemoryCommands#createIndexes()}, stopping at the
   * first failure. Every command uses {@code ifNotExists}, so indexes that already exist are kept.
   * The item is the tool response that ends the operation, or empty when the indexes exist.
   */
  private Uni<Optional<ToolResponse>> createIndexes(String keyspace) {
    Uni<Optional<ToolResponse>> chain = Uni.createFrom().item(Optional.empty());
    for (ObjectNode index : MemoryCommands.createIndexes()) {
      // The memory tools do not use the text index yet; it is there for a later keyword search.
      // Any error creating it, such as a database without the lexical feature, is not fatal.
      boolean optional = index.has("createTextIndex");
      chain =
          chain.flatMap(
              failure ->
                  failure.isPresent()
                      ? Uni.createFrom().item(failure)
                      : tableCommand(keyspace, index, true)
                          .map(
                              result ->
                                  optional ? Optional.empty() : setupFailure(keyspace, result)));
    }
    return chain;
  }

  private Optional<ToolResponse> setupFailure(String keyspace, CommandResult result) {
    if (result.errors().isEmpty()) {
      return Optional.empty();
    }
    if (UNAUTHORIZED.equals(MemoryResults.firstErrorCode(result).orElse(""))) {
      return Optional.of(
          MemoryResults.error(
              SchemaException.Code.MCP_MEMORY_SETUP_NOT_ALLOWED.get(
                  "keyspace", keyspace, "table", MemoryCommands.TABLE)));
    }
    return Optional.of(MemoryResults.error(result));
  }

  private ToolResponse memories(Outcome outcome) {
    if (outcome.failure() != null) {
      return outcome.failure();
    }
    return MemoryResults.success(Map.of("memories", MemoryResults.records(outcome.result())));
  }

  private static ToolResponse noMemories() {
    return memories(List.of());
  }

  private static ToolResponse memories(List<MemoryRecord> records) {
    return MemoryResults.success(Map.of("memories", records));
  }

  private static Optional<String> nextPageState(CommandResult result) {
    return result.data() instanceof ResponseData.MultiResponseData multi
        ? Optional.ofNullable(multi.nextPageState()).filter(state -> !state.isBlank())
        : Optional.empty();
  }

  private static ToolResponse notFound(String namespace, UUID id) {
    return MemoryResults.error(
        DocumentException.Code.MCP_MEMORY_NOT_FOUND.get(
            "memoryId", id.toString(), "namespace", namespace));
  }

  private static boolean isTableMissing(CommandResult result) {
    return TABLE_MISSING.equals(MemoryResults.firstErrorCode(result).orElse(null));
  }

  private static boolean found(CommandResult result) {
    ResponseData data = result.data();
    if (data == null) {
      return false;
    }
    // A findOne without a match carries a null document; getResponseDocuments() cannot hold it.
    if (data instanceof ResponseData.SingleResponseData single) {
      JsonNode doc = single.document();
      return doc != null && !doc.isNull();
    }
    return !data.getResponseDocuments().isEmpty();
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

  private static Optional<UUID> parseId(String memoryId) {
    if (memoryId == null) {
      return Optional.empty();
    }
    try {
      UUID id = UUID.fromString(memoryId.trim());
      return id.version() == 7 ? Optional.of(id) : Optional.empty();
    } catch (IllegalArgumentException e) {
      return Optional.empty();
    }
  }

  private static String invalidIdDetail(String memoryId) {
    return "memory_id '" + memoryId + "' is not a memory id returned by this server";
  }

  private static Uni<ToolResponse> invalid(String detail) {
    return Uni.createFrom()
        .item(
            MemoryResults.error(
                DocumentException.Code.MCP_MEMORY_INVALID_ARGUMENT.get("detail", detail)));
  }

  private static String keyspace(String keyspace) {
    return keyspace == null ? MemoryCommands.DEFAULT_KEYSPACE : keyspace;
  }

  private static String namespace(String namespace) {
    return namespace == null ? MemoryCommands.DEFAULT_NAMESPACE : namespace;
  }

  private static boolean isBlank(String value) {
    return value == null || value.isBlank();
  }

  // The database stores milliseconds, so return exactly what is written.
  private static Instant now() {
    return Instant.now().truncatedTo(ChronoUnit.MILLIS);
  }

  private static Map<String, Object> fields(String... keyValues) {
    Map<String, Object> map = new LinkedHashMap<>();
    for (int i = 0; i < keyValues.length; i += 2) {
      map.put(keyValues[i], keyValues[i + 1]);
    }
    return map;
  }
}
