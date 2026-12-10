package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.uuid.Generators;
import com.fasterxml.uuid.NoArgGenerator;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.ResponseData;
import io.stargate.sgv2.jsonapi.exception.DocumentException;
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
 * Runs the agent-memory operations against the server-managed {@code agent_memory} table through
 * the {@link MemoryTableRunner}. Only {@code store_memory} creates the table: when its insert fails
 * because the table does not exist, the runner sets it up and retries the insert once. The other
 * tools never run setup; on a missing table, searches and lists return no memories, and updates and
 * deletes report the memory as not found. Updates and deletes read the row first, so they never
 * upsert and an unknown id is reported as not found.
 *
 * <p>A failed {@link Uni} from the runner (for example an OAuth scope failure) is never recovered,
 * so it reaches the MCP transport as is.
 */
@ApplicationScoped
public class MemoryService {
  private static final NoArgGenerator UUID_V7_GENERATOR = Generators.timeBasedEpochGenerator();
  private static final MemoryTableSpec TABLE = MemoryCommands.AGENT_MEMORY;
  private static final int MAX_TOP_K = 50;
  private static final int MAX_LIMIT = 100;

  private final MemoryTableRunner tables;

  @Inject
  public MemoryService(MemoryTableRunner tables) {
    this.tables = tables;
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
    return tables
        .write(ks, TABLE, MemoryCommands.insert(ns, id, content, metadata, now))
        .map(
            o ->
                o.isFailed()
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
    return tables
        .search(ks, TABLE, MemoryCommands.search(ns, query, topK, metadata))
        .map(
            o ->
                o.isFailed()
                    ? o.failure()
                    : o.value()
                        .map(r -> memories(MemoryResults.records(r)))
                        .orElseGet(MemoryService::noMemories));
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
            tables
                .read(ks, TABLE, MemoryCommands.update(ns, id.get(), content, metadata, now))
                .map(
                    o ->
                        o.isFailed()
                            ? o.failure()
                            : o.value().isEmpty()
                                ? notFound(ns, id.get())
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
            tables
                .read(ks, TABLE, MemoryCommands.delete(ns, id.get()))
                .map(
                    o -> {
                      if (o.isFailed()) {
                        return o.failure();
                      }
                      if (o.value().isEmpty()) {
                        return notFound(ns, id.get());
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
    return tables
        .read(keyspace, TABLE, MemoryCommands.list(namespace, limit, pageState))
        .flatMap(
            o -> {
              if (o.isFailed()) {
                return Uni.createFrom().item(o.failure());
              }
              if (o.value().isEmpty()) {
                return Uni.createFrom().item(memories(collected));
              }
              CommandResult result = o.value().get();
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
    return tables
        .read(keyspace, TABLE, MemoryCommands.findByKey(namespace, id))
        .flatMap(
            o -> {
              if (o.isFailed()) {
                return Uni.createFrom().item(o.failure());
              }
              if (o.value().isEmpty() || !found(o.value().get())) {
                return Uni.createFrom().item(notFound(namespace, id));
              }
              return next.get();
            });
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
