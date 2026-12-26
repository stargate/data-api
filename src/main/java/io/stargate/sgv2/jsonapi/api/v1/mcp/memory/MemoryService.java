package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import com.fasterxml.uuid.Generators;
import com.fasterxml.uuid.NoArgGenerator;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthScope;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.CompatArgs;
import io.stargate.sgv2.jsonapi.exception.DocumentException;
import io.stargate.sgv2.jsonapi.exception.RequestException;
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
import java.util.function.Function;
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
    return guarded(
        keyspace,
        McpOAuthScope.WRITE,
        ks -> {
          String ns = namespace(namespace);
          if (isBlank(ns)) {
            return invalid("namespace must not be blank");
          }
          if (isBlank(content)) {
            return invalid("content must not be blank");
          }
          Optional<String> metadataError = validateMetadata(metadata);
          if (metadataError.isPresent()) {
            return invalid(metadataError.get());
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
        });
  }

  public Uni<ToolResponse> search(
      String keyspace, String namespace, String query, int topK, Map<String, String> metadata) {
    return guarded(
        keyspace,
        McpOAuthScope.READ,
        ks -> {
          String ns = namespace(namespace);
          if (isBlank(ns)) {
            return invalid("namespace must not be blank");
          }
          if (isBlank(query)) {
            return invalid("query must not be blank");
          }
          if (topK < 1 || topK > MAX_TOP_K) {
            return invalid("top_k must be between 1 and " + MAX_TOP_K);
          }
          Optional<String> metadataError = validateMetadata(metadata);
          if (metadataError.isPresent()) {
            return invalid(metadataError.get());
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
        });
  }

  public Uni<ToolResponse> list(String keyspace, String namespace, int limit) {
    return guarded(
        keyspace,
        McpOAuthScope.READ,
        ks -> {
          String ns = namespace(namespace);
          if (isBlank(ns)) {
            return invalid("namespace must not be blank");
          }
          if (limit < 1 || limit > MAX_LIMIT) {
            return invalid("limit must be between 1 and " + MAX_LIMIT);
          }
          return listPages(ks, ns, limit);
        });
  }

  public Uni<ToolResponse> update(
      String keyspace,
      String namespace,
      String memoryId,
      String content,
      Map<String, String> metadata) {
    return guarded(
        keyspace,
        McpOAuthScope.WRITE,
        ks -> {
          String ns = namespace(namespace);
          if (isBlank(ns)) {
            return invalid("namespace must not be blank");
          }
          if (content == null && metadata == null) {
            return invalid("update needs content, metadata or both");
          }
          if (content != null && content.isBlank()) {
            return invalid("content must not be blank");
          }
          Optional<String> metadataError = validateMetadata(metadata);
          if (metadataError.isPresent()) {
            return invalid(metadataError.get());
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
                      .runIfExists(
                          ks, TABLE, MemoryCommands.update(ns, id.get(), content, metadata, now))
                      .map(
                          o ->
                              o.isFailed()
                                  ? o.failure()
                                  : o.value().isEmpty()
                                      ? notFound(ks, ns, id.get())
                                      : MemoryResults.success(
                                          fields(
                                              "memory_id",
                                              id.get().toString(),
                                              "namespace",
                                              ns,
                                              "updated_at",
                                              now.toString()))));
        });
  }

  public Uni<ToolResponse> delete(String keyspace, String namespace, String memoryId) {
    return guarded(
        keyspace,
        McpOAuthScope.WRITE,
        ks -> {
          String ns = namespace(namespace);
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
                      .runIfExists(ks, TABLE, MemoryCommands.delete(ns, id.get()))
                      .map(
                          o -> {
                            if (o.isFailed()) {
                              return o.failure();
                            }
                            if (o.value().isEmpty()) {
                              return notFound(ks, ns, id.get());
                            }
                            Map<String, Object> payload = new LinkedHashMap<>();
                            payload.put("deleted", true);
                            payload.put("memory_id", id.get().toString());
                            payload.put("namespace", ns);
                            return MemoryResults.success(payload);
                          }));
        });
  }

  /**
   * Checks authorization details and the {@code mcp-memory} feature flag before validating tool
   * arguments or running preliminary reads.
   */
  private Uni<ToolResponse> guarded(
      String keyspace, McpOAuthScope requiredScope, Function<String, Uni<ToolResponse>> action) {
    return Uni.createFrom()
        .deferred(
            () -> {
              String ks = keyspace(keyspace);
              var denied = tables.checkAccess(isBlank(ks) ? null : ks, requiredScope);
              if (denied.isPresent()) {
                return Uni.createFrom().item(denied.get());
              }
              if (isBlank(ks)) {
                return invalid("keyspace must not be blank");
              }
              return action.apply(ks);
            });
  }

  /**
   * Reads the newest {@code limit} memories of a namespace. One table read returns at most one
   * database page, so this follows {@code nextPageState} until it has {@code limit} memories or
   * there is no next page. It never creates the table: when the table does not exist on the first
   * page there are no memories.
   */
  private Uni<ToolResponse> listPages(String keyspace, String namespace, int limit) {
    return Uni.createFrom()
        .deferred(
            () -> {
              List<MemoryRecord> collected = new ArrayList<>();
              return TablePages.forEach(
                      // Keep the same limit across continuations: Cassandra binds pagingState to
                      // the query's LIMIT and caps the final page.
                      state ->
                          tables.read(
                              keyspace, TABLE, MemoryCommands.list(namespace, limit, state)),
                      rows -> {
                        for (var doc : rows) {
                          if (collected.size() >= limit) {
                            return false;
                          }
                          collected.add(MemoryResults.record(doc));
                        }
                        return collected.size() < limit;
                      })
                  .map(failure -> failure.orElseGet(() -> memories(collected)));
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
              if (o.value().isEmpty() || TablePages.documents(o.value().get()).isEmpty()) {
                return Uni.createFrom().item(notFound(keyspace, namespace, id));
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

  private static ToolResponse notFound(String keyspace, String namespace, UUID id) {
    return MemoryResults.error(
        DocumentException.Code.MCP_MEMORY_NOT_FOUND.get(
            "memoryId",
            id.toString(),
            "location",
            "in namespace '" + namespace + "' of keyspace '" + keyspace + "'"));
  }

  private static Optional<String> validateMetadata(Map<String, String> metadata) {
    if (metadata == null) {
      return Optional.empty();
    }
    for (Map.Entry<String, String> entry : metadata.entrySet()) {
      if (entry.getKey() == null) {
        return Optional.of("metadata keys must not be null");
      }
      if (entry.getValue() == null) {
        return Optional.of("metadata value for key '" + entry.getKey() + "' must not be null");
      }
    }
    return Optional.empty();
  }

  private static Optional<UUID> parseId(String memoryId) {
    return CompatArgs.parseUuid(memoryId).filter(id -> id.version() == 7);
  }

  private static String invalidIdDetail(String memoryId) {
    if (memoryId == null || memoryId.isBlank()) {
      return "memory_id must not be blank";
    }
    return "memory_id '" + memoryId + "' is not a memory id returned by this server";
  }

  private static Uni<ToolResponse> invalid(String detail) {
    return Uni.createFrom()
        .item(
            MemoryResults.error(
                RequestException.Code.MCP_MEMORY_INVALID_ARGUMENT.get("detail", detail)));
  }

  private static String keyspace(String keyspace) {
    return keyspace == null ? MemoryCommands.DEFAULT_KEYSPACE : keyspace;
  }

  private static String namespace(String namespace) {
    return namespace == null ? MemoryCommands.DEFAULT_NAMESPACE : namespace;
  }

  private static boolean isBlank(String s) {
    return s == null || s.isBlank();
  }

  // The database stores milliseconds, so store exactly what is returned later.
  private static Instant now() {
    return Instant.now().truncatedTo(ChronoUnit.MILLIS);
  }

  private static Map<String, Object> fields(
      String k1, Object v1, String k2, Object v2, String k3, Object v3) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put(k1, v1);
    m.put(k2, v2);
    m.put(k3, v3);
    return m;
  }
}
