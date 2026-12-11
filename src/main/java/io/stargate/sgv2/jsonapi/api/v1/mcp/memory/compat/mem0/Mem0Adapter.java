package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.fasterxml.uuid.Generators;
import com.fasterxml.uuid.NoArgGenerator;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryOutcome;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryResults;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableRunner;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableSpec;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.CompatArgs;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.MemoryFramework;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.TablePages;
import io.stargate.sgv2.jsonapi.config.OperationsConfig;
import io.stargate.sgv2.jsonapi.exception.DocumentException;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

/**
 * Runs the Mem0-compatible tools against {@code mcp_mem0.memories} through the {@link
 * MemoryTableRunner}. Memories are stored as given: there is no extraction, no rewrite and no
 * score.
 *
 * <p>Only {@code add_memory} runs setup: its insert creates the keyspace, the table and its indexes
 * when they are missing. The other tools never run DDL (apart from the vector index repair every
 * memory search does); on a missing keyspace or table they find no memories.
 *
 * <p>Reads take their scopes from {@link Mem0Filters}; several scopes run as one query with one
 * {@code $or}, each branch of it one {@code $and} (see {@link #andEachBranch}). Every read is
 * bounded: {@code search_memories} keeps at most {@code top_k} rows, {@code get_memories} at most
 * {@code page_size}, and the count and {@code delete_all_memories} read ids only, at most {@value
 * Mem0Commands#ID_CAP} of them (one more for the delete, to tell whether more remain).
 *
 * <p>A failed {@link Uni} from the runner (for example an OAuth scope failure) is never recovered,
 * so it reaches the MCP transport as is.
 */
@ApplicationScoped
public class Mem0Adapter {
  static final String KEYSPACE = MemoryFramework.MEM0.keyspace();
  static final int DEFAULT_TOP_K = 10;
  static final int MAX_TOP_K = 100;
  static final int DEFAULT_PAGE_SIZE = 10;
  static final int MAX_PAGE_SIZE = 100;

  /** Mem0's default {@code threshold}; 0 turns the cutoff off. Both are accepted. */
  static final double DEFAULT_THRESHOLD = 0.1;

  private static final String ADD_TOOL = "add_memory";
  private static final String SEARCH_TOOL = "search_memories";
  private static final String LIST_TOOL = "get_memories";
  private static final String SYSTEM_ROLE = "system";
  private static final String USER_ROLE = "user";
  private static final String ROLE_KEY = "role";
  private static final String ACTOR_KEY = "actor_id";
  private static final String NO_GRAPH =
      "graph memory is not available on this endpoint; only false, the default, is supported.";

  private static final NoArgGenerator UUID_V7_GENERATOR = Generators.timeBasedEpochGenerator();
  private static final MemoryTableSpec TABLE = Mem0Commands.SPEC;

  private final MemoryTableRunner tables;
  private final OperationsConfig operations;

  /** The four Mem0 id arguments; null means not given. */
  public record Ids(String userId, String agentId, String appId, String runId) {
    public static final Ids NONE = new Ids(null, null, null, null);

    /** The given ids by column name, in column order. */
    public Map<String, String> asMap() {
      Map<String, String> map = new LinkedHashMap<>();
      putIfGiven(map, Mem0Commands.USER_ID, userId);
      putIfGiven(map, Mem0Commands.AGENT_ID, agentId);
      putIfGiven(map, Mem0Commands.APP_ID, appId);
      putIfGiven(map, Mem0Commands.RUN_ID, runId);
      return map;
    }

    /** Rejects a blank id; a null id is simply not given. */
    Optional<ToolResponse> checkNotBlank() {
      for (Map.Entry<String, String> id : asMap().entrySet()) {
        Optional<ToolResponse> blank = CompatArgs.requireNonBlank(id.getKey(), id.getValue());
        if (blank.isPresent()) {
          return blank;
        }
      }
      return Optional.empty();
    }

    private static void putIfGiven(Map<String, String> map, String key, String value) {
      if (value != null) {
        map.put(key, value);
      }
    }
  }

  @Inject
  public Mem0Adapter(MemoryTableRunner tables, OperationsConfig operations) {
    this.tables = tables;
    this.operations = operations;
  }

  /**
   * Stores {@code text} as one memory with role {@code user}, then one memory per non-system entry
   * of {@code messages}, in that order, each with its own id. The caller's metadata goes with each
   * memory, with {@code role} and, when the message has a {@code name}, {@code actor_id} added.
   * When no {@code user_id}, {@code agent_id} or {@code run_id} is given, {@code user_id} is
   * {@value Mem0Filters#DEFAULT_USER}.
   *
   * <p>Each memory is one insert, and the first failure ends the call. When an insert after the
   * first fails, the error lists the memories already stored, so a retry need not store them twice.
   */
  public Uni<ToolResponse> add(
      String text,
      List<JsonNode> messages,
      Ids ids,
      JsonNode metadata,
      Boolean infer,
      Boolean enableGraph) {
    Ids given = ids == null ? Ids.NONE : ids;
    Optional<ToolResponse> blank = given.checkNotBlank();
    if (blank.isPresent()) {
      return done(blank.get());
    }
    if (Boolean.TRUE.equals(enableGraph)) {
      return done(CompatArgs.notSupported(ADD_TOOL, "enable_graph", NO_GRAPH));
    }
    MemoryOutcome<Map<String, String>> encoded = encodeMetadata(metadata);
    if (encoded.isFailed()) {
      return done(encoded.failure());
    }
    // infer is accepted either way: false is what this endpoint does, and true is Mem0's default.
    MemoryOutcome<List<Pending>> pending = pending(text, messages, encoded.value());
    if (pending.isFailed()) {
      return done(pending.failure());
    }
    Map<String, String> idColumns = given.asMap();
    if (given.userId() == null && given.agentId() == null && given.runId() == null) {
      // Mem0 stores a write with no user, agent or run under its default user. An app id alone
      // would leave the memory where no read can reach it.
      Map<String, String> withUser = new LinkedHashMap<>();
      withUser.put(Mem0Commands.USER_ID, Mem0Filters.DEFAULT_USER);
      withUser.putAll(idColumns);
      idColumns = withUser;
    }
    Map<String, String> columns = idColumns;
    List<Pending> memories = pending.value();
    return Uni.createFrom()
        .deferred(
            () -> {
              List<Map<String, Object>> stored = new ArrayList<>();
              ToolResponse[] failure = new ToolResponse[1];
              return inOrder(
                      memories.size(),
                      i -> {
                        Pending memory = memories.get(i);
                        UUID id = UUID_V7_GENERATOR.generate();
                        return tables
                            .write(
                                KEYSPACE,
                                TABLE,
                                Mem0Commands.insert(
                                    id, memory.text(), columns, memory.metadata(), now()))
                            .map(
                                outcome -> {
                                  if (outcome.isFailed()) {
                                    failure[0] = outcome.failure();
                                    return false;
                                  }
                                  stored.add(added(id, memory));
                                  return true;
                                });
                      })
                  .map(ignored -> added(stored, memories.size(), failure[0]));
            });
  }

  /**
   * Vector search over the scopes, most similar first. It runs one query (one {@code $or} for
   * several scopes), follows page states, and keeps the first {@code top_k} distinct memories.
   */
  public Uni<ToolResponse> search(
      String query,
      JsonNode filters,
      Ids ids,
      Integer topK,
      Integer limit,
      Double threshold,
      Boolean enableGraph) {
    if (query == null || query.isBlank()) {
      return done(CompatArgs.invalid("'query' is required and must not be blank."));
    }
    if (Boolean.TRUE.equals(enableGraph)) {
      return done(CompatArgs.notSupported(SEARCH_TOOL, "enable_graph", NO_GRAPH));
    }
    if (threshold != null && threshold != 0 && threshold != DEFAULT_THRESHOLD) {
      return done(
          CompatArgs.notSupported(
              SEARCH_TOOL,
              "threshold",
              "results carry no similarity score here, so no cutoff can be applied; only 0"
                  + " and 0.1, Mem0's default, are accepted."));
    }
    MemoryOutcome<Integer> k = topK(topK, limit);
    if (k.isFailed()) {
      return done(k.failure());
    }
    MemoryOutcome<ObjectNode> filter = filter(SEARCH_TOOL, filters, ids);
    if (filter.isFailed()) {
      return done(filter.failure());
    }
    int wanted = k.value();
    return Uni.createFrom()
        .deferred(
            () -> {
              List<JsonNode> kept = new ArrayList<>();
              Set<String> keptIds = new HashSet<>();
              return TablePages.forEach(
                      state ->
                          tables.search(
                              KEYSPACE,
                              TABLE,
                              Mem0Commands.search(filter.value(), query, wanted, state)),
                      page -> {
                        for (JsonNode row : page) {
                          if (keptIds.add(text(row, Mem0Commands.MEMORY_ID))) {
                            kept.add(row);
                            if (kept.size() == wanted) {
                              return false;
                            }
                          }
                        }
                        return true;
                      })
                  .map(
                      failure ->
                          failure.orElseGet(
                              () ->
                                  MemoryResults.success(
                                      Map.of(
                                          "results",
                                          kept.stream().map(Mem0Adapter::item).toList()))));
            });
  }

  /**
   * One page of the scopes' memories, newest first, with the number of matching memories (capped at
   * {@value Mem0Commands#ID_CAP}) and the next and previous page numbers. The rows are sorted in
   * memory and read in chunks with a skip; the ids for the count are read page by page at the same
   * time. A page that starts at or past the cap reads no rows.
   */
  public Uni<ToolResponse> list(
      JsonNode filters,
      Ids ids,
      Integer page,
      Integer pageSize,
      Integer topK,
      Boolean enableGraph) {
    if (Boolean.TRUE.equals(enableGraph)) {
      return done(CompatArgs.notSupported(LIST_TOOL, "enable_graph", NO_GRAPH));
    }
    int p = page == null ? 1 : page;
    int size = pageSize == null ? DEFAULT_PAGE_SIZE : pageSize;
    if (p < 1) {
      return done(CompatArgs.invalid("'page' must be 1 or more."));
    }
    if (size < 1 || size > MAX_PAGE_SIZE) {
      return done(CompatArgs.invalid("'page_size' must be between 1 and " + MAX_PAGE_SIZE + "."));
    }
    if (topK != null && (topK < 1 || topK > MAX_TOP_K)) {
      return done(CompatArgs.invalid("'top_k' must be between 1 and " + MAX_TOP_K + "."));
    }
    MemoryOutcome<ObjectNode> filter = filter(LIST_TOOL, filters, ids);
    if (filter.isFailed()) {
      return done(filter.failure());
    }
    long from = (long) (p - 1) * size;
    int wanted = topK == null ? size : Math.min(size, topK);
    Uni<MemoryOutcome<List<JsonNode>>> rows =
        from >= Mem0Commands.ID_CAP
            ? done(MemoryOutcome.ok(List.of()))
            : sortedRows(
                filter.value(), (int) from, (int) Math.min(wanted, Mem0Commands.ID_CAP - from));
    return Uni.combine()
        .all()
        .unis(rows, count(filter.value()))
        .asTuple()
        .map(
            both -> {
              if (both.getItem1().isFailed()) {
                return both.getItem1().failure();
              }
              if (both.getItem2().isFailed()) {
                return both.getItem2().failure();
              }
              int count = both.getItem2().value();
              Map<String, Object> payload = new LinkedHashMap<>();
              payload.put("count", count);
              payload.put("next", (long) p * size < count ? p + 1 : null);
              payload.put("previous", p > 1 ? p - 1 : null);
              payload.put(
                  "results", both.getItem1().value().stream().map(Mem0Adapter::item).toList());
              return MemoryResults.success(payload);
            });
  }

  /** One memory by its id. */
  public Uni<ToolResponse> get(String memoryId) {
    MemoryOutcome<UUID> id = memoryId(memoryId);
    if (id.isFailed()) {
      return done(id.failure());
    }
    return find(id.value())
        .map(
            found ->
                found.isFailed() ? found.failure() : MemoryResults.success(item(found.value())));
  }

  /**
   * Replaces a memory's text, its metadata, or both. New text is embedded again; new metadata
   * replaces all the stored metadata. The id columns never change. The memory is looked up first,
   * because an update on a missing key would store a new row.
   */
  public Uni<ToolResponse> update(String memoryId, String text, String data, JsonNode metadata) {
    MemoryOutcome<UUID> id = memoryId(memoryId);
    if (id.isFailed()) {
      return done(id.failure());
    }
    Optional<ToolResponse> blank =
        CompatArgs.requireNonBlank("text", text).or(() -> CompatArgs.requireNonBlank("data", data));
    if (blank.isPresent()) {
      return done(blank.get());
    }
    MemoryOutcome<String> newText = CompatArgs.oneOf("text", text, "data", data);
    if (newText.isFailed()) {
      return done(newText.failure());
    }
    MemoryOutcome<Map<String, String>> encoded = encodeMetadata(metadata);
    if (encoded.isFailed()) {
      return done(encoded.failure());
    }
    boolean metadataGiven = metadata != null && !metadata.isNull() && !metadata.isMissingNode();
    if (newText.value() == null && !metadataGiven) {
      return done(
          CompatArgs.invalid(
              "update_memory needs new 'text' (or 'data', another name for it) or 'metadata'."));
    }
    Map<String, String> newMetadata = metadataGiven ? encoded.value() : null;
    return find(id.value())
        .flatMap(
            found -> {
              if (found.isFailed()) {
                return done(found.failure());
              }
              Instant now = now();
              return tables
                  .read(
                      KEYSPACE,
                      TABLE,
                      Mem0Commands.update(id.value(), newText.value(), newMetadata, now))
                  .map(
                      updated ->
                          updated.isFailed()
                              ? updated.failure()
                              : MemoryResults.success(
                                  item(
                                      updatedRow(
                                          found.value(), newText.value(), newMetadata, now))));
            });
  }

  /** Deletes one memory by its id; an unknown id is not found. */
  public Uni<ToolResponse> delete(String memoryId) {
    MemoryOutcome<UUID> id = memoryId(memoryId);
    if (id.isFailed()) {
      return done(id.failure());
    }
    return find(id.value())
        .flatMap(
            found ->
                found.isFailed()
                    ? done(found.failure())
                    : tables
                        .read(KEYSPACE, TABLE, Mem0Commands.delete(id.value()))
                        .map(
                            deleted ->
                                deleted.isFailed()
                                    ? deleted.failure()
                                    : MemoryResults.success(
                                        Map.of("message", "Memory deleted successfully!"))));
  }

  /**
   * Deletes every memory that has all the given ids; at least one id is needed. It lists the
   * matching ids page by page, at most {@value Mem0Commands#ID_CAP}, and deletes each by its key.
   * When more match, it deletes those and returns {@code MCP_MEMORY_DELETE_LIMIT_REACHED}, so the
   * caller can call again for the rest.
   */
  public Uni<ToolResponse> deleteAll(Ids ids) {
    Ids given = ids == null ? Ids.NONE : ids;
    Optional<ToolResponse> blank = given.checkNotBlank();
    if (blank.isPresent()) {
      return done(blank.get());
    }
    Map<String, String> columns = given.asMap();
    if (columns.isEmpty()) {
      return done(
          CompatArgs.invalid(
              "delete_all_memories needs at least one of 'user_id', 'agent_id', 'app_id' or"
                  + " 'run_id'; it never deletes every memory."));
    }
    // Built here, not by Mem0Filters, which would fall back to the default user.
    ObjectNode filter = new Mem0Scope(columns, null, null, null).toFilter();
    return Uni.createFrom()
        .deferred(
            () -> {
              List<UUID> matching = new ArrayList<>();
              boolean[] more = new boolean[1];
              return TablePages.forEach(
                      state ->
                          tables.read(
                              KEYSPACE,
                              TABLE,
                              Mem0Commands.listIds(filter, Mem0Commands.ID_CAP + 1, state)),
                      page -> {
                        for (JsonNode row : page) {
                          if (matching.size() == Mem0Commands.ID_CAP) {
                            more[0] = true;
                            return false;
                          }
                          matching.add(UUID.fromString(text(row, Mem0Commands.MEMORY_ID)));
                        }
                        return true;
                      })
                  .flatMap(
                      failure ->
                          failure.isPresent()
                              ? done(failure.get())
                              : deleteEach(matching, more[0]));
            });
  }

  /** Deletes the ids one by one; the first failure ends the deleting. */
  private Uni<ToolResponse> deleteEach(List<UUID> ids, boolean more) {
    AtomicInteger deleted = new AtomicInteger();
    ToolResponse[] failure = new ToolResponse[1];
    return inOrder(
            ids.size(),
            i ->
                tables
                    .read(KEYSPACE, TABLE, Mem0Commands.delete(ids.get(i)))
                    .map(
                        outcome -> {
                          if (outcome.isFailed()) {
                            failure[0] = outcome.failure();
                            return false;
                          }
                          if (outcome.value().isEmpty()) {
                            // The table is gone, so nothing is left to delete.
                            return false;
                          }
                          deleted.incrementAndGet();
                          return true;
                        }))
        .map(ignored -> deletedAll(deleted.get(), more, failure[0]));
  }

  /**
   * Rows {@code from} to {@code from + wanted} of the scopes, newest first. The sort runs in memory
   * and returns no page state, so the rows are read in chunks of at most the operations page size,
   * each with a skip, until enough arrive or a chunk comes back short.
   */
  private Uni<MemoryOutcome<List<JsonNode>>> sortedRows(ObjectNode filter, int from, int wanted) {
    int chunk = operations.defaultPageSize();
    return Uni.createFrom()
        .deferred(
            () -> {
              List<JsonNode> kept = new ArrayList<>();
              ToolResponse[] failure = new ToolResponse[1];
              return inOrder(
                      Integer.MAX_VALUE,
                      i -> {
                        int requested = Math.min(chunk, wanted - kept.size());
                        return tables
                            .read(
                                KEYSPACE,
                                TABLE,
                                Mem0Commands.list(filter, from + kept.size(), requested))
                            .map(
                                outcome -> {
                                  if (outcome.isFailed()) {
                                    failure[0] = outcome.failure();
                                    return false;
                                  }
                                  if (outcome.value().isEmpty()) {
                                    return false;
                                  }
                                  List<JsonNode> rows = TablePages.documents(outcome.value().get());
                                  kept.addAll(rows.subList(0, Math.min(rows.size(), requested)));
                                  return rows.size() >= requested && kept.size() < wanted;
                                });
                      })
                  .map(
                      ignored ->
                          failure[0] != null
                              ? MemoryOutcome.<List<JsonNode>>failed(failure[0])
                              : MemoryOutcome.ok(kept));
            });
  }

  /** Counts the scopes' ids page by page, stopping at the cap. */
  private Uni<MemoryOutcome<Integer>> count(ObjectNode filter) {
    return Uni.createFrom()
        .deferred(
            () -> {
              AtomicInteger counted = new AtomicInteger();
              return TablePages.forEach(
                      state ->
                          tables.read(
                              KEYSPACE,
                              TABLE,
                              Mem0Commands.listIds(filter, Mem0Commands.ID_CAP, state)),
                      ids -> counted.addAndGet(ids.size()) < Mem0Commands.ID_CAP)
                  .map(
                      failure ->
                          failure.isPresent()
                              ? MemoryOutcome.<Integer>failed(failure.get())
                              : MemoryOutcome.ok(Math.min(counted.get(), Mem0Commands.ID_CAP)));
            });
  }

  /** The stored row of one memory, or not found. */
  private Uni<MemoryOutcome<JsonNode>> find(UUID id) {
    return tables
        .read(KEYSPACE, TABLE, Mem0Commands.findById(id))
        .map(
            outcome -> {
              if (outcome.isFailed()) {
                return MemoryOutcome.failed(outcome.failure());
              }
              List<JsonNode> rows = outcome.value().map(TablePages::documents).orElse(List.of());
              return rows.isEmpty()
                  ? MemoryOutcome.failed(notFound(id))
                  : MemoryOutcome.ok(rows.get(0));
            });
  }

  /**
   * Runs {@code step(0)}, {@code step(1)}, and so on, one after another, up to {@code steps} of
   * them, until a step's result is false. Steps never overlap.
   */
  private static Uni<Void> inOrder(int steps, IntFunction<Uni<Boolean>> step) {
    if (steps <= 0) {
      return Uni.createFrom().voidItem();
    }
    int[] next = new int[1];
    boolean[] done = new boolean[1];
    return Multi.createBy()
        .repeating()
        .uni(
            () -> next,
            n ->
                step.apply(n[0])
                    .map(
                        more -> {
                          n[0]++;
                          done[0] = !more || n[0] >= steps;
                          return n;
                        }))
        .whilst(n -> !done[0])
        .collect()
        .last()
        .replaceWithVoid();
  }

  /** The {@code add_memory} result: the stored memories, or the failure with them. */
  private static ToolResponse added(
      List<Map<String, Object>> stored, int total, ToolResponse failure) {
    if (failure == null) {
      return MemoryResults.success(Map.of("results", stored));
    }
    if (stored.isEmpty()) {
      return failure;
    }
    Map<String, Object> partial = new LinkedHashMap<>();
    partial.put(
        "message",
        "Stored "
            + stored.size()
            + " of "
            + total
            + " memories before an error; 'results' lists the stored ones.");
    partial.put("results", stored);
    return MemoryResults.errorWith(failure, partial);
  }

  /** The {@code delete_all_memories} result for {@code deleted} memories. */
  private static ToolResponse deletedAll(int deleted, boolean more, ToolResponse failure) {
    Map<String, Object> count = Map.of("deleted", deleted);
    if (failure != null) {
      return deleted == 0 ? failure : MemoryResults.errorWith(failure, count);
    }
    if (more) {
      return MemoryResults.errorWith(
          MemoryResults.error(
              DocumentException.Code.MCP_MEMORY_DELETE_LIMIT_REACHED.get(
                  "deleted", String.valueOf(deleted))),
          count);
    }
    Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("message", "Deleted " + deleted + (deleted == 1 ? " memory." : " memories."));
    payload.put("deleted", deleted);
    return MemoryResults.success(payload);
  }

  /** The memories {@code add_memory} stores, in order, or an invalid-argument error. */
  private static MemoryOutcome<List<Pending>> pending(
      String text, List<JsonNode> messages, Map<String, String> metadata) {
    if (text == null && (messages == null || messages.isEmpty())) {
      return MemoryOutcome.failed(
          CompatArgs.invalid("add_memory needs 'text' or 'messages', or both."));
    }
    Optional<ToolResponse> blank = CompatArgs.requireNonBlank("text", text);
    if (blank.isPresent()) {
      return MemoryOutcome.failed(blank.get());
    }
    List<Pending> pending = new ArrayList<>();
    if (text != null) {
      pending.add(Pending.of(text, USER_ROLE, null, metadata));
    }
    if (messages != null) {
      for (int i = 0; i < messages.size(); i++) {
        MemoryOutcome<Optional<Pending>> message = message(i, messages.get(i), metadata);
        if (message.isFailed()) {
          return MemoryOutcome.failed(message.failure());
        }
        message.value().ifPresent(pending::add);
      }
    }
    if (pending.isEmpty()) {
      return MemoryOutcome.failed(
          CompatArgs.invalid(
              "'messages' holds only system messages, which are not stored; send 'text' or a"
                  + " user or assistant message."));
    }
    return MemoryOutcome.ok(pending);
  }

  /** One entry of {@code messages}: empty for a system message, which is not stored. */
  private static MemoryOutcome<Optional<Pending>> message(
      int index, JsonNode entry, Map<String, String> metadata) {
    String where = "messages[" + index + "]";
    if (entry == null || !entry.isObject()) {
      return MemoryOutcome.failed(
          CompatArgs.invalid("'" + where + "' must be an object with 'role' and 'content'."));
    }
    JsonNode role = entry.get("role");
    if (role == null || !role.isTextual() || role.asText().isBlank()) {
      return MemoryOutcome.failed(
          CompatArgs.invalid("'" + where + ".role' must be a non-blank string."));
    }
    JsonNode content = entry.get("content");
    if (content == null || !content.isTextual() || content.asText().isBlank()) {
      return MemoryOutcome.failed(
          CompatArgs.invalid("'" + where + ".content' must be a non-blank string."));
    }
    JsonNode name = entry.get("name");
    boolean named = name != null && !name.isNull();
    if (named && (!name.isTextual() || name.asText().isBlank())) {
      return MemoryOutcome.failed(
          CompatArgs.invalid("'" + where + ".name' must be a non-blank string when given."));
    }
    if (role.asText().equals(SYSTEM_ROLE)) {
      return MemoryOutcome.ok(Optional.empty());
    }
    return MemoryOutcome.ok(
        Optional.of(
            Pending.of(content.asText(), role.asText(), named ? name.asText() : null, metadata)));
  }

  /** One memory to store: its text, role, actor and the metadata stored with it. */
  private record Pending(String text, String role, String actorId, Map<String, String> metadata) {
    static Pending of(String text, String role, String actorId, Map<String, String> caller) {
      Map<String, String> metadata = new LinkedHashMap<>(caller);
      metadata.put(ROLE_KEY, Mem0Metadata.encodeValue(TextNode.valueOf(role)));
      if (actorId != null) {
        metadata.put(ACTOR_KEY, Mem0Metadata.encodeValue(TextNode.valueOf(actorId)));
      }
      return new Pending(text, role, actorId, metadata);
    }
  }

  private static Map<String, Object> added(UUID id, Pending memory) {
    Map<String, Object> item = new LinkedHashMap<>();
    item.put("id", id.toString());
    item.put("memory", memory.text());
    item.put("event", "ADD");
    item.put(ACTOR_KEY, memory.actorId());
    item.put(ROLE_KEY, memory.role());
    return item;
  }

  /** {@code top_k} or {@code limit}, two names for one value, from 1 to 100. */
  private static MemoryOutcome<Integer> topK(Integer topK, Integer limit) {
    MemoryOutcome<Integer> k = CompatArgs.oneOf("top_k", topK, "limit", limit);
    if (k.isFailed()) {
      return k;
    }
    if (k.value() == null) {
      return MemoryOutcome.ok(DEFAULT_TOP_K);
    }
    if (k.value() < 1 || k.value() > MAX_TOP_K) {
      String name = topK != null ? "top_k" : "limit";
      return MemoryOutcome.failed(
          CompatArgs.invalid("'" + name + "' must be between 1 and " + MAX_TOP_K + "."));
    }
    return k;
  }

  /** The one Data API filter for a read's scopes. */
  private static MemoryOutcome<ObjectNode> filter(String tool, JsonNode filters, Ids ids) {
    Ids given = ids == null ? Ids.NONE : ids;
    MemoryOutcome<List<Mem0Scope>> scopes = Mem0Filters.parse(tool, filters, given.asMap());
    return scopes.isFailed()
        ? MemoryOutcome.failed(scopes.failure())
        : MemoryOutcome.ok(andEachBranch(Mem0Filters.toSingleFilter(scopes.value())));
  }

  /**
   * Makes each {@code $or} branch one {@code $and}. The Data API does not AND the keys of an object
   * inside {@code $or}: it adds every key, and every operator of a key, to the {@code $or} itself,
   * so {@code {"$or":[{"a":1,"b":2},{"c":3}]}} reads as {@code a=1 OR b=2 OR c=3}. A branch with
   * more than one condition is therefore rewritten as {@code {"$and":[{"a":1},{"b":2}]}}, one
   * condition per entry. A filter without {@code $or} is returned as is: at the top level the keys
   * are ANDed.
   */
  static ObjectNode andEachBranch(ObjectNode filter) {
    JsonNode or = filter.get("$or");
    if (or == null || !or.isArray()) {
      return filter;
    }
    ArrayNode branches = JsonNodeFactory.instance.arrayNode();
    for (JsonNode branch : or) {
      ArrayNode conditions = JsonNodeFactory.instance.arrayNode();
      branch
          .properties()
          .forEach(
              field -> {
                JsonNode value = field.getValue();
                boolean operators =
                    value.isObject()
                        && value.size() > 1
                        && value.propertyStream().allMatch(op -> op.getKey().startsWith("$"));
                if (operators) {
                  value
                      .properties()
                      .forEach(
                          op ->
                              conditions.add(
                                  JsonNodeFactory.instance
                                      .objectNode()
                                      .set(
                                          field.getKey(),
                                          JsonNodeFactory.instance
                                              .objectNode()
                                              .set(op.getKey(), op.getValue()))));
                } else {
                  conditions.add(JsonNodeFactory.instance.objectNode().set(field.getKey(), value));
                }
              });
      branches.add(
          conditions.size() == 1
              ? conditions.get(0)
              : JsonNodeFactory.instance.objectNode().set("$and", conditions));
    }
    return JsonNodeFactory.instance.objectNode().set("$or", branches);
  }

  private static MemoryOutcome<Map<String, String>> encodeMetadata(JsonNode metadata) {
    try {
      return MemoryOutcome.ok(Mem0Metadata.encode(metadata));
    } catch (IllegalArgumentException e) {
      return MemoryOutcome.failed(CompatArgs.invalid("'metadata' must be an object."));
    }
  }

  private static MemoryOutcome<UUID> memoryId(String memoryId) {
    if (memoryId == null || memoryId.isBlank()) {
      return MemoryOutcome.failed(CompatArgs.invalid("'memory_id' is required."));
    }
    return CompatArgs.parseUuid(memoryId)
        .map(MemoryOutcome::ok)
        .orElseGet(
            () ->
                MemoryOutcome.failed(
                    CompatArgs.invalid(
                        "'memory_id' must be a memory id as add_memory returns it (a UUID).")));
  }

  /** The row as it stands after an update: new text, metadata and time on the stored row. */
  private static JsonNode updatedRow(
      JsonNode stored, String text, Map<String, String> metadata, Instant now) {
    ObjectNode row = stored.deepCopy();
    if (text != null) {
      row.put(Mem0Commands.MEMORY, text);
    }
    if (metadata != null) {
      if (metadata.isEmpty()) {
        row.remove(Mem0Commands.METADATA);
      } else {
        ObjectNode map = row.putObject(Mem0Commands.METADATA);
        metadata.forEach(map::put);
      }
    }
    row.put(Mem0Commands.UPDATED_AT, now.toString());
    return row;
  }

  /** One memory as the read tools return it; ids that are not set are left out. */
  private static Map<String, Object> item(JsonNode row) {
    Map<String, Object> item = new LinkedHashMap<>();
    item.put("id", text(row, Mem0Commands.MEMORY_ID));
    item.put("memory", text(row, Mem0Commands.MEMORY));
    for (String column : Mem0Commands.ID_COLUMNS) {
      String value = text(row, column);
      if (value != null) {
        item.put(column, value);
      }
    }
    item.put("metadata", Mem0Metadata.decode(storedMetadata(row.get(Mem0Commands.METADATA))));
    item.put("created_at", text(row, Mem0Commands.CREATED_AT));
    item.put("updated_at", text(row, Mem0Commands.UPDATED_AT));
    return item;
  }

  /** The stored map, which the Data API returns as an object or as a list of [key, value] pairs. */
  private static Map<String, String> storedMetadata(JsonNode node) {
    Map<String, String> stored = new LinkedHashMap<>();
    if (node == null || node.isNull()) {
      return stored;
    }
    if (node.isObject()) {
      node.fields().forEachRemaining(e -> stored.put(e.getKey(), plain(e.getValue())));
    } else if (node.isArray()) {
      for (JsonNode pair : node) {
        if (pair.isArray() && pair.size() == 2) {
          stored.put(pair.get(0).asText(), plain(pair.get(1)));
        }
      }
    }
    return stored;
  }

  private static String plain(JsonNode value) {
    if (value == null || value.isNull()) {
      return null;
    }
    return value.isTextual() ? value.asText() : value.toString();
  }

  private static ToolResponse notFound(UUID id) {
    return MemoryResults.error(
        DocumentException.Code.MCP_MEMORY_NOT_FOUND.get(
            "memoryId", id.toString(), "namespace", KEYSPACE));
  }

  private static String text(JsonNode row, String field) {
    JsonNode value = row.get(field);
    return value == null || value.isNull() ? null : value.asText();
  }

  // The database stores milliseconds, so store exactly what is returned later.
  private static Instant now() {
    return Instant.now().truncatedTo(ChronoUnit.MILLIS);
  }

  private static <T> Uni<T> done(T item) {
    return Uni.createFrom().item(item);
  }
}
