package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.fasterxml.uuid.Generators;
import com.fasterxml.uuid.NoArgGenerator;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.CommandStatus;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthScope;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryOutcome;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryResults;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableRunner;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableSpec;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.TablePages;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.CompatArgs;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.MemoryFramework;
import io.stargate.sgv2.jsonapi.config.OperationsConfig;
import io.stargate.sgv2.jsonapi.exception.DocumentException;
import io.stargate.sgv2.jsonapi.exception.RequestException;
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;
import java.util.function.Supplier;

/**
 * Runs the Mem0-compatible tools against {@code mcp_mem0.memories} through the {@link
 * MemoryTableRunner}. Memories are stored as given: there is no extraction, no rewrite and no
 * score.
 *
 * <p>Only {@code add_memory} runs setup: its insert creates the keyspace, the table and its indexes
 * when they are missing. The other tools never run DDL (apart from the vector index repair every
 * memory search does); on a missing keyspace or table they find no memories.
 *
 * <p>Reads take their scopes from {@link Mem0Filters}; several branches run as one query with one
 * {@code $or}, each branch of it one {@code $and} (see {@link Mem0Filters#toSingleFilter}). Every
 * read is bounded: {@code search_memories} keeps at most {@code top_k} rows, {@code get_memories}
 * at most {@code page_size} (taking its total count from {@link CommandStatus#SORTED_ROW_COUNT}
 * when {@code from < ID_CAP}), and {@code delete_all_memories} reads ids only, at most {@value
 * Mem0Commands#ID_CAP} of them (one more to tell whether more remain).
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

  /** The most entries {@code add_memory} takes in {@code messages}, system turns included. */
  static final int MAX_MESSAGES = 100;

  /**
   * The most characters of {@code text}, {@code query}, and each stored message's {@code content}.
   */
  static final int MAX_TEXT_LENGTH = 10_000;

  /** How many deletes {@code delete_all_memories} runs at once. */
  static final int DELETE_CONCURRENCY = 8;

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
   * <p>{@code messages} holds at most {@value #MAX_MESSAGES} entries, and {@code text} and each
   * stored message's {@code content} at most {@value #MAX_TEXT_LENGTH} characters. Every argument
   * is checked before anything is stored.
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
    return guarded(
        McpOAuthScope.WRITE,
        () -> {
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
          // infer is accepted either way: false is what this endpoint does, and true is Mem0's
          // default.
          MemoryOutcome<List<Pending>> pending = pending(text, messages, encoded.value());
          if (pending.isFailed()) {
            return done(pending.failure());
          }
          Map<String, String> idColumns = given.asMap();
          if (given.userId() == null && given.agentId() == null && given.runId() == null) {
            // Mem0 stores a write with no user, agent or run under its default user. An app id
            // alone would leave the memory outside the default scope.
            Map<String, String> withUser = new LinkedHashMap<>();
            withUser.put(Mem0Commands.USER_ID, Mem0Filters.DEFAULT_USER);
            withUser.putAll(idColumns);
            idColumns = withUser;
          }
          Map<String, String> columns = idColumns;
          List<Pending> memories = pending.value();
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
   * several branches), follows page states, and keeps the first {@code top_k} distinct memories.
   */
  public Uni<ToolResponse> search(
      String query,
      JsonNode filters,
      Ids ids,
      Integer topK,
      Integer limit,
      Double threshold,
      Boolean enableGraph) {
    return guarded(
        McpOAuthScope.READ,
        () -> {
          Optional<ToolResponse> badQuery = CompatArgs.requireText("query", query, MAX_TEXT_LENGTH);
          if (badQuery.isPresent()) {
            return done(badQuery.get());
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
                                      "results", kept.stream().map(Mem0Adapter::item).toList()))));
        });
  }

  /**
   * One page of the scopes' memories, newest first, with the number of matching memories (capped at
   * {@value Mem0Commands#ID_CAP}) and the next and previous page numbers. The rows are sorted in
   * memory and read in chunks with a skip. When {@code from < ID_CAP}, the total matching count is
   * taken from {@link CommandStatus#SORTED_ROW_COUNT} on the sorted read so no parallel ID scan is
   * needed; a page that starts at or past the cap reads no rows and counts IDs up to the cap.
   */
  public Uni<ToolResponse> list(
      JsonNode filters,
      Ids ids,
      Integer page,
      Integer pageSize,
      Integer topK,
      Boolean enableGraph) {
    return guarded(
        McpOAuthScope.READ,
        () -> {
          if (Boolean.TRUE.equals(enableGraph)) {
            return done(CompatArgs.notSupported(LIST_TOOL, "enable_graph", NO_GRAPH));
          }
          int p = page == null ? 1 : page;
          int size = pageSize == null ? DEFAULT_PAGE_SIZE : pageSize;
          if (p < 1) {
            return done(CompatArgs.invalid("'page' must be 1 or more."));
          }
          if (size < 1 || size > MAX_PAGE_SIZE) {
            return done(
                CompatArgs.invalid("'page_size' must be between 1 and " + MAX_PAGE_SIZE + "."));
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
          if (from >= Mem0Commands.ID_CAP) {
            return count(filter.value())
                .map(
                    counted ->
                        counted.isFailed()
                            ? counted.failure()
                            : listResponse(p, size, counted.value(), List.of()));
          }
          return sortedRows(
                  filter.value(), (int) from, (int) Math.min(wanted, Mem0Commands.ID_CAP - from))
              .flatMap(
                  sorted -> {
                    if (sorted.isFailed()) {
                      return done(sorted.failure());
                    }
                    SortedPage result = sorted.value();
                    if (result.totalCount() != null) {
                      return done(listResponse(p, size, result.totalCount(), result.rows()));
                    }
                    return count(filter.value())
                        .map(
                            counted ->
                                counted.isFailed()
                                    ? counted.failure()
                                    : listResponse(p, size, counted.value(), result.rows()));
                  });
        });
  }

  private static ToolResponse listResponse(int page, int size, int count, List<JsonNode> rows) {
    Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("count", count);
    payload.put("next", (long) page * size < count ? page + 1 : null);
    payload.put("previous", page > 1 ? page - 1 : null);
    payload.put("results", rows.stream().map(Mem0Adapter::item).toList());
    return MemoryResults.success(payload);
  }

  /** One memory by its id. */
  public Uni<ToolResponse> get(String memoryId) {
    return guarded(
        McpOAuthScope.READ,
        () -> {
          MemoryOutcome<UUID> id = memoryId(memoryId);
          if (id.isFailed()) {
            return done(id.failure());
          }
          return find(id.value())
              .map(
                  found ->
                      found.isFailed()
                          ? found.failure()
                          : MemoryResults.success(item(found.value())));
        });
  }

  /**
   * Replaces a memory's text, its metadata, or both. New text is embedded again; new metadata
   * replaces all the stored metadata. The id columns never change. The memory is looked up first,
   * because an update on a missing key would store a new row. A delete that lands between the
   * lookup and the update still leaves such a row, without ids, so only the tools that take a
   * memory id reach it.
   */
  public Uni<ToolResponse> update(String memoryId, String text, String data, JsonNode metadata) {
    return guarded(
        McpOAuthScope.WRITE,
        () -> {
          MemoryOutcome<UUID> id = memoryId(memoryId);
          if (id.isFailed()) {
            return done(id.failure());
          }
          Optional<ToolResponse> invalidText =
              checkOptionalText("text", text).or(() -> checkOptionalText("data", data));
          if (invalidText.isPresent()) {
            return done(invalidText.get());
          }
          MemoryOutcome<String> newText = CompatArgs.oneOf("text", text, "data", data);
          if (newText.isFailed()) {
            return done(newText.failure());
          }
          MemoryOutcome<Map<String, String>> encoded = encodeMetadata(metadata);
          if (encoded.isFailed()) {
            return done(encoded.failure());
          }
          boolean metadataGiven =
              metadata != null && !metadata.isNull() && !metadata.isMissingNode();
          if (newText.value() == null && !metadataGiven) {
            return done(
                CompatArgs.invalid(
                    "update_memory needs new 'text' (or 'data', another name for it) or"
                        + " 'metadata'."));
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
                        .runIfExists(
                            KEYSPACE,
                            TABLE,
                            Mem0Commands.update(id.value(), newText.value(), newMetadata, now))
                        .map(
                            updated -> {
                              if (updated.isFailed()) {
                                return updated.failure();
                              }
                              if (updated.value().isEmpty()) {
                                return notFound(id.value());
                              }
                              return MemoryResults.success(
                                  item(
                                      updatedRow(
                                          found.value(), newText.value(), newMetadata, now)));
                            });
                  });
        });
  }

  /** Deletes one memory by its id; an unknown id is not found. */
  public Uni<ToolResponse> delete(String memoryId) {
    return guarded(
        McpOAuthScope.WRITE,
        () -> {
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
                              .runIfExists(KEYSPACE, TABLE, Mem0Commands.delete(id.value()))
                              .map(
                                  deleted -> {
                                    if (deleted.isFailed()) {
                                      return deleted.failure();
                                    }
                                    if (deleted.value().isEmpty()) {
                                      return notFound(id.value());
                                    }
                                    return MemoryResults.success(
                                        Map.of("message", "Memory deleted successfully!"));
                                  }));
        });
  }

  /**
   * Deletes every memory that has all the given ids; at least one id is needed. It lists the
   * matching ids page by page, at most {@value Mem0Commands#ID_CAP}, and deletes them by key, up to
   * {@value #DELETE_CONCURRENCY} at a time. When more match, it deletes those and returns {@code
   * MCP_MEMORY_DELETE_LIMIT_REACHED}, so the caller can call again for the rest.
   */
  public Uni<ToolResponse> deleteAll(Ids ids) {
    return guarded(
        McpOAuthScope.WRITE,
        () -> {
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
          ObjectNode filter = Mem0Scope.ofExactIds(columns, null, null, null).toFilter();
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
                      failure.isPresent() ? done(failure.get()) : deleteEach(matching, more[0]));
        });
  }

  /**
   * Checks authorization details and the {@code mcp-memory} feature flag before validating tool
   * arguments or running preliminary reads.
   */
  private Uni<ToolResponse> guarded(
      McpOAuthScope requiredScope, Supplier<Uni<ToolResponse>> action) {
    return Uni.createFrom()
        .deferred(
            () -> {
              Optional<ToolResponse> denied = tables.checkAccess(KEYSPACE, requiredScope);
              return denied.isPresent() ? done(denied.get()) : action.get();
            });
  }

  /**
   * Deletes the ids by key, at most {@value #DELETE_CONCURRENCY} at a time. The first failure stops
   * any new delete; the deletes already running finish and are counted, so {@code deleted} is
   * exact.
   */
  private Uni<ToolResponse> deleteEach(List<UUID> ids, boolean more) {
    // The deletes finish on whatever thread the database answers on, so the state is atomic.
    AtomicInteger deleted = new AtomicInteger();
    AtomicReference<ToolResponse> failure = new AtomicReference<>();
    AtomicBoolean stopped = new AtomicBoolean();
    AtomicBoolean tableMissing = new AtomicBoolean();
    return Multi.createFrom()
        .iterable(ids)
        .select()
        .first(id -> !stopped.get())
        .onItem()
        .transformToUni(
            id ->
                tables
                    .runIfExists(KEYSPACE, TABLE, Mem0Commands.delete(id))
                    .invoke(
                        outcome -> {
                          if (outcome.isFailed()) {
                            failure.compareAndSet(null, outcome.failure());
                            stopped.set(true);
                          } else if (outcome.value().isEmpty()) {
                            // The table is gone, so nothing is left to delete.
                            tableMissing.set(true);
                            stopped.set(true);
                          } else {
                            deleted.incrementAndGet();
                          }
                        }))
        .merge(DELETE_CONCURRENCY)
        .onItem()
        .ignoreAsUni()
        .map(ignored -> deletedAll(deleted.get(), more && !tableMissing.get(), failure.get()));
  }

  /**
   * Rows from a sorted list read plus the server-reported total sorted row count when available.
   */
  private record SortedPage(List<JsonNode> rows, Integer totalCount) {}

  /**
   * Rows {@code from} to {@code from + wanted} of the scopes, newest first. The sort runs in memory
   * and returns no page state, so the rows are read in chunks of at most the operations page size,
   * each with a skip, until enough arrive or a chunk comes back short.
   */
  private Uni<MemoryOutcome<SortedPage>> sortedRows(ObjectNode filter, int from, int wanted) {
    int chunk = operations.defaultPageSize();
    return Uni.createFrom()
        .deferred(
            () -> {
              List<JsonNode> kept = new ArrayList<>();
              Set<String> keptIds = new HashSet<>();
              int[] offset = {from};
              Integer[] totalCount = new Integer[1];
              ToolResponse[] failure = new ToolResponse[1];
              return inOrder(
                      Integer.MAX_VALUE,
                      i -> {
                        int requested = Math.min(chunk, wanted - kept.size());
                        return tables
                            .read(KEYSPACE, TABLE, Mem0Commands.list(filter, offset[0], requested))
                            .map(
                                outcome -> {
                                  if (outcome.isFailed()) {
                                    failure[0] = outcome.failure();
                                    return false;
                                  }
                                  if (outcome.value().isEmpty()) {
                                    if (i > 0) {
                                      failure[0] = TablePages.tableUnavailableDuringRead();
                                    } else if (totalCount[0] == null && kept.isEmpty()) {
                                      totalCount[0] = 0;
                                    }
                                    return false;
                                  }
                                  CommandResult result = outcome.value().get();
                                  if (totalCount[0] == null) {
                                    totalCount[0] = sortedRowCount(result);
                                  }
                                  List<JsonNode> rows = TablePages.documents(result);
                                  offset[0] += rows.size();
                                  for (JsonNode row : rows) {
                                    if (kept.size() >= wanted) {
                                      break;
                                    }
                                    if (keptIds.add(text(row, Mem0Commands.MEMORY_ID))) {
                                      kept.add(row);
                                    }
                                  }
                                  return rows.size() >= requested && kept.size() < wanted;
                                });
                      })
                  .map(
                      ignored ->
                          failure[0] != null
                              ? MemoryOutcome.<SortedPage>failed(failure[0])
                              : MemoryOutcome.ok(new SortedPage(kept, totalCount[0])));
            });
  }

  private static Integer sortedRowCount(CommandResult result) {
    if (result.status() == null) {
      return null;
    }
    Object raw = result.status().get(CommandStatus.SORTED_ROW_COUNT);
    if (raw instanceof Number count) {
      return Math.min(count.intValue(), Mem0Commands.ID_CAP);
    }
    return null;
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
    final class State {
      int next;
      boolean done;
    }
    return Multi.createBy()
        .repeating()
        .uni(
            State::new,
            state ->
                step.apply(state.next)
                    .map(
                        more -> {
                          state.next++;
                          state.done = !more || state.next >= steps;
                          return state;
                        }))
        .whilst(state -> !state.done)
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
              RequestException.Code.MCP_MEMORY_DELETE_LIMIT_REACHED.get(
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
    Optional<ToolResponse> invalidText = checkOptionalText("text", text);
    if (invalidText.isPresent()) {
      return MemoryOutcome.failed(invalidText.get());
    }
    if (messages != null && messages.size() > MAX_MESSAGES) {
      return MemoryOutcome.failed(
          CompatArgs.invalid("'messages' must hold at most " + MAX_MESSAGES + " entries."));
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
      // System prompts are discarded and often exceed MAX_TEXT_LENGTH, so skip the length cap.
      return MemoryOutcome.ok(Optional.empty());
    }
    if (content.asText().length() > MAX_TEXT_LENGTH) {
      return MemoryOutcome.failed(CompatArgs.tooLong(where + ".content", MAX_TEXT_LENGTH));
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
  private MemoryOutcome<ObjectNode> filter(String tool, JsonNode filters, Ids ids) {
    Ids given = ids == null ? Ids.NONE : ids;
    int maxFilterProperties = operations.maxFilterObjectProperties();
    if (maxFilterProperties <= 0) {
      maxFilterProperties = OperationsConfig.DEFAULT_MAX_FILTER_SIZE;
    }
    MemoryOutcome<List<Mem0Scope>> scopes =
        Mem0Filters.parse(tool, filters, given.asMap(), maxFilterProperties);
    return scopes.isFailed()
        ? MemoryOutcome.failed(scopes.failure())
        : MemoryOutcome.ok(Mem0Filters.toSingleFilter(scopes.value()));
  }

  private static Optional<ToolResponse> checkOptionalText(String name, String value) {
    Optional<ToolResponse> blank = CompatArgs.requireNonBlank(name, value);
    if (blank.isPresent() || value == null || value.length() <= MAX_TEXT_LENGTH) {
      return blank;
    }
    return Optional.of(CompatArgs.tooLong(name, MAX_TEXT_LENGTH));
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
            "memoryId", id.toString(), "location", "in this memory store"));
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
