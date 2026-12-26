package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.supermemory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.uuid.Generators;
import com.fasterxml.uuid.NoArgGenerator;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthScope;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryOutcome;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryResults;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableRunner;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableSpec;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.TablePages;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.CompatArgs;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.MemoryFramework;
import io.stargate.sgv2.jsonapi.exception.APIException;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * Runs the Supermemory-compatible tools against {@code mcp_supermemory.memories} through the {@link
 * MemoryTableRunner}. Every call acts in one container: {@code namespace}, else {@code
 * containerTag}, else {@code default}.
 *
 * <p>Only {@code add_memory} runs setup: its insert creates the keyspace, the table and its vector
 * index when they are missing. Search, list and forget never run DDL (apart from the vector index
 * repair every memory search does); on a missing keyspace or table they find no memories.
 *
 * <p>A failed {@link Uni} from the runner (for example an OAuth scope failure) is never recovered,
 * so it reaches the MCP transport as is.
 */
@ApplicationScoped
public class SupermemoryAdapter {
  static final String KEYSPACE = MemoryFramework.SUPERMEMORY.keyspace();
  static final String DEFAULT_CONTAINER = "default";
  static final int MAX_CONTAINER_LENGTH = 128;
  static final int MAX_CONTENT_LENGTH = 200_000;
  static final int MAX_QUERY_LENGTH = 1_000;
  static final int MAX_ID_LENGTH = 128;
  static final int DEFAULT_SEARCH_LIMIT = 10;
  static final int MAX_SEARCH_LIMIT = 50;
  static final int DEFAULT_PAGE = 1;
  static final int DEFAULT_LIMIT = 10;
  static final int MAX_LIMIT = 50;
  static final int MAX_IDS = 100;

  private static final String SEARCH_TOOL = "search_memory";
  private static final String MODE_MEMORIES = "memories";
  private static final String MODE_HYBRID = "hybrid";
  private static final String MODE_CHUNKS = "chunks";

  private static final NoArgGenerator UUID_V7_GENERATOR = Generators.timeBasedEpochGenerator();
  private static final MemoryTableSpec TABLE = SupermemoryCommands.SPEC;

  private final MemoryTableRunner tables;

  @Inject
  public SupermemoryAdapter(MemoryTableRunner tables) {
    this.tables = tables;
  }

  /** Stores {@code content} as one memory. The write is synchronous, so the status is done. */
  public Uni<ToolResponse> add(String content, String namespace, String containerTag) {
    return guarded(
        McpOAuthScope.WRITE,
        () -> {
          MemoryOutcome<String> container = container(namespace, containerTag);
          if (container.isFailed()) {
            return done(container.failure());
          }
          Optional<ToolResponse> invalid =
              CompatArgs.requireText("content", content, MAX_CONTENT_LENGTH);
          if (invalid.isPresent()) {
            return done(invalid.get());
          }
          String c = container.value();
          UUID id = UUID_V7_GENERATOR.generate();
          return tables
              .write(KEYSPACE, TABLE, SupermemoryCommands.insert(c, id, content, now()))
              .map(o -> o.isFailed() ? o.failure() : MemoryResults.success(saved(c, id)));
        });
  }

  /**
   * Vector search in one container, most similar first. {@code includeStructuredPassages} changes
   * nothing: this table holds memories, not documents, so {@code passages} is always empty.
   */
  public Uni<ToolResponse> search(
      String query,
      Integer limit,
      String searchMode,
      Boolean includeStructuredPassages,
      String cursor,
      JsonNode filter,
      List<String> namespaces,
      String namespace,
      String containerTag) {
    return guarded(
        McpOAuthScope.READ,
        () -> {
          MemoryOutcome<String> container = container(namespace, containerTag);
          if (container.isFailed()) {
            return done(container.failure());
          }
          Optional<ToolResponse> invalid = CompatArgs.requireText("query", query, MAX_QUERY_LENGTH);
          if (invalid.isPresent()) {
            return done(invalid.get());
          }
          int wanted = limit == null ? DEFAULT_SEARCH_LIMIT : limit;
          if (wanted < 1 || wanted > MAX_SEARCH_LIMIT) {
            return done(
                CompatArgs.invalid("'limit' must be between 1 and " + MAX_SEARCH_LIMIT + "."));
          }
          if (searchMode != null) {
            if (searchMode.equals(MODE_CHUNKS)) {
              return done(
                  CompatArgs.notSupported(
                      SEARCH_TOOL,
                      "searchMode",
                      "\"chunks\" is not supported because this endpoint stores memories only; use"
                          + " \"memories\" or \"hybrid\"."));
            }
            if (!searchMode.equals(MODE_MEMORIES) && !searchMode.equals(MODE_HYBRID)) {
              return done(
                  CompatArgs.invalid(
                      "'searchMode' must be \""
                          + MODE_MEMORIES
                          + "\", \""
                          + MODE_HYBRID
                          + "\", or \""
                          + MODE_CHUNKS
                          + "\"."));
            }
          }
          if (cursor != null) {
            return done(
                CompatArgs.notSupported(
                    SEARCH_TOOL,
                    "cursor",
                    "vector search pagination with 'cursor' is not supported on this endpoint."));
          }
          if (filter != null && !filter.isNull() && !filter.isMissingNode()) {
            return done(
                CompatArgs.notSupported(
                    SEARCH_TOOL,
                    "filter",
                    "metadata 'filter' expressions are not supported on this endpoint."));
          }
          if (namespaces != null) {
            return done(
                CompatArgs.notSupported(
                    SEARCH_TOOL,
                    "namespaces",
                    "searching across multiple 'namespaces' is not supported; pass a single"
                        + " 'namespace' instead."));
          }
          String c = container.value();
          long started = System.nanoTime();
          return searchRows(c, query, wanted)
              .map(
                  o -> {
                    if (o.isFailed()) {
                      return o.failure();
                    }
                    List<Map<String, Object>> results =
                        o.value().stream().map(SupermemoryAdapter::idAndText).toList();
                    Map<String, Object> payload = new LinkedHashMap<>();
                    payload.put("query", query);
                    payload.put("namespace", c);
                    payload.put("containerTag", c);
                    payload.put("results", results);
                    payload.put("passages", List.of());
                    payload.put("total", results.size());
                    payload.put("timing", (System.nanoTime() - started) / 1_000_000);
                    return MemoryResults.success(payload);
                  });
        });
  }

  /**
   * One page of a container, newest first. For pages starting before {@link
   * SupermemoryCommands#COUNT_CAP}, a single pass reads the container's pages, keeps only the
   * {@code limit} rows in the requested page window, and counts total items up to the cap so the
   * partition is never scanned twice. A page starting at or past the cap reads ids only for {@code
   * totalItems} and returns no entries.
   */
  public Uni<ToolResponse> list(
      Integer page, Integer limit, String namespace, String containerTag) {
    return guarded(
        McpOAuthScope.READ,
        () -> {
          MemoryOutcome<String> container = container(namespace, containerTag);
          if (container.isFailed()) {
            return done(container.failure());
          }
          int p = page == null ? DEFAULT_PAGE : page;
          int l = limit == null ? DEFAULT_LIMIT : limit;
          if (p < 1) {
            return done(CompatArgs.invalid("'page' must be 1 or more."));
          }
          if (l < 1 || l > MAX_LIMIT) {
            return done(CompatArgs.invalid("'limit' must be between 1 and " + MAX_LIMIT + "."));
          }
          String c = container.value();
          long from = (long) (p - 1) * l;
          if (from >= SupermemoryCommands.COUNT_CAP) {
            return count(c)
                .map(
                    counted ->
                        counted.isFailed()
                            ? counted.failure()
                            : listed(p, l, List.of(), counted.value()));
          }
          long until = Math.min(from + l, SupermemoryCommands.COUNT_CAP);
          Window window = new Window(from, until, SupermemoryCommands.COUNT_CAP);
          return TablePages.forEach(
                  state ->
                      tables.read(
                          KEYSPACE,
                          TABLE,
                          SupermemoryCommands.list(c, SupermemoryCommands.COUNT_CAP, state)),
                  window::take)
              .map(
                  failure ->
                      failure.orElseGet(
                          () ->
                              listed(
                                  p,
                                  l,
                                  window.kept,
                                  (int) Math.min(window.seen, SupermemoryCommands.COUNT_CAP))));
        });
  }

  /**
   * Deletes memories from one container. {@code ids} win over {@code content}. Each id is looked up
   * first, so an unknown id is reported in {@code errors} and never deleted blindly. With {@code
   * content}, it searches the container's closest memories and deletes the first whose stripped
   * text equals the stripped {@code content}; with none, it deletes nothing and returns them as
   * {@code candidates}.
   *
   * <p>An id given twice is deleted once, and the repeat is reported as not found. {@code content}
   * over the limit is refused even when {@code ids} win.
   */
  public Uni<ToolResponse> forget(
      List<String> ids, String content, String namespace, String containerTag) {
    return guarded(
        McpOAuthScope.WRITE,
        () -> {
          MemoryOutcome<String> container = container(namespace, containerTag);
          if (container.isFailed()) {
            return done(container.failure());
          }
          if (content != null && content.length() > MAX_CONTENT_LENGTH) {
            return done(CompatArgs.tooLong("content", MAX_CONTENT_LENGTH));
          }
          String c = container.value();
          if (ids != null) {
            if (ids.isEmpty() || ids.size() > MAX_IDS) {
              return done(CompatArgs.invalid("'ids' must hold 1 to " + MAX_IDS + " ids."));
            }
            for (String id : ids) {
              if (id == null || id.isBlank()) {
                return done(CompatArgs.invalid("'ids' must not hold a blank id."));
              }
              if (id.length() > MAX_ID_LENGTH) {
                return done(
                    CompatArgs.invalid(
                        "'ids' entries must be at most " + MAX_ID_LENGTH + " characters."));
              }
            }
            return forgetIds(c, ids);
          }
          if (content == null || content.isBlank()) {
            return done(CompatArgs.invalid("forget_memory needs 'ids' or a non-blank 'content'."));
          }
          return forgetContent(c, content.strip());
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
   * Vector-searches a container across any database pages until {@code limit} rows arrive or there
   * is no next page.
   */
  private Uni<MemoryOutcome<List<JsonNode>>> searchRows(String container, String query, int limit) {
    return Uni.createFrom()
        .deferred(
            () -> {
              List<JsonNode> rows = new ArrayList<>();
              return TablePages.forEach(
                      pageState ->
                          tables.search(
                              KEYSPACE,
                              TABLE,
                              SupermemoryCommands.search(container, query, limit, pageState)),
                      page -> {
                        for (JsonNode row : page) {
                          if (rows.size() >= limit) {
                            return false;
                          }
                          rows.add(row);
                        }
                        return rows.size() < limit;
                      })
                  .map(
                      failure ->
                          failure
                              .map(MemoryOutcome::<List<JsonNode>>failed)
                              .orElseGet(() -> MemoryOutcome.ok(rows)));
            });
  }

  /** Counts a container's ids page by page, stopping at the cap. */
  private Uni<MemoryOutcome<Integer>> count(String container) {
    return Uni.createFrom()
        .deferred(
            () -> {
              AtomicInteger counted = new AtomicInteger();
              return TablePages.forEach(
                      state ->
                          tables.read(
                              KEYSPACE, TABLE, SupermemoryCommands.listIds(container, state)),
                      ids -> counted.addAndGet(ids.size()) < SupermemoryCommands.COUNT_CAP)
                  .map(
                      failure ->
                          failure.isPresent()
                              ? MemoryOutcome.<Integer>failed(failure.get())
                              : MemoryOutcome.ok(
                                  Math.min(counted.get(), SupermemoryCommands.COUNT_CAP)));
            });
  }

  /** Keeps the rows of one list page while counting up to {@code cap} in a single pass. */
  private static final class Window {
    private final long from;
    private final long until;
    private final long cap;
    private final List<JsonNode> kept = new ArrayList<>();
    private long seen;

    private Window(long from, long until, long cap) {
      this.from = from;
      this.until = until;
      this.cap = cap;
    }

    /**
     * Takes one page of rows; returns whether more rows are needed to finish counting up to cap.
     */
    private boolean take(List<JsonNode> rows) {
      for (JsonNode row : rows) {
        if (seen >= from && seen < until) {
          kept.add(row);
        }
        seen++;
        if (seen >= cap) {
          return false;
        }
      }
      return seen < cap;
    }
  }

  /** The list result; {@code rows} are the requested page's rows. */
  private static ToolResponse listed(int page, int limit, List<JsonNode> rows, int totalItems) {
    List<Map<String, Object>> entries = rows.stream().map(SupermemoryAdapter::entry).toList();
    Map<String, Object> pagination = new LinkedHashMap<>();
    pagination.put("currentPage", page);
    pagination.put("limit", limit);
    pagination.put("totalItems", totalItems);
    pagination.put("totalPages", (totalItems + limit - 1) / limit);
    Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("memoryEntries", entries);
    payload.put("pagination", pagination);
    return MemoryResults.success(payload);
  }

  /**
   * Forgets each id in order; preserves already-deleted ids when a later id hits a runner failure.
   */
  private Uni<ToolResponse> forgetIds(String container, List<String> ids) {
    List<Map<String, Object>> forgotten = new ArrayList<>();
    List<Map<String, Object>> errors = new ArrayList<>();
    Uni<Optional<ToolResponse>> chain = Uni.createFrom().item(Optional.empty());
    for (String given : ids) {
      chain =
          chain.flatMap(
              failure ->
                  failure.isPresent()
                      ? done(failure)
                      : forgetId(container, given, forgotten, errors));
    }
    return chain.map(
        failure -> {
          if (failure.isEmpty()) {
            return forgetResult(container, forgotten, errors, List.of());
          }
          if (forgotten.isEmpty()) {
            return failure.get();
          }
          Map<String, Object> partial = new LinkedHashMap<>();
          partial.put("namespace", container);
          partial.put("containerTag", container);
          partial.put(
              "message",
              "Forgot "
                  + forgotten.size()
                  + (forgotten.size() == 1 ? " memory" : " memories")
                  + " before an error; 'forgotten' lists the deleted ones.");
          partial.put("forgotten", forgotten);
          if (!errors.isEmpty()) {
            partial.put("idErrors", errors);
          }
          return MemoryResults.errorWith(failure.get(), partial);
        });
  }

  private Uni<Optional<ToolResponse>> forgetId(
      String container,
      String given,
      List<Map<String, Object>> forgotten,
      List<Map<String, Object>> errors) {
    Optional<UUID> id = CompatArgs.parseUuid(given);
    if (id.isEmpty()) {
      errors.add(
          idError(
              given,
              RequestException.Code.MCP_MEMORY_INVALID_ARGUMENT.get(
                  "detail",
                  "'"
                      + given
                      + "' is not a memory id. Use an id from search_memory or list_memories.")));
      return done(Optional.empty());
    }
    return tables
        .read(KEYSPACE, TABLE, SupermemoryCommands.findByKey(container, id.get()))
        .flatMap(
            found -> {
              if (found.isFailed()) {
                return done(Optional.of(found.failure()));
              }
              Optional<JsonNode> row = found.value().flatMap(SupermemoryAdapter::document);
              if (row.isEmpty()) {
                errors.add(notFound(given, container, id.get()));
                return done(Optional.<ToolResponse>empty());
              }
              return tables
                  .runIfExists(KEYSPACE, TABLE, SupermemoryCommands.delete(container, id.get()))
                  .map(
                      deleted -> {
                        if (deleted.isFailed()) {
                          return Optional.of(deleted.failure());
                        }
                        if (deleted.value().isEmpty()) {
                          // The table was dropped between the lookup and the delete.
                          errors.add(notFound(given, container, id.get()));
                        } else {
                          forgotten.add(
                              forgottenEntry(
                                  id.get().toString(),
                                  text(row.get(), SupermemoryCommands.CONTENT)));
                        }
                        return Optional.<ToolResponse>empty();
                      });
            });
  }

  private Uni<ToolResponse> forgetContent(String container, String wanted) {
    return searchRows(container, wanted, DEFAULT_SEARCH_LIMIT)
        .flatMap(
            o -> {
              if (o.isFailed()) {
                return done(o.failure());
              }
              List<JsonNode> closest = o.value();
              Optional<JsonNode> match =
                  closest.stream()
                      .filter(
                          row -> {
                            String text = text(row, SupermemoryCommands.CONTENT);
                            return text != null && text.strip().equals(wanted);
                          })
                      .findFirst();
              List<Map<String, Object>> candidates =
                  closest.stream().map(SupermemoryAdapter::idAndText).toList();
              if (match.isEmpty()) {
                return done(forgetResult(container, List.of(), List.of(), candidates));
              }
              UUID id = UUID.fromString(text(match.get(), SupermemoryCommands.MEMORY_ID));
              return tables
                  .runIfExists(KEYSPACE, TABLE, SupermemoryCommands.delete(container, id))
                  .map(
                      deleted -> {
                        if (deleted.isFailed()) {
                          return deleted.failure();
                        }
                        if (deleted.value().isEmpty()) {
                          // The table was dropped between the search and the delete.
                          return forgetResult(container, List.of(), List.of(), List.of());
                        }
                        return forgetResult(
                            container,
                            List.of(
                                forgottenEntry(
                                    id.toString(), text(match.get(), SupermemoryCommands.CONTENT))),
                            List.of(),
                            List.of());
                      });
            });
  }

  /**
   * Resolves the container from its two names. Each name is checked on its own first, so an error
   * names the argument the caller set.
   */
  private static MemoryOutcome<String> container(String namespace, String containerTag) {
    Optional<ToolResponse> invalid =
        checkContainer("namespace", namespace)
            .or(() -> checkContainer("containerTag", containerTag));
    if (invalid.isPresent()) {
      return MemoryOutcome.failed(invalid.get());
    }
    return CompatArgs.oneOf("namespace", namespace, "containerTag", containerTag)
        .map(chosen -> chosen == null ? DEFAULT_CONTAINER : chosen);
  }

  private static Optional<ToolResponse> checkContainer(String name, String value) {
    Optional<ToolResponse> blank = CompatArgs.requireNonBlank(name, value);
    if (blank.isPresent() || value == null || value.length() <= MAX_CONTAINER_LENGTH) {
      return blank;
    }
    return Optional.of(CompatArgs.tooLong(name, MAX_CONTAINER_LENGTH));
  }

  private static Map<String, Object> saved(String container, UUID id) {
    Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("action", "save");
    payload.put("success", true);
    payload.put("namespace", container);
    payload.put("containerTag", container);
    payload.put("message", "Saved the memory in container '" + container + "'.");
    payload.put("id", id.toString());
    payload.put("status", "done");
    return payload;
  }

  private static ToolResponse forgetResult(
      String container,
      List<Map<String, Object>> forgotten,
      List<Map<String, Object>> errors,
      List<Map<String, Object>> candidates) {
    Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("action", "forget");
    payload.put("success", !forgotten.isEmpty());
    payload.put("namespace", container);
    payload.put("containerTag", container);
    payload.put("message", forgetMessage(forgotten.size(), errors.size(), candidates.size()));
    if (!forgotten.isEmpty()) {
      payload.put("id", forgotten.getFirst().get("id"));
    }
    payload.put("forgotten", forgotten);
    payload.put("errors", errors);
    payload.put("candidates", candidates);
    return MemoryResults.success(payload);
  }

  private static String forgetMessage(int forgotten, int errors, int candidates) {
    if (forgotten > 0) {
      String done = "Forgot " + forgotten + (forgotten == 1 ? " memory." : " memories.");
      return errors == 0
          ? done
          : done + " " + errors + (errors == 1 ? " id was" : " ids were") + " not forgotten.";
    }
    if (errors > 0) {
      return "Nothing was forgotten. See errors for each id.";
    }
    if (candidates > 0) {
      return "Nothing was forgotten: no memory matches the content exactly. To forget one of the"
          + " closest memories in candidates, call forget_memory with its id.";
    }
    return "Nothing was forgotten: no memory matches the content.";
  }

  private static Map<String, Object> entry(JsonNode row) {
    Map<String, Object> entry = new LinkedHashMap<>();
    entry.put("id", text(row, SupermemoryCommands.MEMORY_ID));
    entry.put("memory", text(row, SupermemoryCommands.CONTENT));
    // Memories are stored as written and deleted when forgotten, so each has one live version.
    entry.put("version", 1);
    entry.put("isLatest", true);
    entry.put("isForgotten", false);
    entry.put("createdAt", text(row, SupermemoryCommands.CREATED_AT));
    entry.put("updatedAt", text(row, SupermemoryCommands.UPDATED_AT));
    return entry;
  }

  private static Map<String, Object> idAndText(JsonNode row) {
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("id", text(row, SupermemoryCommands.MEMORY_ID));
    result.put("text", text(row, SupermemoryCommands.CONTENT));
    return result;
  }

  private static Map<String, Object> forgottenEntry(String id, String memory) {
    Map<String, Object> entry = new LinkedHashMap<>();
    entry.put("id", id);
    entry.put("memory", memory);
    return entry;
  }

  private static Map<String, Object> notFound(String given, String container, UUID id) {
    return idError(
        given,
        DocumentException.Code.MCP_MEMORY_NOT_FOUND.get(
            "memoryId", id.toString(), "location", "in container '" + container + "'"));
  }

  /** A per-id entry of {@code errors}; the text starts with the Data API error code. */
  private static Map<String, Object> idError(String given, APIException e) {
    Map<String, Object> error = new LinkedHashMap<>();
    error.put("id", given);
    error.put("error", e.code + ": " + e.body);
    return error;
  }

  private static Optional<JsonNode> document(CommandResult result) {
    return TablePages.documents(result).stream().findFirst();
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
