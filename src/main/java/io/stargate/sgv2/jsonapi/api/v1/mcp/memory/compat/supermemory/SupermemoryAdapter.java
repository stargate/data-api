package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.supermemory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.uuid.Generators;
import com.fasterxml.uuid.NoArgGenerator;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryOutcome;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryResults;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableRunner;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableSpec;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.CompatArgs;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.MemoryFramework;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.TablePages;
import io.stargate.sgv2.jsonapi.exception.APIException;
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
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Runs the Supermemory-compatible tools against {@code mcp_supermemory.memories} through the {@link
 * MemoryTableRunner}. Every call acts in one container: {@code namespace}, else {@code
 * containerTag}, else {@code default}.
 *
 * <p>Only {@code add_memory} runs setup: its insert creates the keyspace, the table and its vector
 * index when they are missing. Search, list and forget never run DDL (apart from the vector index
 * repair every memory search does); on a missing keyspace or table they find no memories, unless
 * the memory feature is off, when they return {@code MCP_MEMORY_FEATURE_NOT_ENABLED}.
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
  static final int SEARCH_LIMIT = 10;
  static final int DEFAULT_PAGE = 1;
  static final int DEFAULT_LIMIT = 10;
  static final int MAX_LIMIT = 50;
  static final int MAX_IDS = 100;

  private static final NoArgGenerator UUID_V7_GENERATOR = Generators.timeBasedEpochGenerator();
  private static final MemoryTableSpec TABLE = SupermemoryCommands.SPEC;

  private final MemoryTableRunner tables;

  @Inject
  public SupermemoryAdapter(MemoryTableRunner tables) {
    this.tables = tables;
  }

  /** Stores {@code content} as one memory. The write is synchronous, so the status is done. */
  public Uni<ToolResponse> add(String content, String namespace, String containerTag) {
    MemoryOutcome<String> container = container(namespace, containerTag);
    if (container.isFailed()) {
      return done(container.failure());
    }
    Optional<ToolResponse> invalid = requireText("content", content, MAX_CONTENT_LENGTH);
    if (invalid.isPresent()) {
      return done(invalid.get());
    }
    String c = container.value();
    UUID id = UUID_V7_GENERATOR.generate();
    return tables
        .write(KEYSPACE, TABLE, SupermemoryCommands.insert(c, id, content, now()))
        .map(o -> o.isFailed() ? o.failure() : MemoryResults.success(saved(c, id)));
  }

  /**
   * Vector search in one container, most similar first. {@code includeStructuredPassages} changes
   * nothing: this table holds memories, not documents, so {@code passages} is always empty.
   */
  public Uni<ToolResponse> search(
      String query, Boolean includeStructuredPassages, String namespace, String containerTag) {
    MemoryOutcome<String> container = container(namespace, containerTag);
    if (container.isFailed()) {
      return done(container.failure());
    }
    Optional<ToolResponse> invalid = requireText("query", query, MAX_QUERY_LENGTH);
    if (invalid.isPresent()) {
      return done(invalid.get());
    }
    String c = container.value();
    return Uni.createFrom()
        .deferred(
            () -> {
              long started = System.nanoTime();
              return tables
                  .search(KEYSPACE, TABLE, SupermemoryCommands.search(c, query, SEARCH_LIMIT))
                  .map(
                      o -> {
                        if (o.isFailed()) {
                          return o.failure();
                        }
                        List<Map<String, Object>> results =
                            o.value().map(TablePages::documents).orElse(List.of()).stream()
                                .map(SupermemoryAdapter::idAndText)
                                .toList();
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
   * One page of a container, newest first. It reads the container's newest memories page by page,
   * keeps only the {@code limit} of them that make up the requested page, and stops once it has
   * them. It never reads past {@link SupermemoryCommands#COUNT_CAP} memories: a page that starts at
   * or past the cap has no entries and reads no rows. {@code totalItems} counts the container's
   * ids, stopping at the cap. The rows and the count are read at the same time.
   */
  public Uni<ToolResponse> list(
      Integer page, Integer limit, String namespace, String containerTag) {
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
    Uni<MemoryOutcome<List<JsonNode>>> rows =
        from >= SupermemoryCommands.COUNT_CAP
            ? done(MemoryOutcome.ok(List.of()))
            : pageRows(c, from, (int) Math.min(from + l, SupermemoryCommands.COUNT_CAP));
    return Uni.combine()
        .all()
        .unis(rows, count(c))
        .asTuple()
        .map(
            both -> {
              if (both.getItem1().isFailed()) {
                return both.getItem1().failure();
              }
              if (both.getItem2().isFailed()) {
                return both.getItem2().failure();
              }
              return listed(p, l, both.getItem1().value(), both.getItem2().value());
            });
  }

  /**
   * Deletes memories from one container. {@code ids} win over {@code content}. Each id is looked up
   * first, so an unknown id is reported in {@code errors} and never deleted blindly. With {@code
   * content}, it searches the container's closest memories and deletes the first whose trimmed text
   * equals the trimmed {@code content}; with none, it deletes nothing and returns them as {@code
   * candidates}.
   *
   * <p>An id that is not a UUID is reported without running a command, so a call with only such ids
   * returns its usual result even when the memory feature is off. An id given twice is deleted
   * once, and the repeat is reported as not found. {@code content} over the limit is refused even
   * when {@code ids} win.
   */
  public Uni<ToolResponse> forget(
      List<String> ids, String content, String namespace, String containerTag) {
    MemoryOutcome<String> container = container(namespace, containerTag);
    if (container.isFailed()) {
      return done(container.failure());
    }
    if (content != null && content.length() > MAX_CONTENT_LENGTH) {
      return done(tooLong("content", MAX_CONTENT_LENGTH));
    }
    String c = container.value();
    if (ids != null) {
      if (ids.isEmpty() || ids.size() > MAX_IDS) {
        return done(CompatArgs.invalid("'ids' must hold 1 to " + MAX_IDS + " ids."));
      }
      if (ids.stream().anyMatch(id -> id == null || id.isBlank())) {
        return done(CompatArgs.invalid("'ids' must not hold a blank id."));
      }
      return Uni.createFrom().deferred(() -> forgetIds(c, ids));
    }
    if (content == null || content.isBlank()) {
      return done(CompatArgs.invalid("forget_memory needs 'ids' or a non-blank 'content'."));
    }
    return forgetContent(c, content.trim());
  }

  /**
   * The rows at positions {@code from} (inclusive) to {@code until} (exclusive) of a container,
   * newest first. Rows before {@code from} are dropped as their page arrives, so it holds at most
   * {@code until - from} rows. A missing table means there are no memories.
   */
  private Uni<MemoryOutcome<List<JsonNode>>> pageRows(String container, long from, int until) {
    return Uni.createFrom()
        .deferred(
            () -> {
              Window window = new Window(from, until);
              return TablePages.forEach(
                      state ->
                          tables.read(
                              KEYSPACE, TABLE, SupermemoryCommands.list(container, until, state)),
                      window::take)
                  .map(
                      failure ->
                          failure.isPresent()
                              ? MemoryOutcome.<List<JsonNode>>failed(failure.get())
                              : MemoryOutcome.ok(window.kept));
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

  /** Keeps the rows of one list page as the pages of the container arrive. */
  private static final class Window {
    private final long from;
    private final long until;
    private final List<JsonNode> kept = new ArrayList<>();
    private long seen;

    private Window(long from, long until) {
      this.from = from;
      this.until = until;
    }

    /** Takes one page of rows; returns whether more rows are needed. */
    private boolean take(List<JsonNode> rows) {
      for (JsonNode row : rows) {
        if (seen >= from && seen < until) {
          kept.add(row);
        }
        seen++;
      }
      return seen < until;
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

  /** Forgets each id in order; the item is the response that ends the call early, if any. */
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
        failure -> failure.orElseGet(() -> forgetResult(container, forgotten, errors, List.of())));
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
              DocumentException.Code.MCP_MEMORY_INVALID_ARGUMENT.get(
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
                  .read(KEYSPACE, TABLE, SupermemoryCommands.delete(container, id.get()))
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
    return tables
        .search(KEYSPACE, TABLE, SupermemoryCommands.search(container, wanted, SEARCH_LIMIT))
        .flatMap(
            o -> {
              if (o.isFailed()) {
                return done(o.failure());
              }
              List<JsonNode> closest = o.value().map(TablePages::documents).orElse(List.of());
              Optional<JsonNode> match =
                  closest.stream()
                      .filter(
                          row -> {
                            String text = text(row, SupermemoryCommands.CONTENT);
                            return text != null && text.trim().equals(wanted);
                          })
                      .findFirst();
              List<Map<String, Object>> candidates =
                  closest.stream().map(SupermemoryAdapter::idAndText).toList();
              if (match.isEmpty()) {
                return done(forgetResult(container, List.of(), List.of(), candidates));
              }
              UUID id = UUID.fromString(text(match.get(), SupermemoryCommands.MEMORY_ID));
              return tables
                  .read(KEYSPACE, TABLE, SupermemoryCommands.delete(container, id))
                  .map(
                      deleted -> {
                        if (deleted.isFailed()) {
                          return deleted.failure();
                        }
                        if (deleted.value().isEmpty()) {
                          // The table was dropped between the search and the delete.
                          return forgetResult(container, List.of(), List.of(), candidates);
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
    return Optional.of(tooLong(name, MAX_CONTAINER_LENGTH));
  }

  private static Optional<ToolResponse> requireText(String name, String value, int maxLength) {
    if (value == null || value.isBlank()) {
      return Optional.of(CompatArgs.invalid("'" + name + "' must not be blank."));
    }
    if (value.length() > maxLength) {
      return Optional.of(tooLong(name, maxLength));
    }
    return Optional.empty();
  }

  private static ToolResponse tooLong(String name, int maxLength) {
    return CompatArgs.invalid("'" + name + "' must be at most " + maxLength + " characters.");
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
            "memoryId", id.toString(), "namespace", container));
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
