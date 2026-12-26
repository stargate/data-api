package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mnemoverse;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.uuid.Generators;
import com.fasterxml.uuid.NoArgGenerator;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Multi;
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
import io.stargate.sgv2.jsonapi.config.OperationsConfig;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.io.IOException;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import javax.annotation.Nullable;

/**
 * Runs the Mnemoverse-compatible tools against {@code mcp_mnemoverse.memories} through the {@link
 * MemoryTableRunner}. A memory lives in one domain, {@code general} unless the write names one.
 * Reads without a domain cover every domain.
 *
 * <p>Only {@code memory_write} runs setup: its insert creates the keyspace, the table and its
 * indexes when they are missing. {@code memory_read} and {@code memory_list_recent} never run DDL
 * (apart from the vector index repair every memory search does); on a missing keyspace or table
 * they find no memories.
 *
 * <p>Each tool keeps a bounded number of rows: {@code memory_read} at most {@code top_k}, of at
 * most {@code 2 × top_k} read when filtering superseded rows ({@code top_k} when {@code
 * include_history} is true), and {@code memory_list_recent} at most {@code limit}. A page of a
 * listing starts from its cursor; it never reads the earlier pages again.
 *
 * <p>A failed {@link Uni} from the runner (for example an OAuth scope failure) is never recovered,
 * so it reaches the MCP transport as is.
 */
@ApplicationScoped
public class MnemoverseAdapter {
  static final String KEYSPACE = MemoryFramework.MNEMOVERSE.keyspace();
  static final String DEFAULT_DOMAIN = "general";
  static final int MAX_DOMAIN_LENGTH = 100;
  static final int MAX_CONTENT_LENGTH = 10_000;
  static final int MAX_CONCEPTS = 256;
  static final int MAX_CONCEPT_LENGTH = 200;
  static final int MAX_SUPERSEDES = 32;
  static final int MAX_SUPERSEDE_ID_LENGTH = 128;
  static final int MAX_QUERY_LENGTH = 5_000;
  static final int DEFAULT_TOP_K = 5;
  static final int MAX_TOP_K = 100;
  static final int MAX_READ_ROWS = 200;
  static final int DEFAULT_LIMIT = 20;
  static final int MAX_LIMIT = 100;
  static final int MAX_TIME_LENGTH = 40;
  static final int MAX_CURSOR_LENGTH = 512;
  static final String RELEVANCE = "relevance";
  static final String RECENCY = "recency";
  static final String TIME_BASIS_ADDED = "added";
  static final String TIME_BASIS_EVENT = "event";

  private static final String WRITE_TOOL = "memory_write";
  private static final String READ_TOOL = "memory_read";
  private static final String LIST_TOOL = "memory_list_recent";
  private static final String NO_AUTHORS = "this endpoint does not record who wrote a memory.";
  private static final String NO_CONCEPT_FILTER =
      "filtering by concept is not supported on this endpoint.";
  private static final String NO_EVENT_TIME =
      "this endpoint records creation time only, not separate event times.";

  // Cursor fields. A cursor in one domain holds the domain and the last id; a cursor across
  // domains holds the last row's time and id, and how many rows at that time were returned.
  private static final String CURSOR_DOMAIN = "domain";
  private static final String CURSOR_ID = "memory_id";
  private static final String CURSOR_TIME = "created_at";
  private static final String CURSOR_TIED = "tied";

  private static final NoArgGenerator UUID_V7_GENERATOR = Generators.timeBasedEpochGenerator();
  private static final MemoryTableSpec TABLE = MnemoverseCommands.SPEC;
  private static final Comparator<JsonNode> NEWEST_FIRST =
      Comparator.comparing(MnemoverseAdapter::createdAt)
          .thenComparing(MnemoverseAdapter::memoryId)
          .reversed();

  private final MemoryTableRunner tables;
  private final OperationsConfig operations;
  private final ObjectMapper objectMapper;

  @Inject
  public MnemoverseAdapter(
      MemoryTableRunner tables, OperationsConfig operations, ObjectMapper objectMapper) {
    this.tables = tables;
    this.operations = operations;
    this.objectMapper = objectMapper;
  }

  /**
   * Stores one memory. Each id in {@code supersedes} is looked up by its id alone before the
   * insert, so a failed lookup stores nothing; after the insert, each memory found is marked with
   * the new id on its full key. Ids that are not UUIDs, match no memory, or could not be marked are
   * listed in {@code reason}, and the result still reports the stored memory and its id: once the
   * insert succeeds, a failed update must not read as "not stored", or a retry would store a
   * duplicate. A failed {@link Uni} from any command, such as an OAuth challenge, still ends the
   * call.
   */
  public Uni<ToolResponse> write(
      String content,
      List<String> concepts,
      String domain,
      List<String> supersedes,
      String occurredAt) {
    return guarded(
        McpOAuthScope.WRITE,
        () -> {
          Optional<ToolResponse> invalid =
              CompatArgs.requireText("content", content, MAX_CONTENT_LENGTH)
                  .or(() -> checkDomain(domain))
                  .or(() -> checkConcepts(concepts))
                  .or(() -> checkSupersedes(supersedes));
          if (invalid.isPresent()) {
            return done(invalid.get());
          }
          if (occurredAt != null) {
            return done(CompatArgs.notSupported(WRITE_TOOL, "occurred_at", NO_EVENT_TIME));
          }
          String d = domain == null ? DEFAULT_DOMAIN : domain;
          List<String> c = concepts == null ? List.of() : concepts;
          Supersession supersession = new Supersession(supersedes);
          return lookUp(supersession)
              .flatMap(
                  failure -> {
                    if (failure.isPresent()) {
                      return done(failure.get());
                    }
                    UUID id = UUID_V7_GENERATOR.generate();
                    Instant now = now();
                    return tables
                        .write(KEYSPACE, TABLE, MnemoverseCommands.insert(d, id, content, c, now))
                        .flatMap(
                            o ->
                                o.isFailed()
                                    ? done(o.failure())
                                    : mark(supersession, id, now)
                                        .map(ignored -> stored(id, supersession)));
                  });
        });
  }

  /**
   * Vector search in one domain, or across every domain, most similar first. When {@code
   * include_history} is false, it reads at most {@code 2 × top_k} rows (200 at most), following
   * page states, leaves out superseded memories, and keeps the first {@code top_k}; when {@code
   * include_history} is true, it reads {@code top_k} rows. {@code recency} puts those newest first.
   */
  public Uni<ToolResponse> read(
      String query,
      Integer topK,
      String domain,
      String concept,
      String orderBy,
      String since,
      String until,
      Boolean includeHistory,
      Double diversity,
      String excludeAuthor) {
    return guarded(
        McpOAuthScope.READ,
        () -> {
          Optional<ToolResponse> invalid =
              CompatArgs.requireText("query", query, MAX_QUERY_LENGTH)
                  .or(() -> checkRange("top_k", topK, MAX_TOP_K))
                  .or(() -> checkDomain(domain))
                  .or(() -> checkOrderBy(orderBy));
          if (invalid.isPresent()) {
            return done(invalid.get());
          }
          MemoryOutcome<Instant> from = instant("since", since, true);
          if (from.isFailed()) {
            return done(from.failure());
          }
          MemoryOutcome<Instant> to = instant("until", until, false);
          if (to.isFailed()) {
            return done(to.failure());
          }
          if (concept != null) {
            return done(CompatArgs.notSupported(READ_TOOL, "concept", NO_CONCEPT_FILTER));
          }
          if (diversity != null && diversity != 0) {
            return done(
                CompatArgs.notSupported(
                    READ_TOOL,
                    "diversity",
                    "only 0, the default, is supported: results are not reordered for variety."));
          }
          if (excludeAuthor != null) {
            return done(CompatArgs.notSupported(READ_TOOL, "exclude_author", NO_AUTHORS));
          }
          int k = topK == null ? DEFAULT_TOP_K : topK;
          boolean history = Boolean.TRUE.equals(includeHistory);
          int rows = history ? k : Math.min(2 * k, MAX_READ_ROWS);
          boolean recency = RECENCY.equals(orderBy);
          List<JsonNode> kept = new ArrayList<>();
          return TablePages.forEach(
                  state ->
                      tables.search(
                          KEYSPACE,
                          TABLE,
                          MnemoverseCommands.search(
                              domain, query, from.value(), to.value(), rows, state)),
                  page -> {
                    for (JsonNode row : page) {
                      if (history || text(row, MnemoverseCommands.SUPERSEDED_BY) == null) {
                        kept.add(row);
                        if (kept.size() == k) {
                          return false;
                        }
                      }
                    }
                    return true;
                  })
              .map(
                  failure ->
                      failure.orElseGet(
                          () -> {
                            if (recency) {
                              kept.sort(NEWEST_FIRST);
                            }
                            Map<String, Object> payload = new LinkedHashMap<>();
                            payload.put(
                                "items", kept.stream().map(MnemoverseAdapter::readItem).toList());
                            return MemoryResults.success(payload);
                          }));
        });
  }

  /**
   * One page of memories, newest first, in one domain or across every domain. {@code next_cursor}
   * is null when no older memory is left.
   *
   * <p>In one domain it reads the partition in its clustering order, one row past the page to see
   * whether more exist, and the cursor continues below the last id. Across domains the Data API
   * sorts in memory, so more than its sort limit of matching memories (10,000) fails with its sort
   * error. Each read returns at most the configured page size, with no page state, so a page is
   * read in chunks with a skip. The cursor holds the last row's time and id and how many rows at
   * that time were returned: the next page ends its range at that time, skips those rows, and drops
   * any row at that time up to and including the cursor id, which can only appear if a memory was
   * written at that exact time since.
   */
  public Uni<ToolResponse> listRecent(
      String domain,
      String concept,
      String since,
      String until,
      String timeBasis,
      Integer limit,
      String cursor,
      String excludeAuthor) {
    return guarded(
        McpOAuthScope.READ,
        () -> {
          Optional<ToolResponse> invalid = checkDomain(domain);
          if (invalid.isPresent()) {
            return done(invalid.get());
          }
          MemoryOutcome<Instant> from = instant("since", since, true);
          if (from.isFailed()) {
            return done(from.failure());
          }
          MemoryOutcome<Instant> to = instant("until", until, false);
          if (to.isFailed()) {
            return done(to.failure());
          }
          invalid = checkRange("limit", limit, MAX_LIMIT);
          if (invalid.isPresent()) {
            return done(invalid.get());
          }
          if (concept != null) {
            return done(CompatArgs.notSupported(LIST_TOOL, "concept", NO_CONCEPT_FILTER));
          }
          if (timeBasis != null) {
            if (timeBasis.equals(TIME_BASIS_EVENT)) {
              return done(
                  CompatArgs.notSupported(
                      LIST_TOOL,
                      "time_basis",
                      "this endpoint records creation time only, so only \""
                          + TIME_BASIS_ADDED
                          + "\" is supported."));
            }
            if (!timeBasis.equals(TIME_BASIS_ADDED)) {
              return done(
                  CompatArgs.invalid(
                      "'time_basis' must be \""
                          + TIME_BASIS_ADDED
                          + "\" or \""
                          + TIME_BASIS_EVENT
                          + "\"."));
            }
          }
          if (excludeAuthor != null) {
            return done(CompatArgs.notSupported(LIST_TOOL, "exclude_author", NO_AUTHORS));
          }
          MemoryOutcome<Optional<ObjectNode>> position = decodeCursor(cursor, domain);
          if (position.isFailed()) {
            return done(position.failure());
          }
          int l = limit == null ? DEFAULT_LIMIT : limit;
          Optional<ObjectNode> start = position.value();
          if (domain != null) {
            UUID after = start.map(c -> UUID.fromString(c.get(CURSOR_ID).asText())).orElse(null);
            return listInDomain(domain, after, from.value(), to.value(), l);
          }
          return listAcrossDomains(
              start.map(Boundary::of).orElse(null), from.value(), to.value(), l);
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

  private Uni<ToolResponse> listInDomain(
      String domain, @Nullable UUID after, Instant since, Instant until, int limit) {
    return Uni.createFrom()
        .deferred(
            () -> {
              Page page = new Page(limit);
              return TablePages.forEach(
                      state ->
                          tables.read(
                              KEYSPACE,
                              TABLE,
                              MnemoverseCommands.listInDomain(
                                  domain, after, since, until, limit + 1, state)),
                      page::take)
                  .map(
                      failure ->
                          failure.orElseGet(
                              () ->
                                  listed(
                                      page.kept,
                                      page.more
                                          ? domainCursor(domain, page.kept.getLast())
                                          : null)));
            });
  }

  /**
   * One page across all domains, newest first. Each chunk is one sorted read of at most the
   * operations page size, and the database sorts every matching row in memory for each, so a large
   * {@code limit} costs several full sorts. When {@code until} is earlier than the cursor's time,
   * no row at the cursor's time can match, so the skip offset starts at 0 instead of dropping rows
   * at {@code until}.
   */
  private Uni<ToolResponse> listAcrossDomains(
      @Nullable Boundary cursor, Instant since, Instant until, int limit) {
    boolean untilBeforeCursor =
        cursor != null && until != null && until.isBefore(cursor.createdAt());
    Instant upper = cursor == null || untilBeforeCursor ? until : cursor.createdAt();
    Boundary effectiveCursor = untilBeforeCursor ? null : cursor;
    int pageSize = operations.defaultPageSize();
    return Uni.createFrom()
        .deferred(
            () -> {
              Chunks chunks = new Chunks(effectiveCursor, upper, limit);
              return Multi.createBy()
                  .repeating()
                  .uni(
                      () -> chunks,
                      c -> {
                        int requested = Math.min(pageSize, c.wanted());
                        return tables
                            .read(
                                KEYSPACE,
                                TABLE,
                                MnemoverseCommands.listAcrossDomains(
                                    since, upper, c.offset, requested))
                            .map(outcome -> c.take(outcome, requested));
                      })
                  .whilst(c -> !c.done)
                  .collect()
                  .last()
                  .map(
                      ignored ->
                          chunks.failure != null
                              ? chunks.failure
                              : listed(
                                  chunks.kept,
                                  chunks.more ? encodeBoundary(chunks.boundary) : null));
            });
  }

  /** The rows of one listing page in one domain, as its database pages arrive. */
  private static final class Page {
    private final int limit;
    private final List<JsonNode> kept = new ArrayList<>();
    private boolean more;

    private Page(int limit) {
      this.limit = limit;
    }

    /** Takes one database page; returns whether more rows are needed. */
    private boolean take(List<JsonNode> rows) {
      for (JsonNode row : rows) {
        if (kept.size() == limit) {
          more = true;
          return false;
        }
        kept.add(row);
      }
      return true;
    }
  }

  /** The rows of one listing page across domains, as its sorted chunks arrive. */
  private static final class Chunks {
    private final Boundary cursor;
    private final Instant upper;
    private final int limit;
    private final List<JsonNode> kept = new ArrayList<>();
    private final Set<UUID> keptIds = new HashSet<>();
    private Boundary boundary;
    private int offset;
    private boolean firstChunk = true;
    private boolean more;
    private boolean done;
    private ToolResponse failure;

    private Chunks(@Nullable Boundary cursor, @Nullable Instant upper, int limit) {
      this.cursor = cursor;
      this.upper = upper;
      this.limit = limit;
      this.boundary = cursor;
      this.offset = cursor == null ? 0 : cursor.tied();
    }

    /** Rows still needed, counting the one past the page that shows whether more exist. */
    private int wanted() {
      return limit + 1 - kept.size();
    }

    private Chunks take(MemoryOutcome<Optional<CommandResult>> outcome, int requested) {
      boolean wasFirstChunk = firstChunk;
      firstChunk = false;
      if (outcome.isFailed()) {
        failure = outcome.failure();
        done = true;
        return this;
      }
      if (outcome.value().isEmpty()) {
        if (!wasFirstChunk) {
          failure = TablePages.tableUnavailableDuringRead();
        }
        done = true;
        return this;
      }
      List<JsonNode> rows = TablePages.documents(outcome.value().get());
      offset += rows.size();
      for (JsonNode row : rows) {
        UUID id = memoryId(row);
        // A row the cursor or this page already covers. Only increment boundary.tied when the
        // query upper bound equals boundary.createdAt() — then no concurrent write at a newer
        // timestamp can shift older rows down, so a reappearing row at boundary.createdAt() proves
        // another row exists at that exact timestamp. When upper is null or newer than the
        // boundary, leaving boundary.tied unchanged is lossless because the next page's
        // cursor.covers() deduplicates any overlap.
        if ((cursor != null && cursor.covers(row)) || keptIds.contains(id)) {
          if (upper != null
              && boundary != null
              && upper.equals(boundary.createdAt())
              && upper.equals(createdAt(row))) {
            boundary = new Boundary(boundary.createdAt(), boundary.memoryId(), boundary.tied() + 1);
          }
          continue;
        }
        if (kept.size() == limit) {
          more = true;
          break;
        }
        kept.add(row);
        keptIds.add(id);
        boundary = Boundary.after(boundary, row);
      }
      done = more || rows.size() < requested;
      return this;
    }
  }

  /**
   * Where a listing across domains stopped: the last row's time and id, and how many rows at that
   * time the listing has returned, which come first among the rows at that time.
   */
  private record Boundary(Instant createdAt, UUID memoryId, int tied) {

    private static Boundary of(ObjectNode cursor) {
      return new Boundary(
          Instant.parse(cursor.get(CURSOR_TIME).asText()),
          UUID.fromString(cursor.get(CURSOR_ID).asText()),
          cursor.get(CURSOR_TIED).asInt());
    }

    /** The boundary once {@code row}, the next row in order, is returned. */
    private static Boundary after(@Nullable Boundary previous, JsonNode row) {
      // The record's accessors hide the adapter's row helpers of the same names.
      Instant time = MnemoverseAdapter.createdAt(row);
      int tied = previous != null && previous.createdAt.equals(time) ? previous.tied + 1 : 1;
      return new Boundary(time, MnemoverseAdapter.memoryId(row), tied);
    }

    /** Whether the row is at this time and at or above this id, so it was already returned. */
    private boolean covers(JsonNode row) {
      return createdAt.equals(MnemoverseAdapter.createdAt(row))
          && MnemoverseAdapter.memoryId(row).compareTo(memoryId) >= 0;
    }
  }

  /** The ids given in {@code supersedes}, each once, and what became of them. */
  private static final class Supersession {
    private final List<String> given = new ArrayList<>();
    private final Map<UUID, String> found = new LinkedHashMap<>();
    private final List<String> superseded = new ArrayList<>();
    private final List<String> problems = new ArrayList<>();

    private Supersession(@Nullable List<String> ids) {
      if (ids == null) {
        return;
      }
      Set<String> seen = new HashSet<>();
      for (String id : ids) {
        String key = CompatArgs.parseUuid(id).map(UUID::toString).orElse(id);
        if (seen.add(key)) {
          given.add(id);
        }
      }
    }
  }

  /**
   * Looks up each id in order through the {@code memory_id} index. The item is the response that
   * ends the call, if any.
   */
  private Uni<Optional<ToolResponse>> lookUp(Supersession supersession) {
    Uni<Optional<ToolResponse>> chain = done(Optional.empty());
    for (String given : supersession.given) {
      chain =
          chain.flatMap(
              failure -> failure.isPresent() ? done(failure) : lookUp(supersession, given));
    }
    return chain;
  }

  private Uni<Optional<ToolResponse>> lookUp(Supersession supersession, String given) {
    Optional<UUID> id = CompatArgs.parseUuid(given);
    if (id.isEmpty()) {
      supersession.problems.add("'" + given + "' is not a memory id");
      return done(Optional.empty());
    }
    return tables
        .read(KEYSPACE, TABLE, MnemoverseCommands.findById(id.get()))
        .map(
            o -> {
              if (o.isFailed()) {
                return Optional.of(o.failure());
              }
              Optional<String> domain =
                  o.value().map(TablePages::documents).orElse(List.of()).stream()
                      .findFirst()
                      .map(row -> text(row, MnemoverseCommands.DOMAIN));
              if (domain.isPresent()) {
                supersession.found.put(id.get(), domain.get());
              } else {
                supersession.problems.add(notFound(id.get()));
              }
              return Optional.empty();
            });
  }

  /**
   * Marks each memory found as replaced by {@code by}, in order. The new memory is already stored,
   * so an update that fails, or finds the table gone, is listed in {@code reason} and the rest are
   * still marked. A failed {@link Uni} is not recovered.
   */
  private Uni<Void> mark(Supersession supersession, UUID by, Instant now) {
    Uni<Void> chain = Uni.createFrom().voidItem();
    for (Map.Entry<UUID, String> key : supersession.found.entrySet()) {
      UUID memoryId = key.getKey();
      chain =
          chain.flatMap(
              ignored ->
                  tables
                      .runIfExists(
                          KEYSPACE,
                          TABLE,
                          MnemoverseCommands.supersede(key.getValue(), memoryId, by, now))
                      .invoke(
                          o -> {
                            if (o.isFailed()) {
                              supersession.problems.add(
                                  "could not mark "
                                      + memoryId
                                      + " ("
                                      + describe(o.failure())
                                      + ")");
                            } else if (o.value().isEmpty()) {
                              // The table was dropped between the lookup and the update.
                              supersession.problems.add(notFound(memoryId));
                            } else {
                              supersession.superseded.add(memoryId.toString());
                            }
                          })
                      .replaceWithVoid());
    }
    return chain;
  }

  /** The first error of a failed response, as its code and message. */
  private String describe(ToolResponse failure) {
    JsonNode error =
        failure.structuredContent() == null
            ? objectMapper.missingNode()
            : objectMapper.valueToTree(failure.structuredContent()).path("errors").path(0);
    String code = error.path("errorCode").asText("");
    String message = error.path("message").asText("");
    if (code.isEmpty() || message.isEmpty()) {
      return code.isEmpty() && message.isEmpty() ? "the update failed" : code + message;
    }
    return code + ": " + message;
  }

  private static ToolResponse stored(UUID id, Supersession supersession) {
    Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("stored", true);
    payload.put("memory_id", id.toString());
    if (!supersession.problems.isEmpty()) {
      payload.put(
          "reason",
          "Stored, but some supersedes ids were not marked as replaced: "
              + String.join("; ", supersession.problems)
              + ".");
    }
    payload.put("superseded", supersession.superseded);
    return MemoryResults.success(payload);
  }

  private static String notFound(UUID id) {
    return "no memory has id " + id;
  }

  private static ToolResponse listed(List<JsonNode> rows, @Nullable String nextCursor) {
    Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("items", rows.stream().map(MnemoverseAdapter::listItem).toList());
    payload.put("next_cursor", nextCursor);
    return MemoryResults.success(payload);
  }

  private static Map<String, Object> listItem(JsonNode row) {
    Map<String, Object> item = new LinkedHashMap<>();
    item.put("memory_id", text(row, MnemoverseCommands.MEMORY_ID));
    item.put("content", text(row, MnemoverseCommands.CONTENT));
    item.put("domain", text(row, MnemoverseCommands.DOMAIN));
    List<String> concepts = concepts(row.get(MnemoverseCommands.CONCEPTS));
    if (!concepts.isEmpty()) {
      item.put("concepts", concepts);
    }
    item.put("created_at", text(row, MnemoverseCommands.CREATED_AT));
    return item;
  }

  private static Map<String, Object> readItem(JsonNode row) {
    Map<String, Object> item = listItem(row);
    String supersededBy = text(row, MnemoverseCommands.SUPERSEDED_BY);
    if (supersededBy != null) {
      item.put("superseded_by", supersededBy);
    }
    return item;
  }

  private static List<String> concepts(@Nullable JsonNode node) {
    if (node == null || !node.isArray() || node.isEmpty()) {
      return List.of();
    }
    List<String> out = new ArrayList<>(node.size());
    for (JsonNode entry : node) {
      if (entry != null && entry.isTextual()) {
        out.add(entry.asText());
      }
    }
    return out;
  }

  private String domainCursor(String domain, JsonNode last) {
    ObjectNode cursor = objectMapper.createObjectNode();
    cursor.put(CURSOR_DOMAIN, domain);
    cursor.put(CURSOR_ID, memoryId(last).toString());
    return encode(cursor);
  }

  private String encodeBoundary(Boundary boundary) {
    ObjectNode cursor = objectMapper.createObjectNode();
    cursor.put(CURSOR_TIME, boundary.createdAt().toString());
    cursor.put(CURSOR_ID, boundary.memoryId().toString());
    cursor.put(CURSOR_TIED, boundary.tied());
    return encode(cursor);
  }

  /** A cursor is the URL-safe base64 of a small JSON object, without padding. */
  private String encode(ObjectNode cursor) {
    try {
      return Base64.getUrlEncoder()
          .withoutPadding()
          .encodeToString(objectMapper.writeValueAsBytes(cursor));
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Could not encode a list cursor", e);
    }
  }

  /**
   * Decodes a cursor for a listing in {@code domain} (null for every domain). The item is empty
   * without a cursor. A cursor that does not decode, has another shape, has an out-of-range {@code
   * tied} count, or was made for another domain, or for every domain instead of one (or the
   * reverse), is invalid.
   */
  private MemoryOutcome<Optional<ObjectNode>> decodeCursor(
      @Nullable String cursor, @Nullable String domain) {
    if (cursor == null) {
      return MemoryOutcome.ok(Optional.empty());
    }
    ToolResponse notACursor =
        CompatArgs.invalid("'cursor' is not a next_cursor returned by memory_list_recent.");
    JsonNode node;
    try {
      if (cursor.length() > MAX_CURSOR_LENGTH) {
        return MemoryOutcome.failed(notACursor);
      }
      node = objectMapper.readTree(Base64.getUrlDecoder().decode(cursor));
    } catch (IllegalArgumentException | IOException e) {
      return MemoryOutcome.failed(notACursor);
    }
    if (!(node instanceof ObjectNode object)) {
      return MemoryOutcome.failed(notACursor);
    }
    int maxSortCount = operations.maxDocumentSortCount();
    if (maxSortCount <= 0) {
      maxSortCount = 10_000;
    }
    Set<String> fields = new HashSet<>();
    object.fieldNames().forEachRemaining(fields::add);
    boolean inDomain =
        fields.equals(Set.of(CURSOR_DOMAIN, CURSOR_ID))
            && object.get(CURSOR_DOMAIN).isTextual()
            && isUuid(object.get(CURSOR_ID));
    boolean acrossDomains =
        fields.equals(Set.of(CURSOR_TIME, CURSOR_ID, CURSOR_TIED))
            && isInstant(object.get(CURSOR_TIME))
            && isUuid(object.get(CURSOR_ID))
            && object.get(CURSOR_TIED).isInt()
            && object.get(CURSOR_TIED).asInt() >= 1
            && object.get(CURSOR_TIED).asInt() <= maxSortCount;
    if (!inDomain && !acrossDomains) {
      return MemoryOutcome.failed(notACursor);
    }
    if (inDomain && domain == null) {
      return MemoryOutcome.failed(
          CompatArgs.invalid(
              "'cursor' continues a listing of one domain: pass the same domain with it."));
    }
    if (inDomain && !object.get(CURSOR_DOMAIN).asText().equals(domain)) {
      return MemoryOutcome.failed(
          CompatArgs.invalid(
              "'cursor' continues a listing of another domain: pass the same domain with it."));
    }
    if (acrossDomains && domain != null) {
      return MemoryOutcome.failed(
          CompatArgs.invalid(
              "'cursor' continues a listing of every domain: leave out domain to use it."));
    }
    return MemoryOutcome.ok(Optional.of(object));
  }

  private static boolean isUuid(JsonNode node) {
    return node.isTextual()
        && CompatArgs.parseUuid(node.asText())
            .map(id -> id.toString().equals(node.asText()))
            .orElse(false);
  }

  private static boolean isInstant(JsonNode node) {
    if (!node.isTextual()) {
      return false;
    }
    try {
      Instant.parse(node.asText()).toEpochMilli();
      return true;
    } catch (DateTimeException | ArithmeticException e) {
      return false;
    }
  }

  private static Optional<ToolResponse> checkDomain(String domain) {
    Optional<ToolResponse> blank = CompatArgs.requireNonBlank("domain", domain);
    if (blank.isPresent() || domain == null || domain.length() <= MAX_DOMAIN_LENGTH) {
      return blank;
    }
    return Optional.of(CompatArgs.tooLong("domain", MAX_DOMAIN_LENGTH));
  }

  private static Optional<ToolResponse> checkConcepts(List<String> concepts) {
    if (concepts == null) {
      return Optional.empty();
    }
    if (concepts.size() > MAX_CONCEPTS) {
      return Optional.of(
          CompatArgs.invalid("'concepts' must hold at most " + MAX_CONCEPTS + " concepts."));
    }
    for (String concept : concepts) {
      if (concept == null || concept.isBlank()) {
        return Optional.of(CompatArgs.invalid("'concepts' must not hold a blank concept."));
      }
      if (concept.length() > MAX_CONCEPT_LENGTH) {
        return Optional.of(
            CompatArgs.invalid(
                "'concepts' entries must be at most " + MAX_CONCEPT_LENGTH + " characters."));
      }
    }
    return Optional.empty();
  }

  private static Optional<ToolResponse> checkSupersedes(List<String> supersedes) {
    if (supersedes == null) {
      return Optional.empty();
    }
    if (supersedes.isEmpty() || supersedes.size() > MAX_SUPERSEDES) {
      return Optional.of(
          CompatArgs.invalid("'supersedes' must hold 1 to " + MAX_SUPERSEDES + " ids."));
    }
    for (String id : supersedes) {
      if (id == null || id.isBlank()) {
        return Optional.of(CompatArgs.invalid("'supersedes' must not hold a blank id."));
      }
      if (id.length() > MAX_SUPERSEDE_ID_LENGTH) {
        return Optional.of(
            CompatArgs.invalid(
                "'supersedes' entries must be at most "
                    + MAX_SUPERSEDE_ID_LENGTH
                    + " characters."));
      }
    }
    return Optional.empty();
  }

  private static Optional<ToolResponse> checkRange(String name, Integer value, int max) {
    if (value != null && (value < 1 || value > max)) {
      return Optional.of(CompatArgs.invalid("'" + name + "' must be between 1 and " + max + "."));
    }
    return Optional.empty();
  }

  private static Optional<ToolResponse> checkOrderBy(String orderBy) {
    if (orderBy == null || orderBy.equals(RELEVANCE) || orderBy.equals(RECENCY)) {
      return Optional.empty();
    }
    return Optional.of(
        CompatArgs.invalid("'order_by' must be \"" + RELEVANCE + "\" or \"" + RECENCY + "\"."));
  }

  /**
   * Parses an ISO-8601 date and time; one without an offset or zone is UTC. The database stores
   * milliseconds, so sub-millisecond lower bounds ({@code since}) are rounded up to the next
   * millisecond and upper bounds ({@code until}) are truncated down. Null stays null.
   */
  private static MemoryOutcome<Instant> instant(String name, String value, boolean ceilToMillis) {
    if (value == null) {
      return MemoryOutcome.ok(null);
    }
    ToolResponse invalid =
        CompatArgs.invalid(
            "'"
                + name
                + "' must be an ISO-8601 date and time of at most "
                + MAX_TIME_LENGTH
                + " characters, such as 2026-12-10T09:30:00Z.");
    if (value.isBlank() || value.length() > MAX_TIME_LENGTH) {
      return MemoryOutcome.failed(invalid);
    }
    try {
      TemporalAccessor parsed =
          DateTimeFormatter.ISO_DATE_TIME.parseBest(
              value.trim(), ZonedDateTime::from, LocalDateTime::from);
      Instant instant =
          parsed instanceof ZonedDateTime zoned
              ? zoned.toInstant()
              : ((LocalDateTime) parsed).toInstant(ZoneOffset.UTC);
      Instant millis = instant.truncatedTo(ChronoUnit.MILLIS);
      if (ceilToMillis && instant.getNano() % 1_000_000 != 0) {
        millis = millis.plusMillis(1);
      }
      millis.toEpochMilli();
      return MemoryOutcome.ok(millis);
    } catch (DateTimeException | ArithmeticException e) {
      return MemoryOutcome.failed(invalid);
    }
  }

  private static UUID memoryId(JsonNode row) {
    return UUID.fromString(text(row, MnemoverseCommands.MEMORY_ID));
  }

  // Every memory this endpoint writes has a time; a row written another way may not.
  private static Instant createdAt(JsonNode row) {
    String time = text(row, MnemoverseCommands.CREATED_AT);
    return time == null ? Instant.EPOCH : Instant.parse(time);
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
