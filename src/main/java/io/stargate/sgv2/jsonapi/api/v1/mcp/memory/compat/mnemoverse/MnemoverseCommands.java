package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mnemoverse;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableSpec;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import javax.annotation.Nullable;

/**
 * Builds the Data API command JSON for the Mnemoverse-compatible table, {@code
 * mcp_mnemoverse.memories}. Each method returns the wrapped command, {@code {"<commandName>":
 * {...}}}, ready to be deserialized into a {@code CollectionCommand} (or a {@code KeyspaceCommand}
 * for the table creation). Nothing here executes a command.
 *
 * <p>Each domain is one partition, newest first. Reads without a domain cover every partition: the
 * vector search ranks across them, and the newest-first list sorts them in memory.
 */
public final class MnemoverseCommands {
  public static final String TABLE = "memories";

  public static final String DOMAIN = "domain";
  public static final String MEMORY_ID = "memory_id";
  public static final String CONTENT = "content";
  public static final String CONTENT_VECTOR = "content_vector";
  public static final String CONCEPTS = "concepts";
  public static final String SUPERSEDED_BY = "superseded_by";
  public static final String CREATED_AT = "created_at";
  public static final String UPDATED_AT = "updated_at";
  public static final Set<String> COLUMNS =
      Set.of(
          DOMAIN,
          MEMORY_ID,
          CONTENT,
          CONTENT_VECTOR,
          CONCEPTS,
          SUPERSEDED_BY,
          CREATED_AT,
          UPDATED_AT);

  public static final String VECTOR_INDEX = "memories_content_vector";
  public static final String MEMORY_ID_INDEX = "memories_memory_id";
  public static final String CREATED_AT_INDEX = "memories_created_at";

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  /**
   * The table behind the Mnemoverse endpoint. It creates its keyspace on first write. The {@code
   * memory_id} index lets {@code supersedes} find a memory by its id alone, and the {@code
   * created_at} index serves the {@code since} and {@code until} ranges.
   */
  public static final MemoryTableSpec SPEC =
      new MemoryTableSpec(
          TABLE,
          MnemoverseCommands::createTable,
          List.of(
              index("createIndex", MEMORY_ID_INDEX, MEMORY_ID),
              index("createIndex", CREATED_AT_INDEX, CREATED_AT),
              index("createVectorIndex", VECTOR_INDEX, CONTENT_VECTOR)),
          Set.of(),
          COLUMNS,
          true);

  private MnemoverseCommands() {}

  /**
   * Keyspace-level command that creates the table if it does not exist. {@code memory_id} holds
   * UUIDv7 values, which sort by creation time, so the descending clustering order lists each
   * domain newest first.
   */
  public static ObjectNode createTable(String provider, String modelName, int dimension) {
    ObjectNode columns = F.objectNode();
    columns.set(DOMAIN, F.objectNode().put("type", "text"));
    columns.set(MEMORY_ID, F.objectNode().put("type", "uuid"));
    columns.set(CONTENT, F.objectNode().put("type", "text"));
    ObjectNode vector = F.objectNode().put("type", "vector").put("dimension", dimension);
    vector.set("service", F.objectNode().put("provider", provider).put("modelName", modelName));
    columns.set(CONTENT_VECTOR, vector);
    columns.set(CONCEPTS, F.objectNode().put("type", "list").put("valueType", "text"));
    columns.set(SUPERSEDED_BY, F.objectNode().put("type", "uuid"));
    columns.set(CREATED_AT, F.objectNode().put("type", "timestamp"));
    columns.set(UPDATED_AT, F.objectNode().put("type", "timestamp"));

    ObjectNode primaryKey = F.objectNode();
    primaryKey.set("partitionBy", F.arrayNode().add(DOMAIN));
    primaryKey.set("partitionSort", F.objectNode().put(MEMORY_ID, -1));

    ObjectNode definition = F.objectNode();
    definition.set("columns", columns);
    definition.set("primaryKey", primaryKey);

    ObjectNode body = F.objectNode().put("name", TABLE);
    body.set("definition", definition);
    body.set("options", ifNotExists());
    return wrap("createTable", body);
  }

  /** Inserts one memory; {@code concepts} are stored only when there are some. */
  public static ObjectNode insert(
      String domain, UUID memoryId, String content, List<String> concepts, Instant now) {
    ObjectNode document = F.objectNode();
    document.put(DOMAIN, domain);
    document.put(MEMORY_ID, memoryId.toString());
    document.put(CONTENT, content);
    // A text value in a vector column with a vectorize service is embedded by the Data API.
    document.put(CONTENT_VECTOR, content);
    if (!concepts.isEmpty()) {
      ArrayNode list = document.putArray(CONCEPTS);
      concepts.forEach(list::add);
    }
    document.put(CREATED_AT, now.toString());
    document.put(UPDATED_AT, now.toString());
    return wrap("insertOne", F.objectNode().set("document", document));
  }

  /**
   * Vector search in one domain, or in every domain when {@code domain} is null; the Data API
   * embeds {@code query}. {@code pageState} is the {@code nextPageState} of the previous page, or
   * null for the first.
   */
  public static ObjectNode search(
      @Nullable String domain,
      String query,
      @Nullable Instant since,
      @Nullable Instant until,
      int limit,
      @Nullable String pageState) {
    ObjectNode filter = F.objectNode();
    if (domain != null) {
      filter.put(DOMAIN, domain);
    }
    addCreatedAtRange(filter, since, until);
    ObjectNode body = F.objectNode();
    body.set("filter", filter);
    body.set(
        "projection", projection(DOMAIN, MEMORY_ID, CONTENT, CONCEPTS, SUPERSEDED_BY, CREATED_AT));
    body.set("sort", F.objectNode().put(CONTENT_VECTOR, query));
    body.set("options", options(limit, pageState));
    return wrap("find", body);
  }

  /**
   * One page of a domain, newest first by the clustering order, so no sort is needed. {@code
   * before} keeps only memories with a lower (older) id; null starts at the newest.
   */
  public static ObjectNode listInDomain(
      String domain,
      @Nullable UUID before,
      @Nullable Instant since,
      @Nullable Instant until,
      int limit,
      @Nullable String pageState) {
    ObjectNode filter = F.objectNode().put(DOMAIN, domain);
    if (before != null) {
      filter.set(MEMORY_ID, F.objectNode().put("$lt", before.toString()));
    }
    addCreatedAtRange(filter, since, until);
    ObjectNode body = F.objectNode();
    body.set("filter", filter);
    body.set("projection", listProjection());
    body.set("options", options(limit, pageState));
    return wrap("find", body);
  }

  /**
   * Memories of every domain, newest first. The Data API sorts them in memory, so it returns no
   * page state and fails when more than its sort limit match; {@code skip} rows are left out after
   * the sort.
   */
  public static ObjectNode listAcrossDomains(
      @Nullable Instant since, @Nullable Instant until, int skip, int limit) {
    ObjectNode filter = F.objectNode();
    addCreatedAtRange(filter, since, until);
    ObjectNode options = F.objectNode();
    if (skip > 0) {
      options.put("skip", skip);
    }
    options.put("limit", limit);
    ObjectNode body = F.objectNode();
    body.set("filter", filter);
    body.set("projection", listProjection());
    body.set("sort", F.objectNode().put(CREATED_AT, -1).put(MEMORY_ID, -1));
    body.set("options", options);
    return wrap("find", body);
  }

  /** Finds a memory by its id alone, through the {@code memory_id} index, for its domain. */
  public static ObjectNode findById(UUID memoryId) {
    ObjectNode body = F.objectNode();
    body.set("filter", F.objectNode().put(MEMORY_ID, memoryId.toString()));
    body.set("projection", projection(DOMAIN, MEMORY_ID));
    return wrap("findOne", body);
  }

  /** Marks one memory, by its full key, as replaced by {@code supersededBy}. */
  public static ObjectNode supersede(String domain, UUID memoryId, UUID supersededBy, Instant now) {
    ObjectNode body = F.objectNode();
    body.set("filter", F.objectNode().put(DOMAIN, domain).put(MEMORY_ID, memoryId.toString()));
    ObjectNode set =
        F.objectNode().put(SUPERSEDED_BY, supersededBy.toString()).put(UPDATED_AT, now.toString());
    body.set("update", F.objectNode().set("$set", set));
    return wrap("updateOne", body);
  }

  private static ObjectNode index(String command, String indexName, String column) {
    ObjectNode body = F.objectNode().put("name", indexName);
    body.set("definition", F.objectNode().put("column", column));
    body.set("options", ifNotExists());
    return wrap(command, body);
  }

  private static void addCreatedAtRange(
      ObjectNode filter, @Nullable Instant since, @Nullable Instant until) {
    if (since == null && until == null) {
      return;
    }
    ObjectNode range = F.objectNode();
    if (since != null) {
      range.put("$gte", since.toString());
    }
    if (until != null) {
      range.put("$lte", until.toString());
    }
    filter.set(CREATED_AT, range);
  }

  private static ObjectNode options(int limit, @Nullable String pageState) {
    ObjectNode options = F.objectNode().put("limit", limit);
    if (pageState != null) {
      options.put("pageState", pageState);
    }
    return options;
  }

  private static ObjectNode listProjection() {
    return projection(DOMAIN, MEMORY_ID, CONTENT, CONCEPTS, CREATED_AT);
  }

  private static ObjectNode projection(String... columns) {
    ObjectNode projection = F.objectNode();
    for (String column : columns) {
      projection.put(column, 1);
    }
    return projection;
  }

  private static ObjectNode ifNotExists() {
    return F.objectNode().put("ifNotExists", true);
  }

  private static ObjectNode wrap(String commandName, ObjectNode body) {
    return F.objectNode().set(commandName, body);
  }
}
