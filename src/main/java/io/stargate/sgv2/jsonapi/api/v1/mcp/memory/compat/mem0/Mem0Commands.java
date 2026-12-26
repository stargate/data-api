package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableSpec;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import javax.annotation.Nullable;

/**
 * Builds the Data API command JSON for the Mem0-compatible table, {@code mcp_mem0.memories}. Each
 * method returns the wrapped command, {@code {"<commandName>": {...}}}, ready to be deserialized
 * into a {@code CollectionCommand} (or a {@code KeyspaceCommand} for the table creation). Nothing
 * here executes a command.
 *
 * <p>The primary key is {@code memory_id} alone, because Mem0 reads, updates and deletes a memory
 * by its id. Every other read filters on the indexed id columns, so it covers every partition: a
 * vector search ranks across them, and a newest-first list sorts them in memory.
 */
public final class Mem0Commands {
  public static final String TABLE = "memories";

  public static final String MEMORY_ID = "memory_id";
  public static final String MEMORY = "memory";
  public static final String MEMORY_VECTOR = "memory_vector";
  public static final String USER_ID = "user_id";
  public static final String AGENT_ID = "agent_id";
  public static final String APP_ID = "app_id";
  public static final String RUN_ID = "run_id";
  public static final String METADATA = "metadata";
  public static final String CREATED_AT = "created_at";
  public static final String UPDATED_AT = "updated_at";
  public static final Set<String> COLUMNS =
      Set.of(
          MEMORY_ID,
          MEMORY,
          MEMORY_VECTOR,
          USER_ID,
          AGENT_ID,
          APP_ID,
          RUN_ID,
          METADATA,
          CREATED_AT,
          UPDATED_AT);

  /** The id columns, in the order results show them. */
  public static final List<String> ID_COLUMNS = List.of(USER_ID, AGENT_ID, APP_ID, RUN_ID);

  public static final String VECTOR_INDEX = "memories_memory_vector";
  public static final String USER_ID_INDEX = "memories_user_id";
  public static final String AGENT_ID_INDEX = "memories_agent_id";
  public static final String APP_ID_INDEX = "memories_app_id";
  public static final String RUN_ID_INDEX = "memories_run_id";
  public static final String METADATA_INDEX = "memories_metadata";
  public static final String CREATED_AT_INDEX = "memories_created_at";
  public static final String UPDATED_AT_INDEX = "memories_updated_at";

  /** The most ids a count or a delete-all reads; more matching memories report this number. */
  public static final int ID_CAP = 10_000;

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  /**
   * The table behind the Mem0 endpoint. It creates its keyspace on first write. Its eight indexes
   * serve the vector search, the four id filters, metadata equality (on the map entries) and the
   * two time ranges.
   */
  public static final MemoryTableSpec SPEC =
      new MemoryTableSpec(
          TABLE,
          Mem0Commands::createTable,
          List.of(
              index("createIndex", USER_ID_INDEX, USER_ID),
              index("createIndex", AGENT_ID_INDEX, AGENT_ID),
              index("createIndex", APP_ID_INDEX, APP_ID),
              index("createIndex", RUN_ID_INDEX, RUN_ID),
              index("createIndex", METADATA_INDEX, METADATA),
              index("createIndex", CREATED_AT_INDEX, CREATED_AT),
              index("createIndex", UPDATED_AT_INDEX, UPDATED_AT),
              index("createVectorIndex", VECTOR_INDEX, MEMORY_VECTOR)),
          Set.of(),
          COLUMNS,
          true);

  private Mem0Commands() {}

  /** Keyspace-level command that creates the table if it does not exist. */
  public static ObjectNode createTable(String provider, String modelName, int dimension) {
    ObjectNode columns = F.objectNode();
    columns.set(MEMORY_ID, F.objectNode().put("type", "uuid"));
    columns.set(MEMORY, F.objectNode().put("type", "text"));
    ObjectNode vector = F.objectNode().put("type", "vector").put("dimension", dimension);
    vector.set("service", F.objectNode().put("provider", provider).put("modelName", modelName));
    columns.set(MEMORY_VECTOR, vector);
    for (String id : ID_COLUMNS) {
      columns.set(id, F.objectNode().put("type", "text"));
    }
    columns.set(
        METADATA,
        F.objectNode().put("type", "map").put("keyType", "text").put("valueType", "text"));
    columns.set(CREATED_AT, F.objectNode().put("type", "timestamp"));
    columns.set(UPDATED_AT, F.objectNode().put("type", "timestamp"));

    ObjectNode definition = F.objectNode();
    definition.set("columns", columns);
    definition.put("primaryKey", MEMORY_ID);

    ObjectNode body = F.objectNode().put("name", TABLE);
    body.set("definition", definition);
    body.set("options", ifNotExists());
    return wrap("createTable", body);
  }

  /**
   * Inserts one memory.
   *
   * @param ids the given id columns and their values; absent ids are not stored
   * @param metadata the stored metadata, each value already encoded by {@link Mem0Metadata}; an
   *     empty map stores none
   */
  public static ObjectNode insert(
      UUID memoryId,
      String memory,
      Map<String, String> ids,
      Map<String, String> metadata,
      Instant now) {
    ObjectNode document = F.objectNode();
    document.put(MEMORY_ID, memoryId.toString());
    document.put(MEMORY, memory);
    // A text value in a vector column with a vectorize service is embedded by the Data API.
    document.put(MEMORY_VECTOR, memory);
    for (String id : ID_COLUMNS) {
      if (ids.get(id) != null) {
        document.put(id, ids.get(id));
      }
    }
    if (!metadata.isEmpty()) {
      document.set(METADATA, map(metadata));
    }
    document.put(CREATED_AT, now.toString());
    document.put(UPDATED_AT, now.toString());
    return wrap("insertOne", F.objectNode().set("document", document));
  }

  /**
   * Vector search over the rows {@code filter} selects; the Data API embeds {@code query}. {@code
   * pageState} is the {@code nextPageState} of the previous page, or null for the first.
   */
  public static ObjectNode search(
      ObjectNode filter, String query, int limit, @Nullable String pageState) {
    ObjectNode body = F.objectNode();
    body.set("filter", filter.deepCopy());
    body.set("projection", readProjection());
    body.set("sort", F.objectNode().put(MEMORY_VECTOR, query));
    body.set("options", options(limit, pageState));
    return wrap("find", body);
  }

  /**
   * The rows {@code filter} selects, newest first, then by id. The Data API sorts them in memory,
   * so it returns no page state, returns at most its configured page size per read, and fails when
   * more than its sort limit match; {@code skip} rows are left out after the sort.
   */
  public static ObjectNode list(ObjectNode filter, int skip, int limit) {
    ObjectNode options = F.objectNode();
    if (skip > 0) {
      options.put("skip", skip);
    }
    options.put("limit", limit);
    ObjectNode body = F.objectNode();
    body.set("filter", filter.deepCopy());
    body.set("projection", readProjection());
    body.set("sort", F.objectNode().put(CREATED_AT, -1).put(MEMORY_ID, -1));
    body.set("options", options);
    return wrap("find", body);
  }

  /**
   * One page of the ids {@code filter} selects, in no particular order, for counting or deleting.
   * The read stops after {@code limit} ids in all.
   */
  public static ObjectNode listIds(ObjectNode filter, int limit, @Nullable String pageState) {
    ObjectNode body = F.objectNode();
    body.set("filter", filter.deepCopy());
    body.set("projection", F.objectNode().put(MEMORY_ID, 1));
    body.set("options", options(limit, pageState));
    return wrap("find", body);
  }

  public static ObjectNode findById(UUID memoryId) {
    ObjectNode body = F.objectNode();
    body.set("filter", keyFilter(memoryId));
    body.set("projection", readProjection());
    return wrap("findOne", body);
  }

  /**
   * Sets the given fields plus {@code updated_at}. New text is re-embedded by also setting {@code
   * memory_vector}. New metadata replaces the stored map; an empty one clears it. The id columns
   * are never changed.
   *
   * @throws IllegalArgumentException when both {@code memory} and {@code metadata} are null; the
   *     caller validates arguments first, so this is a programming error at this layer
   */
  public static ObjectNode update(
      UUID memoryId, @Nullable String memory, @Nullable Map<String, String> metadata, Instant now) {
    if (memory == null && metadata == null) {
      throw new IllegalArgumentException("update needs memory, metadata or both");
    }
    ObjectNode set = F.objectNode();
    if (memory != null) {
      set.put(MEMORY, memory);
      set.put(MEMORY_VECTOR, memory);
    }
    if (metadata != null && !metadata.isEmpty()) {
      set.set(METADATA, map(metadata));
    }
    set.put(UPDATED_AT, now.toString());
    ObjectNode update = F.objectNode();
    update.set("$set", set);
    if (metadata != null && metadata.isEmpty()) {
      update.set("$unset", F.objectNode().put(METADATA, ""));
    }
    ObjectNode body = F.objectNode();
    body.set("filter", keyFilter(memoryId));
    body.set("update", update);
    return wrap("updateOne", body);
  }

  public static ObjectNode delete(UUID memoryId) {
    return wrap("deleteOne", F.objectNode().set("filter", keyFilter(memoryId)));
  }

  private static ObjectNode index(String command, String indexName, String column) {
    ObjectNode body = F.objectNode().put("name", indexName);
    body.set("definition", F.objectNode().put("column", column));
    body.set("options", ifNotExists());
    return wrap(command, body);
  }

  private static ObjectNode map(Map<String, String> entries) {
    ObjectNode node = F.objectNode();
    entries.forEach(node::put);
    return node;
  }

  private static ObjectNode options(int limit, @Nullable String pageState) {
    ObjectNode options = F.objectNode().put("limit", limit);
    if (pageState != null) {
      options.put("pageState", pageState);
    }
    return options;
  }

  private static ObjectNode keyFilter(UUID memoryId) {
    return F.objectNode().put(MEMORY_ID, memoryId.toString());
  }

  /** Every column but the vector. */
  private static ObjectNode readProjection() {
    ObjectNode projection = F.objectNode();
    projection.put(MEMORY_ID, 1);
    projection.put(MEMORY, 1);
    ID_COLUMNS.forEach(id -> projection.put(id, 1));
    projection.put(METADATA, 1);
    projection.put(CREATED_AT, 1);
    projection.put(UPDATED_AT, 1);
    return projection;
  }

  private static ObjectNode ifNotExists() {
    return F.objectNode().put("ifNotExists", true);
  }

  private static ObjectNode wrap(String commandName, ObjectNode body) {
    return F.objectNode().set(commandName, body);
  }
}
