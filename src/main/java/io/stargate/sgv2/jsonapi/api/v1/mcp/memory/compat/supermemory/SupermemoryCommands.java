package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.supermemory;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableSpec;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import javax.annotation.Nullable;

/**
 * Builds the Data API command JSON for the Supermemory-compatible table, {@code
 * mcp_supermemory.memories}. Each method returns the wrapped command, {@code {"<commandName>":
 * {...}}}, ready to be deserialized into a {@code CollectionCommand} (or a {@code KeyspaceCommand}
 * for the table creation). Nothing here executes a command.
 *
 * <p>Every read filters on the {@code container_tag} partition key, so each one stays in one
 * container.
 */
public final class SupermemoryCommands {
  public static final String TABLE = "memories";

  public static final String CONTAINER_TAG = "container_tag";
  public static final String MEMORY_ID = "memory_id";
  public static final String CONTENT = "content";
  public static final String CONTENT_VECTOR = "content_vector";
  public static final String CREATED_AT = "created_at";
  public static final String UPDATED_AT = "updated_at";
  public static final Set<String> COLUMNS =
      Set.of(CONTAINER_TAG, MEMORY_ID, CONTENT, CONTENT_VECTOR, CREATED_AT, UPDATED_AT);

  public static final String VECTOR_INDEX = "memories_content_vector";

  /** The most ids a count reads; a container with more reports this number. */
  public static final int COUNT_CAP = 10_000;

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  /** The table behind the Supermemory endpoint. It creates its keyspace on first write. */
  public static final MemoryTableSpec SPEC =
      new MemoryTableSpec(
          TABLE, SupermemoryCommands::createTable, List.of(vectorIndex()), Set.of(), COLUMNS, true);

  private SupermemoryCommands() {}

  /**
   * Keyspace-level command that creates the table if it does not exist. {@code memory_id} holds
   * UUIDv7 values, which sort by creation time, so the descending clustering order lists each
   * container newest first.
   */
  public static ObjectNode createTable(String provider, String modelName, int dimension) {
    ObjectNode columns = F.objectNode();
    columns.set(CONTAINER_TAG, F.objectNode().put("type", "text"));
    columns.set(MEMORY_ID, F.objectNode().put("type", "uuid"));
    columns.set(CONTENT, F.objectNode().put("type", "text"));
    ObjectNode vector = F.objectNode().put("type", "vector").put("dimension", dimension);
    vector.set("service", F.objectNode().put("provider", provider).put("modelName", modelName));
    columns.set(CONTENT_VECTOR, vector);
    columns.set(CREATED_AT, F.objectNode().put("type", "timestamp"));
    columns.set(UPDATED_AT, F.objectNode().put("type", "timestamp"));

    ObjectNode primaryKey = F.objectNode();
    primaryKey.set("partitionBy", F.arrayNode().add(CONTAINER_TAG));
    primaryKey.set("partitionSort", F.objectNode().put(MEMORY_ID, -1));

    ObjectNode definition = F.objectNode();
    definition.set("columns", columns);
    definition.set("primaryKey", primaryKey);

    ObjectNode body = F.objectNode().put("name", TABLE);
    body.set("definition", definition);
    body.set("options", ifNotExists());
    return wrap("createTable", body);
  }

  public static ObjectNode insert(String container, UUID memoryId, String content, Instant now) {
    ObjectNode document = F.objectNode();
    document.put(CONTAINER_TAG, container);
    document.put(MEMORY_ID, memoryId.toString());
    document.put(CONTENT, content);
    // A text value in a vector column with a vectorize service is embedded by the Data API.
    document.put(CONTENT_VECTOR, content);
    document.put(CREATED_AT, now.toString());
    document.put(UPDATED_AT, now.toString());
    return wrap("insertOne", F.objectNode().set("document", document));
  }

  /** Vector search in one container; the Data API embeds {@code query}. */
  public static ObjectNode search(String container, String query, int limit) {
    return search(container, query, limit, null);
  }

  /**
   * One page of vector search in one container; the Data API embeds {@code query}. {@code
   * pageState} is the {@code nextPageState} of the previous page; null reads the first page.
   */
  public static ObjectNode search(
      String container, String query, int limit, @Nullable String pageState) {
    ObjectNode body = F.objectNode();
    body.set("filter", containerFilter(container));
    body.set("projection", readProjection());
    body.set("sort", F.objectNode().put(CONTENT_VECTOR, query));
    body.set("options", options(limit, pageState));
    return wrap("find", body);
  }

  /**
   * One page of a container, newest first by the clustering order, so no sort is needed. {@code
   * pageState} is the {@code nextPageState} of the previous page; null reads the first page.
   */
  public static ObjectNode list(String container, int limit, @Nullable String pageState) {
    ObjectNode body = F.objectNode();
    body.set("filter", containerFilter(container));
    body.set("projection", readProjection());
    body.set("options", options(limit, pageState));
    return wrap("find", body);
  }

  /**
   * One page of a container's ids only, for counting. Its limit is {@link #COUNT_CAP}, the most the
   * count ever needs.
   */
  public static ObjectNode listIds(String container, @Nullable String pageState) {
    ObjectNode body = F.objectNode();
    body.set("filter", containerFilter(container));
    body.set("projection", F.objectNode().put(MEMORY_ID, 1));
    body.set("options", options(COUNT_CAP, pageState));
    return wrap("find", body);
  }

  public static ObjectNode findByKey(String container, UUID memoryId) {
    ObjectNode body = F.objectNode();
    body.set("filter", keyFilter(container, memoryId));
    body.set("projection", readProjection());
    return wrap("findOne", body);
  }

  public static ObjectNode delete(String container, UUID memoryId) {
    return wrap("deleteOne", F.objectNode().set("filter", keyFilter(container, memoryId)));
  }

  private static ObjectNode vectorIndex() {
    ObjectNode body = F.objectNode().put("name", VECTOR_INDEX);
    body.set("definition", F.objectNode().put("column", CONTENT_VECTOR));
    body.set("options", ifNotExists());
    return wrap("createVectorIndex", body);
  }

  private static ObjectNode options(int limit, @Nullable String pageState) {
    ObjectNode options = F.objectNode().put("limit", limit);
    if (pageState != null) {
      options.put("pageState", pageState);
    }
    return options;
  }

  private static ObjectNode ifNotExists() {
    return F.objectNode().put("ifNotExists", true);
  }

  private static ObjectNode containerFilter(String container) {
    return F.objectNode().put(CONTAINER_TAG, container);
  }

  private static ObjectNode keyFilter(String container, UUID memoryId) {
    return containerFilter(container).put(MEMORY_ID, memoryId.toString());
  }

  /** Every column but the vector. */
  private static ObjectNode readProjection() {
    ObjectNode projection = F.objectNode();
    for (String column : List.of(CONTAINER_TAG, MEMORY_ID, CONTENT, CREATED_AT, UPDATED_AT)) {
      projection.put(column, 1);
    }
    return projection;
  }

  private static ObjectNode wrap(String commandName, ObjectNode body) {
    return F.objectNode().set(commandName, body);
  }
}
