package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import javax.annotation.Nullable;

/**
 * Builds the Data API command JSON for the server-managed agent-memory table. Each method returns
 * the wrapped command, {@code {"<commandName>": {...}}}, ready to be deserialized into a {@code
 * CollectionCommand} (or a {@code KeyspaceCommand} for {@link #createTable}). Nothing here executes
 * a command.
 */
public final class MemoryCommands {
  public static final String TABLE = "agent_memory";
  public static final String DEFAULT_KEYSPACE = "default_keyspace";
  public static final String DEFAULT_NAMESPACE = "default";

  public static final String NAMESPACE = "namespace";
  public static final String MEMORY_ID = "memory_id";
  public static final String CONTENT = "content";
  public static final String CONTENT_VECTOR = "content_vector";
  public static final String METADATA = "metadata";
  public static final String CREATED_AT = "created_at";
  public static final String UPDATED_AT = "updated_at";
  public static final Set<String> COLUMNS =
      Set.of(NAMESPACE, MEMORY_ID, CONTENT, CONTENT_VECTOR, METADATA, CREATED_AT, UPDATED_AT);

  public static final String VECTOR_INDEX = "agent_memory_content_vector";
  public static final String TEXT_INDEX = "agent_memory_content_text";
  public static final String METADATA_INDEX = "agent_memory_metadata";

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  /**
   * The table behind {@code /v1/mcp/memory}. The memory tools do not use the text index yet; it is
   * there for a later keyword search, so a failure creating it, such as a database without the
   * lexical feature, is not fatal. This table never creates its keyspace.
   */
  public static final MemoryTableSpec AGENT_MEMORY =
      new MemoryTableSpec(
          TABLE,
          MemoryCommands::createTable,
          createIndexes(),
          Set.of("createTextIndex"),
          COLUMNS,
          false);

  private MemoryCommands() {}

  /**
   * Keyspace-level command that creates the memory table if it does not exist. {@code memory_id} is
   * a {@code uuid} column filled with UUIDv7 values, which sort by creation time, so the descending
   * clustering order lists newest first.
   */
  public static ObjectNode createTable(String provider, String modelName, int dimension) {
    ObjectNode columns = F.objectNode();
    columns.set(NAMESPACE, F.objectNode().put("type", "text"));
    columns.set(MEMORY_ID, F.objectNode().put("type", "uuid"));
    columns.set(CONTENT, F.objectNode().put("type", "text"));
    ObjectNode vector = F.objectNode().put("type", "vector").put("dimension", dimension);
    vector.set("service", F.objectNode().put("provider", provider).put("modelName", modelName));
    columns.set(CONTENT_VECTOR, vector);
    columns.set(
        METADATA,
        F.objectNode().put("type", "map").put("keyType", "text").put("valueType", "text"));
    columns.set(CREATED_AT, F.objectNode().put("type", "timestamp"));
    columns.set(UPDATED_AT, F.objectNode().put("type", "timestamp"));

    ObjectNode primaryKey = F.objectNode();
    primaryKey.set("partitionBy", F.arrayNode().add(NAMESPACE));
    primaryKey.set("partitionSort", F.objectNode().put(MEMORY_ID, -1));

    ObjectNode definition = F.objectNode();
    definition.set("columns", columns);
    definition.set("primaryKey", primaryKey);

    ObjectNode body = F.objectNode().put("name", TABLE);
    body.set("definition", definition);
    body.set("options", ifNotExists());
    return wrap("createTable", body);
  }

  /**
   * Table-level index commands. The vector index is last because a search creates missing indexes
   * only when it finds no vector index, so its presence has to mean that setup finished. All are
   * idempotent.
   */
  public static List<ObjectNode> createIndexes() {
    return List.of(
        indexCommand("createIndex", METADATA_INDEX, METADATA),
        indexCommand("createTextIndex", TEXT_INDEX, CONTENT),
        indexCommand("createVectorIndex", VECTOR_INDEX, CONTENT_VECTOR));
  }

  public static ObjectNode insert(
      String namespace,
      UUID memoryId,
      String content,
      @Nullable Map<String, String> metadata,
      Instant now) {
    ObjectNode document = F.objectNode();
    document.put(NAMESPACE, namespace);
    document.put(MEMORY_ID, memoryId.toString());
    document.put(CONTENT, content);
    // A text value in a vector column with a vectorize service is embedded by the Data API.
    document.put(CONTENT_VECTOR, content);
    document.set(METADATA, metadataNode(metadata));
    document.put(CREATED_AT, now.toString());
    document.put(UPDATED_AT, now.toString());
    return wrap("insertOne", F.objectNode().set("document", document));
  }

  /** Vector-only search; the Data API vectorizes {@code query}. */
  public static ObjectNode search(
      String namespace, String query, int topK, @Nullable Map<String, String> metadata) {
    ObjectNode filter = F.objectNode().put(NAMESPACE, namespace);
    if (metadata != null && !metadata.isEmpty()) {
      ArrayNode entries = F.arrayNode();
      metadata.forEach((k, v) -> entries.add(F.arrayNode().add(k).add(v)));
      filter.set(METADATA, F.objectNode().set("$all", entries));
    }
    ObjectNode body = F.objectNode();
    body.set("filter", filter);
    body.set("projection", readProjection());
    body.set("sort", F.objectNode().put(CONTENT_VECTOR, query));
    body.set("options", F.objectNode().put("limit", topK).put("includeSimilarity", true));
    return wrap("find", body);
  }

  /** Newest first, courtesy of the table's clustering order; no sort needed. */
  public static ObjectNode list(String namespace, int limit) {
    return list(namespace, limit, null);
  }

  /**
   * The same read as {@link #list(String, int)}, continuing from {@code pageState}, the {@code
   * nextPageState} of the previous page; null reads the first page.
   */
  public static ObjectNode list(String namespace, int limit, @Nullable String pageState) {
    ObjectNode body = F.objectNode();
    body.set("filter", F.objectNode().put(NAMESPACE, namespace));
    body.set("projection", readProjection());
    ObjectNode options = F.objectNode().put("limit", limit);
    if (pageState != null) {
      options.put("pageState", pageState);
    }
    body.set("options", options);
    return wrap("find", body);
  }

  public static ObjectNode findByKey(String namespace, UUID memoryId) {
    ObjectNode body = F.objectNode();
    body.set("filter", keyFilter(namespace, memoryId));
    body.set("projection", readProjection());
    return wrap("findOne", body);
  }

  /**
   * Sets the provided fields plus {@code updated_at}. New content is re-embedded by also setting
   * {@code content_vector}.
   *
   * @throws IllegalArgumentException when both {@code content} and {@code metadata} are null; the
   *     caller validates arguments first, so this is a programming error at this layer
   */
  public static ObjectNode update(
      String namespace,
      UUID memoryId,
      @Nullable String content,
      @Nullable Map<String, String> metadata,
      Instant now) {
    if (content == null && metadata == null) {
      throw new IllegalArgumentException("update needs content, metadata or both");
    }
    ObjectNode set = F.objectNode();
    if (content != null) {
      set.put(CONTENT, content);
      set.put(CONTENT_VECTOR, content);
    }
    if (metadata != null) {
      set.set(METADATA, metadataNode(metadata));
    }
    set.put(UPDATED_AT, now.toString());
    ObjectNode body = F.objectNode();
    body.set("filter", keyFilter(namespace, memoryId));
    body.set("update", F.objectNode().set("$set", set));
    return wrap("updateOne", body);
  }

  public static ObjectNode delete(String namespace, UUID memoryId) {
    return wrap("deleteOne", F.objectNode().set("filter", keyFilter(namespace, memoryId)));
  }

  private static ObjectNode indexCommand(String command, String indexName, String column) {
    ObjectNode body = F.objectNode().put("name", indexName);
    body.set("definition", F.objectNode().put("column", column));
    body.set("options", ifNotExists());
    return wrap(command, body);
  }

  private static ObjectNode ifNotExists() {
    return F.objectNode().put("ifNotExists", true);
  }

  private static ObjectNode keyFilter(String namespace, UUID memoryId) {
    return F.objectNode().put(NAMESPACE, namespace).put(MEMORY_ID, memoryId.toString());
  }

  private static ObjectNode metadataNode(@Nullable Map<String, String> metadata) {
    ObjectNode node = F.objectNode();
    if (metadata != null) {
      metadata.forEach(node::put);
    }
    return node;
  }

  private static ObjectNode readProjection() {
    ObjectNode projection = F.objectNode();
    for (String column : List.of(NAMESPACE, MEMORY_ID, CONTENT, METADATA, CREATED_AT, UPDATED_AT)) {
      projection.put(column, 1);
    }
    return projection;
  }

  private static ObjectNode wrap(String commandName, ObjectNode body) {
    return F.objectNode().set(commandName, body);
  }
}
