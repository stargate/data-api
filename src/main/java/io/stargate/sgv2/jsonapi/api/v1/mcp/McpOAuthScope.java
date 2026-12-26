package io.stargate.sgv2.jsonapi.api.v1.mcp;

import io.stargate.sgv2.jsonapi.api.model.command.CommandName;
import jakarta.json.JsonArray;
import jakarta.json.JsonObject;
import jakarta.json.JsonString;
import jakarta.json.JsonValue;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Scope required for an MCP tool in addition to the underlying database permissions. */
public enum McpOAuthScope {
  READ("astra:db:read"),
  WRITE("astra:db:write"),
  ADMIN("astra:db:admin"),
  // Drops have their own scope, and the admin scope does not include it.
  DROP("astra:db:drop");

  private static final Map<String, McpOAuthScope> BY_TOOL_NAME = buildToolScopes();

  private static Map<String, McpOAuthScope> buildToolScopes() {
    var map = new HashMap<String, McpOAuthScope>();
    for (var command : CommandName.values()) {
      if (isMcpCommand(command)) {
        map.put(command.getApiName(), requiredFor(command));
      }
    }
    map.put("search_memory", READ);
    map.put("list_memories", READ);
    map.put("store_memory", WRITE);
    map.put("update_memory", WRITE);
    map.put("delete_memory", WRITE);
    // Framework-compatible memory endpoints (Mem0, Mnemoverse, Supermemory).
    map.put("search_memories", READ);
    map.put("get_memories", READ);
    map.put("get_memory", READ);
    map.put("memory_read", READ);
    map.put("memory_list_recent", READ);
    map.put("add_memory", WRITE);
    map.put("delete_all_memories", WRITE);
    map.put("memory_write", WRITE);
    map.put("forget_memory", WRITE);
    return Map.copyOf(map);
  }

  private final String value;

  McpOAuthScope(String value) {
    this.value = value;
  }

  public String value() {
    return value;
  }

  public static List<String> allValues() {
    return Arrays.stream(values()).map(McpOAuthScope::value).toList();
  }

  public static Optional<McpOAuthScope> requiredForTool(String toolName) {
    return Optional.ofNullable(BY_TOOL_NAME.get(toolName));
  }

  /** Whether the token's scopes, a space-separated string or an array, grant this one. */
  boolean isGrantedBy(Object claim) {
    if (claim instanceof JsonArray scopes) {
      return lists(scopes, value) || (this == READ && lists(scopes, WRITE.value));
    }
    if (!(claim instanceof String scope)) {
      return false;
    }
    var granted = Arrays.asList(scope.split(" +"));
    return granted.contains(value) || (this == READ && granted.contains(WRITE.value));
  }

  /**
   * Whether the token's {@code astra_auth_details} claim allows this scope's action. An absent
   * claim sets no limit. Otherwise one {@code astra_database} entry must cover the database, the
   * keyspace, and the action, and a field the entry leaves out sets no limit.
   *
   * @param keyspace The keyspace the call acts on, or null when it acts on none
   */
  boolean isAllowedBy(Object claim, String databaseId, String keyspace) {
    return denialReason(claim, databaseId, keyspace).isEmpty();
  }

  /**
   * Returns an empty Optional when {@code astra_auth_details} allows the call, or a concise reason
   * naming the failing constraint dimension without disclosing other permitted databases or
   * keyspaces.
   */
  Optional<String> denialReason(Object claim, String databaseId, String keyspace) {
    if (claim == null) {
      return Optional.empty();
    }
    if (!(claim instanceof JsonArray entries)) {
      return Optional.of("claim must be an array of authorization detail entries");
    }
    List<JsonObject> dbEntries =
        entries.stream()
            .filter(JsonObject.class::isInstance)
            .map(JsonObject.class::cast)
            .filter(details -> "astra_database".equals(details.getString("type", null)))
            .toList();
    if (dbEntries.isEmpty()) {
      return Optional.of("no astra_database entry covers this request");
    }
    boolean allowed =
        dbEntries.stream()
            .anyMatch(
                details ->
                    allowsDatabase(details.get("database_id"), databaseId)
                        && (keyspace == null || lists(details.get("keyspaces"), keyspace))
                        && allowsAction(details.get("actions")));
    if (allowed) {
      return Optional.empty();
    }
    List<JsonObject> matchingDatabase =
        dbEntries.stream()
            .filter(details -> allowsDatabase(details.get("database_id"), databaseId))
            .toList();
    if (matchingDatabase.isEmpty()) {
      return Optional.of("database_id '%s' is not permitted".formatted(databaseId));
    }
    if (keyspace != null
        && matchingDatabase.stream().anyMatch(details -> allowsAction(details.get("actions")))) {
      return Optional.of(
          "keyspace '%s' is not permitted for action '%s'".formatted(keyspace, action()));
    }
    if (keyspace != null) {
      return Optional.of(
          "action '%s' on keyspace '%s' is not permitted".formatted(action(), keyspace));
    }
    return Optional.of("action '%s' is not permitted".formatted(action()));
  }

  /**
   * Returns the restricted union of keyspaces allowed by {@code astra_auth_details} for this scope
   * on {@code databaseId}, or empty when keyspace access is unrestricted (absent claim or at least
   * one matching entry omits {@code keyspaces}).
   */
  Optional<Set<String>> allowedKeyspaces(Object claim, String databaseId) {
    if (claim == null) {
      return Optional.empty();
    }
    if (!(claim instanceof JsonArray entries)) {
      return Optional.of(Set.of());
    }
    Set<String> allowed = new LinkedHashSet<>();
    for (JsonValue entry : entries) {
      if (!(entry instanceof JsonObject details)
          || !"astra_database".equals(details.getString("type", null))
          || !allowsDatabase(details.get("database_id"), databaseId)
          || !allowsAction(details.get("actions"))) {
        continue;
      }
      JsonValue keyspaces = details.get("keyspaces");
      if (keyspaces == null) {
        return Optional.empty();
      }
      if (keyspaces instanceof JsonArray list) {
        for (JsonValue item : list) {
          if (item instanceof JsonString name) {
            allowed.add(name.getString());
          }
        }
      }
    }
    return Optional.of(Set.copyOf(allowed));
  }

  private boolean allowsAction(JsonValue actions) {
    return lists(actions, action()) || (this == READ && lists(actions, WRITE.action()));
  }

  /** The claim's word for this scope, such as {@code read}. */
  private String action() {
    return value.substring(value.lastIndexOf(':') + 1);
  }

  private static boolean allowsDatabase(JsonValue limit, String databaseId) {
    // Database ids are not case-sensitive.
    return limit == null
        || (limit instanceof JsonString id && id.getString().equalsIgnoreCase(databaseId));
  }

  private static boolean lists(JsonValue limit, String wanted) {
    return limit == null
        || (limit instanceof JsonArray allowed
            && allowed.stream()
                .anyMatch(
                    item -> item instanceof JsonString name && name.getString().equals(wanted)));
  }

  private static boolean isMcpCommand(CommandName command) {
    return switch (command) {
      case BEGIN_OFFLINE_SESSION, END_OFFLINE_SESSION, OFFLINE_GET_STATUS, OFFLINE_INSERT_MANY ->
          false;
      default -> true;
    };
  }

  static McpOAuthScope requiredFor(CommandName command) {
    return switch (command) {
      case COUNT_DOCUMENTS,
              ESTIMATED_DOCUMENT_COUNT,
              FIND,
              FIND_AND_RERANK,
              FIND_COLLECTIONS,
              FIND_EMBEDDING_PROVIDERS,
              FIND_KEYSPACES,
              FIND_NAMESPACES,
              FIND_ONE,
              FIND_RERANKING_PROVIDERS,
              LIST_INDEXES,
              LIST_TABLES,
              LIST_TYPES ->
          READ;
      case DELETE_MANY,
              DELETE_ONE,
              FIND_ONE_AND_DELETE,
              FIND_ONE_AND_REPLACE,
              FIND_ONE_AND_UPDATE,
              INSERT_MANY,
              INSERT_ONE,
              UPDATE_MANY,
              UPDATE_ONE ->
          WRITE;
      case ALTER_TABLE,
              ALTER_TYPE,
              CREATE_COLLECTION,
              CREATE_INDEX,
              CREATE_KEYSPACE,
              CREATE_NAMESPACE,
              CREATE_TABLE,
              CREATE_TEXT_INDEX,
              CREATE_TYPE,
              CREATE_VECTOR_INDEX ->
          ADMIN;
      case DELETE_COLLECTION, DROP_INDEX, DROP_KEYSPACE, DROP_NAMESPACE, DROP_TABLE, DROP_TYPE ->
          DROP;
      case BEGIN_OFFLINE_SESSION, END_OFFLINE_SESSION, OFFLINE_GET_STATUS, OFFLINE_INSERT_MANY ->
          throw new IllegalArgumentException("Command is unavailable over MCP: " + command);
    };
  }
}
