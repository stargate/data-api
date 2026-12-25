package io.stargate.sgv2.jsonapi.api.v1.mcp;

import io.stargate.sgv2.jsonapi.api.model.command.CommandName;
import jakarta.json.JsonArray;
import jakarta.json.JsonObject;
import jakarta.json.JsonString;
import jakarta.json.JsonValue;
import java.util.Arrays;
import java.util.List;

/** Scope required for an MCP tool in addition to the underlying database permissions. */
public enum McpOAuthScope {
  READ("astra:db:read"),
  WRITE("astra:db:write"),
  ADMIN("astra:db:admin"),
  // Drops have their own scope, and the admin scope does not include it.
  DROP("astra:db:drop");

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
    if (claim == null) {
      return true;
    }
    return claim instanceof JsonArray entries
        && entries.stream()
            .anyMatch(
                entry ->
                    entry instanceof JsonObject details
                        && "astra_database".equals(details.getString("type", null))
                        && allowsDatabase(details.get("database_id"), databaseId)
                        && (keyspace == null || lists(details.get("keyspaces"), keyspace))
                        && (lists(details.get("actions"), action())
                            || (this == READ && lists(details.get("actions"), WRITE.action()))));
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
