package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static org.assertj.core.api.Assertions.assertThat;

import io.stargate.sgv2.jsonapi.api.model.command.CommandName;
import jakarta.json.Json;
import jakarta.json.JsonArray;
import java.io.StringReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class McpOAuthScopeTest {

  @ParameterizedTest
  @EnumSource(
      value = CommandName.class,
      names = {
        "DELETE_COLLECTION",
        "DROP_INDEX",
        "DROP_KEYSPACE",
        "DROP_NAMESPACE",
        "DROP_TABLE",
        "DROP_TYPE"
      })
  void dropCommandsRequireTheDropScope(CommandName command) {
    assertThat(McpOAuthScope.requiredFor(command)).isEqualTo(McpOAuthScope.DROP);
  }

  @ParameterizedTest
  @EnumSource(
      value = CommandName.class,
      names = {"CREATE_COLLECTION", "CREATE_KEYSPACE", "CREATE_TABLE", "ALTER_TABLE"})
  void otherSchemaChangesStillRequireTheAdminScope(CommandName command) {
    assertThat(McpOAuthScope.requiredFor(command)).isEqualTo(McpOAuthScope.ADMIN);
  }

  @Test
  void onlyTheDropScopeGrantsDrops() {
    assertThat(McpOAuthScope.DROP.isGrantedBy("astra:db:drop")).isTrue();
    assertThat(McpOAuthScope.DROP.isGrantedBy("astra:db:read astra:db:drop")).isTrue();
    assertThat(McpOAuthScope.DROP.isGrantedBy("astra:db:write astra:db:admin")).isFalse();
    assertThat(McpOAuthScope.ADMIN.isGrantedBy("astra:db:drop")).isFalse();
    assertThat(McpOAuthScope.WRITE.isGrantedBy("astra:db:drop")).isFalse();
  }

  @Test
  void scopesInAnArrayGrantTheSameAsInAString() {
    var read = details("[\"openid\", \"astra:db:read\"]");
    var write = details("[\"astra:db:write\"]");

    assertThat(McpOAuthScope.READ.isGrantedBy(read)).isTrue();
    assertThat(McpOAuthScope.READ.isGrantedBy(write)).isTrue();
    assertThat(McpOAuthScope.WRITE.isGrantedBy(write)).isTrue();
    assertThat(McpOAuthScope.WRITE.isGrantedBy(read)).isFalse();
    assertThat(McpOAuthScope.READ.isGrantedBy(details("[]"))).isFalse();
    assertThat(McpOAuthScope.READ.isGrantedBy(details("[\"astra:db:admin astra:db:read\", 7]")))
        .as("each item is one scope")
        .isFalse();
  }

  @Test
  void anAbsentAuthorizationDetailsClaimSetsNoLimit() {
    assertThat(McpOAuthScope.DROP.isAllowedBy(null, "db1", "ks1")).isTrue();
  }

  @Test
  void anAstraDatabaseEntryLimitsTheDatabaseKeyspacesAndActions() {
    var claim =
        details(
            """
            [{"type": "astra_database", "database_id": "DB1",
              "keyspaces": ["ks1", "ks2"], "actions": ["read", "write"]}]
            """);

    assertThat(McpOAuthScope.READ.isAllowedBy(claim, "db1", "ks2")).isTrue();
    assertThat(McpOAuthScope.WRITE.isAllowedBy(claim, "db1", "ks1")).isTrue();
    assertThat(McpOAuthScope.READ.isAllowedBy(claim, "db1", null))
        .as("a call with no keyspace target")
        .isTrue();

    assertThat(McpOAuthScope.READ.isAllowedBy(claim, "db2", "ks1")).isFalse();
    assertThat(McpOAuthScope.READ.isAllowedBy(claim, "db1", "ks3")).isFalse();
    assertThat(McpOAuthScope.READ.isAllowedBy(claim, "db1", "KS1"))
        .as("keyspace names are case-sensitive")
        .isFalse();
    assertThat(McpOAuthScope.ADMIN.isAllowedBy(claim, "db1", "ks1")).isFalse();
    assertThat(McpOAuthScope.DROP.isAllowedBy(claim, "db1", "ks1")).isFalse();
  }

  @Test
  void theWriteActionCoversReadsButNotTheReverse() {
    assertThat(
            McpOAuthScope.READ.isAllowedBy(
                details("[{\"type\": \"astra_database\", \"actions\": [\"write\"]}]"),
                "db1",
                "ks1"))
        .isTrue();
    assertThat(
            McpOAuthScope.WRITE.isAllowedBy(
                details("[{\"type\": \"astra_database\", \"actions\": [\"read\"]}]"), "db1", "ks1"))
        .isFalse();
  }

  @Test
  void aFieldTheEntryLeavesOutSetsNoLimit() {
    // RFC 9396 requires only the type.
    assertThat(
            McpOAuthScope.DROP.isAllowedBy(
                details("[{\"type\": \"astra_database\"}]"), "db1", "ks1"))
        .isTrue();
  }

  @Test
  void oneEntryMustCoverTheWholeCall() {
    var claim =
        details(
            """
            [{"type": "astra_database", "keyspaces": ["ks1"], "actions": ["read"]},
             {"type": "astra_database", "keyspaces": ["ks2"], "actions": ["write"]}]
            """);

    assertThat(McpOAuthScope.WRITE.isAllowedBy(claim, "db1", "ks2")).isTrue();
    assertThat(McpOAuthScope.WRITE.isAllowedBy(claim, "db1", "ks1")).isFalse();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "[]",
        "[\"astra_database\"]",
        "[{\"type\": \"astra_db\"}]",
        "[{\"database_id\": \"db1\"}]",
        "[{\"type\": \"astra_database\", \"database_id\": 7}]",
        "[{\"type\": \"astra_database\", \"keyspaces\": \"ks1\"}]",
        "[{\"type\": \"astra_database\", \"actions\": null}]"
      })
  void aClaimWithNoEntryThatCoversTheCallDeniesIt(String json) {
    assertThat(McpOAuthScope.READ.isAllowedBy(details(json), "db1", "ks1")).isFalse();
  }

  @Test
  void aClaimThatIsNotAnArrayDeniesTheCall() {
    assertThat(McpOAuthScope.READ.isAllowedBy("astra_database", "db1", "ks1")).isFalse();
    assertThat(McpOAuthScope.READ.isAllowedBy(details("[{}]").getJsonObject(0), "db1", "ks1"))
        .isFalse();
  }

  @Test
  void denialReasonNamesTheFailingDimensionWithoutLeakingPermittedKeyspaces() {
    var claim =
        details(
            """
            [{"type": "astra_database", "database_id": "db1",
              "keyspaces": ["secret_ks"], "actions": ["read"]}]
            """);

    assertThat(McpOAuthScope.READ.denialReason(claim, "db2", "secret_ks"))
        .isPresent()
        .get()
        .asString()
        .contains("database_id 'db2'")
        .doesNotContain("db1", "secret_ks");
    assertThat(McpOAuthScope.READ.denialReason(claim, "db1", "other_ks"))
        .isPresent()
        .get()
        .asString()
        .contains("keyspace 'other_ks'")
        .doesNotContain("secret_ks");
    assertThat(McpOAuthScope.WRITE.denialReason(claim, "db1", "secret_ks"))
        .isPresent()
        .get()
        .asString()
        .contains("action 'write'");
    assertThat(McpOAuthScope.WRITE.denialReason(claim, "db1", null))
        .isPresent()
        .get()
        .asString()
        .contains("action 'write'");
    assertThat(McpOAuthScope.READ.denialReason(details("[{\"type\": \"other\"}]"), "db1", "ks1"))
        .isPresent()
        .get()
        .asString()
        .contains("no astra_database entry");
  }

  @Test
  void allowedKeyspacesReturnsRestrictedUnionOrEmptyWhenUnrestricted() {
    assertThat(McpOAuthScope.READ.allowedKeyspaces(null, "db1")).isEmpty();
    assertThat(
            McpOAuthScope.READ.allowedKeyspaces(
                details("[{\"type\": \"astra_database\", \"actions\": [\"read\"]}]"), "db1"))
        .isEmpty();

    var restricted =
        details(
            """
            [{"type": "astra_database", "database_id": "db1", "keyspaces": ["ks1"], "actions": ["read"]},
             {"type": "astra_database", "database_id": "db1", "keyspaces": ["ks2"], "actions": ["write"]},
             {"type": "astra_database", "database_id": "db1", "keyspaces": ["ks3"], "actions": ["admin"]},
             {"type": "astra_database", "database_id": "db2", "keyspaces": ["ks4"], "actions": ["read"]}]
            """);
    assertThat(McpOAuthScope.READ.allowedKeyspaces(restricted, "db1"))
        .isPresent()
        .get()
        .satisfies(allowed -> assertThat(allowed).containsExactlyInAnyOrder("ks1", "ks2"));

    var mixedWithUnrestricted =
        details(
            """
            [{"type": "astra_database", "database_id": "db1", "keyspaces": ["ks1"], "actions": ["read"]},
             {"type": "astra_database", "database_id": "db1", "actions": ["write"]}]
            """);
    assertThat(McpOAuthScope.READ.allowedKeyspaces(mixedWithUnrestricted, "db1")).isEmpty();
    assertThat(McpOAuthScope.READ.allowedKeyspaces("not-an-array", "db1"))
        .isPresent()
        .get()
        .satisfies(allowed -> assertThat(allowed).isEmpty());
  }

  @Test
  void requiredForToolMapsEveryMcpCommandName() {
    assertThat(McpOAuthScope.requiredForTool("findOne")).contains(McpOAuthScope.READ);
    assertThat(McpOAuthScope.requiredForTool("insertOne")).contains(McpOAuthScope.WRITE);
    assertThat(McpOAuthScope.requiredForTool("createTable")).contains(McpOAuthScope.ADMIN);
    assertThat(McpOAuthScope.requiredForTool("deleteCollection")).contains(McpOAuthScope.DROP);
    assertThat(McpOAuthScope.requiredForTool("beginOfflineSession")).isEmpty();
    assertThat(McpOAuthScope.requiredForTool("unknownTool")).isEmpty();
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({
    "search_memory, READ",
    "list_memories, READ",
    "store_memory, WRITE",
    "update_memory, WRITE",
    "delete_memory, WRITE",
    "search_memories, READ",
    "get_memories, READ",
    "get_memory, READ",
    "memory_read, READ",
    "memory_list_recent, READ",
    "add_memory, WRITE",
    "delete_all_memories, WRITE",
    "memory_write, WRITE",
    "forget_memory, WRITE"
  })
  void requiredForToolMapsEveryMemoryTool(String tool, McpOAuthScope expected) {
    assertThat(McpOAuthScope.requiredForTool(tool)).contains(expected);
  }

  private static JsonArray details(String json) {
    try (var reader = Json.createReader(new StringReader(json))) {
      return reader.readArray();
    }
  }
}
