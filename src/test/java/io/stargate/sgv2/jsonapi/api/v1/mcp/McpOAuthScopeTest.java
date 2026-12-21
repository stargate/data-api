package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static org.assertj.core.api.Assertions.assertThat;

import io.stargate.sgv2.jsonapi.api.model.command.CommandName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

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
}
