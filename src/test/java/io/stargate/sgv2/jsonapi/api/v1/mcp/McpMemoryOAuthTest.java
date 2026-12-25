package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static io.restassured.RestAssured.given;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.request;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.rpcPayload;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.AUTH_SERVER;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.FIRST_ORG;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.FIRST_SUBJECT;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.METADATA_PATH;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.PUBLIC_BASE;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.tokenWithClaim;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.tokenWithScope;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import io.quarkus.test.InjectMock;
import io.quarkus.test.junit.QuarkusMock;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.restassured.specification.RequestSpecification;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateTableCommand;
import io.stargate.sgv2.jsonapi.api.model.command.tracing.RequestTracing;
import io.stargate.sgv2.jsonapi.api.request.tenant.TenantFactory;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
import io.stargate.sgv2.jsonapi.service.cqldriver.executor.VectorConfig;
import io.stargate.sgv2.jsonapi.service.processor.CommandProcessor;
import io.stargate.sgv2.jsonapi.service.schema.KeyspaceSchemaObject;
import io.stargate.sgv2.jsonapi.service.schema.SchemaObjectCache;
import io.stargate.sgv2.jsonapi.service.schema.SchemaObjectCacheSupplier;
import io.stargate.sgv2.jsonapi.service.schema.SchemaObjectIdentifier;
import io.stargate.sgv2.jsonapi.service.schema.tables.TableSchemaObject;
import io.stargate.sgv2.jsonapi.testresource.NoGlobalResourcesTestProfile;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

/**
 * The memory endpoint at {@code /v1/mcp/memory} is under the same OAuth rules as {@code /v1/mcp}:
 * the same challenge, scope checks and audience check, with its own protected resource metadata.
 */
@QuarkusTest
@TestProfile(McpMemoryOAuthTest.MemoryOAuthProfile.class)
class McpMemoryOAuthTest {
  private static final String MEMORY_PATH = "/v1/mcp/memory";
  private static final String MEMORY_RESOURCE = PUBLIC_BASE + MEMORY_PATH;
  private static final String MEMORY_METADATA_PATH = METADATA_PATH + MEMORY_PATH;

  @InjectMock CommandProcessor commandProcessor;

  @Test
  void noTokenIs401() {
    var response =
        request("tools/list").body(rpcPayload(1, "tools/list", Map.of())).post(MEMORY_PATH);

    assertThat(response.statusCode()).as(response.asString()).isEqualTo(401);
    assertThat(response.header("WWW-Authenticate"))
        .contains("Bearer", "resource_metadata=\"" + PUBLIC_BASE + MEMORY_METADATA_PATH + "\"");

    var metadata = given().get(MEMORY_METADATA_PATH);
    assertThat(metadata.statusCode()).isEqualTo(200);
    assertThat(metadata.jsonPath().getString("resource")).isEqualTo(MEMORY_RESOURCE);
    assertThat(metadata.jsonPath().getList("authorization_servers", String.class))
        .containsExactly(AUTH_SERVER);
  }

  @Test
  void theDefaultEndpointKeepsItsOwnMetadata() {
    for (String path : new String[] {METADATA_PATH + "/v1/mcp", METADATA_PATH}) {
      var metadata = given().get(path);
      assertThat(metadata.statusCode()).as(path).isEqualTo(200);
      assertThat(metadata.jsonPath().getString("resource"))
          .as(path)
          .isEqualTo(PUBLIC_BASE + "/v1/mcp");
    }
    assertThat(given().get(METADATA_PATH + "/v1/mcp/other").statusCode()).isEqualTo(404);
  }

  @Test
  void tokenForTheDefaultEndpointIsNotAcceptedOnTheMemoryEndpoint() {
    String jwt = jwt("astra:db:write", PUBLIC_BASE + "/v1/mcp");

    var response = toolRequest("list_memories", Map.of(), jwt).post(MEMORY_PATH);

    assertThat(response.statusCode()).as(response.asString()).isEqualTo(401);
  }

  @Test
  void tokenForTheMemoryEndpointIsNotAcceptedOnTheDefaultEndpoint() {
    var response =
        request("tools/list")
            .header("Authorization", "Bearer " + jwt("astra:db:read", MEMORY_RESOURCE))
            .body(rpcPayload(1, "tools/list", Map.of()))
            .post("/v1/mcp");

    assertThat(response.statusCode()).as(response.asString()).isEqualTo(401);
  }

  @Test
  void memoryTokenListsTheMemoryTools() {
    var response =
        request("tools/list")
            .header("Authorization", "Bearer " + jwt("astra:db:read", MEMORY_RESOURCE))
            .body(rpcPayload(1, "tools/list", Map.of()))
            .post(MEMORY_PATH);

    assertThat(response.statusCode()).as(response.asString()).isEqualTo(200);
    List<String> names = response.jsonPath().getList("result.tools.name", String.class);
    assertThat(names)
        .containsExactlyInAnyOrder(
            "store_memory", "search_memory", "list_memories", "update_memory", "delete_memory");
    assertThat(names)
        .allSatisfy(name -> assertThat(McpOAuthScope.requiredForTool(name)).as(name).isPresent());
  }

  @Test
  void memoryToolsListFiltersByAuthorizationDetailsActionsAndEnforcesScopeBeforeArguments() {
    String readOnlyDetails =
        tokenWithClaim(
            "astra:db:read",
            "astra_auth_details",
            List.of(Map.of("type", "astra_database", "actions", List.of("read"))),
            MEMORY_RESOURCE);
    var catalog =
        request("tools/list")
            .header("Authorization", "Bearer " + readOnlyDetails)
            .body(rpcPayload(1, "tools/list", Map.of()))
            .post(MEMORY_PATH);
    assertThat(catalog.statusCode()).as(catalog.asString()).isEqualTo(200);
    assertThat(catalog.jsonPath().getList("result.tools.name", String.class))
        .containsExactlyInAnyOrder("search_memory", "list_memories");

    var writeAttempt =
        toolRequest("store_memory", Map.of("bogus", 1), readOnlyDetails).post(MEMORY_PATH);
    assertThat(writeAttempt.statusCode()).as(writeAttempt.asString()).isEqualTo(403);
    assertThat(writeAttempt.header("WWW-Authenticate"))
        .contains("error=\"insufficient_scope\"", "scope=\"astra:db:write\"");
    assertThat(writeAttempt.jsonPath().getString("error.message"))
        .isEqualTo("Insufficient OAuth scope: requires astra:db:write");
  }

  @Test
  void authorizationDetailsBlockMemoryWriteToolsBeforePreliminaryReads() {
    String writeScopeReadDetails =
        tokenWithClaim(
            "astra:db:write",
            "astra_auth_details",
            List.of(Map.of("type", "astra_database", "actions", List.of("read"))),
            MEMORY_RESOURCE);
    String id = com.fasterxml.uuid.Generators.timeBasedEpochGenerator().generate().toString();
    for (var call :
        List.of(
            toolRequest(
                "update_memory",
                Map.of("memory_id", id, "content", "updated"),
                writeScopeReadDetails),
            toolRequest("delete_memory", Map.of("memory_id", id), writeScopeReadDetails))) {
      var response = call.post(MEMORY_PATH);
      assertThat(response.statusCode()).as(response.asString()).isEqualTo(200);
      assertThat(response.header("WWW-Authenticate")).isNull();
      assertThat(response.jsonPath().getBoolean("result.isError")).isTrue();
      assertThat(
              response
                  .jsonPath()
                  .getList("result.structuredContent.errors.errorCode", String.class))
          .containsExactly("TOKEN_AUTHORIZATION_DETAILS_DENIED");
      assertThat(response.jsonPath().getString("result.structuredContent.errors[0].message"))
          .contains("action 'write'");
    }
    org.mockito.Mockito.verifyNoInteractions(commandProcessor);
  }

  @Test
  void authorizationDetailsBlockMemoryWriteToUnlistedKeyspace() {
    String ks1Only =
        tokenWithClaim(
            "astra:db:write",
            "astra_auth_details",
            List.of(
                Map.of(
                    "type",
                    "astra_database",
                    "keyspaces",
                    List.of("ks1"),
                    "actions",
                    List.of("write"))),
            MEMORY_RESOURCE);
    var response =
        toolRequest("store_memory", Map.of("keyspace", "ks2", "content", "hello"), ks1Only)
            .post(MEMORY_PATH);
    assertThat(response.statusCode()).as(response.asString()).isEqualTo(200);
    assertThat(response.jsonPath().getBoolean("result.isError")).isTrue();
    assertThat(
            response.jsonPath().getList("result.structuredContent.errors.errorCode", String.class))
        .containsExactly("TOKEN_AUTHORIZATION_DETAILS_DENIED");
    assertThat(response.jsonPath().getString("result.structuredContent.errors[0].message"))
        .contains("keyspace 'ks2'")
        .doesNotContain("ks1");
    org.mockito.Mockito.verifyNoInteractions(commandProcessor);
  }

  @Test
  void writeScopeOnFreshKeyspaceGetsAdminChallenge() {
    givenAKeyspaceWithoutTheMemoryTable();

    var response =
        toolRequest(
                "store_memory", Map.of("content", "hello"), jwt("astra:db:write", MEMORY_RESOURCE))
            .post(MEMORY_PATH);

    assertThat(response.statusCode()).as(response.asString()).isEqualTo(403);
    assertThat(response.header("WWW-Authenticate"))
        .contains(
            "error=\"insufficient_scope\"",
            "scope=\"astra:db:admin\"",
            "resource_metadata=\"" + PUBLIC_BASE + MEMORY_METADATA_PATH + "\"");
  }

  @Test
  void writeScopeStoresOnceTableExists() {
    var created = givenAKeyspaceWithoutTheMemoryTable();

    var setup =
        toolRequest(
                "store_memory",
                Map.of("content", "created by admin"),
                jwt("astra:db:admin astra:db:write", MEMORY_RESOURCE))
            .post(MEMORY_PATH);
    assertThat(setup.statusCode()).as(setup.asString()).isEqualTo(200);
    assertThat(setup.jsonPath().getBoolean("result.isError")).as(setup.asString()).isFalse();
    assertThat(created).isTrue();

    var response =
        toolRequest(
                "store_memory", Map.of("content", "hello"), jwt("astra:db:write", MEMORY_RESOURCE))
            .post(MEMORY_PATH);

    assertThat(response.statusCode()).as(response.asString()).isEqualTo(200);
    assertThat(response.jsonPath().getBoolean("result.isError")).isFalse();
    assertThat(response.jsonPath().getString("result.structuredContent.memory_id")).isNotBlank();
  }

  /**
   * The memory table is missing until a createTable command has run. Every other command succeeds.
   */
  private AtomicBoolean givenAKeyspaceWithoutTheMemoryTable() {
    var created = new AtomicBoolean();
    when(commandProcessor.processCommand(any(), any()))
        .thenAnswer(
            invocation -> {
              if (invocation.getArgument(1) instanceof CreateTableCommand) {
                created.set(true);
              }
              return Uni.createFrom()
                  .item(CommandResult.statusOnlyBuilder(RequestTracing.NO_OP).build());
            });
    var tenant = TenantFactory.instance().create(null);
    // Not TestConstants: it resets the tenant factory the running application depends on.
    var plainTable =
        new TableSchemaObject(
            SchemaObjectIdentifier.forTable(
                tenant,
                CqlIdentifier.fromInternal("default_keyspace"),
                CqlIdentifier.fromInternal("agent_memory")));
    // The identifier-only constructor leaves the vector config unset, which command setup reads.
    var table = spy(plainTable);
    doReturn(VectorConfig.NOT_ENABLED_CONFIG).when(table).vectorConfig();
    var keyspace =
        new KeyspaceSchemaObject(
            SchemaObjectIdentifier.forKeyspace(
                tenant, CqlIdentifier.fromInternal("default_keyspace")));
    var cache = mock(SchemaObjectCache.class);
    when(cache.getKeyspace(any(), any(), any(), org.mockito.ArgumentMatchers.anyBoolean()))
        .thenReturn(Uni.createFrom().item(keyspace));
    when(cache.getTableBased(any(), any(), any(), org.mockito.ArgumentMatchers.anyBoolean()))
        .thenAnswer(
            invocation ->
                created.get()
                    ? Uni.createFrom().item(table)
                    : Uni.createFrom()
                        .failure(
                            SchemaException.Code.UNKNOWN_COLLECTION_OR_TABLE.get(
                                "keyspace",
                                "default_keyspace",
                                "table",
                                "agent_memory",
                                "allTables",
                                "none")));
    var supplier = mock(SchemaObjectCacheSupplier.class);
    when(supplier.get()).thenReturn(cache);
    QuarkusMock.installMockForType(supplier, SchemaObjectCacheSupplier.class);
    return created;
  }

  private static String jwt(String scope, String audience) {
    return tokenWithScope(FIRST_SUBJECT, FIRST_ORG, "write-role", scope, audience);
  }

  private static RequestSpecification toolRequest(
      String name, Map<String, Object> args, String jwt) {
    return request("tools/call")
        .header("Mcp-Name", name)
        .header("x-embedding-api-key", "embedding-key")
        .header("Authorization", "Bearer " + jwt)
        .body(McpHttpTestSupport.toolPayload(1, name, args));
  }

  public static class MemoryOAuthProfile implements NoGlobalResourcesTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.ofEntries(
          Map.entry("stargate.feature.flags.mcp", "true"),
          Map.entry("stargate.feature.flags.mcp-memory", "true"),
          Map.entry("stargate.jsonapi.mcp.memory.vectorize.provider", "custom"),
          Map.entry("stargate.jsonapi.mcp.memory.vectorize.model-name", "text-embedding-ada-002"),
          Map.entry("stargate.jsonapi.mcp.memory.vectorize.dimension", "5"),
          Map.entry("stargate.auth.bearer.enabled", "true"),
          Map.entry("stargate.mcp.auth.server-url", AUTH_SERVER),
          Map.entry("stargate.mcp.auth.public-base-url", PUBLIC_BASE),
          Map.entry("mp.jwt.verify.issuer", AUTH_SERVER),
          // Each MCP endpoint is its own resource, so tokens name the endpoint they are for.
          Map.entry("mp.jwt.verify.audiences", PUBLIC_BASE + "/v1/mcp," + MEMORY_RESOURCE),
          Map.entry("mp.jwt.verify.publickey.location", "mcp-oauth-public-key.pem"));
    }
  }
}
