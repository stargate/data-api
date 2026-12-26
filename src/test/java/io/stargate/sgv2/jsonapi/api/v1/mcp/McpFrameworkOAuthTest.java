package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static io.restassured.RestAssured.given;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.request;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.rpcPayload;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.toolPayload;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.AUTH_SERVER;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.FIRST_ORG;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.FIRST_SUBJECT;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.METADATA_PATH;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.PUBLIC_BASE;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.tokenWithClaim;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.tokenWithScope;
import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.stargate.sgv2.jsonapi.testresource.NoGlobalResourcesTestProfile;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * A listed framework endpoint under {@code /v1/mcp/common} is its own OAuth protected resource,
 * with its own challenge and path-specific metadata. A configured framework that is not listed
 * publishes nothing.
 */
@QuarkusTest
@TestProfile(McpFrameworkOAuthTest.FrameworkOAuthProfile.class)
class McpFrameworkOAuthTest {
  private static final String MEM0_PATH = "/v1/mcp/common/mem0";
  private static final String MEM0_RESOURCE = PUBLIC_BASE + MEM0_PATH;
  private static final String MEM0_METADATA_PATH = METADATA_PATH + MEM0_PATH;
  private static final String SUPERMEMORY_PATH = "/v1/mcp/common/supermemory";
  private static final String APPROVED_ORIGIN = "https://app.example.test";

  @Test
  void noTokenIs401WithTheFrameworkMetadata() {
    var response =
        request("tools/list").body(rpcPayload(1, "tools/list", Map.of())).post(MEM0_PATH);

    assertThat(response.statusCode()).as(response.asString()).isEqualTo(401);
    assertThat(response.header("WWW-Authenticate"))
        .contains("Bearer", "resource_metadata=\"" + PUBLIC_BASE + MEM0_METADATA_PATH + "\"");
  }

  @Test
  void frameworkMetadataNamesTheFrameworkResource() {
    var metadata = given().get(MEM0_METADATA_PATH);

    assertThat(metadata.statusCode()).isEqualTo(200);
    assertThat(metadata.jsonPath().getString("resource")).isEqualTo(MEM0_RESOURCE);
    assertThat(metadata.jsonPath().getList("authorization_servers", String.class))
        .containsExactly(AUTH_SERVER);
  }

  @Test
  void configuredButUnlistedFrameworkIs404() {
    var response =
        request("tools/list").body(rpcPayload(1, "tools/list", Map.of())).post(SUPERMEMORY_PATH);

    assertThat(response.statusCode()).as(response.asString()).isEqualTo(404);
    assertThat(given().get(METADATA_PATH + SUPERMEMORY_PATH).statusCode()).isEqualTo(404);
    assertThat(
            given()
                .header("Origin", APPROVED_ORIGIN)
                .header("Access-Control-Request-Method", "GET")
                .options(METADATA_PATH + SUPERMEMORY_PATH)
                .statusCode())
        .isEqualTo(404);
  }

  @Test
  void frameworkMetadataSupportsCorsPreflight() {
    var preflight =
        given()
            .header("Origin", APPROVED_ORIGIN)
            .header("Access-Control-Request-Method", "GET")
            .header("Access-Control-Request-Headers", "MCP-Protocol-Version")
            .options(MEM0_METADATA_PATH);

    assertThat(preflight.statusCode()).isEqualTo(204);
    assertThat(preflight.header("Access-Control-Allow-Origin")).isEqualTo(APPROVED_ORIGIN);
    assertThat(preflight.header("Access-Control-Allow-Methods")).isEqualTo("GET");
    assertThat(preflight.header("Access-Control-Allow-Headers")).isEqualTo("MCP-Protocol-Version");
    assertThat(preflight.header("Access-Control-Max-Age")).isEqualTo("600");
  }

  @Test
  void frameworkTokenListsToolsFiltersByAuthorizationDetailsAndEnforcesScopeBeforeArguments() {
    String allAccess =
        tokenWithScope(FIRST_SUBJECT, FIRST_ORG, "write-role", "astra:db:write", MEM0_RESOURCE);
    var fullCatalog =
        request("tools/list")
            .header("Authorization", "Bearer " + allAccess)
            .body(rpcPayload(1, "tools/list", Map.of()))
            .post(MEM0_PATH);
    assertThat(fullCatalog.statusCode()).as(fullCatalog.asString()).isEqualTo(200);
    List<String> allTools = fullCatalog.jsonPath().getList("result.tools.name", String.class);
    assertThat(allTools)
        .containsExactlyInAnyOrder(
            "add_memory",
            "search_memories",
            "get_memories",
            "get_memory",
            "update_memory",
            "delete_memory",
            "delete_all_memories");
    assertThat(allTools)
        .allSatisfy(name -> assertThat(McpOAuthScope.requiredForTool(name)).as(name).isPresent());

    String readOnlyDetails =
        tokenWithClaim(
            "astra:db:read",
            "astra_auth_details",
            List.of(Map.of("type", "astra_database", "actions", List.of("read"))),
            MEM0_RESOURCE);
    var filteredCatalog =
        request("tools/list")
            .header("Authorization", "Bearer " + readOnlyDetails)
            .body(rpcPayload(1, "tools/list", Map.of()))
            .post(MEM0_PATH);
    assertThat(filteredCatalog.statusCode()).as(filteredCatalog.asString()).isEqualTo(200);
    assertThat(filteredCatalog.jsonPath().getList("result.tools.name", String.class))
        .containsExactlyInAnyOrder("search_memories", "get_memories", "get_memory");

    var writeAttempt =
        request("tools/call")
            .header("Mcp-Name", "add_memory")
            .header("Authorization", "Bearer " + readOnlyDetails)
            .body(toolPayload(1, "add_memory", Map.of("bogus", 1)))
            .post(MEM0_PATH);
    assertThat(writeAttempt.statusCode()).as(writeAttempt.asString()).isEqualTo(403);
    assertThat(writeAttempt.header("WWW-Authenticate"))
        .contains(
            "resource_metadata=\"" + PUBLIC_BASE + MEM0_METADATA_PATH + "\"",
            "error=\"insufficient_scope\"",
            "scope=\"astra:db:write\"");
    assertThat(writeAttempt.jsonPath().getString("error.message"))
        .isEqualTo("Insufficient OAuth scope: requires astra:db:write");
  }

  @Test
  void crossEndpointAudienceIsRejectedAndUnlistedFrameworkReturns404BeforeOrigin() {
    String memoryOnlyToken =
        tokenWithScope(
            FIRST_SUBJECT,
            FIRST_ORG,
            "write-role",
            "astra:db:write",
            PUBLIC_BASE + "/v1/mcp/memory");
    var wrongAudience =
        request("tools/list")
            .header("Authorization", "Bearer " + memoryOnlyToken)
            .body(rpcPayload(1, "tools/list", Map.of()))
            .post(MEM0_PATH);
    assertThat(wrongAudience.statusCode()).as(wrongAudience.asString()).isEqualTo(401);

    // Unlisted framework returns 404 before Origin check even with a disallowed Origin.
    var unlistedWithBadOrigin =
        request("tools/list")
            .header("Origin", "https://evil.example.test")
            .body(rpcPayload(1, "tools/list", Map.of()))
            .post(SUPERMEMORY_PATH);
    assertThat(unlistedWithBadOrigin.statusCode())
        .as(unlistedWithBadOrigin.asString())
        .isEqualTo(404);
  }

  @Test
  void authDetailsKeyspaceRestrictionHidesAndDeniesFrameworkTools() {
    String otherKeyspaceToken =
        tokenWithClaim(
            "astra:db:write",
            "astra_auth_details",
            List.of(
                Map.of(
                    "type",
                    "astra_database",
                    "keyspaces",
                    List.of("other_ks"),
                    "actions",
                    List.of("read", "write"))),
            MEM0_RESOURCE);

    var catalog =
        request("tools/list")
            .header("Authorization", "Bearer " + otherKeyspaceToken)
            .body(rpcPayload(1, "tools/list", Map.of()))
            .post(MEM0_PATH);
    assertThat(catalog.statusCode()).as(catalog.asString()).isEqualTo(200);
    assertThat(catalog.jsonPath().getList("result.tools.name", String.class)).isEmpty();

    var deniedCall =
        request("tools/call")
            .header("Mcp-Name", "search_memories")
            .header("Authorization", "Bearer " + otherKeyspaceToken)
            .body(toolPayload(1, "search_memories", Map.of("query", "tea")))
            .post(MEM0_PATH);
    assertThat(deniedCall.statusCode()).as(deniedCall.asString()).isEqualTo(200);
    assertThat(deniedCall.jsonPath().getBoolean("result.isError")).isTrue();
    assertThat(
            deniedCall
                .jsonPath()
                .getList("result.structuredContent.errors.errorCode", String.class))
        .containsExactly("TOKEN_AUTHORIZATION_DETAILS_DENIED");
  }

  public static class FrameworkOAuthProfile implements NoGlobalResourcesTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.ofEntries(
          Map.entry("stargate.feature.flags.mcp", "true"),
          Map.entry("stargate.feature.flags.mcp-memory", "true"),
          Map.entry("quarkus.mcp.server.mem0.http.root-path", MEM0_PATH),
          Map.entry("quarkus.mcp.server.supermemory.http.root-path", SUPERMEMORY_PATH),
          Map.entry("stargate.jsonapi.mcp.common.frameworks", "mem0"),
          Map.entry("stargate.jsonapi.mcp.allowed-origins", APPROVED_ORIGIN),
          Map.entry("stargate.auth.bearer.enabled", "true"),
          Map.entry("stargate.mcp.auth.server-url", AUTH_SERVER),
          Map.entry("stargate.mcp.auth.public-base-url", PUBLIC_BASE),
          Map.entry("mp.jwt.verify.issuer", AUTH_SERVER),
          // Every published endpoint is its own resource; the unlisted supermemory is not one.
          Map.entry(
              "mp.jwt.verify.audiences",
              PUBLIC_BASE + "/v1/mcp," + PUBLIC_BASE + "/v1/mcp/memory," + MEM0_RESOURCE),
          Map.entry("mp.jwt.verify.publickey.location", "mcp-oauth-public-key.pem"));
    }
  }
}
