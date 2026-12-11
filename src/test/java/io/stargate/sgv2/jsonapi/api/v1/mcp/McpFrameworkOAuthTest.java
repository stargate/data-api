package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static io.restassured.RestAssured.given;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.request;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpHttpTestSupport.rpcPayload;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.AUTH_SERVER;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.METADATA_PATH;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.PUBLIC_BASE;
import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.stargate.sgv2.jsonapi.testresource.NoGlobalResourcesTestProfile;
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
