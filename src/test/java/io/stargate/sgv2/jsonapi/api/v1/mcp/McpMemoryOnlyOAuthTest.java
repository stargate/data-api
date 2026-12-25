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
 * OAuth publication is per endpoint. With {@code mcp} off and {@code mcp-memory} on in server
 * configuration, only the memory endpoint publishes its challenge and metadata, and only the memory
 * resource has to be an accepted audience.
 */
@QuarkusTest
@TestProfile(McpMemoryOnlyOAuthTest.MemoryOnlyProfile.class)
class McpMemoryOnlyOAuthTest {
  private static final String MEMORY_PATH = "/v1/mcp/memory";
  private static final String MEMORY_RESOURCE = PUBLIC_BASE + MEMORY_PATH;
  private static final String MEMORY_METADATA_PATH = METADATA_PATH + MEMORY_PATH;

  @Test
  void memoryChallengeNamesItsMetadata() {
    var response =
        request("tools/list").body(rpcPayload(1, "tools/list", Map.of())).post(MEMORY_PATH);

    assertThat(response.statusCode()).as(response.asString()).isEqualTo(401);
    assertThat(response.header("WWW-Authenticate"))
        .contains("Bearer", "resource_metadata=\"" + PUBLIC_BASE + MEMORY_METADATA_PATH + "\"");
  }

  @Test
  void memoryMetadataIsPublished() {
    var metadata = given().get(MEMORY_METADATA_PATH);

    assertThat(metadata.statusCode()).isEqualTo(200);
    assertThat(metadata.jsonPath().getString("resource")).isEqualTo(MEMORY_RESOURCE);
    assertThat(metadata.jsonPath().getList("authorization_servers", String.class))
        .containsExactly(AUTH_SERVER);
  }

  @Test
  void defaultMetadataAndChallengeAreNotPublished() {
    assertThat(given().get(METADATA_PATH).statusCode()).isEqualTo(404);
    assertThat(given().get(METADATA_PATH + "/v1/mcp").statusCode()).isEqualTo(404);

    var response =
        request("tools/list").body(rpcPayload(1, "tools/list", Map.of())).post("/v1/mcp");
    assertThat(response.statusCode()).as(response.asString()).isEqualTo(401);
    // No resource metadata is advertised for the default endpoint, so there may be no header.
    assertThat(String.valueOf(response.header("WWW-Authenticate")))
        .doesNotContain("resource_metadata");
  }

  public static class MemoryOnlyProfile implements NoGlobalResourcesTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.ofEntries(
          Map.entry("stargate.feature.flags.mcp", "false"),
          Map.entry("stargate.feature.flags.mcp-memory", "true"),
          Map.entry("stargate.auth.bearer.enabled", "true"),
          Map.entry("stargate.mcp.auth.server-url", AUTH_SERVER),
          Map.entry("stargate.mcp.auth.public-base-url", PUBLIC_BASE),
          Map.entry("mp.jwt.verify.issuer", AUTH_SERVER),
          // Only the memory resource: the default endpoint is not published.
          Map.entry("mp.jwt.verify.audiences", MEMORY_RESOURCE),
          Map.entry("mp.jwt.verify.publickey.location", "mcp-oauth-public-key.pem"));
    }
  }
}
