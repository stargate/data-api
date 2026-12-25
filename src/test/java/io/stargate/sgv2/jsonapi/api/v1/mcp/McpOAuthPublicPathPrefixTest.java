package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.FIRST_ORG;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.FIRST_SUBJECT;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.PUBLIC_BASE;
import static io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthTestSupport.token;
import static org.mockito.Mockito.verifyNoInteractions;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Verifies {@code stargate.mcp.auth.public-path-prefix} when an ingress proxy strips a prefix such
 * as {@code /api/json} before forwarding {@code /v1/mcp} to Data API at the origin root.
 */
@QuarkusTest
@TestProfile(McpOAuthPublicPathPrefixTest.PublicPathPrefixProfile.class)
class McpOAuthPublicPathPrefixTest extends McpOAuthRoutingTestBase {
  private static final String PREFIX = "/api/json";

  @Override
  String expectedResource() {
    return PUBLIC_BASE + PREFIX + "/v1/mcp";
  }

  @Override
  String primaryMetadataPath() {
    return McpOAuthTestSupport.METADATA_PATH + PREFIX + "/v1/mcp";
  }

  @Test
  void tokenIssuedForUnprefixedInternalPathIsRejected() {
    String unprefixedToken = token(FIRST_SUBJECT, FIRST_ORG, "read-role", PUBLIC_BASE + "/v1/mcp");
    var response =
        providerRequest(1).header("Authorization", "Bearer " + unprefixedToken).post(mcpPath());

    assertChallenge(response);
    verifyNoInteractions(commandProcessor);
  }

  public static class PublicPathPrefixProfile extends McpOAuthTest.OAuthProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      var overrides = new HashMap<>(super.getConfigOverrides());
      overrides.put(McpEndpointConfigSourceFactory.PUBLIC_PATH_PREFIX, PREFIX);
      overrides.put("mp.jwt.verify.audiences", PUBLIC_BASE + PREFIX + "/v1/mcp");
      return overrides;
    }
  }
}
