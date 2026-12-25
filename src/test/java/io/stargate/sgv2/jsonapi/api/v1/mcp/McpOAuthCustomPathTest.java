package io.stargate.sgv2.jsonapi.api.v1.mcp;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import java.util.HashMap;
import java.util.Map;

@QuarkusTest
@TestProfile(McpOAuthCustomPathTest.CustomPathProfile.class)
class McpOAuthCustomPathTest extends McpOAuthRoutingTestBase {
  @Override
  protected String expectedResource() {
    return McpOAuthTestSupport.PUBLIC_BASE + "/service/tools";
  }

  @Override
  protected String expectedMetadataUrl() {
    return McpOAuthTestSupport.PUBLIC_BASE
        + "/service"
        + McpOAuthTestSupport.METADATA_PATH
        + "/service/tools";
  }

  @Override
  String primaryMetadataPath() {
    return McpOAuthTestSupport.METADATA_PATH + "/service/tools";
  }

  @Override
  String expectedRestCredential() {
    return "configured-database-credential";
  }

  public static class CustomPathProfile extends McpOAuthTest.OAuthProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      var overrides = new HashMap<>(super.getConfigOverrides());
      overrides.put("stargate.auth.token-resolver.type", "fixed");
      overrides.put("stargate.auth.token-resolver.fixed.token", "configured-database-credential");
      overrides.put("quarkus.http.root-path", "/service");
      overrides.put("quarkus.mcp.server.http.root-path", "/tools");
      overrides.put("quarkus.http.auth.inclusive", "true");
      overrides.put("quarkus.smallrye-jwt.priority", "900");
      overrides.put("mp.jwt.verify.audiences", McpOAuthTestSupport.PUBLIC_BASE + "/service/tools");
      return overrides;
    }
  }
}
