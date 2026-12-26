package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.MemoryFramework;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class McpEndpointConfigSourceFactoryTest {
  @ParameterizedTest
  @CsvSource({
    "/, /v1/mcp, /v1/mcp",
    "/service, /tools, /service/tools",
    "//service, /tools, /service/tools",
    "/service, //tools, /tools",
    "/service, ///tools, /tools",
    "/service, ////tools, /service",
    "/service/, tools/, /service/tools",
    "/service.v1, /tools, /service.v1/tools"
  })
  void excludesOnlyTheNormalizedEndpointAndItsDescendants(
      String httpRoot, String mcpRoot, String expectedEndpoint) {
    var config =
        config(
            Map.of(
                "quarkus.http.root-path", httpRoot,
                "quarkus.mcp.server.http.root-path", mcpRoot));
    assertThat(config.getValue(McpEndpointConfigSourceFactory.ENDPOINT_PATH, String.class))
        .isEqualTo(expectedEndpoint);
    assertThat(config.getValue("quarkus.http.auth.permission.mcp.paths", String.class))
        .isEqualTo(
            String.join(
                ",",
                expectedEndpoint,
                expectedEndpoint + "/",
                expectedEndpoint + "/sse",
                expectedEndpoint + "/sse/",
                expectedEndpoint + "/messages/*"));
    assertThat(config.getValue("quarkus.http.auth.permission.mcp.policy", String.class))
        .isEqualTo("authenticated");
    var excluded =
        Pattern.compile(config.getValue("quarkus.http.access-log.exclude-pattern", String.class));
    assertThat(excluded.matcher(expectedEndpoint).matches()).isTrue();
    assertThat(excluded.matcher(expectedEndpoint + "/messages").matches()).isTrue();
    assertThat(excluded.matcher(expectedEndpoint + "-other").matches()).isFalse();
    assertThat(excluded.matcher("/serviceXv1/tools").matches()).isFalse();
  }

  @Test
  void derivedMemoryPathIsOutsideTheMemoryConfigPrefix() {
    // A derived property under stargate.jsonapi.mcp.memory would have to be declared on
    // McpMemoryConfig, which would then offer it as a setting.
    assertThat(McpEndpointConfigSourceFactory.MEMORY_ENDPOINT_PATH)
        .isEqualTo("stargate.jsonapi.mcp.memory-endpoint-path")
        .doesNotStartWith("stargate.jsonapi.mcp.memory.");
  }

  @Test
  void memoryPathIsAuthenticated() {
    var config =
        config(
            Map.of(
                "quarkus.mcp.server.http.root-path", "/v1/mcp",
                "quarkus.mcp.server.memory.http.root-path", "/v1/mcp/memory"));
    assertThat(config.getValue(McpEndpointConfigSourceFactory.MEMORY_ENDPOINT_PATH, String.class))
        .isEqualTo("/v1/mcp/memory");
    var permitted =
        List.of(config.getValue("quarkus.http.auth.permission.mcp.paths", String.class).split(","));
    assertThat(permitted)
        .contains(
            "/v1/mcp",
            "/v1/mcp/sse",
            "/v1/mcp/messages/*",
            "/v1/mcp/memory",
            "/v1/mcp/memory/",
            "/v1/mcp/memory/sse",
            "/v1/mcp/memory/messages/*");
    assertThat(config.getValue("quarkus.http.auth.permission.mcp-metadata.paths", String.class))
        .isEqualTo(
            "/.well-known/oauth-protected-resource,"
                + "/.well-known/oauth-protected-resource/v1/mcp,"
                + "/.well-known/oauth-protected-resource/v1/mcp/memory");
    var excluded =
        Pattern.compile(config.getValue("quarkus.http.access-log.exclude-pattern", String.class));
    assertThat(excluded.matcher("/v1/mcp/memory").matches()).isTrue();
  }

  @Test
  void memoryEndpointBelowAnotherHttpRootAndOutsideTheDefaultEndpoint() {
    var config =
        config(
            Map.of(
                "quarkus.http.root-path", "/service",
                "quarkus.mcp.server.http.root-path", "/tools",
                "quarkus.mcp.server.memory.http.root-path", "/memory"));
    assertThat(config.getValue(McpEndpointConfigSourceFactory.MEMORY_ENDPOINT_PATH, String.class))
        .isEqualTo("/service/memory");
    assertThat(config.getValue("quarkus.http.auth.permission.mcp.paths", String.class).split(","))
        .contains("/service/tools", "/service/memory", "/service/memory/messages/*");
    assertThat(config.getValue("quarkus.http.auth.permission.mcp-metadata.paths", String.class))
        .endsWith("/service/.well-known/oauth-protected-resource/service/memory");
    var excluded =
        Pattern.compile(config.getValue("quarkus.http.access-log.exclude-pattern", String.class));
    assertThat(excluded.matcher("/service/memory").matches()).isTrue();
    assertThat(excluded.matcher("/service/tools/sse").matches()).isTrue();
    assertThat(excluded.matcher("/service/other").matches()).isFalse();
  }

  @ParameterizedTest
  @ValueSource(strings = {"//memory", "//servicex"})
  void memoryRootOutsideTheHttpRootFailsWithAClearError(String memoryRoot) {
    assertThatThrownBy(
            () ->
                config(
                    Map.of(
                        "quarkus.http.root-path", "/service",
                        "quarkus.mcp.server.http.root-path", "/tools",
                        "quarkus.mcp.server.memory.http.root-path", memoryRoot)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("quarkus.mcp.server.memory.http.root-path")
        .hasMessageContaining("quarkus.http.root-path");
  }

  @Test
  void frameworkRootsArePublishedAndProtected() {
    var config =
        config(
            Map.of(
                "quarkus.mcp.server.http.root-path",
                "/v1/mcp",
                "quarkus.mcp.server.memory.http.root-path",
                "/v1/mcp/memory",
                MemoryFramework.MEM0.rootPathProperty(),
                "/v1/mcp/common/mem0/",
                MemoryFramework.SUPERMEMORY.rootPathProperty(),
                "v1/mcp/common/supermemory"));
    assertThat(config.getValue(MemoryFramework.MEM0.endpointPathProperty(), String.class))
        .isEqualTo("/v1/mcp/common/mem0");
    assertThat(config.getValue(MemoryFramework.SUPERMEMORY.endpointPathProperty(), String.class))
        .isEqualTo("/v1/mcp/common/supermemory");
    assertThat(
            config.getOptionalValue(
                MemoryFramework.MNEMOVERSE.endpointPathProperty(), String.class))
        .isEmpty();
    var permitted =
        List.of(config.getValue("quarkus.http.auth.permission.mcp.paths", String.class).split(","));
    assertThat(permitted)
        .contains(
            "/v1/mcp",
            "/v1/mcp/memory",
            "/v1/mcp/common/mem0",
            "/v1/mcp/common/mem0/",
            "/v1/mcp/common/mem0/sse",
            "/v1/mcp/common/mem0/sse/",
            "/v1/mcp/common/mem0/messages/*",
            "/v1/mcp/common/supermemory",
            "/v1/mcp/common/supermemory/messages/*")
        .noneMatch(path -> path.contains("mnemoverse"));
  }

  @Test
  void frameworkRootsAreExcludedFromAccessLog() {
    // Outside the default endpoint, so only the framework's own exclusion can match.
    var config =
        config(
            Map.of(
                "quarkus.http.root-path",
                "/service",
                "quarkus.mcp.server.http.root-path",
                "/tools",
                MemoryFramework.MNEMOVERSE.rootPathProperty(),
                "/common/mnemoverse"));
    var excluded =
        Pattern.compile(config.getValue("quarkus.http.access-log.exclude-pattern", String.class));
    assertThat(excluded.matcher("/service/common/mnemoverse").matches()).isTrue();
    assertThat(excluded.matcher("/service/common/mnemoverse/messages/id").matches()).isTrue();
    assertThat(excluded.matcher("/service/tools").matches()).isTrue();
    assertThat(excluded.matcher("/service/common/mnemoverse-other").matches()).isFalse();
    assertThat(excluded.matcher("/service/common/mem0").matches()).isFalse();
  }

  @Test
  void frameworkMetadataPathsArePermitted() {
    var config =
        config(
            Map.of(
                "quarkus.http.root-path",
                "/service",
                "quarkus.mcp.server.http.root-path",
                "/tools",
                MemoryFramework.MEM0.rootPathProperty(),
                "/common/mem0"));
    assertThat(
            config
                .getValue("quarkus.http.auth.permission.mcp-metadata.paths", String.class)
                .split(","))
        .containsExactly(
            "/service/.well-known/oauth-protected-resource",
            "/service/.well-known/oauth-protected-resource/service/tools",
            "/service/.well-known/oauth-protected-resource/service/common/mem0");
    assertThat(config.getValue("quarkus.http.auth.permission.mcp-metadata.policy", String.class))
        .isEqualTo("permit");
  }

  @Test
  void publicPathPrefixAppliesToMemoryAndFrameworkMetadataPaths() {
    var config =
        config(
            Map.of(
                "quarkus.http.root-path",
                "/",
                "quarkus.mcp.server.http.root-path",
                "/v1/mcp",
                "quarkus.mcp.server.memory.http.root-path",
                "/v1/mcp/memory",
                MemoryFramework.MEM0.rootPathProperty(),
                "/v1/mcp/common/mem0",
                "stargate.mcp.auth.public-path-prefix",
                "/api/json"));
    assertThat(
            config
                .getValue("quarkus.http.auth.permission.mcp-metadata.paths", String.class)
                .split(","))
        .containsExactly(
            "/.well-known/oauth-protected-resource",
            "/.well-known/oauth-protected-resource/api/json/v1/mcp",
            "/.well-known/oauth-protected-resource/api/json/v1/mcp/memory",
            "/.well-known/oauth-protected-resource/api/json/v1/mcp/common/mem0");
  }

  @ParameterizedTest
  @ValueSource(strings = {"//mem0", "//servicex"})
  void frameworkRootOutsideHttpRootFailsNamingItsProperty(String frameworkRoot) {
    assertThatThrownBy(
            () ->
                config(
                    Map.of(
                        "quarkus.http.root-path",
                        "/service",
                        "quarkus.mcp.server.http.root-path",
                        "/tools",
                        MemoryFramework.MEM0.rootPathProperty(),
                        frameworkRoot)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(MemoryFramework.MEM0.rootPathProperty())
        .hasMessageContaining("quarkus.http.root-path");
  }

  @Test
  void withoutAMemoryRootOnlyTheDefaultEndpointIsConfigured() {
    var config = config(Map.of("quarkus.mcp.server.http.root-path", "/v1/mcp"));
    assertThat(
            config.getOptionalValue(
                McpEndpointConfigSourceFactory.MEMORY_ENDPOINT_PATH, String.class))
        .isEmpty();
    assertThat(config.getValue("quarkus.http.auth.permission.mcp.paths", String.class))
        .isEqualTo("/v1/mcp,/v1/mcp/,/v1/mcp/sse,/v1/mcp/sse/,/v1/mcp/messages/*");
  }

  @Test
  void rootEndpointExcludesAllDescendants() {
    var config = config(Map.of("quarkus.mcp.server.http.root-path", "/"));
    var excluded =
        Pattern.compile(config.getValue("quarkus.http.access-log.exclude-pattern", String.class));
    assertThat(excluded.matcher("/").matches()).isTrue();
    assertThat(excluded.matcher("/messages").matches()).isTrue();
    assertThat(config.getValue("quarkus.http.auth.permission.mcp.paths", String.class))
        .isEqualTo("/,/sse,/sse/,/messages/*");
  }

  @ParameterizedTest
  @CsvSource({
    "/, /, /, ''",
    "/service, /, /service, /service",
    "/, /v1/mcp, /v1/mcp, /v1/mcp",
    "/service, /tools, /service/tools, /service/tools"
  })
  void protectsOnlySdkTransportRoutes(
      String httpRoot, String mcpRoot, String endpoint, String childRoot) {
    var config =
        config(
            Map.of(
                "quarkus.http.root-path", httpRoot,
                "quarkus.mcp.server.http.root-path", mcpRoot));
    var paths = McpEndpointConfigSourceFactory.transportPaths(endpoint);
    assertThat(config.getValue("quarkus.http.auth.permission.mcp.paths", String.class))
        .isEqualTo(paths.permissionPaths())
        .doesNotContain(endpoint.equals("/") ? "/*," : endpoint + "/*");
    assertThat(paths.matches(endpoint)).isTrue();
    assertThat(paths.matches(endpoint.equals("/") ? "/" : endpoint + "/")).isTrue();
    assertThat(paths.matches(childRoot + "/sse")).isTrue();
    assertThat(paths.matches(childRoot + "/sse/")).isTrue();
    assertThat(paths.matches(childRoot + "/messages/session-id")).isTrue();
    for (String path :
        List.of(
            "/v1/collections",
            "/stargate/health",
            childRoot + "/v1/collections",
            childRoot + "/stargate/health",
            childRoot + "/collections",
            childRoot + "/sse-other",
            childRoot + "/messages-other/session-id",
            endpoint + "-other",
            childRoot + "/unknown")) {
      assertThat(paths.matches(path)).as(path).isFalse();
    }
  }

  @Test
  void metadataRemainsPublicUnderTheConfiguredHttpRoot() {
    var config =
        config(
            Map.of(
                "quarkus.http.root-path",
                "/service",
                "quarkus.mcp.server.http.root-path",
                "/tools"));
    String path = "/service/.well-known/oauth-protected-resource";
    assertThat(config.getValue(McpEndpointConfigSourceFactory.METADATA_PATH, String.class))
        .isEqualTo(path);
    assertThat(config.getValue("quarkus.http.auth.permission.mcp-metadata.paths", String.class))
        .isEqualTo(path + "," + path + "/service/tools");
    assertThat(config.getValue("quarkus.http.auth.permission.mcp-metadata.policy", String.class))
        .isEqualTo("permit");
  }

  @Test
  void publicPathPrefixAddsPrefixedMetadataPathToPublicPermissions() {
    var config =
        config(
            Map.of(
                "quarkus.http.root-path",
                "/",
                "quarkus.mcp.server.http.root-path",
                "/v1/mcp",
                "stargate.mcp.auth.public-path-prefix",
                "/api/json"));
    assertThat(config.getValue("quarkus.http.auth.permission.mcp-metadata.paths", String.class))
        .isEqualTo(
            "/.well-known/oauth-protected-resource,"
                + "/.well-known/oauth-protected-resource/api/json/v1/mcp");
  }

  @Test
  void rootMemoryEndpointDoesNotAddTrailingSlashToMetadataPath() {
    var config =
        config(
            Map.of(
                "quarkus.mcp.server.http.root-path", "/v1/mcp",
                "quarkus.mcp.server.memory.http.root-path", "/"));
    assertThat(config.getValue("quarkus.http.auth.permission.mcp-metadata.paths", String.class))
        .isEqualTo(
            "/.well-known/oauth-protected-resource,"
                + "/.well-known/oauth-protected-resource/v1/mcp");
  }

  @Test
  void explicitExclusionsKeepTheirNormalPrecedence() {
    var config =
        config(
            Map.of(
                "quarkus.mcp.server.http.root-path", "/tools",
                "quarkus.http.access-log.exclude-pattern", "/tools(/.*)?|/health"));
    assertThat(config.getValue("quarkus.http.access-log.exclude-pattern", String.class))
        .isEqualTo("/tools(/.*)?|/health");
  }

  private SmallRyeConfig config(Map<String, String> properties) {
    return new SmallRyeConfigBuilder()
        .withSources(new PropertiesConfigSource(properties, "test", 300))
        .withSources(new McpEndpointConfigSourceFactory())
        .build();
  }
}
