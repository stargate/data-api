package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.MemoryFramework;
import io.stargate.sgv2.jsonapi.config.McpCommonConfig;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Which memory-family endpoints exist and which framework endpoints are turned on. */
class McpMemoryEndpointsTest {
  private static final String FRAMEWORKS = "stargate.jsonapi.mcp.common.frameworks";
  private static final String MEM0 = "/v1/mcp/common/mem0";
  private static final String SUPERMEMORY = "/v1/mcp/common/supermemory";

  @Test
  void unknownFrameworkNameFailsStartup() {
    assertThatThrownBy(() -> endpoints(Map.of(FRAMEWORKS, "mem0,zep")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(FRAMEWORKS)
        .hasMessageContaining("'zep'")
        .hasMessageContaining("mem0, supermemory, mnemoverse");
  }

  @Test
  void listedFrameworkWithoutRootPathFailsStartup() {
    assertThatThrownBy(
            () ->
                endpoints(
                    Map.of(
                        MemoryFramework.MEM0.rootPathProperty(),
                        MEM0,
                        FRAMEWORKS,
                        "mem0,supermemory")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(FRAMEWORKS)
        .hasMessageContaining(MemoryFramework.SUPERMEMORY.rootPathProperty())
        .hasMessageNotContaining(MemoryFramework.MEM0.rootPathProperty());
  }

  @Test
  void enabledFrameworksComeFromConfigOnly() {
    var roots =
        Map.of(
            "quarkus.mcp.server.memory.http.root-path",
            "/v1/mcp/memory",
            MemoryFramework.MEM0.rootPathProperty(),
            MEM0,
            MemoryFramework.SUPERMEMORY.rootPathProperty(),
            SUPERMEMORY,
            // The mcp-memory flag does not decide which framework endpoints are on.
            "stargate.feature.flags.mcp-memory",
            "false");

    // A configured root path alone turns nothing on.
    var unlisted = endpoints(roots);
    assertThat(unlisted.frameworkEndpoints())
        .containsOnlyKeys(MemoryFramework.MEM0, MemoryFramework.SUPERMEMORY);
    assertThat(unlisted.enabledFrameworks()).isEmpty();
    assertThat(unlisted.enabledTransportPaths())
        .extracting(McpEndpointConfigSourceFactory.TransportPaths::endpoint)
        .containsExactly("/v1/mcp/memory");
    assertThat(unlisted.disabledFrameworkFor(MEM0)).contains(MemoryFramework.MEM0);

    var withMem0 = new HashMap<>(roots);
    withMem0.put(FRAMEWORKS, "mem0");
    var listed = endpoints(withMem0);
    assertThat(listed.memoryEndpoint()).contains("/v1/mcp/memory");
    assertThat(listed.frameworkEndpoints())
        .containsExactly(
            entry(MemoryFramework.MEM0, MEM0), entry(MemoryFramework.SUPERMEMORY, SUPERMEMORY));
    assertThat(listed.enabledFrameworks()).containsExactly(MemoryFramework.MEM0);
    assertThat(listed.enabledTransportPaths())
        .extracting(McpEndpointConfigSourceFactory.TransportPaths::endpoint)
        .containsExactly("/v1/mcp/memory", MEM0);
    assertThat(listed.disabledFrameworkFor(SUPERMEMORY)).contains(MemoryFramework.SUPERMEMORY);
    assertThat(listed.disabledFrameworkFor(SUPERMEMORY + "/messages/id"))
        .contains(MemoryFramework.SUPERMEMORY);
    assertThat(listed.disabledFrameworkFor(MEM0)).isEmpty();
    assertThat(listed.disabledFrameworkFor("/v1/mcp/memory")).isEmpty();
    assertThat(listed.disabledFrameworkFor("/v1/mcp")).isEmpty();
    assertThat(listed.configuredEndpointPaths())
        .containsExactly("/v1/mcp/memory", MEM0, SUPERMEMORY);
    assertThat(listed.fixedKeyspaceFor(MEM0)).contains("mcp_mem0");
    assertThat(listed.fixedKeyspaceFor(SUPERMEMORY)).isEmpty();
    assertThat(listed.fixedKeyspaceFor("/v1/mcp/memory")).isEmpty();
    assertThat(listed.fixedKeyspaceFor("/v1/mcp")).isEmpty();
  }

  @Test
  void duplicateOrConflictingEndpointPathsFailStartup() {
    assertThatThrownBy(
            () ->
                endpoints(
                    Map.of(
                        "quarkus.mcp.server.memory.http.root-path",
                        "/v1/mcp/memory",
                        MemoryFramework.MEM0.rootPathProperty(),
                        "/v1/mcp/memory")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(MemoryFramework.MEM0.rootPathProperty())
        .hasMessageContaining("quarkus.mcp.server.memory.http.root-path");

    assertThatThrownBy(
            () ->
                endpoints(
                    Map.of(
                        MemoryFramework.MEM0.rootPathProperty(),
                        "/v1/mcp/common/shared",
                        MemoryFramework.SUPERMEMORY.rootPathProperty(),
                        "/v1/mcp/common/shared")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(MemoryFramework.SUPERMEMORY.rootPathProperty())
        .hasMessageContaining(MemoryFramework.MEM0.rootPathProperty());

    assertThatThrownBy(() -> endpoints(Map.of(MemoryFramework.MEM0.rootPathProperty(), "/v1/mcp")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(MemoryFramework.MEM0.rootPathProperty())
        .hasMessageContaining("quarkus.mcp.server.http.root-path");
  }

  @Test
  void disabledFrameworkAtRootOrContainingAnEnabledEndpointFailsStartup() {
    assertThatThrownBy(() -> endpoints(Map.of(MemoryFramework.MEM0.rootPathProperty(), "/")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(MemoryFramework.MEM0.rootPathProperty())
        .hasMessageContaining("'/'");

    assertThatThrownBy(
            () ->
                endpoints(
                    Map.of(
                        MemoryFramework.SUPERMEMORY.rootPathProperty(),
                        "/v1/mcp/common",
                        MemoryFramework.MEM0.rootPathProperty(),
                        MEM0,
                        FRAMEWORKS,
                        "mem0")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(MemoryFramework.SUPERMEMORY.rootPathProperty())
        .hasMessageContaining(MemoryFramework.MEM0.rootPathProperty());
  }

  /** Builds the bean the way Quarkus does, from the derived endpoint properties and the mapping. */
  private static McpMemoryEndpoints endpoints(Map<String, String> properties) {
    var all = new HashMap<>(properties);
    all.put("quarkus.mcp.server.http.root-path", "/v1/mcp");
    SmallRyeConfig config =
        new SmallRyeConfigBuilder()
            .withSources(new PropertiesConfigSource(all, "test", 300))
            .withSources(new McpEndpointConfigSourceFactory())
            .withMapping(McpCommonConfig.class)
            .build();
    return new McpMemoryEndpoints(config, config.getConfigMapping(McpCommonConfig.class));
  }
}
