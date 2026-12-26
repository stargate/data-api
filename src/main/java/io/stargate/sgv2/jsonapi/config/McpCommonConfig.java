package io.stargate.sgv2.jsonapi.config;

import io.quarkus.arc.Unremovable;
import io.smallrye.config.ConfigMapping;
import java.util.List;
import java.util.Optional;

/**
 * Settings for the framework-compatible memory endpoints under {@code /v1/mcp/common}. An absent
 * {@code frameworks} property means no framework endpoint is turned on.
 */
@Unremovable
@ConfigMapping(prefix = "stargate.jsonapi.mcp.common")
public interface McpCommonConfig {
  /**
   * Ids of the frameworks to turn on; see {@link
   * io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.MemoryFramework#id()}.
   */
  Optional<List<String>> frameworks();
}
