package io.stargate.sgv2.jsonapi.config;

import io.quarkus.arc.Unremovable;
import io.smallrye.config.ConfigMapping;
import java.util.Optional;

/**
 * Embedding settings for the MCP agent-memory table. Memory setup needs all three vectorize
 * properties to create the table; when any is unset, setup fails with {@code
 * SchemaException.Code#MCP_MEMORY_NOT_CONFIGURED}.
 */
@Unremovable
@ConfigMapping(prefix = "stargate.jsonapi.mcp.memory")
public interface McpMemoryConfig {
  Vectorize vectorize();

  interface Vectorize {
    Optional<String> provider();

    Optional<String> modelName();

    Optional<Integer> dimension();
  }
}
