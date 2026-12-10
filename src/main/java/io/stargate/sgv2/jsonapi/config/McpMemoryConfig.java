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

  /**
   * The normalized path of the memory MCP endpoint, derived by {@code
   * McpEndpointConfigSourceFactory} from the server's root path. Declared here only because the
   * property lives under this prefix, where unmapped properties fail validation; do not set it.
   */
  Optional<String> endpointPath();

  interface Vectorize {
    Optional<String> provider();

    Optional<String> modelName();

    Optional<Integer> dimension();
  }
}
