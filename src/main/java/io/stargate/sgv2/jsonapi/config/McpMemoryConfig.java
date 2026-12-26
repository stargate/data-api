package io.stargate.sgv2.jsonapi.config;

import io.quarkus.arc.Unremovable;
import io.smallrye.config.ConfigMapping;
import java.util.Optional;

/**
 * Embedding settings for MCP memory tables. Memory setup needs all three vectorize properties to
 * create a table; when none are set, setup fails with {@link
 * io.stargate.sgv2.jsonapi.exception.ServerException.Code#MCP_MEMORY_NOT_CONFIGURED}. Setting only
 * a subset, blank names, or a non-positive dimension fails at startup.
 */
@Unremovable
@ConfigMapping(prefix = "stargate.jsonapi.mcp.memory")
public interface McpMemoryConfig {
  String VECTORIZE_PREFIX = "stargate.jsonapi.mcp.memory.vectorize.";

  Vectorize vectorize();

  interface Vectorize {
    Optional<String> provider();

    Optional<String> modelName();

    Optional<Integer> dimension();
  }

  /** True when all three vectorize properties are set and valid for creating a memory table. */
  static boolean isConfigured(Vectorize vectorize) {
    return vectorize != null
        && vectorize.provider().filter(value -> !value.isBlank()).isPresent()
        && vectorize.modelName().filter(value -> !value.isBlank()).isPresent()
        && vectorize.dimension().filter(value -> value > 0).isPresent();
  }

  /**
   * Validates that either all three vectorize properties are unset, or all three are set with
   * non-blank names and a positive dimension.
   */
  static void validate(Vectorize vectorize) {
    if (vectorize == null) {
      return;
    }
    boolean hasProvider = vectorize.provider().isPresent();
    boolean hasModel = vectorize.modelName().isPresent();
    boolean hasDimension = vectorize.dimension().isPresent();
    if (!hasProvider && !hasModel && !hasDimension) {
      return;
    }
    if (!hasProvider || !hasModel || !hasDimension) {
      throw new IllegalArgumentException(
          "Incomplete MCP memory embedding configuration: set all three of "
              + VECTORIZE_PREFIX
              + "provider, "
              + VECTORIZE_PREFIX
              + "model-name, and "
              + VECTORIZE_PREFIX
              + "dimension, or leave all three unset.");
    }
    if (vectorize.provider().get().isBlank()) {
      throw new IllegalArgumentException(VECTORIZE_PREFIX + "provider must not be blank.");
    }
    if (vectorize.modelName().get().isBlank()) {
      throw new IllegalArgumentException(VECTORIZE_PREFIX + "model-name must not be blank.");
    }
    if (vectorize.dimension().get() <= 0) {
      throw new IllegalArgumentException(VECTORIZE_PREFIX + "dimension must be greater than zero.");
    }
  }
}
