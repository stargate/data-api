package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat;

import io.quarkiverse.mcp.server.ToolResponse;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryOutcome;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryResults;
import io.stargate.sgv2.jsonapi.exception.DocumentException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Argument checks shared by the framework memory tools; failures are ready-made tool errors. */
public final class CompatArgs {

  private CompatArgs() {}

  public static ToolResponse notSupported(String tool, String argument, String detail) {
    return MemoryResults.error(
        DocumentException.Code.MCP_MEMORY_ARGUMENT_NOT_SUPPORTED.get(
            "tool", tool, "argument", argument, "detail", detail));
  }

  public static ToolResponse invalid(String detail) {
    return MemoryResults.error(
        DocumentException.Code.MCP_MEMORY_INVALID_ARGUMENT.get("detail", detail));
  }

  /**
   * Rejects a blank value. A null value is not checked here, since the argument is simply absent.
   */
  public static Optional<ToolResponse> requireNonBlank(String name, String value) {
    if (value != null && value.isBlank()) {
      return Optional.of(invalid("'" + name + "' must not be blank."));
    }
    return Optional.empty();
  }

  public static Optional<UUID> parseUuid(String value) {
    if (value == null) {
      return Optional.empty();
    }
    try {
      return Optional.of(UUID.fromString(value.trim()));
    } catch (IllegalArgumentException e) {
      return Optional.empty();
    }
  }

  /**
   * Resolves two names for one value: whichever is set, or either when both are equal; null when
   * neither is set. Different values fail with an invalid-argument error naming both.
   */
  public static <T> MemoryOutcome<T> oneOf(String nameA, T a, String nameB, T b) {
    if (a != null && b != null && !Objects.equals(a, b)) {
      return MemoryOutcome.failed(
          invalid("'" + nameA + "' and '" + nameB + "' are the same argument but differ."));
    }
    return MemoryOutcome.ok(a != null ? a : b);
  }
}
