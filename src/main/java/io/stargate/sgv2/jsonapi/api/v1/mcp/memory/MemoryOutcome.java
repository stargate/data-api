package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import io.quarkiverse.mcp.server.ToolResponse;
import java.util.function.Function;

/**
 * Either a value or the tool response that ends the operation with an error.
 *
 * @param value the value of a successful outcome, null for a failed one
 * @param failure the error response of a failed outcome, null for a successful one
 */
public record MemoryOutcome<T>(T value, ToolResponse failure) {

  public static <T> MemoryOutcome<T> ok(T value) {
    return new MemoryOutcome<>(value, null);
  }

  public static <T> MemoryOutcome<T> failed(ToolResponse failure) {
    return new MemoryOutcome<>(null, failure);
  }

  public boolean isFailed() {
    return failure != null;
  }

  /** Applies {@code mapper} to the value of a successful outcome; a failed one stays failed. */
  public <R> MemoryOutcome<R> map(Function<T, R> mapper) {
    return isFailed() ? failed(failure) : ok(mapper.apply(value));
  }
}
