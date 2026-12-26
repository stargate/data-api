package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import io.quarkus.vertx.http.runtime.filters.Filters;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.MemoryFramework;
import io.vertx.core.http.HttpServerResponse;
import io.vertx.ext.web.RoutingContext;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** A framework endpoint that is configured but not turned on answers 404 before authentication. */
class McpFrameworkGateTest {
  private final McpFrameworkGate gate =
      new McpFrameworkGate(
          new McpMemoryEndpoints(
              Optional.of("/v1/mcp/memory"),
              Map.of(
                  MemoryFramework.MEM0, "/v1/mcp/common/mem0",
                  MemoryFramework.SUPERMEMORY, "/v1/mcp/common/supermemory"),
              List.of("mem0")));
  private final HttpServerResponse response = mock(HttpServerResponse.class, RETURNS_SELF);
  private final RoutingContext context = mock(RoutingContext.class);

  @Test
  void registersAfterRequestLoggingAndBeforeTheOriginFilter() {
    var filters = mock(Filters.class);

    gate.register(filters);

    verify(filters).register(any(), eq(McpFrameworkGate.PRIORITY));
    // Filters run in descending priority: after logging and host validation, before Origin.
    assertThat(McpFrameworkGate.PRIORITY)
        .isLessThan(
            io.quarkus.vertx.http.runtime.security.SecurityHandlerPriorities.HOST_VALIDATION)
        .isGreaterThan(McpOriginFilter.PRIORITY);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "/v1/mcp/common/supermemory",
        "/v1/mcp/common/supermemory/",
        "/v1/mcp/common/supermemory/sse",
        "/v1/mcp/common/supermemory/messages/session-id",
        // Not transport routes, but under the endpoint: the auth policy's messages/* wildcard
        // would otherwise answer 401 and reveal that the framework exists.
        "/v1/mcp/common/supermemory/messages",
        "/v1/mcp/common/supermemory/messages/",
        "/v1/mcp/common/supermemory/messages/a/b",
        "/v1/mcp/common/supermemory/anything"
      })
  void disabledFrameworkPathIs404(String path) {
    when(context.normalizedPath()).thenReturn(path);
    when(context.response()).thenReturn(response);

    gate.filter(context);

    verify(response).setStatusCode(404);
    // An empty body: nothing written besides the status.
    verify(response).end();
    verifyNoMoreInteractions(response);
    verify(context, never()).next();
  }

  @Test
  void enabledFrameworkPathPasses() {
    when(context.normalizedPath()).thenReturn("/v1/mcp/common/mem0");

    gate.filter(context);

    verify(context).next();
    verify(context, never()).response();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "/v1/mcp",
        "/v1/mcp/memory",
        "/v1/keyspace",
        "/v1/mcp/common/supermemory-other",
        "/v1/mcp/common/mnemoverse"
      })
  void otherPathsPass(String path) {
    when(context.normalizedPath()).thenReturn(path);

    gate.filter(context);

    verify(context).next();
    verify(context, never()).response();
    verifyNoInteractions(response);
  }
}
