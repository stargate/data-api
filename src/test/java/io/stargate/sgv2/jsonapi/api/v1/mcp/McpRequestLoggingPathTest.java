package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.MemoryFramework;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.ext.web.RoutingContext;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** Request logging covers the memory endpoint wherever it is configured. */
class McpRequestLoggingPathTest {
  private final RoutingContext context = mock(RoutingContext.class);

  @Test
  void startsLoggingForTheMemoryEndpointOutsideTheDefaultEndpoint() {
    var logging = logging("/service/tools", Optional.of("/service/memory"));
    when(context.normalizedPath()).thenReturn("/service/memory");
    when(context.request()).thenReturn(mock(HttpServerRequest.class));

    logging.handle(context);

    // An MCP request registers its end handler before continuing.
    verify(context).addEndHandler(any());
    verify(context).next();
  }

  @Test
  void frameworkPathsAreLoggedWhetherEnabledOrDisabled() {
    // Outside the default and memory endpoints, so only the framework's own endpoint can match.
    var logging =
        new McpRequestLogging(
            "/service/tools",
            new McpMemoryEndpoints(
                Optional.of("/service/memory"),
                Map.of(
                    MemoryFramework.MNEMOVERSE, "/service/common/mnemoverse",
                    MemoryFramework.MEM0, "/service/common/mem0"),
                List.of("mnemoverse")));
    when(context.request()).thenReturn(mock(HttpServerRequest.class));
    for (String path : new String[] {"/service/common/mnemoverse", "/service/common/mem0"}) {
      when(context.normalizedPath()).thenReturn(path);
      logging.handle(context);
    }

    verify(context, org.mockito.Mockito.times(2)).addEndHandler(any());
    verify(context, org.mockito.Mockito.times(2)).next();
  }

  @Test
  void leavesOtherPathsAlone() {
    var logging =
        new McpRequestLogging(
            "/service/tools",
            new McpMemoryEndpoints(
                Optional.of("/service/memory"),
                Map.of(MemoryFramework.MNEMOVERSE, "/service/common/mnemoverse"),
                List.of("mnemoverse")));
    for (String path :
        new String[] {
          "/service/other", "/service/memory-other", "/service/common/mnemoverse-other"
        }) {
      when(context.normalizedPath()).thenReturn(path);
      logging.handle(context);
    }

    verify(context, never()).addEndHandler(any());
    verify(context, org.mockito.Mockito.times(3)).next();
  }

  @Test
  void withoutAMemoryEndpointItsPathIsNotLogged() {
    var logging = logging("/service/tools", Optional.empty());
    when(context.normalizedPath()).thenReturn("/service/memory");

    logging.handle(context);

    verify(context, never()).addEndHandler(any());
    verify(context).next();
  }

  private static McpRequestLogging logging(String endpoint, Optional<String> memory) {
    return new McpRequestLogging(endpoint, new McpMemoryEndpoints(memory, Map.of(), List.of()));
  }
}
