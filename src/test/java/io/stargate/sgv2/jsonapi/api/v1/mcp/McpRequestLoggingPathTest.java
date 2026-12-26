package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.http.HttpServerRequest;
import io.vertx.ext.web.RoutingContext;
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
  void leavesOtherPathsAlone() {
    var logging = logging("/service/tools", Optional.of("/service/memory"));
    for (String path : new String[] {"/service/other", "/service/memory-other"}) {
      when(context.normalizedPath()).thenReturn(path);
      logging.handle(context);
    }

    verify(context, never()).addEndHandler(any());
    verify(context, org.mockito.Mockito.times(2)).next();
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
    return new McpRequestLogging(endpoint, memory);
  }
}
