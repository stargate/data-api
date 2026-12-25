package io.stargate.sgv2.jsonapi.api.v1.mcp;

import io.quarkus.vertx.http.runtime.filters.Filters;
import io.quarkus.vertx.http.runtime.security.SecurityHandlerPriorities;
import io.vertx.ext.web.RoutingContext;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import java.util.ArrayList;
import java.util.List;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Keeps the HTTP+SSE transport from MCP 2024-11-05 closed. The MCP server opens its routes whenever
 * a revision with sessions is supported, and has no setting to turn them off. That transport only
 * works when every request reaches the instance that holds the event stream.
 */
@ApplicationScoped
public class McpLegacyTransportFilter {
  // After authorization, so a caller without credentials still gets the usual 401.
  static final int PRIORITY = SecurityHandlerPriorities.AUTHORIZATION - 50;

  private final List<McpEndpointConfigSourceFactory.TransportPaths> transportPaths;

  @Inject
  public McpLegacyTransportFilter(
      @ConfigProperty(name = McpEndpointConfigSourceFactory.ENDPOINT_PATH) String endpointPath,
      McpMemoryEndpoints memoryEndpoints) {
    // McpFrameworkGate answers the endpoints of frameworks that are not turned on.
    var paths = new ArrayList<McpEndpointConfigSourceFactory.TransportPaths>();
    paths.add(McpEndpointConfigSourceFactory.transportPaths(endpointPath));
    paths.addAll(memoryEndpoints.enabledTransportPaths());
    this.transportPaths = List.copyOf(paths);
  }

  void register(@Observes Filters filters) {
    filters.register(this::filter, PRIORITY);
  }

  void filter(RoutingContext context) {
    String path = context.normalizedPath();
    if (transportPaths.stream().anyMatch(paths -> isLegacyRoute(paths, path))) {
      context.response().setStatusCode(404).end();
      return;
    }
    context.next();
  }

  private static boolean isLegacyRoute(
      McpEndpointConfigSourceFactory.TransportPaths paths, String path) {
    String endpoint = paths.endpoint();
    return paths.matches(path) && !path.equals(endpoint) && !path.equals(endpoint + "/");
  }
}
