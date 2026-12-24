package io.stargate.sgv2.jsonapi.api.v1.mcp;

import io.quarkus.vertx.http.runtime.filters.Filters;
import io.quarkus.vertx.http.runtime.security.SecurityHandlerPriorities;
import io.vertx.ext.web.RoutingContext;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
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

  private final McpEndpointConfigSourceFactory.TransportPaths transportPaths;

  @Inject
  public McpLegacyTransportFilter(
      @ConfigProperty(name = McpEndpointConfigSourceFactory.ENDPOINT_PATH) String endpointPath) {
    this.transportPaths = McpEndpointConfigSourceFactory.transportPaths(endpointPath);
  }

  void register(@Observes Filters filters) {
    filters.register(this::filter, PRIORITY);
  }

  void filter(RoutingContext context) {
    String path = context.normalizedPath();
    String endpoint = transportPaths.endpoint();
    if (transportPaths.matches(path) && !path.equals(endpoint) && !path.equals(endpoint + "/")) {
      context.response().setStatusCode(404).end();
      return;
    }
    context.next();
  }
}
