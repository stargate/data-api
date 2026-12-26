package io.stargate.sgv2.jsonapi.api.v1.mcp;

import io.quarkus.vertx.http.runtime.filters.Filters;
import io.quarkus.vertx.http.runtime.security.SecurityHandlerPriorities;
import io.vertx.ext.web.RoutingContext;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;

/**
 * Answers 404 with an empty body on every path at or below a framework endpoint that is configured
 * but not listed in {@code stargate.jsonapi.mcp.common.frameworks}, so an unlisted framework looks
 * like a path that does not exist.
 *
 * <p>The named MCP server of every configured framework is registered either way. The gate is a
 * Quarkus HTTP filter, so the answer comes before the Origin check, CORS and authentication, and
 * does not depend on the caller's credentials.
 */
@ApplicationScoped
public class McpFrameworkGate {
  // Filters run in descending priority, so this runs after request logging (Integer.MAX_VALUE)
  // and host validation (400), and before the Origin filter (CORS + 50), CORS, authentication
  // and authorization.
  static final int PRIORITY = SecurityHandlerPriorities.CORS + 75;

  private final McpMemoryEndpoints memoryEndpoints;

  @Inject
  public McpFrameworkGate(McpMemoryEndpoints memoryEndpoints) {
    this.memoryEndpoints = memoryEndpoints;
  }

  void register(@Observes Filters filters) {
    filters.register(this::filter, PRIORITY);
  }

  void filter(RoutingContext context) {
    if (memoryEndpoints.disabledFrameworkFor(context.normalizedPath()).isEmpty()) {
      context.next();
      return;
    }
    context.response().setStatusCode(404).end();
  }
}
