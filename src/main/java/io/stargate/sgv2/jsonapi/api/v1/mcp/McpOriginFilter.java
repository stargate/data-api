package io.stargate.sgv2.jsonapi.api.v1.mcp;

import io.quarkus.vertx.http.runtime.filters.Filters;
import io.quarkus.vertx.http.runtime.security.SecurityHandlerPriorities;
import io.stargate.sgv2.jsonapi.config.AuthConfig;
import io.vertx.core.http.HttpHeaders;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.core.http.HttpServerResponse;
import io.vertx.ext.web.RoutingContext;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Rejects MCP requests from browser Origins that are not explicitly approved, as the MCP Streamable
 * HTTP transport requires. Requests without an Origin header come from native clients and pass
 * through unchanged.
 *
 * <p>The check is a Quarkus HTTP filter that runs before CORS, authentication and authorization. A
 * rejected request never reaches authentication or a tool, and an approved browser can complete its
 * CORS preflight without credentials. OAuth still decides what each caller may do.
 */
@ApplicationScoped
public class McpOriginFilter {
  static final String ALLOWED_ORIGINS = "stargate.jsonapi.mcp.allowed-origins";

  // Filters run in descending priority, so this runs before CORS (300), authentication (200) and
  // authorization (100), and after host validation (400).
  static final int PRIORITY = SecurityHandlerPriorities.CORS + 50;

  static final String ALLOWED_METHODS = "POST, DELETE";
  static final String OAUTH_ALLOWED_HEADERS =
      "Authorization, Content-Type, MCP-Protocol-Version, Mcp-Method, Mcp-Name, Mcp-Session-Id, "
          + "x-embedding-api-key, x-embedding-access-id, x-embedding-secret-id, "
          + "reranking-api-key, Feature-Flag-mcp, Feature-Flag-request-tracing";
  static final String ALLOWED_HEADERS =
      "Authorization, Content-Type, MCP-Protocol-Version, Mcp-Method, Mcp-Name, Mcp-Session-Id, "
          + "Token, x-embedding-api-key, x-embedding-access-id, x-embedding-secret-id, "
          + "reranking-api-key, Feature-Flag-mcp, Feature-Flag-request-tracing";
  // Cache preflight responses for 10 minutes so browser clients do not preflight every tool call.
  public static final String PREFLIGHT_MAX_AGE = "600";
  // Lets an approved browser read the OAuth challenge and session ID across responses.
  static final String EXPOSED_HEADERS = "WWW-Authenticate, Mcp-Session-Id";

  // The request is rejected before its id is read, so JSON-RPC requires a null id.
  private static final String REJECTION_BODY =
      "{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{\"code\":-32600,\"message\":\"Origin not allowed\"}}";

  private final List<McpEndpointConfigSourceFactory.TransportPaths> transportPaths;
  private final Set<String> allowedOrigins;
  private final String allowedHeaders;

  @Inject
  public McpOriginFilter(
      @ConfigProperty(name = McpEndpointConfigSourceFactory.ENDPOINT_PATH) String endpointPath,
      McpMemoryEndpoints memoryEndpoints,
      @ConfigProperty(name = ALLOWED_ORIGINS) Optional<List<String>> allowedOrigins,
      AuthConfig authConfig) {
    this(endpointPath, memoryEndpoints, allowedOrigins, authConfig.bearer().enabled());
  }

  McpOriginFilter(String endpointPath, Optional<List<String>> allowedOrigins) {
    this(endpointPath, allowedOrigins, false);
  }

  McpOriginFilter(
      String endpointPath, Optional<List<String>> allowedOrigins, boolean bearerEnabled) {
    this(
        endpointPath,
        new McpMemoryEndpoints(Optional.empty(), Map.of(), List.of()),
        allowedOrigins,
        bearerEnabled);
  }

  McpOriginFilter(
      String endpointPath,
      McpMemoryEndpoints memoryEndpoints,
      Optional<List<String>> allowedOrigins) {
    this(endpointPath, memoryEndpoints, allowedOrigins, false);
  }

  McpOriginFilter(
      String endpointPath,
      McpMemoryEndpoints memoryEndpoints,
      Optional<List<String>> allowedOrigins,
      boolean bearerEnabled) {
    // The default endpoint plus every enabled memory-family endpoint. McpFrameworkGate answers
    // the endpoints of frameworks that are not turned on before this filter runs.
    var paths = new ArrayList<McpEndpointConfigSourceFactory.TransportPaths>();
    paths.add(McpEndpointConfigSourceFactory.transportPaths(endpointPath));
    paths.addAll(memoryEndpoints.enabledTransportPaths());
    this.transportPaths = List.copyOf(paths);
    this.allowedOrigins = approvedOrigins(allowedOrigins.orElse(List.of()));
    this.allowedHeaders = bearerEnabled ? OAUTH_ALLOWED_HEADERS : ALLOWED_HEADERS;
  }

  void register(@Observes Filters filters) {
    filters.register(this::filter, PRIORITY);
  }

  void filter(RoutingContext context) {
    if (transportPaths.stream().noneMatch(paths -> paths.matches(context.normalizedPath()))) {
      context.next();
      return;
    }
    HttpServerRequest request = context.request();
    HttpServerResponse response = context.response();
    // Set at write time so error handlers that rebuild the response cannot drop the headers.
    context.addHeadersEndHandler(v -> response.headers().add(HttpHeaders.VARY, "Origin"));

    List<String> origins = request.headers().getAll(HttpHeaders.ORIGIN);
    if (origins.isEmpty()) {
      context.next();
      return;
    }
    if (!allowsOrigin(origins)) {
      response
          .setStatusCode(403)
          .putHeader(HttpHeaders.CONTENT_TYPE, "application/json")
          .end(REJECTION_BODY);
      return;
    }

    String origin = origins.getFirst();
    if (isPreflight(request)) {
      response
          .setStatusCode(204)
          .putHeader(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, origin)
          .putHeader(HttpHeaders.ACCESS_CONTROL_ALLOW_METHODS, ALLOWED_METHODS)
          .putHeader(HttpHeaders.ACCESS_CONTROL_ALLOW_HEADERS, allowedHeaders)
          .putHeader(HttpHeaders.ACCESS_CONTROL_MAX_AGE, PREFLIGHT_MAX_AGE)
          .end();
      return;
    }
    context.addHeadersEndHandler(
        v ->
            response
                .putHeader(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, origin)
                .putHeader(HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS, EXPOSED_HEADERS));
    context.next();
  }

  public boolean allowsOrigin(List<String> origins) {
    return origins.size() == 1 && allowedOrigins.contains(origins.getFirst());
  }

  private static boolean isPreflight(HttpServerRequest request) {
    return HttpMethod.OPTIONS.equals(request.method())
        && request.headers().contains(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD);
  }

  /**
   * Validates configured Origins at startup. Each entry must be written exactly as a browser sends
   * it, so that request matching can be an exact string comparison with no normalization.
   */
  static Set<String> approvedOrigins(List<String> configured) {
    for (String origin : configured) {
      if (!origin.equals(serializedOrigin(origin))) {
        throw new IllegalArgumentException(
            "Invalid "
                + ALLOWED_ORIGINS
                + " entry '"
                + origin
                + "'. Use the exact browser Origin, such as https://app.example.com, with a"
                + " lowercase http or https scheme and host, no path and no default port.");
      }
    }
    return Set.copyOf(configured);
  }

  /** Returns the browser serialization of an http or https origin, or null for anything else. */
  static String serializedOrigin(String value) {
    URI uri;
    try {
      uri = new URI(value);
    } catch (URISyntaxException e) {
      return null;
    }
    String scheme = uri.getScheme();
    if (!("http".equals(scheme) || "https".equals(scheme))
        || uri.isOpaque()
        || uri.getHost() == null
        || uri.getPort() > 65535
        || uri.getRawUserInfo() != null
        || !uri.getRawPath().isEmpty()
        || uri.getRawQuery() != null
        || uri.getRawFragment() != null) {
      return null;
    }
    int port = uri.getPort();
    boolean defaultPort = port == -1 || port == ("https".equals(scheme) ? 443 : 80);
    return scheme
        + "://"
        + uri.getHost().toLowerCase(Locale.ROOT)
        + (defaultPort ? "" : ":" + port);
  }
}
