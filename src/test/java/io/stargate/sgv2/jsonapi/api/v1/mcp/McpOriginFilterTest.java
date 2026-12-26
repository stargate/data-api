package io.stargate.sgv2.jsonapi.api.v1.mcp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.quarkus.vertx.http.runtime.filters.Filters;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.MemoryFramework;
import io.vertx.core.Handler;
import io.vertx.core.MultiMap;
import io.vertx.core.http.HttpHeaders;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.core.http.HttpServerResponse;
import io.vertx.ext.web.RoutingContext;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

/**
 * Covers Origin configuration, path matching and the request filter without starting the
 * application.
 */
class McpOriginFilterTest {
  private static final String ENDPOINT = "/v1/mcp";
  private static final String APPROVED = "https://app.example.com";

  private final McpOriginFilter filter =
      new McpOriginFilter(
          ENDPOINT,
          new McpMemoryEndpoints(Optional.empty(), Map.of(), List.of()),
          Optional.of(List.of(APPROVED)));
  private static final String MEMORY_ENDPOINT = "/v1/mcp/memory";

  private final McpOriginFilter memoryFilter =
      new McpOriginFilter(
          ENDPOINT,
          new McpMemoryEndpoints(Optional.of(MEMORY_ENDPOINT), Map.of(), List.of()),
          Optional.of(List.of(APPROVED)));
  private static final String MEM0_ENDPOINT = "/service/common/mem0";

  private final McpOriginFilter frameworkFilter =
      new McpOriginFilter(
          ENDPOINT,
          new McpMemoryEndpoints(
              Optional.of(MEMORY_ENDPOINT),
              Map.of(MemoryFramework.MEM0, MEM0_ENDPOINT),
              List.of("mem0")),
          Optional.of(List.of(APPROVED)));
  private final HttpServerRequest request = mock(HttpServerRequest.class);
  private final HttpServerResponse response = mock(HttpServerResponse.class, RETURNS_SELF);
  private final MultiMap responseHeaders = MultiMap.caseInsensitiveMultiMap();
  private final RoutingContext context = mock(RoutingContext.class);

  @Test
  void acceptsExactBrowserOrigins() {
    var origins = List.of("https://app.example.com", "http://localhost:6274", "http://[::1]:8080");
    assertThat(McpOriginFilter.approvedOrigins(origins))
        .containsExactlyInAnyOrderElementsOf(origins);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "*",
        "null",
        "app.example.com",
        "https://app.example.com/",
        "https://app.example.com/path",
        "https://app.example.com?query",
        "https://app.example.com#fragment",
        "https://user@app.example.com",
        "https://APP.example.com",
        "HTTPS://app.example.com",
        "https://app.example.com:443",
        "https://app.example.com:65536",
        "http://app.example.com:80",
        "ftp://app.example.com",
        "https://*.example.com",
        "https://app.example.com, https://other.example.com",
        "not an origin"
      })
  void rejectsConfiguredValuesThatBrowsersNeverSend(String origin) {
    var configured = List.of(origin);
    assertThatThrownBy(() -> McpOriginFilter.approvedOrigins(configured))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(McpOriginFilter.ALLOWED_ORIGINS);
  }

  @ParameterizedTest
  @ValueSource(strings = {"/v1/mcp", "/"})
  void matchesOnlyRegisteredTransportRoutes(String endpoint) {
    var routes = McpEndpointConfigSourceFactory.transportPaths(endpoint);
    var prefix = endpoint.equals("/") ? "" : endpoint;

    assertThat(routes.matches(endpoint)).isTrue();
    for (String suffix : List.of("/", "/sse", "/sse/", "/messages/id", "/messages/id/")) {
      assertThat(routes.matches(prefix + suffix)).as(suffix).isTrue();
    }
    for (String suffix : List.of("/orders", "/messages", "/messages/", "/messages/id/details")) {
      assertThat(routes.matches(prefix + suffix)).as(suffix).isFalse();
    }
    assertThat(routes.matches("/v1/mcpkeyspace")).isFalse();
    assertThat(routes.matches(null)).isFalse();
  }

  @Test
  void registersAheadOfCors() {
    var filters = mock(Filters.class);

    filter.register(filters);

    verify(filters).register(any(), eq(McpOriginFilter.PRIORITY));
  }

  @Test
  void leavesOtherPathsUntouched() {
    when(context.normalizedPath()).thenReturn("/v1/keyspace");

    filter.filter(context);

    verify(context).next();
    verify(context, never()).request();
    verify(context, never()).addHeadersEndHandler(any());
  }

  @Test
  void passesRequestsWithoutAnOriginAndStillVariesOnIt() {
    givenRequest(HttpMethod.POST, MultiMap.caseInsensitiveMultiMap());

    filter.filter(context);

    verify(context).next();
    verify(response, never()).setStatusCode(403);
    writeResponseHeaders(1);
    assertThat(responseHeaders.getAll(HttpHeaders.VARY)).containsExactly("Origin");
    assertThat(responseHeaders.contains(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN)).isFalse();
  }

  @Test
  void rejectsAnOriginThatIsNotApproved() {
    givenRequest(HttpMethod.POST, origins("https://other.example.com"));

    filter.filter(context);

    assertRejected();
  }

  @Test
  void rejectsUnapprovedOriginOnMemoryPath() {
    givenRequest(HttpMethod.POST, origins("https://evil.example"));
    when(context.normalizedPath()).thenReturn(MEMORY_ENDPOINT);

    memoryFilter.filter(context);

    assertRejected();
  }

  @Test
  void doesNotRejectApprovedOriginOnMemoryPath() {
    givenRequest(HttpMethod.POST, origins(APPROVED));
    when(context.normalizedPath()).thenReturn(MEMORY_ENDPOINT);

    memoryFilter.filter(context);

    verify(context).next();
    verify(response, never()).setStatusCode(403);
  }

  @Test
  void enabledFrameworkPathIsChecked() {
    // Outside the default endpoint, so only the framework's own transport paths can match.
    givenRequest(HttpMethod.POST, origins("https://evil.example"));
    when(context.normalizedPath()).thenReturn(MEM0_ENDPOINT + "/messages/session-id");

    frameworkFilter.filter(context);

    assertRejected();
  }

  @Test
  void memoryPathIsLeftAloneWhenNoMemoryEndpointIsConfigured() {
    when(context.normalizedPath()).thenReturn(MEMORY_ENDPOINT);

    filter.filter(context);

    verify(context).next();
    verify(context, never()).request();
  }

  @Test
  void rejectsARequestThatSendsSeveralOrigins() {
    // Even two approved values are refused, because a browser sends exactly one Origin.
    givenRequest(HttpMethod.POST, origins(APPROVED, APPROVED));

    filter.filter(context);

    assertRejected();
  }

  @Test
  void answersAnApprovedPreflightWithoutContinuing() {
    givenRequest(
        HttpMethod.OPTIONS,
        origins(APPROVED).add(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "POST"));

    filter.filter(context);

    verify(response).setStatusCode(204);
    verify(response).putHeader(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, APPROVED);
    verify(response)
        .putHeader(HttpHeaders.ACCESS_CONTROL_ALLOW_METHODS, McpOriginFilter.ALLOWED_METHODS);
    verify(response)
        .putHeader(HttpHeaders.ACCESS_CONTROL_ALLOW_HEADERS, McpOriginFilter.ALLOWED_HEADERS);
    verify(response).putHeader(HttpHeaders.ACCESS_CONTROL_MAX_AGE, "600");
    verify(response).end();
    verify(context, never()).next();
  }

  @Test
  void preflightAllowsProviderFeatureSessionAndLegacyTokenHeaders() {
    assertThat(McpOriginFilter.ALLOWED_METHODS.split(",\\s*")).containsExactly("POST", "DELETE");
    assertThat(McpOriginFilter.ALLOWED_HEADERS.split(",\\s*"))
        .contains(
            "Authorization",
            "Content-Type",
            "MCP-Protocol-Version",
            "Mcp-Method",
            "Mcp-Name",
            "Mcp-Session-Id",
            "Token",
            "x-embedding-api-key",
            "x-embedding-access-id",
            "x-embedding-secret-id",
            "reranking-api-key",
            "Feature-Flag-mcp",
            "Feature-Flag-mcp-memory",
            "Feature-Flag-request-tracing");
    assertThat(McpOriginFilter.EXPOSED_HEADERS.split(",\\s*"))
        .containsExactly("WWW-Authenticate", "Mcp-Session-Id");
  }

  @Test
  void oauthModeOmitsLegacyTokenHeaderFromPreflight() {
    var oauthFilter = new McpOriginFilter(ENDPOINT, Optional.of(List.of(APPROVED)), true);
    givenRequest(
        HttpMethod.OPTIONS,
        origins(APPROVED).add(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "POST"));

    oauthFilter.filter(context);

    verify(response).setStatusCode(204);
    verify(response)
        .putHeader(HttpHeaders.ACCESS_CONTROL_ALLOW_HEADERS, McpOriginFilter.OAUTH_ALLOWED_HEADERS);
    assertThat(McpOriginFilter.OAUTH_ALLOWED_HEADERS.split(",\\s*"))
        .contains("Feature-Flag-mcp-memory")
        .doesNotContain("Token");
  }

  @ParameterizedTest
  @ValueSource(strings = {"POST", "OPTIONS"})
  void continuesAnApprovedRequestAndAddsCorsHeadersWhenTheResponseIsWritten(String method) {
    // OPTIONS without Access-Control-Request-Method is an ordinary request, not a preflight.
    givenRequest(HttpMethod.valueOf(method), origins(APPROVED));

    filter.filter(context);

    verify(context).next();
    verify(response, never()).setStatusCode(204);
    writeResponseHeaders(2);
    assertThat(responseHeaders.getAll(HttpHeaders.VARY)).containsExactly("Origin");
    verify(response).putHeader(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, APPROVED);
    verify(response)
        .putHeader(HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS, McpOriginFilter.EXPOSED_HEADERS);
  }

  private void givenRequest(HttpMethod method, MultiMap headers) {
    when(context.normalizedPath()).thenReturn(ENDPOINT);
    when(context.request()).thenReturn(request);
    when(context.response()).thenReturn(response);
    when(request.method()).thenReturn(method);
    when(request.headers()).thenReturn(headers);
    when(response.headers()).thenReturn(responseHeaders);
  }

  private static MultiMap origins(String... origins) {
    var headers = MultiMap.caseInsensitiveMultiMap();
    for (String origin : origins) {
      headers.add(HttpHeaders.ORIGIN, origin);
    }
    return headers;
  }

  private void assertRejected() {
    verify(response).setStatusCode(403);
    verify(response).putHeader(HttpHeaders.CONTENT_TYPE, "application/json");
    verify(response).end(contains("Origin not allowed"));
    verify(context, never()).next();
  }

  /** Runs the handlers the filter registered for the moment the response headers are written. */
  @SuppressWarnings("unchecked")
  private void writeResponseHeaders(int expectedHandlers) {
    ArgumentCaptor<Handler<Void>> handlers = ArgumentCaptor.forClass(Handler.class);
    verify(context, times(expectedHandlers)).addHeadersEndHandler(handlers.capture());
    handlers.getAllValues().forEach(handler -> handler.handle(null));
  }
}
