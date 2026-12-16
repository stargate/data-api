package io.stargate.sgv2.jsonapi.api.request;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.quarkus.security.identity.SecurityIdentity;
import io.stargate.sgv2.jsonapi.TestConstants;
import io.stargate.sgv2.jsonapi.api.request.tenant.RequestTenantResolver;
import io.stargate.sgv2.jsonapi.api.request.token.RequestAuthTokenResolver;
import io.vertx.core.MultiMap;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.ext.web.RoutingContext;
import jakarta.enterprise.inject.Instance;
import jakarta.ws.rs.core.SecurityContext;
import java.util.function.Function;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** Tests for how {@link RequestContext} reads the credentials for the reranking provider. */
class RequestContextTest {

  private static final TestConstants TEST_CONSTANTS = new TestConstants();

  @ParameterizedTest(name = "{0}")
  @MethodSource("constructors")
  void readsRerankingCredentialsFromHeader(
      String description, Function<RoutingContext, RequestContext> constructor) {
    var requestContext = constructor.apply(routingContext("user-key"));

    assertThat(requestContext.getRerankingCredentials())
        .as(description)
        .contains(new RerankingCredentials(TEST_CONSTANTS.TENANT, "user-key"));
  }

  /** The request has an auth token, so this fails if the auth token is used as the key. */
  @ParameterizedTest(name = "{0}, header=''{2}''")
  @MethodSource("constructorsAndMissingKeys")
  void hasNoRerankingCredentialsWithoutHeader(
      String description, Function<RoutingContext, RequestContext> constructor, String header) {
    var requestContext = constructor.apply(routingContext(header));

    assertThat(requestContext.authToken()).as(description).isEqualTo(TEST_CONSTANTS.AUTH_TOKEN);
    assertThat(requestContext.getRerankingCredentials()).as(description).isEmpty();
  }

  static Stream<Arguments> constructorsAndMissingKeys() {
    return constructors()
        .flatMap(
            constructor ->
                Stream.of(null, "", "  ")
                    .map(
                        header ->
                            Arguments.of(constructor.get()[0], constructor.get()[1], header)));
  }

  static Stream<Arguments> constructors() {
    Function<RoutingContext, RequestContext> injected =
        routingContext ->
            new RequestContext(
                routingContext,
                mock(SecurityContext.class),
                instance((RequestTenantResolver) (context, security) -> TEST_CONSTANTS.TENANT),
                instance(
                    (RequestAuthTokenResolver) (context, security) -> TEST_CONSTANTS.AUTH_TOKEN),
                instance(mock(EmbeddingCredentialsResolver.class)));
    Function<RoutingContext, RequestContext> mcp =
        routingContext -> {
          var securityIdentity = mock(SecurityIdentity.class);
          when(securityIdentity.getPrincipal()).thenReturn(() -> TEST_CONSTANTS.AUTH_TOKEN);
          return new RequestContext(
              routingContext,
              securityIdentity,
              instance((RequestTenantResolver) (context, security) -> TEST_CONSTANTS.TENANT),
              instance(mock(EmbeddingCredentialsResolver.class)));
        };
    return Stream.of(
        Arguments.of("injected constructor", injected), Arguments.of("MCP constructor", mcp));
  }

  // ===========================================================================================
  // Helpers / no more tests below
  // ===========================================================================================

  /** A request with this value in the reranking-api-key header, no header when it is null. */
  private static RoutingContext routingContext(String rerankingApiKey) {
    var headers = MultiMap.caseInsensitiveMultiMap();
    if (rerankingApiKey != null) {
      headers.add("reranking-api-key", rerankingApiKey);
    }
    var request = mock(HttpServerRequest.class);
    when(request.headers()).thenReturn(headers);
    when(request.getHeader("reranking-api-key")).thenReturn(headers.get("reranking-api-key"));
    var routingContext = mock(RoutingContext.class);
    when(routingContext.request()).thenReturn(request);
    return routingContext;
  }

  @SuppressWarnings("unchecked")
  private static <T> Instance<T> instance(T bean) {
    Instance<T> instance = mock(Instance.class);
    when(instance.get()).thenReturn(bean);
    return instance;
  }
}
