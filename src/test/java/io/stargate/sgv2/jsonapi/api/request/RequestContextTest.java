package io.stargate.sgv2.jsonapi.api.request;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.quarkus.security.identity.SecurityIdentity;
import io.stargate.sgv2.jsonapi.TestConstants;
import io.stargate.sgv2.jsonapi.api.request.tenant.RequestTenantResolver;
import io.stargate.sgv2.jsonapi.api.request.token.RequestAuthTokenResolver;
import io.stargate.sgv2.jsonapi.config.constants.HttpConstants;
import io.vertx.core.MultiMap;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.ext.web.RoutingContext;
import jakarta.enterprise.inject.Instance;
import jakarta.ws.rs.core.SecurityContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests for how {@link RequestContext} reads the credentials for the reranking provider. */
class RequestContextTest {

  private final TestConstants TEST_CONSTANTS = new TestConstants();

  @Test
  void readsRerankingCredentialsFromHeader() {
    var expected = new RerankingCredentials(TEST_CONSTANTS.TENANT, "user-token");

    assertThat(restRequestContext("user-token").getRerankingCredentials())
        .as("REST request: the credentials have the token from the reranking header")
        .isEqualTo(expected);
    assertThat(mcpRequestContext("user-token").getRerankingCredentials())
        .as("MCP request: the credentials have the token from the reranking header")
        .isEqualTo(expected);
  }

  /**
   * The user did not send a reranking token: the header is missing, empty or blank. The request has
   * an auth token, and the context must not use it as the reranking token.
   */
  @ParameterizedTest(name = "reranking header=''{0}''")
  @NullAndEmptySource
  @ValueSource(strings = "  ")
  void hasNoRerankingCredentialsWithoutRerankingToken(String rerankingToken) {
    assertNoRerankingCredentials("REST request", restRequestContext(rerankingToken));
    assertNoRerankingCredentials("MCP request", mcpRequestContext(rerankingToken));
  }

  // ===========================================================================================
  // Helpers / no more tests below
  // ===========================================================================================

  private void assertNoRerankingCredentials(String description, RequestContext requestContext) {
    assertThat(requestContext.authToken())
        .as("%s: the request has an auth token", description)
        .isEqualTo(TEST_CONSTANTS.AUTH_TOKEN);
    assertThat(requestContext.getRerankingCredentials())
        .as("%s: the auth token is not used as the reranking token", description)
        .isNull();
  }

  /** The context of a REST request. A resolver reads the auth token. */
  private RequestContext restRequestContext(String rerankingToken) {
    return new RequestContext(
        routingContext(rerankingToken),
        mock(SecurityContext.class),
        instance((RequestTenantResolver) (context, security) -> TEST_CONSTANTS.TENANT),
        instance((RequestAuthTokenResolver) (context, security) -> TEST_CONSTANTS.AUTH_TOKEN),
        instance(mock(EmbeddingCredentialsResolver.class)));
  }

  /**
   * The context of an MCP request. It uses a different constructor, because an MCP request does not
   * have a JAX-RS {@link SecurityContext}. This constructor has no resolver for the auth token, it
   * reads the auth token from the principal of the {@link SecurityIdentity}.
   */
  private RequestContext mcpRequestContext(String rerankingToken) {
    var securityIdentity = mock(SecurityIdentity.class);
    when(securityIdentity.getPrincipal()).thenReturn(() -> TEST_CONSTANTS.AUTH_TOKEN);

    return new RequestContext(
        routingContext(rerankingToken),
        securityIdentity,
        instance((RequestTenantResolver) (context, security) -> TEST_CONSTANTS.TENANT),
        instance(mock(EmbeddingCredentialsResolver.class)));
  }

  /** A request with this token in the reranking header, no header when the token is null. */
  private static RoutingContext routingContext(String rerankingToken) {
    var headers = MultiMap.caseInsensitiveMultiMap();
    if (rerankingToken != null) {
      headers.add(HttpConstants.RERANKING_AUTHENTICATION_TOKEN_HEADER_NAME, rerankingToken);
    }
    var request = mock(HttpServerRequest.class);
    when(request.headers()).thenReturn(headers);
    when(request.getHeader(HttpConstants.RERANKING_AUTHENTICATION_TOKEN_HEADER_NAME))
        .thenReturn(rerankingToken);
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
