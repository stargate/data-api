package io.stargate.sgv2.jsonapi.api.request;

import static io.stargate.sgv2.jsonapi.util.StringUtil.normalizeOptionalString;

import com.fasterxml.uuid.Generators;
import com.fasterxml.uuid.NoArgGenerator;
import com.google.common.annotations.VisibleForTesting;
import io.quarkus.security.identity.SecurityIdentity;
import io.stargate.sgv2.jsonapi.ConfigPreLoader;
import io.stargate.sgv2.jsonapi.api.model.command.CommandConfig;
import io.stargate.sgv2.jsonapi.api.request.tenant.RequestTenantResolver;
import io.stargate.sgv2.jsonapi.api.request.tenant.Tenant;
import io.stargate.sgv2.jsonapi.api.request.token.RequestAuthTokenResolver;
import io.stargate.sgv2.jsonapi.config.BillingConfig;
import io.stargate.sgv2.jsonapi.config.feature.ApiFeatures;
import io.stargate.sgv2.jsonapi.config.feature.FeaturesConfig;
import io.stargate.sgv2.jsonapi.logging.LoggingMDCContext;
import io.stargate.sgv2.jsonapi.service.billing.Billing;
import io.stargate.sgv2.jsonapi.service.schema.SchemaRegistry;
import io.vertx.ext.web.RoutingContext;
import jakarta.enterprise.context.RequestScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.SecurityContext;
import java.util.List;
import org.slf4j.MDC;

/**
 * The context of the request to the API, this is the first set of information we extract from the
 * request, such as the tenant, auth token, user agent, and request ID.
 *
 * <p>It needs to integrate with the Quarkus request lifecycle, so is keeping the CDI and {@link
 * RequestScoped} scope for now.
 *
 * <p>See the method accessors for the invariants of things you can rely on if you have an instance
 * of this class.
 */
@RequestScoped
public class RequestContext implements LoggingMDCContext {

  private static final NoArgGenerator UUID_V7_GENERATOR = Generators.timeBasedEpochGenerator();

  private final String authToken;
  private final String requestId;
  private final UserAgent userAgent;
  private final Tenant tenant;
  private final HttpHeaderAccess httpHeaders;

  private final EmbeddingCredentials embeddingCredentials;
  // null when the user did not send a token for the reranking provider
  private final RerankingCredentials rerankingCredentials;

  // created on demand, otherwise we need to read from config too early when
  // or we create things that are normally not needed for a request.
  // See getters for this values
  private volatile ApiFeatures apiFeatures;
  private volatile SchemaRegistry schemaRegistry;
  private volatile Billing billing;

  private final CommandConfig commandConfig = ConfigPreLoader.getPreLoadOrEmpty();

  /** For testing purposes only. */
  @VisibleForTesting
  public RequestContext(Tenant tenant, String authToken, UserAgent userAgent) {

    this.authToken = authToken;
    this.requestId = generateRequestId();
    this.userAgent = userAgent;
    this.tenant = tenant;
    this.embeddingCredentials = null;
    this.rerankingCredentials = null;
    this.httpHeaders = null;
  }

  /**
   * Constructor for non-JAX-RS HTTP contexts (e.g., MCP Streamable HTTP) where JAX-RS {@link
   * SecurityContext} is not available but Quarkus {@link SecurityIdentity} is. Uses the same
   * resolution logic as the CDI constructor.
   */
  public RequestContext(
      RoutingContext routingContext,
      SecurityIdentity securityIdentity,
      Instance<RequestTenantResolver> tenantResolver,
      Instance<EmbeddingCredentialsResolver> embeddingCredentialsResolver) {

    this.httpHeaders = new HttpHeaderAccess(routingContext.request().headers());

    // Token from SecurityIdentity principal (same as PrincipalTokenResolver logic)
    this.authToken =
        normalizeOptionalString(
            securityIdentity.getPrincipal() != null
                ? securityIdentity.getPrincipal().getName()
                : null);
    this.requestId = generateRequestId();
    this.userAgent = new UserAgent(httpHeaders.getHeader(HttpHeaders.USER_AGENT));
    this.tenant = tenantResolver.get().resolve(routingContext, null);

    this.embeddingCredentials =
        embeddingCredentialsResolver.get().resolveEmbeddingCredentials(tenant, routingContext);

    this.rerankingCredentials = readRerankingCredentials(tenant, routingContext);
  }

  @Inject
  public RequestContext(
      RoutingContext routingContext,
      SecurityContext securityContext,
      Instance<RequestTenantResolver> tenantResolver,
      Instance<RequestAuthTokenResolver> tokenResolver,
      Instance<EmbeddingCredentialsResolver> embeddingCredentialsResolver) {

    this.httpHeaders = new HttpHeaderAccess(routingContext.request().headers());

    this.authToken =
        normalizeOptionalString(tokenResolver.get().resolve(routingContext, securityContext));
    this.requestId = generateRequestId();
    this.userAgent = new UserAgent(httpHeaders.getHeader(HttpHeaders.USER_AGENT));
    this.tenant = tenantResolver.get().resolve(routingContext, securityContext);

    this.embeddingCredentials =
        embeddingCredentialsResolver.get().resolveEmbeddingCredentials(tenant, routingContext);

    this.rerankingCredentials = readRerankingCredentials(tenant, routingContext);
  }

  private static String generateRequestId() {
    return UUID_V7_GENERATOR.generate().toString();
  }

  /**
   * Reads the credentials the user sent for the reranking provider.
   *
   * @return The credentials, or null when the token is missing or blank.
   */
  private static RerankingCredentials readRerankingCredentials(
      Tenant tenant, RoutingContext routingContext) {
    var token =
        normalizeOptionalString(
            HeaderBasedRerankingTokenResolver.resolveRerankingToken(routingContext));
    return token.isEmpty() ? null : new RerankingCredentials(tenant, token);
  }

  /**
   * String correlation ID for the request, generated at the start of the request processing.
   *
   * <p>Implemented as a V7 UUID.
   */
  public String requestId() {
    return requestId;
  }

  /** Non-null {@link Tenant} for the request, resolved from the request. */
  public Tenant tenant() {
    return tenant;
  }

  /**
   * Non-null authToken from the request processed with {@link
   * io.stargate.sgv2.jsonapi.util.StringUtil#normalizeOptionalString(String)}
   */
  public String authToken() {
    return authToken;
  }

  /** Non-null {@link UserAgent} for the request, resolved from the request. */
  public UserAgent userAgent() {
    return userAgent;
  }

  public EmbeddingCredentials getEmbeddingCredentials() {
    return embeddingCredentials;
  }

  /**
   * The credentials the user sent for the reranking provider, see {@link
   * HeaderBasedRerankingTokenResolver}.
   *
   * <p>It is null when the user did not send a token.
   *
   * <p>TODO: replace the null with an instance for missing credentials. This needs a common
   * approach for all credentials classes, see https://github.com/stargate/data-api/issues/2720
   */
  public RerankingCredentials getRerankingCredentials() {
    return rerankingCredentials;
  }

  public HttpHeaderAccess getHttpHeaders() {
    return this.httpHeaders;
  }

  @Override
  public void addToMDC() {
    MDC.put("tenantId", tenant.toString());
  }

  @Override
  public void removeFromMDC() {
    MDC.remove("tenantId");
  }

  public ApiFeatures apiFeatures() {
    // using a sync block here because the context can be accessed by multiple tasks concurrently
    if (apiFeatures == null) {
      synchronized (this) {
        if (apiFeatures == null) {
          // Merging the config for features with the request headers to get the final feature set
          apiFeatures =
              ApiFeatures.fromConfigAndRequest(
                  commandConfig.get(FeaturesConfig.class), getHttpHeaders());
        }
      }
    }
    return apiFeatures;
  }

  public SchemaRegistry schemaRegistry() {
    // using a sync block here because the context can be accessed by multiple tasks concurrently
    if (schemaRegistry == null) {
      synchronized (this) {
        if (schemaRegistry == null) {
          schemaRegistry = new SchemaRegistry(apiFeatures());
        }
      }
    }
    return schemaRegistry;
  }

  /**
   * Per-request {@link Billing}, cached for the lifetime of the request. The choice of
   * implementation (real vs no-op) is delegated to {@link Billing#create(BillingConfig,
   * ApiFeatures)}.
   */
  public Billing billing() {
    // using a sync block here because the context can be accessed by multiple tasks concurrently
    if (billing == null) {
      synchronized (this) {
        if (billing == null) {
          billing = Billing.create(commandConfig.get(BillingConfig.class), apiFeatures());
        }
      }
    }
    return billing;
  }

  /**
   * Simple wrapper around internal HTTP header container, providing safe(r) access to typed header
   * values. Minimal API, currently mainly used for feature flags.
   */
  public static class HttpHeaderAccess {
    private final io.vertx.core.MultiMap headers;

    public HttpHeaderAccess(io.vertx.core.MultiMap headers) {
      this.headers = headers;
    }

    public String getHeader(String headerName) {
      return headers.get(headerName);
    }

    public List<String> getHeaders(String headerName) {
      return headers.getAll(headerName);
    }

    /**
     * Accessor for getting value of given header, as {@code Boolean} if (and only if!) value is one
     * of "true" or "false". Access by name is (and has to be) case-insensitive as per HTTP
     * standard.
     *
     * @param headerName Name of header to check
     * @return Boolean.TRUE if header value is "true", Boolean.FALSE if "false", or null if not
     */
    public Boolean getHeaderAsBoolean(String headerName) {
      String str = headers.get(headerName);
      // Only consider strict "true" and "false"; ignore other values
      if ("true".equals(str)) {
        return Boolean.TRUE;
      }
      if ("false".equals(str)) {
        return Boolean.FALSE;
      }
      return null;
    }
  }
}
