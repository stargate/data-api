package io.stargate.sgv2.jsonapi.api.v1.mcp;

import io.quarkiverse.mcp.server.FilterContext;
import io.quarkiverse.mcp.server.McpMethod;
import io.quarkiverse.mcp.server.ToolFilter;
import io.quarkiverse.mcp.server.ToolManager;
import io.quarkus.security.identity.SecurityIdentity;
import io.stargate.sgv2.jsonapi.api.request.tenant.RequestTenantResolver;
import io.stargate.sgv2.jsonapi.api.security.McpOAuthMetadata;
import io.vertx.ext.web.RoutingContext;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.inject.Provider;
import jakarta.inject.Singleton;
import org.eclipse.microprofile.jwt.JsonWebToken;

/**
 * Hides MCP tools from {@code tools/list} when the caller's {@code astra_auth_details} claim
 * permanently forbids the tool's action, target database, or fixed framework keyspace. Calls to
 * {@code tools/call} still pass through so direct invocations receive structured authorization
 * errors instead of unknown-tool errors.
 */
@Singleton
public class McpOAuthToolFilter implements ToolFilter {
  private final McpOAuthMetadata oauthMetadata;
  private final McpMemoryEndpoints memoryEndpoints;
  private final Provider<SecurityIdentity> securityIdentityProvider;
  private final Provider<RoutingContext> routingContextProvider;
  private final Instance<RequestTenantResolver> tenantResolver;

  @Inject
  public McpOAuthToolFilter(
      McpOAuthMetadata oauthMetadata,
      McpMemoryEndpoints memoryEndpoints,
      Provider<SecurityIdentity> securityIdentityProvider,
      Provider<RoutingContext> routingContextProvider,
      Instance<RequestTenantResolver> tenantResolver) {
    this.oauthMetadata = oauthMetadata;
    this.memoryEndpoints = memoryEndpoints;
    this.securityIdentityProvider = securityIdentityProvider;
    this.routingContextProvider = routingContextProvider;
    this.tenantResolver = tenantResolver;
  }

  @Override
  public boolean test(ToolManager.ToolInfo tool, FilterContext filterContext) {
    if (filterContext.method() != McpMethod.TOOLS_LIST || !oauthMetadata.bearerEnabled()) {
      return true;
    }
    if (!(securityIdentityProvider.get().getPrincipal() instanceof JsonWebToken jwt)) {
      return true;
    }
    var authDetails = jwt.getClaim("astra_auth_details");
    if (authDetails == null) {
      return true;
    }
    var requiredScope = McpOAuthScope.requiredForTool(tool.name());
    if (requiredScope.isEmpty()) {
      return true;
    }
    RoutingContext routingContext = routingContextProvider.get();
    var tenant = tenantResolver.get().resolve(routingContext, null);
    String fixedKeyspace =
        memoryEndpoints.fixedKeyspaceFor(routingContext.normalizedPath()).orElse(null);
    return requiredScope.get().isAllowedBy(authDetails, tenant.toString(), fixedKeyspace);
  }
}
