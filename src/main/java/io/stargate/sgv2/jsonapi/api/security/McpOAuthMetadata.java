package io.stargate.sgv2.jsonapi.api.security;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.quarkus.runtime.Startup;
import io.smallrye.jwt.auth.principal.JWTAuthContextInfo;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpEndpointConfigSourceFactory;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthScope;
import io.stargate.sgv2.jsonapi.config.AuthConfig;
import io.stargate.sgv2.jsonapi.config.McpAuthConfig;
import io.stargate.sgv2.jsonapi.config.feature.ApiFeature;
import io.stargate.sgv2.jsonapi.config.feature.ApiFeatures;
import io.stargate.sgv2.jsonapi.config.feature.FeaturesConfig;
import io.vertx.core.net.HostAndPort;
import io.vertx.ext.web.RoutingContext;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.net.URI;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Keeps discovery, authentication challenges and audience checks on the same public resource.
 *
 * <p>The resource is the public URL of the MCP endpoint. A deployment with one public host
 * configures it with {@code stargate.mcp.auth.public-base-url}. A deployment that serves one public
 * host per database configures {@code stargate.mcp.auth.public-host-suffix} instead, and each
 * request host under that suffix is its own resource.
 */
@Startup
@ApplicationScoped
public class McpOAuthMetadata {
  private static final String PUBLIC_BASE_URL = "stargate.mcp.auth.public-base-url";
  private static final String PUBLIC_HOST_SUFFIX = "stargate.mcp.auth.public-host-suffix";
  private static final int HTTPS_PORT = 443;

  private static final Pattern HOST_LABEL = Pattern.compile("[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?");

  private final McpEndpointConfigSourceFactory.TransportPaths transportPaths;
  private final String publicEndpointPath;
  private final String metadataPath;
  private final String primaryMetadataPath;

  /** Null when the deployment has no separate memory endpoint. */
  private final McpEndpointConfigSourceFactory.TransportPaths memoryTransportPaths;

  private final String publicMemoryEndpointPath;
  private final String memoryMetadataPath;

  private final boolean bearerEnabled;

  /**
   * True when Bearer authentication and the {@code mcp} feature are both enabled in server
   * configuration: the default endpoint then publishes its challenge and metadata.
   */
  private final boolean publishedDefault;

  /**
   * True when Bearer authentication is enabled, the memory endpoint exists and the {@code
   * mcp-memory} feature is enabled in server configuration: the memory endpoint then publishes its
   * challenge and metadata.
   */
  private final boolean publishedMemory;

  /** Null unless each request host is its own resource. */
  private final String hostSuffix;

  /** Null unless the deployment publishes one fixed resource. */
  private final URI fixedBase;

  private final List<URI> authorizationServers;
  private final List<String> scopesSupported;

  @Inject
  public McpOAuthMetadata(
      AuthConfig authConfig,
      FeaturesConfig featuresConfig,
      McpAuthConfig config,
      @ConfigProperty(name = McpEndpointConfigSourceFactory.ENDPOINT_PATH) String endpointPath,
      @ConfigProperty(name = McpEndpointConfigSourceFactory.MEMORY_ENDPOINT_PATH)
          Optional<String> memoryEndpointPath,
      @ConfigProperty(name = McpEndpointConfigSourceFactory.METADATA_PATH) String metadataPath,
      JWTAuthContextInfo jwtConfig) {
    this.transportPaths = McpEndpointConfigSourceFactory.transportPaths(endpointPath);
    this.metadataPath = metadataPath;
    String resolvedMemoryEndpoint = memoryEndpointPath.orElse(null);
    this.memoryTransportPaths =
        memoryEndpointPath.map(McpEndpointConfigSourceFactory::transportPaths).orElse(null);
    this.bearerEnabled = authConfig.bearer().enabled();
    String httpRoot =
        metadataPath.substring(
            0, metadataPath.length() - ProtectedResourceMetadataResource.PATH.length());
    if (bearerEnabled && !isDedicatedPathBelow(endpointPath, httpRoot)) {
      // SDK 2.1.0 registers root endpoints on a different router from their auth permissions.
      throw new IllegalArgumentException(
          "OAuth requires quarkus.mcp.server.http.root-path to use a dedicated path below the HTTP root");
    }
    if (bearerEnabled && resolvedMemoryEndpoint != null) {
      if (!isDedicatedPathBelow(resolvedMemoryEndpoint, httpRoot)) {
        throw new IllegalArgumentException(
            "OAuth requires quarkus.mcp.server.memory.http.root-path to use a dedicated path below"
                + " the HTTP root");
      }
      if (resolvedMemoryEndpoint.equals(endpointPath)) {
        throw new IllegalArgumentException(
            "OAuth requires quarkus.mcp.server.memory.http.root-path to differ from"
                + " quarkus.mcp.server.http.root-path");
      }
    }
    Optional<String> prefix = bearerEnabled ? config.publicPathPrefix() : Optional.empty();
    this.publicEndpointPath =
        McpEndpointConfigSourceFactory.publicEndpointPath(endpointPath, prefix);
    this.primaryMetadataPath =
        publicEndpointPath.equals("/") ? metadataPath : metadataPath + publicEndpointPath;
    this.publicMemoryEndpointPath =
        memoryEndpointPath
            .map(path -> McpEndpointConfigSourceFactory.publicEndpointPath(path, prefix))
            .orElse(null);
    this.memoryMetadataPath =
        memoryEndpointPath
            .map(
                path ->
                    McpEndpointConfigSourceFactory.memoryMetadataPath(metadataPath, path, prefix))
            .orElse(null);
    // The audience check must hold whenever a Bearer token can reach MCP, and a request header can
    // enable MCP when server configuration leaves the feature undefined.
    this.hostSuffix = bearerEnabled ? hostSuffix(config) : null;
    // Publication follows server configuration only, endpoint by endpoint.
    ApiFeatures configured = ApiFeatures.fromConfigAndRequest(featuresConfig, null);
    this.publishedDefault = bearerEnabled && configured.isFeatureEnabled(ApiFeature.MCP);
    this.publishedMemory =
        bearerEnabled
            && resolvedMemoryEndpoint != null
            && configured.isFeatureEnabled(ApiFeature.MCP_MEMORY);
    this.fixedBase =
        bearerEnabled && hostSuffix == null ? config.publicBaseUrl().orElse(null) : null;
    if (fixedBase != null) {
      validateUrl(fixedBase, PUBLIC_BASE_URL, true);
    }
    if (!publishedDefault && !publishedMemory) {
      authorizationServers = List.of();
      scopesSupported = List.of();
      return;
    }

    if (hostSuffix == null && fixedBase == null) {
      throw new IllegalArgumentException(
          PUBLIC_BASE_URL + " or " + PUBLIC_HOST_SUFFIX + " is required");
    }
    URI authorizationServer =
        config
            .serverUrl()
            .orElseThrow(
                () -> new IllegalArgumentException("stargate.mcp.auth.server-url is required"));
    validateUrl(authorizationServer, "stargate.mcp.auth.server-url", false);
    Set<String> audiences = jwtConfig.getExpectedAudience();
    if (fixedBase != null
        && publishedDefault
        && !isAudience(audiences, fixedBase.resolve(publicEndpointPath))) {
      throw new IllegalArgumentException(
          "mp.jwt.verify.audiences must include the configured public MCP resource");
    }
    if (fixedBase != null && publishedMemory) {
      URI memoryResource = fixedBase.resolve(this.publicMemoryEndpointPath);
      if (!isAudience(audiences, memoryResource)) {
        throw new IllegalArgumentException(
            "mp.jwt.verify.audiences must include the memory MCP resource "
                + memoryResource
                + ", because stargate.feature.flags.mcp-memory is enabled");
      }
    }
    this.authorizationServers = List.of(authorizationServer);
    this.scopesSupported =
        List.copyOf(
            config
                .scopesSupported()
                .filter(scopes -> !scopes.isEmpty())
                .orElseGet(McpOAuthScope::allValues));
  }

  /** True for a path below the HTTP root that is not the HTTP root itself. */
  private static boolean isDedicatedPathBelow(String endpoint, String httpRoot) {
    return !endpoint.equals(httpRoot.isEmpty() ? "/" : httpRoot)
        && endpoint.startsWith(httpRoot + "/");
  }

  private static boolean isAudience(Set<String> audiences, URI resource) {
    return audiences != null && audiences.contains(resource.toString());
  }

  /** Empty when discovery is disabled or the request host is not one this deployment serves. */
  public Optional<ProtectedResourceMetadata> document(RoutingContext context) {
    return publishedDefault ? document(context, publicEndpointPath) : Optional.empty();
  }

  /**
   * The metadata of the memory endpoint, empty when it is not published. It is served at a
   * path-specific location, see {@link #memoryMetadataSuffix()}.
   */
  public Optional<ProtectedResourceMetadata> memoryDocument(RoutingContext context) {
    return publishedMemory ? document(context, publicMemoryEndpointPath) : Optional.empty();
  }

  /**
   * RFC 9728 §3.1 path-inserted metadata document for either the default MCP endpoint or the memory
   * endpoint, empty when {@code metadataSuffix} does not match a published endpoint or discovery is
   * disabled.
   */
  public Optional<ProtectedResourceMetadata> documentFor(
      RoutingContext context, String metadataSuffix) {
    if (metadataSuffix == null) {
      return Optional.empty();
    }
    if (publicEndpointPath.equals(metadataSuffix)) {
      return document(context);
    }
    if (metadataSuffix.equals(memoryMetadataSuffix())) {
      return memoryDocument(context);
    }
    return Optional.empty();
  }

  private Optional<ProtectedResourceMetadata> document(RoutingContext context, String endpoint) {
    return resourceBase(context)
        .map(
            base ->
                new ProtectedResourceMetadata(
                    base.resolve(endpoint),
                    authorizationServers,
                    List.of("header"),
                    scopesSupported));
  }

  /**
   * The part of the memory metadata URL that follows the well-known path, such as {@code
   * /v1/mcp/memory}; null when there is no memory endpoint.
   */
  public String memoryMetadataSuffix() {
    return memoryMetadataPath == null ? null : memoryMetadataPath.substring(metadataPath.length());
  }

  public boolean isMcpRequest(RoutingContext context) {
    return endpointFor(context) != null;
  }

  /** The public endpoint path of the MCP server the request addresses, or null otherwise. */
  private String endpointFor(RoutingContext context) {
    String path = context.normalizedPath();
    if (transportPaths.matches(path)) {
      return publicEndpointPath;
    }
    return memoryTransportPaths != null && memoryTransportPaths.matches(path)
        ? publicMemoryEndpointPath
        : null;
  }

  /**
   * The challenge of the endpoint the request addresses, empty when that endpoint is unpublished.
   */
  public Optional<String> challenge(RoutingContext context) {
    String endpoint = endpointFor(context);
    if (endpoint == null) {
      return Optional.empty();
    }
    boolean isDefault = endpoint.equals(publicEndpointPath);
    if (!(isDefault ? publishedDefault : publishedMemory)) {
      return Optional.empty();
    }
    String metadata = isDefault ? primaryMetadataPath : memoryMetadataPath;
    return resourceBase(context)
        .map(base -> "Bearer resource_metadata=\"" + base.resolve(metadata) + "\"");
  }

  public String insufficientScopeChallenge(RoutingContext context, String scope) {
    return challenge(context).map(value -> value + ", ").orElse("Bearer ")
        + "error=\"insufficient_scope\", scope=\""
        + scope
        + "\"";
  }

  public boolean bearerEnabled() {
    return bearerEnabled;
  }

  /**
   * Requires the canonical MCP resource among the token's audiences. A token may name other
   * resources too, because one session can cover several MCP servers.
   */
  public boolean acceptsAudience(RoutingContext context, Set<String> audience) {
    String addressed = endpointFor(context);
    String endpoint = addressed != null ? addressed : publicEndpointPath;
    return audience != null
        && resourceBase(context)
            .map(base -> base.resolve(endpoint).toString())
            .filter(audience::contains)
            .isPresent();
  }

  /** True when each request host is its own audience, so no static audience list applies. */
  public boolean audienceFromRequestHost() {
    return hostSuffix != null;
  }

  private Optional<URI> resourceBase(RoutingContext context) {
    return hostSuffix == null ? Optional.ofNullable(fixedBase) : requestBase(context);
  }

  /**
   * The public origin of the request host, when it is a single label under the configured suffix.
   * Any other host is refused rather than echoed, so a token issued for another service cannot be
   * replayed here under that service's host name.
   */
  private Optional<URI> requestBase(RoutingContext context) {
    HostAndPort authority = context.request().authority();
    if (authority == null || authority.host() == null) {
      return Optional.empty();
    }
    String host = authority.host().toLowerCase(Locale.ROOT);
    if (!host.endsWith(hostSuffix)
        || !HOST_LABEL.matcher(host.substring(0, host.length() - hostSuffix.length())).matches()) {
      return Optional.empty();
    }
    int port = authority.port();
    return Optional.of(
        URI.create("https://" + host + (port > 0 && port != HTTPS_PORT ? ":" + port : "")));
  }

  private static String hostSuffix(McpAuthConfig config) {
    Optional<String> suffix = config.publicHostSuffix();
    if (suffix.isEmpty()) {
      return null;
    }
    if (config.publicBaseUrl().isPresent()) {
      throw new IllegalArgumentException(
          "Set only one of " + PUBLIC_BASE_URL + " and " + PUBLIC_HOST_SUFFIX);
    }
    if (!isHostSuffix(suffix.get())) {
      throw new IllegalArgumentException(
          PUBLIC_HOST_SUFFIX
              + " must be a lowercase DNS suffix that starts with a dot and has at least two labels");
    }
    return suffix.get();
  }

  /** True for a dot followed by at least two DNS labels, such as {@code .apps.example.com}. */
  private static boolean isHostSuffix(String suffix) {
    if (!suffix.startsWith(".")) {
      return false;
    }
    // The limit of -1 keeps a trailing empty label, which then fails the label check.
    String[] labels = suffix.substring(1).split("\\.", -1);
    return labels.length >= 2
        && Arrays.stream(labels).allMatch(label -> HOST_LABEL.matcher(label).matches());
  }

  private static void validateUrl(URI uri, String property, boolean originOnly) {
    String scheme = uri.getScheme();
    String host = uri.getHost();
    boolean loopback =
        "localhost".equalsIgnoreCase(host)
            || "127.0.0.1".equals(host)
            || "::1".equals(host)
            || "[::1]".equals(host);
    boolean secure =
        "https".equalsIgnoreCase(scheme) || ("http".equalsIgnoreCase(scheme) && loopback);
    if (!secure
        || host == null
        || uri.getUserInfo() != null
        || uri.getRawQuery() != null
        || uri.getRawFragment() != null
        || (originOnly
            && uri.getRawPath() != null
            && !uri.getRawPath().isEmpty()
            && !uri.getRawPath().equals("/"))) {
      throw new IllegalArgumentException(
          property
              + " must be an HTTPS URL or loopback HTTP URL"
              + (originOnly ? " without a path" : ""));
    }
  }

  public record ProtectedResourceMetadata(
      URI resource,
      @JsonProperty("authorization_servers") List<URI> authorizationServers,
      @JsonProperty("bearer_methods_supported") List<String> bearerMethodsSupported,
      @JsonProperty("scopes_supported") @JsonInclude(JsonInclude.Include.NON_EMPTY)
          List<String> scopesSupported) {}
}
