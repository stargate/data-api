package io.stargate.sgv2.jsonapi.api.security;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.quarkus.runtime.Startup;
import io.smallrye.jwt.auth.principal.JWTAuthContextInfo;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpEndpointConfigSourceFactory;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpMemoryEndpoints;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpOAuthScope;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.MemoryFramework;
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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Keeps discovery, authentication challenges and audience checks on the same public resource for
 * each MCP endpoint ({@code /v1/mcp}, {@code /v1/mcp/memory} and each listed framework endpoint
 * under {@code /v1/mcp/common}).
 *
 * <p>Each MCP endpoint is its own resource, whose identifier is the endpoint's public URL. Every
 * endpoint publishes RFC 9728 §3.1 path-inserted metadata below the well-known path, and the
 * default endpoint also publishes fallback metadata at the well-known path itself.
 *
 * <p>A deployment with one public host configures the public origin with {@code
 * stargate.mcp.auth.public-base-url}. A deployment that serves one public host per database
 * configures {@code stargate.mcp.auth.public-host-suffix} instead, and each request host under that
 * suffix is its own origin.
 */
@Startup
@ApplicationScoped
public class McpOAuthMetadata {
  private static final String PUBLIC_BASE_URL = "stargate.mcp.auth.public-base-url";
  private static final String PUBLIC_HOST_SUFFIX = "stargate.mcp.auth.public-host-suffix";
  private static final String ROOT_PATH = "quarkus.mcp.server.http.root-path";
  private static final int HTTPS_PORT = 443;

  private static final Pattern HOST_LABEL = Pattern.compile("[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?");

  private final String metadataPath;

  /**
   * The default endpoint. It is published when Bearer authentication and the {@code mcp} feature
   * are both enabled in server configuration.
   */
  private final Endpoint defaultEndpoint;

  /**
   * The memory endpoint, when configured, then each listed framework endpoint in enum order. They
   * are published when Bearer authentication and the {@code mcp-memory} feature are both enabled in
   * server configuration. A configured framework that is not listed has no entry: it publishes
   * nothing and needs no audience.
   */
  private final List<Endpoint> memoryFamily;

  private final boolean bearerEnabled;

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
      McpMemoryEndpoints memoryEndpoints,
      @ConfigProperty(name = McpEndpointConfigSourceFactory.METADATA_PATH) String metadataPath,
      JWTAuthContextInfo jwtConfig) {
    this.metadataPath = metadataPath;
    this.bearerEnabled = authConfig.bearer().enabled();
    String httpRoot =
        metadataPath.substring(
            0, metadataPath.length() - ProtectedResourceMetadataResource.PATH.length());
    // Publication follows server configuration only, endpoint by endpoint.
    ApiFeatures configured = ApiFeatures.fromConfigAndRequest(featuresConfig, null);
    if (bearerEnabled) {
      requireDedicatedPath(endpointPath, ROOT_PATH, httpRoot);
    }
    Optional<String> prefix = bearerEnabled ? config.publicPathPrefix() : Optional.empty();
    String publicEndpointPath =
        McpEndpointConfigSourceFactory.publicEndpointPath(endpointPath, prefix);
    String primaryMetadataPath =
        publicEndpointPath.equals("/") ? metadataPath : metadataPath + publicEndpointPath;
    this.defaultEndpoint =
        new Endpoint(
            endpointPath,
            publicEndpointPath,
            McpEndpointConfigSourceFactory.transportPaths(endpointPath),
            primaryMetadataPath,
            ROOT_PATH,
            null,
            bearerEnabled && configured.isFeatureEnabled(ApiFeature.MCP));
    boolean familyPublished = bearerEnabled && configured.isFeatureEnabled(ApiFeature.MCP_MEMORY);
    var family = new ArrayList<Endpoint>();
    memoryEndpoints
        .memoryEndpoint()
        .ifPresent(
            path ->
                family.add(
                    memoryFamilyEndpoint(
                        path,
                        McpEndpointConfigSourceFactory.MEMORY_ROOT_PATH,
                        null,
                        httpRoot,
                        prefix,
                        familyPublished,
                        family)));
    memoryEndpoints
        .frameworkEndpoints()
        .forEach(
            (framework, path) -> {
              if (memoryEndpoints.enabledFrameworks().contains(framework)) {
                family.add(
                    memoryFamilyEndpoint(
                        path,
                        framework.rootPathProperty(),
                        framework,
                        httpRoot,
                        prefix,
                        familyPublished,
                        family));
              }
            });
    this.memoryFamily = List.copyOf(family);
    // The audience check must hold whenever a Bearer token can reach MCP, and a request header can
    // enable MCP when server configuration leaves the feature undefined.
    this.hostSuffix = bearerEnabled ? hostSuffix(config) : null;
    this.fixedBase =
        bearerEnabled && hostSuffix == null ? config.publicBaseUrl().orElse(null) : null;
    if (fixedBase != null) {
      validateUrl(fixedBase, PUBLIC_BASE_URL, true);
    }
    if (!defaultEndpoint.published() && memoryFamily.stream().noneMatch(Endpoint::published)) {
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
        && defaultEndpoint.published()
        && !isAudience(audiences, fixedBase.resolve(defaultEndpoint.publicPath()))) {
      throw new IllegalArgumentException(
          "mp.jwt.verify.audiences must include the configured public MCP resource");
    }
    for (Endpoint endpoint : memoryFamily) {
      if (fixedBase != null && endpoint.published()) {
        URI resource = fixedBase.resolve(endpoint.publicPath());
        if (!isAudience(audiences, resource)) {
          throw new IllegalArgumentException(missingAudience(endpoint, resource));
        }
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

  /**
   * The memory endpoint or a framework endpoint. Under OAuth it must be its own resource: a
   * dedicated path below the HTTP root that neither the default endpoint nor an earlier one uses.
   *
   * @param framework the framework the endpoint serves, null for the memory endpoint
   * @param earlier the memory-family endpoints built before this one
   */
  private Endpoint memoryFamilyEndpoint(
      String path,
      String rootPathProperty,
      MemoryFramework framework,
      String httpRoot,
      Optional<String> publicPathPrefix,
      boolean published,
      List<Endpoint> earlier) {
    if (bearerEnabled) {
      requireDedicatedPath(path, rootPathProperty, httpRoot);
      Stream.concat(Stream.of(defaultEndpoint), earlier.stream())
          .filter(other -> other.path().equals(path))
          .findFirst()
          .ifPresent(
              other -> {
                throw new IllegalArgumentException(
                    "OAuth requires "
                        + rootPathProperty
                        + " to differ from "
                        + other.rootPathProperty());
              });
    }
    return new Endpoint(
        path,
        McpEndpointConfigSourceFactory.publicEndpointPath(path, publicPathPrefix),
        McpEndpointConfigSourceFactory.transportPaths(path),
        McpEndpointConfigSourceFactory.metadataPathFor(
            metadataPath, path, rootPathProperty, publicPathPrefix),
        rootPathProperty,
        framework,
        published);
  }

  private static void requireDedicatedPath(String path, String rootPathProperty, String httpRoot) {
    if (!isDedicatedPathBelow(path, httpRoot)) {
      // SDK 2.1.0 registers root endpoints on a different router from their auth permissions.
      throw new IllegalArgumentException(
          "OAuth requires " + rootPathProperty + " to use a dedicated path below the HTTP root");
    }
  }

  /** The startup error for a published memory-family endpoint whose URL is not an audience. */
  private static String missingAudience(Endpoint endpoint, URI resource) {
    String because =
        endpoint.framework() == null
            ? ""
            : McpMemoryEndpoints.FRAMEWORKS + " lists " + endpoint.framework().id() + " and ";
    return "mp.jwt.verify.audiences must include the "
        + (endpoint.framework() == null ? "memory" : endpoint.framework().id())
        + " MCP resource "
        + resource
        + ", because "
        + because
        + "stargate.feature.flags.mcp-memory is enabled";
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
    return defaultEndpoint.published()
        ? document(context, defaultEndpoint.publicPath())
        : Optional.empty();
  }

  /**
   * The RFC 9728 §3.1 path-inserted metadata of the default endpoint, memory endpoint, or a listed
   * framework endpoint, empty when no published endpoint has this suffix or the request host is not
   * one this deployment serves.
   *
   * @param metadataSuffix the part of the metadata URL that follows the well-known path, such as
   *     {@code /v1/mcp} or {@code /v1/mcp/memory}
   */
  public Optional<ProtectedResourceMetadata> documentFor(
      RoutingContext context, String metadataSuffix) {
    if (metadataSuffix == null) {
      return Optional.empty();
    }
    String requested = metadataPath + metadataSuffix;
    if (defaultEndpoint.published() && defaultEndpoint.metadataPath().equals(requested)) {
      return document(context, defaultEndpoint.publicPath());
    }
    return memoryFamily.stream()
        .filter(endpoint -> endpoint.published() && endpoint.metadataPath().equals(requested))
        .findFirst()
        .flatMap(endpoint -> document(context, endpoint.publicPath()));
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

  public boolean isMcpRequest(RoutingContext context) {
    return endpointFor(context) != null;
  }

  /** The MCP endpoint the request addresses, or null for any other request. */
  private Endpoint endpointFor(RoutingContext context) {
    String path = context.normalizedPath();
    if (defaultEndpoint.transportPaths().matches(path)) {
      return defaultEndpoint;
    }
    for (Endpoint endpoint : memoryFamily) {
      if (endpoint.transportPaths().matches(path)) {
        return endpoint;
      }
    }
    return null;
  }

  /**
   * The challenge of the endpoint the request addresses, empty when that endpoint is unpublished.
   */
  public Optional<String> challenge(RoutingContext context) {
    Endpoint endpoint = endpointFor(context);
    if (endpoint == null || !endpoint.published()) {
      return Optional.empty();
    }
    return resourceBase(context)
        .map(base -> "Bearer resource_metadata=\"" + base.resolve(endpoint.metadataPath()) + "\"");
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
    Endpoint addressed = endpointFor(context);
    if (addressed == null) {
      return false;
    }
    String endpoint = addressed.publicPath();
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

  /**
   * An MCP endpoint that is its own protected resource.
   *
   * @param path the normalized local HTTP path Quarkus routes to this endpoint
   * @param publicPath the public path clients address (with any {@code public-path-prefix})
   * @param metadataPath where its primary RFC 9728 §3.1 path-inserted metadata is published
   * @param rootPathProperty the property that sets its root path, named in startup errors
   * @param framework the framework it serves, null for the default and memory endpoints
   * @param published true when it publishes its challenge and metadata
   */
  private record Endpoint(
      String path,
      String publicPath,
      McpEndpointConfigSourceFactory.TransportPaths transportPaths,
      String metadataPath,
      String rootPathProperty,
      MemoryFramework framework,
      boolean published) {}

  public record ProtectedResourceMetadata(
      URI resource,
      @JsonProperty("authorization_servers") List<URI> authorizationServers,
      @JsonProperty("bearer_methods_supported") List<String> bearerMethodsSupported,
      @JsonProperty("scopes_supported") @JsonInclude(JsonInclude.Include.NON_EMPTY)
          List<String> scopesSupported) {}
}
