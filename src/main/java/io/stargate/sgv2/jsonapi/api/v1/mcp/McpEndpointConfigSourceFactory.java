package io.stargate.sgv2.jsonapi.api.v1.mcp;

import io.quarkus.runtime.annotations.StaticInitSafe;
import io.smallrye.config.ConfigSourceContext;
import io.smallrye.config.ConfigSourceFactory;
import io.smallrye.config.PropertiesConfigSource;
import io.stargate.sgv2.jsonapi.api.security.ProtectedResourceMetadataResource;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.MemoryFramework;
import java.net.URI;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.eclipse.microprofile.config.spi.ConfigSource;

/** Shares normalized MCP paths with request logging and HTTP authentication. */
@StaticInitSafe
public class McpEndpointConfigSourceFactory implements ConfigSourceFactory {
  public static final String ENDPOINT_PATH = "stargate.jsonapi.mcp.endpoint-path";
  public static final String METADATA_PATH = "stargate.jsonapi.mcp.metadata-path";
  // Kept outside the stargate.jsonapi.mcp.memory prefix, which McpMemoryConfig maps for settings.
  public static final String MEMORY_ENDPOINT_PATH = "stargate.jsonapi.mcp.memory-endpoint-path";
  public static final String MEMORY_ROOT_PATH = "quarkus.mcp.server.memory.http.root-path";
  public static final String PUBLIC_PATH_PREFIX = "stargate.mcp.auth.public-path-prefix";

  @Override
  public Iterable<ConfigSource> getConfigSources(ConfigSourceContext context) {
    String mcpRoot = context.getValue("quarkus.mcp.server.http.root-path").getValue();
    if (mcpRoot == null) {
      // Quarkus also builds bootstrap configurations before application configuration is loaded.
      return List.of();
    }
    String httpRoot = context.getValue("quarkus.http.root-path").getValue();
    httpRoot = httpRoot == null ? "/" : httpRoot.replace("//", "/");
    httpRoot = httpRoot.endsWith("/") ? httpRoot : httpRoot + "/";
    String endpointPath = endpointPath(httpRoot, mcpRoot);
    // The memory server is a named server with its own root path, and may be absent.
    String memoryRoot = context.getValue(MEMORY_ROOT_PATH).getValue();
    Optional<String> memoryEndpointPath =
        memoryRoot == null ? Optional.empty() : Optional.of(endpointPath(httpRoot, memoryRoot));
    // Each framework is a named server too. Every framework with a root path is routed and
    // protected here; McpMemoryEndpoints decides which ones are turned on.
    Map<MemoryFramework, String> frameworkEndpointPaths = new EnumMap<>(MemoryFramework.class);
    for (MemoryFramework framework : MemoryFramework.values()) {
      String frameworkRoot = context.getValue(framework.rootPathProperty()).getValue();
      if (frameworkRoot != null) {
        frameworkEndpointPaths.put(framework, endpointPath(httpRoot, frameworkRoot));
      }
    }
    String metadataPath =
        URI.create(httpRoot)
            .resolve(ProtectedResourceMetadataResource.PATH.substring(1))
            .normalize()
            .getPath();
    Optional<String> publicPathPrefix =
        Optional.ofNullable(context.getValue(PUBLIC_PATH_PREFIX).getValue());
    String publicEndpointPath = publicEndpointPath(endpointPath, publicPathPrefix);
    List<String> excludePatterns = new ArrayList<>(List.of(excludePattern(endpointPath)));
    List<String> metadataPaths = new ArrayList<>();
    metadataPaths.add(metadataPath);
    if (!publicEndpointPath.equals("/")) {
      metadataPaths.add(metadataPath + publicEndpointPath);
    }
    List<TransportPaths> protectedPaths =
        new ArrayList<>(allTransportPaths(endpointPath, memoryEndpointPath));
    // Each memory-family endpoint is kept out of the access log and gets RFC 9728 path-specific
    // metadata below the same well-known path.
    memoryEndpointPath.ifPresent(
        path -> {
          excludePatterns.add(excludePattern(path));
          metadataPaths.add(
              metadataPathFor(metadataPath, path, MEMORY_ROOT_PATH, publicPathPrefix));
        });
    frameworkEndpointPaths.forEach(
        (framework, path) -> {
          excludePatterns.add(excludePattern(path));
          metadataPaths.add(
              metadataPathFor(metadataPath, path, framework.rootPathProperty(), publicPathPrefix));
          protectedPaths.add(transportPaths(path));
        });
    Map<String, String> properties = new HashMap<>();
    properties.put(ENDPOINT_PATH, endpointPath);
    properties.put(METADATA_PATH, metadataPath);
    memoryEndpointPath.ifPresent(path -> properties.put(MEMORY_ENDPOINT_PATH, path));
    frameworkEndpointPaths.forEach(
        (framework, path) -> properties.put(framework.endpointPathProperty(), path));
    properties.put(
        "quarkus.http.access-log.exclude-pattern",
        excludePatterns.size() == 1
            ? excludePatterns.getFirst()
            : excludePatterns.stream()
                .map(pattern -> "(?:" + pattern + ")")
                .collect(Collectors.joining("|")));
    properties.put(
        "quarkus.http.auth.permission.mcp.paths",
        protectedPaths.stream()
            .map(TransportPaths::permissionPaths)
            .collect(Collectors.joining(",")));
    properties.put("quarkus.http.auth.permission.mcp.policy", "authenticated");
    properties.put(
        "quarkus.http.auth.permission.mcp-metadata.paths",
        metadataPaths.stream().distinct().collect(Collectors.joining(",")));
    properties.put("quarkus.http.auth.permission.mcp-metadata.policy", "permit");
    // A config source is needed because Quarkus creates its access logger before CDI startup.
    // The default source ordinal leaves explicit operator exclusions at their normal precedence.
    return List.of(new PropertiesConfigSource(properties, "MCP endpoint"));
  }

  private static String endpointPath(String httpRoot, String mcpRoot) {
    mcpRoot = mcpRoot.startsWith("/") ? mcpRoot.substring(1) : mcpRoot;
    // Match Quarkus route normalization, including its treatment of repeated leading slashes.
    URI mcpUri = URI.create(mcpRoot.replace("//", "/")).normalize();
    if (mcpUri.getPath().isEmpty()) {
      mcpUri = URI.create("");
    }
    String endpointPath = URI.create(httpRoot).resolve(mcpUri).normalize().getPath();
    if (endpointPath.endsWith("/") && endpointPath.length() > 1) {
      endpointPath = endpointPath.substring(0, endpointPath.length() - 1);
    }
    return endpointPath;
  }

  private static String excludePattern(String endpointPath) {
    return Pattern.quote(endpointPath) + (endpointPath.equals("/") ? ".*" : "(/.*)?");
  }

  /**
   * The path-specific protected resource metadata path for an endpoint: the well-known path
   * followed by the endpoint's public path.
   *
   * @param rootPathProperty the property that sets the endpoint's root path, named in the error
   * @throws IllegalArgumentException when the endpoint is outside the HTTP root
   */
  public static String metadataPathFor(
      String metadataPath, String endpointPath, String rootPathProperty) {
    return metadataPathFor(metadataPath, endpointPath, rootPathProperty, Optional.empty());
  }

  public static String metadataPathFor(
      String metadataPath,
      String endpointPath,
      String rootPathProperty,
      Optional<String> publicPathPrefix) {
    String httpRoot =
        metadataPath.substring(
            0, metadataPath.length() - ProtectedResourceMetadataResource.PATH.length());
    if (!endpointPath.equals(httpRoot.isEmpty() ? "/" : httpRoot)
        && !endpointPath.startsWith(httpRoot + "/")) {
      throw new IllegalArgumentException(
          rootPathProperty + " must resolve to a path within quarkus.http.root-path");
    }
    String publicPath = publicEndpointPath(endpointPath, publicPathPrefix);
    return publicPath.equals("/") ? metadataPath : metadataPath + publicPath;
  }

  /**
   * Validates and normalizes {@value #PUBLIC_PATH_PREFIX}. Absent values return the empty string;
   * present values must be a normalized path starting with {@code /} and without a trailing slash,
   * query, fragment, whitespace, or dot segments.
   */
  public static String normalizePublicPathPrefix(Optional<String> configured) {
    if (configured == null || configured.isEmpty()) {
      return "";
    }
    String prefix = configured.get();
    if (!prefix.startsWith("/")
        || prefix.length() <= 1
        || prefix.endsWith("/")
        || prefix.contains("//")
        || prefix.contains("?")
        || prefix.contains("#")
        || prefix.chars().anyMatch(Character::isWhitespace)) {
      throw invalidPublicPathPrefix();
    }
    for (String segment : prefix.substring(1).split("/", -1)) {
      if (segment.isEmpty() || ".".equals(segment) || "..".equals(segment)) {
        throw invalidPublicPathPrefix();
      }
    }
    return prefix;
  }

  public static String publicEndpointPath(String endpointPath, Optional<String> publicPathPrefix) {
    String prefix = normalizePublicPathPrefix(publicPathPrefix);
    if (prefix.isEmpty()) {
      return endpointPath;
    }
    return endpointPath.equals("/") ? prefix : prefix + endpointPath;
  }

  private static IllegalArgumentException invalidPublicPathPrefix() {
    return new IllegalArgumentException(
        PUBLIC_PATH_PREFIX
            + " must be a normalized path starting with '/' and without a trailing slash, query,"
            + " or fragment");
  }

  /** The transport paths of the default MCP server and, when set, the memory server. */
  public static List<TransportPaths> allTransportPaths(
      String endpointPath, Optional<String> memoryEndpointPath) {
    var paths = new ArrayList<TransportPaths>();
    paths.add(transportPaths(endpointPath));
    memoryEndpointPath.map(McpEndpointConfigSourceFactory::transportPaths).ifPresent(paths::add);
    return List.copyOf(paths);
  }

  /** Mirrors the streamable HTTP, SSE, and message routes registered by MCP SDK 2.1.0. */
  public static TransportPaths transportPaths(String endpointPath) {
    String childRoot = endpointPath.equals("/") ? "" : endpointPath;
    return new TransportPaths(endpointPath, childRoot + "/sse", childRoot + "/messages/");
  }

  public record TransportPaths(String endpoint, String sse, String messagesPrefix) {
    public boolean matches(String normalizedPath) {
      if (normalizedPath == null) {
        return false;
      }
      String path =
          normalizedPath.length() > 1 && normalizedPath.endsWith("/")
              ? normalizedPath.substring(0, normalizedPath.length() - 1)
              : normalizedPath;
      return path.equals(endpoint)
          || path.equals(sse)
          || (path.startsWith(messagesPrefix)
              && path.length() > messagesPrefix.length()
              && path.indexOf('/', messagesPrefix.length()) == -1);
    }

    public String permissionPaths() {
      return String.join(
          ",",
          List.of(
                  endpoint,
                  endpoint.equals("/") ? endpoint : endpoint + "/",
                  sse,
                  sse + "/",
                  messagesPrefix + "*")
              .stream()
              .distinct()
              .toList());
    }
  }
}
