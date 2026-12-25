package io.stargate.sgv2.jsonapi.api.v1.mcp;

import io.quarkus.runtime.annotations.StaticInitSafe;
import io.smallrye.config.ConfigSourceContext;
import io.smallrye.config.ConfigSourceFactory;
import io.smallrye.config.PropertiesConfigSource;
import io.stargate.sgv2.jsonapi.api.security.ProtectedResourceMetadataResource;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;
import org.eclipse.microprofile.config.spi.ConfigSource;

/** Shares normalized MCP paths with request logging and HTTP authentication. */
@StaticInitSafe
public class McpEndpointConfigSourceFactory implements ConfigSourceFactory {
  public static final String ENDPOINT_PATH = "stargate.jsonapi.mcp.endpoint-path";
  public static final String METADATA_PATH = "stargate.jsonapi.mcp.metadata-path";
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
    String excludePattern =
        Pattern.quote(endpointPath) + (endpointPath.equals("/") ? ".*" : "(/.*)?");
    String metadataPath =
        URI.create(httpRoot)
            .resolve(ProtectedResourceMetadataResource.PATH.substring(1))
            .normalize()
            .getPath();
    String publicPathPrefix = context.getValue(PUBLIC_PATH_PREFIX).getValue();
    String publicEndpointPath =
        publicEndpointPath(endpointPath, Optional.ofNullable(publicPathPrefix));
    String primaryMetadataPath =
        publicEndpointPath.equals("/") ? metadataPath : metadataPath + publicEndpointPath;
    String metadataPermissionPaths =
        primaryMetadataPath.equals(metadataPath)
            ? metadataPath
            : metadataPath + "," + primaryMetadataPath;
    // A config source is needed because Quarkus creates its access logger before CDI startup.
    // The default source ordinal leaves explicit operator exclusions at their normal precedence.
    return List.of(
        new PropertiesConfigSource(
            Map.of(
                ENDPOINT_PATH,
                endpointPath,
                METADATA_PATH,
                metadataPath,
                "quarkus.http.access-log.exclude-pattern",
                excludePattern,
                "quarkus.http.auth.permission.mcp.paths",
                transportPaths(endpointPath).permissionPaths(),
                "quarkus.http.auth.permission.mcp.policy",
                "authenticated",
                "quarkus.http.auth.permission.mcp-metadata.paths",
                metadataPermissionPaths,
                "quarkus.http.auth.permission.mcp-metadata.policy",
                "permit"),
            "MCP endpoint"));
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
