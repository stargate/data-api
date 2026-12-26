package io.stargate.sgv2.jsonapi.api.v1.mcp;

import io.quarkus.runtime.Startup;
import io.stargate.sgv2.jsonapi.api.v1.mcp.McpEndpointConfigSourceFactory.TransportPaths;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.MemoryFramework;
import io.stargate.sgv2.jsonapi.config.McpCommonConfig;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.eclipse.microprofile.config.Config;

/**
 * The memory-family MCP endpoints: the memory endpoint and the framework-compatible endpoints under
 * {@code /v1/mcp/common}.
 *
 * <p>A framework endpoint is configured when its server's root path is set, and turned on when its
 * id is listed in {@code stargate.jsonapi.mcp.common.frameworks}. The {@code mcp-memory} feature
 * flag is not consulted here: a listed framework is routed while the flag is off, and its calls
 * fail with the feature-not-enabled error, as on the memory endpoint.
 *
 * <p>Created at startup, so an invalid frameworks list fails startup.
 */
@Startup
@ApplicationScoped
public class McpMemoryEndpoints {
  public static final String FRAMEWORKS = "stargate.jsonapi.mcp.common.frameworks";

  private final Optional<String> memoryEndpoint;
  private final Map<MemoryFramework, String> frameworkEndpoints;
  private final Set<MemoryFramework> enabledFrameworks;
  private final List<TransportPaths> enabledTransportPaths;
  private final List<String> configuredEndpointPaths;
  private final Map<MemoryFramework, String> disabledEndpoints;

  /** Reads the normalized endpoint paths that {@link McpEndpointConfigSourceFactory} derives. */
  @Inject
  public McpMemoryEndpoints(Config config, McpCommonConfig commonConfig) {
    this(
        config.getOptionalValue(McpEndpointConfigSourceFactory.ENDPOINT_PATH, String.class),
        config.getOptionalValue(McpEndpointConfigSourceFactory.MEMORY_ENDPOINT_PATH, String.class),
        configuredFrameworkEndpoints(config),
        commonConfig.frameworks().orElse(List.of()));
  }

  /**
   * @param memoryEndpoint the normalized memory endpoint path, when the memory server is configured
   * @param frameworkEndpoints the normalized endpoint path of each framework whose root path is set
   * @param frameworks the ids of the frameworks to turn on
   * @throws IllegalArgumentException when an id is unknown, names a framework with no root path, or
   *     endpoint paths conflict
   */
  public McpMemoryEndpoints(
      Optional<String> memoryEndpoint,
      Map<MemoryFramework, String> frameworkEndpoints,
      List<String> frameworks) {
    this(Optional.empty(), memoryEndpoint, frameworkEndpoints, frameworks);
  }

  /**
   * @param defaultEndpoint the normalized default MCP endpoint path, when configured
   * @param memoryEndpoint the normalized memory endpoint path, when the memory server is configured
   * @param frameworkEndpoints the normalized endpoint path of each framework whose root path is set
   * @param frameworks the ids of the frameworks to turn on
   * @throws IllegalArgumentException when an id is unknown, names a framework with no root path, or
   *     endpoint paths conflict
   */
  public McpMemoryEndpoints(
      Optional<String> defaultEndpoint,
      Optional<String> memoryEndpoint,
      Map<MemoryFramework, String> frameworkEndpoints,
      List<String> frameworks) {
    var configured = new EnumMap<MemoryFramework, String>(MemoryFramework.class);
    configured.putAll(frameworkEndpoints);
    var enabled = enabledFrameworks(frameworks, configured);
    validatePaths(defaultEndpoint, memoryEndpoint, configured, enabled);

    var enabledPaths = new ArrayList<TransportPaths>();
    var allConfigured = new ArrayList<String>();
    memoryEndpoint.ifPresent(
        path -> {
          enabledPaths.add(McpEndpointConfigSourceFactory.transportPaths(path));
          allConfigured.add(path);
        });
    var disabled = new EnumMap<MemoryFramework, String>(MemoryFramework.class);
    configured.forEach(
        (framework, path) -> {
          allConfigured.add(path);
          if (enabled.contains(framework)) {
            enabledPaths.add(McpEndpointConfigSourceFactory.transportPaths(path));
          } else {
            disabled.put(framework, path);
          }
        });

    this.memoryEndpoint = memoryEndpoint;
    this.frameworkEndpoints = Collections.unmodifiableMap(configured);
    this.enabledFrameworks = Collections.unmodifiableSet(enabled);
    this.enabledTransportPaths = List.copyOf(enabledPaths);
    this.configuredEndpointPaths = List.copyOf(allConfigured);
    this.disabledEndpoints = Collections.unmodifiableMap(disabled);
  }

  /** The memory endpoint path, when the memory server is configured. */
  public Optional<String> memoryEndpoint() {
    return memoryEndpoint;
  }

  /** The endpoint path of each configured framework, turned on or not, in enum order. */
  public Map<MemoryFramework, String> frameworkEndpoints() {
    return frameworkEndpoints;
  }

  /** The frameworks listed in {@code stargate.jsonapi.mcp.common.frameworks}. */
  public Set<MemoryFramework> enabledFrameworks() {
    return enabledFrameworks;
  }

  /** The transport paths of the memory endpoint, when configured, and each enabled framework. */
  public List<TransportPaths> enabledTransportPaths() {
    return enabledTransportPaths;
  }

  /**
   * The endpoint paths of the memory endpoint and every configured framework, enabled or not,
   * matching the access-log exclusion generated by {@link McpEndpointConfigSourceFactory}.
   */
  public List<String> configuredEndpointPaths() {
    return configuredEndpointPaths;
  }

  /**
   * The fixed keyspace of the enabled framework whose endpoint handles {@code normalizedPath}, if
   * any. Empty for the default and {@code /v1/mcp/memory} endpoints, whose tools accept a keyspace
   * per call.
   */
  public Optional<String> fixedKeyspaceFor(String normalizedPath) {
    if (normalizedPath == null) {
      return Optional.empty();
    }
    return enabledFrameworks.stream()
        .filter(
            framework ->
                McpEndpointConfigSourceFactory.transportPaths(frameworkEndpoints.get(framework))
                    .matches(normalizedPath))
        .map(MemoryFramework::keyspace)
        .findFirst();
  }

  /**
   * The configured framework that is not turned on and whose endpoint is this path or contains it,
   * if any. Every path below the endpoint counts, not only the transport routes, because the
   * authentication policy covers {@code messages/*} at any depth and would otherwise answer 401.
   */
  public Optional<MemoryFramework> disabledFrameworkFor(String normalizedPath) {
    if (normalizedPath == null) {
      return Optional.empty();
    }
    return disabledEndpoints.entrySet().stream()
        .filter(entry -> isAtOrBelow(normalizedPath, entry.getValue()))
        .map(Map.Entry::getKey)
        .findFirst();
  }

  private static boolean isAtOrBelow(String path, String root) {
    return root.equals("/") || path.equals(root) || path.startsWith(root + "/");
  }

  private static void validatePaths(
      Optional<String> defaultEndpoint,
      Optional<String> memoryEndpoint,
      Map<MemoryFramework, String> configured,
      Set<MemoryFramework> enabled) {
    record NamedEndpoint(String property, String path, boolean isEnabled) {}
    var endpoints = new ArrayList<NamedEndpoint>();
    defaultEndpoint.ifPresent(
        path -> endpoints.add(new NamedEndpoint("quarkus.mcp.server.http.root-path", path, true)));
    memoryEndpoint.ifPresent(
        path ->
            endpoints.add(
                new NamedEndpoint(McpEndpointConfigSourceFactory.MEMORY_ROOT_PATH, path, true)));
    configured.forEach(
        (framework, path) ->
            endpoints.add(
                new NamedEndpoint(
                    framework.rootPathProperty(), path, enabled.contains(framework))));

    for (int i = 0; i < endpoints.size(); i++) {
      NamedEndpoint first = endpoints.get(i);
      for (int j = i + 1; j < endpoints.size(); j++) {
        NamedEndpoint second = endpoints.get(j);
        if (first.path().equals(second.path())) {
          throw new IllegalArgumentException(
              second.property()
                  + " must differ from "
                  + first.property()
                  + " (both resolve to "
                  + first.path()
                  + ")");
        }
      }
    }

    for (var entry : configured.entrySet()) {
      MemoryFramework framework = entry.getKey();
      if (enabled.contains(framework)) {
        continue;
      }
      String disabledPath = entry.getValue();
      if (disabledPath.equals("/")) {
        throw new IllegalArgumentException(
            framework.rootPathProperty()
                + " must not resolve to '/' while "
                + framework.id()
                + " is not listed in "
                + FRAMEWORKS);
      }
      for (NamedEndpoint candidate : endpoints) {
        if (candidate.isEnabled() && isAtOrBelow(candidate.path(), disabledPath)) {
          throw new IllegalArgumentException(
              framework.rootPathProperty()
                  + " ("
                  + disabledPath
                  + ") must not contain enabled endpoint "
                  + candidate.property()
                  + " ("
                  + candidate.path()
                  + ") while "
                  + framework.id()
                  + " is not listed in "
                  + FRAMEWORKS);
        }
      }
    }
  }

  private static Map<MemoryFramework, String> configuredFrameworkEndpoints(Config config) {
    var endpoints = new EnumMap<MemoryFramework, String>(MemoryFramework.class);
    for (MemoryFramework framework : MemoryFramework.values()) {
      config
          .getOptionalValue(framework.endpointPathProperty(), String.class)
          .ifPresent(path -> endpoints.put(framework, path));
    }
    return endpoints;
  }

  private static EnumSet<MemoryFramework> enabledFrameworks(
      List<String> ids, Map<MemoryFramework, String> configured) {
    var enabled = EnumSet.noneOf(MemoryFramework.class);
    // Check every name before any root path: a typo is the likelier mistake.
    for (String id : ids) {
      enabled.add(
          MemoryFramework.fromId(id)
              .orElseThrow(
                  () ->
                      new IllegalArgumentException(
                          "Unknown framework '"
                              + id
                              + "' in "
                              + FRAMEWORKS
                              + ". Valid ids: "
                              + Arrays.stream(MemoryFramework.values())
                                  .map(MemoryFramework::id)
                                  .collect(Collectors.joining(", ")))));
    }
    for (MemoryFramework framework : enabled) {
      if (!configured.containsKey(framework)) {
        throw new IllegalArgumentException(
            FRAMEWORKS
                + " lists "
                + framework.id()
                + ", but "
                + framework.rootPathProperty()
                + " is not set");
      }
    }
    return enabled;
  }
}
