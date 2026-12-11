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
  private final Map<MemoryFramework, String> disabledEndpoints;

  /** Reads the normalized endpoint paths that {@link McpEndpointConfigSourceFactory} derives. */
  @Inject
  public McpMemoryEndpoints(Config config, McpCommonConfig commonConfig) {
    this(
        config.getOptionalValue(McpEndpointConfigSourceFactory.MEMORY_ENDPOINT_PATH, String.class),
        configuredFrameworkEndpoints(config),
        commonConfig.frameworks().orElse(List.of()));
  }

  /**
   * @param memoryEndpoint the normalized memory endpoint path, when the memory server is configured
   * @param frameworkEndpoints the normalized endpoint path of each framework whose root path is set
   * @param frameworks the ids of the frameworks to turn on
   * @throws IllegalArgumentException when an id is unknown or names a framework with no root path
   */
  public McpMemoryEndpoints(
      Optional<String> memoryEndpoint,
      Map<MemoryFramework, String> frameworkEndpoints,
      List<String> frameworks) {
    var configured = new EnumMap<MemoryFramework, String>(MemoryFramework.class);
    configured.putAll(frameworkEndpoints);
    var enabled = enabledFrameworks(frameworks, configured);

    var enabledPaths = new ArrayList<TransportPaths>();
    memoryEndpoint.map(McpEndpointConfigSourceFactory::transportPaths).ifPresent(enabledPaths::add);
    var disabled = new EnumMap<MemoryFramework, String>(MemoryFramework.class);
    configured.forEach(
        (framework, path) -> {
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
   * The configured framework that is not turned on and whose endpoint is this path or contains it,
   * if any. Every path below the endpoint counts, not only the transport routes, because the
   * authentication policy covers {@code messages/*} at any depth and would otherwise answer 401.
   */
  public Optional<MemoryFramework> disabledFrameworkFor(String normalizedPath) {
    if (normalizedPath == null) {
      return Optional.empty();
    }
    return disabledEndpoints.entrySet().stream()
        .filter(
            entry ->
                normalizedPath.equals(entry.getValue())
                    || normalizedPath.startsWith(entry.getValue() + "/"))
        .map(Map.Entry::getKey)
        .findFirst();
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
