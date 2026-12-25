package io.stargate.sgv2.jsonapi.api.v1.mcp;

import io.quarkus.vertx.http.runtime.filters.Filters;
import io.stargate.sgv2.jsonapi.api.model.command.Command;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.request.RequestContext;
import io.vertx.ext.web.RoutingContext;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/** Records MCP outcomes using server-generated identifiers and fixed categories only. */
@ApplicationScoped
public class McpRequestLogging {
  static final String REQUEST_ID = "mcpRequestId";
  private static final Logger LOGGER = LoggerFactory.getLogger(McpRequestLogging.class);
  private static final Set<String> METHODS = Set.of("server/discover", "tools/list", "tools/call");

  private final String endpointPath;
  private final Optional<String> memoryEndpointPath;

  @Inject
  public McpRequestLogging(
      @ConfigProperty(name = McpEndpointConfigSourceFactory.ENDPOINT_PATH) String endpointPath,
      @ConfigProperty(name = McpEndpointConfigSourceFactory.MEMORY_ENDPOINT_PATH)
          Optional<String> memoryEndpointPath) {
    this.endpointPath = Objects.requireNonNull(endpointPath, "endpointPath");
    this.memoryEndpointPath = Objects.requireNonNull(memoryEndpointPath, "memoryEndpointPath");
  }

  void register(@Observes Filters filters) {
    // Run before authentication and MCP parsing, so failures there are protected too.
    filters.register(this::handle, Integer.MAX_VALUE);
  }

  void handle(RoutingContext context) {
    String path = context.normalizedPath();
    if (!isUnder(path, endpointPath)
        && !memoryEndpointPath.map(m -> isUnder(path, m)).orElse(false)) {
      context.next();
      return;
    }
    String requestId = RequestContext.getOrCreateRequestId(context);
    String header = context.request().getHeader("Mcp-Method");
    String method = header != null && METHODS.contains(header) ? header : "other";
    MDC.put(REQUEST_ID, requestId);
    context.addEndHandler(
        ignored -> {
          LOGGER.info(
              "MCP request completed requestId={} method={} status={}",
              requestId,
              method,
              context.response().getStatusCode());
          MDC.remove(REQUEST_ID);
        });
    context.next();
  }

  private static boolean isUnder(String path, String root) {
    return root.equals("/") || path.equals(root) || path.startsWith(root + "/");
  }

  static void activate(RoutingContext context) {
    // The framework runs tools in a new duplicated Vert.x context, without the HTTP MDC.
    // RoutingContext data survives that boundary and the ID never comes from client input.
    MDC.put(REQUEST_ID, RequestContext.getOrCreateRequestId(context));
  }

  static void commandCompleted(Command command, CommandResult result) {
    if (LOGGER.isInfoEnabled()) {
      LOGGER.info(
          "MCP command completed requestId={} command={} isError={}",
          MDC.get(REQUEST_ID),
          command.commandName().getApiName(),
          result.errors() != null && !result.errors().isEmpty());
    }
  }

  static void setupFailed() {
    if (LOGGER.isWarnEnabled()) {
      LOGGER.warn("MCP setup failed requestId={} category=unexpected", MDC.get(REQUEST_ID));
    }
  }

  static void commandFailed(Command command) {
    if (LOGGER.isWarnEnabled()) {
      LOGGER.warn(
          "MCP command failed requestId={} command={}",
          MDC.get(REQUEST_ID),
          command.commandName().getApiName());
    }
  }
}
