package io.stargate.sgv2.jsonapi.api.v1.mcp;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.quarkiverse.mcp.server.GlobalGuardrail;
import io.quarkiverse.mcp.server.ToolCallException;
import io.quarkiverse.mcp.server.ToolInputGuardrail;
import io.quarkiverse.mcp.server.ToolManager.ToolArgument;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.tracing.RequestTracing;
import io.stargate.sgv2.jsonapi.exception.APIException;
import io.stargate.sgv2.jsonapi.exception.RequestException;
import io.stargate.sgv2.jsonapi.exception.mappers.FrameworkExceptionMapper;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Rejects tool arguments that HTTP would reject while reading the command body.
 *
 * <p>The MCP server ignores argument names it does not know, so a misspelled {@code filter} would
 * run {@code deleteMany} with no filter. It also drops the reason an argument failed to convert.
 */
@GlobalGuardrail
@Singleton
public class McpArgumentGuardrail implements ToolInputGuardrail {
  private final ObjectMapper objectMapper;
  private final McpResource mcpResource;

  @Inject
  public McpArgumentGuardrail(ObjectMapper objectMapper, McpResource mcpResource) {
    this.objectMapper = objectMapper;
    this.mcpResource = mcpResource;
  }

  @Override
  public void apply(ToolInputContext context) {
    // Enforce OAuth scope before inspecting arguments so unauthorized tokens receive 403
    // insufficient_scope rather than argument schema errors.
    mcpResource.requireOAuthScopeForTool(context.getTool().name());
    var known =
        context.getTool().arguments().stream()
            .collect(Collectors.toMap(ToolArgument::name, ToolArgument::type));
    var arguments = context.getArguments();
    var converted = new JsonObject();

    for (var argument : arguments.getMap().entrySet()) {
      var name = argument.getKey();
      if (!known.containsKey(name)) {
        // HTTP accepts empty options on every command, see NoOptionsCommand
        if ("options".equals(name) && isEmpty(argument.getValue())) {
          continue;
        }
        throw toolError(
            RequestException.Code.COMMAND_FIELD_UNKNOWN.get(
                Map.of(
                    "field",
                    name,
                    "message",
                    "not one of known fields (%s)"
                        .formatted(
                            known.keySet().stream()
                                .sorted()
                                .map("'%s'"::formatted)
                                .collect(Collectors.joining(", "))))));
      }
      try {
        // The server skips its own conversion when the value already has the declared type
        converted.put(
            name,
            objectMapper.convertValue(
                argument.getValue(), objectMapper.constructType(known.get(name))));
      } catch (IllegalArgumentException | APIException e) {
        throw toolError(rootCause(e));
      }
    }
    context.setArguments(converted);
  }

  private static boolean isEmpty(Object value) {
    return value == null || (value instanceof Map<?, ?> map && map.isEmpty());
  }

  /** Jackson wraps the API errors our deserializers throw, HTTP unwraps them the same way. */
  private static Throwable rootCause(Throwable failure) {
    while (failure.getCause() != null) {
      failure = failure.getCause();
    }
    return failure;
  }

  /** A guardrail can only fail a call with text, so the text is the usual errors JSON. */
  private static ToolCallException toolError(Throwable failure) {
    var result =
        CommandResult.statusOnlyBuilder(RequestTracing.NO_OP)
            .addThrowable(FrameworkExceptionMapper.translateThrowable(failure))
            .build();
    return new ToolCallException(Json.encode(Map.of("errors", result.errors())));
  }
}
