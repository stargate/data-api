package io.stargate.sgv2.jsonapi.api.model.command;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.quarkiverse.mcp.server.MetaKey;
import io.quarkiverse.mcp.server.TextContent;
import io.quarkiverse.mcp.server.ToolResponse;
import io.stargate.sgv2.jsonapi.api.model.command.tracing.RequestTracing;
import io.vertx.core.json.Json;
import jakarta.ws.rs.core.Response;
import java.util.*;
import org.eclipse.microprofile.openapi.annotations.enums.SchemaType;
import org.eclipse.microprofile.openapi.annotations.media.Schema;
import org.eclipse.microprofile.openapi.annotations.media.SchemaProperty;
import org.jboss.resteasy.reactive.RestResponse;

/**
 * Use the {@link CommandResultBuilder} to create a {@link CommandResult} for a command response,
 * for creation see {@link #singleDocumentBuilder} and the other factory methods.
 *
 * <p>Comments on {@link CommandResultBuilder} explain future work here.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record CommandResult(
    @Schema(
            description =
                "A response data holding documents that were returned as the result of a command.",
            nullable = true,
            oneOf = {ResponseData.MultiResponseData.class, ResponseData.SingleResponseData.class})
        ResponseData data,
    // **
    @Schema(
            description =
                "Status objects, generally describe the side effects of commands, such as the number of updated or inserted documents.",
            nullable = true,
            minProperties = 1,
            properties = {
              @SchemaProperty(
                  name = "insertedIds",
                  description = "IDs of inserted documents for an insert command.",
                  type = SchemaType.ARRAY,
                  implementation = String.class,
                  nullable = true)
            })
        @JsonInclude(JsonInclude.Include.NON_EMPTY)
        Map<CommandStatus, Object> status,
    // **
    @JsonInclude(JsonInclude.Include.NON_EMPTY) @Schema(nullable = true)
        List<CommandError> errors) {

  public CommandResult {

    // make both of these not null, so they can be mutated if needed
    // the decorators on the record fields tell Jackson to exclude when they are null or empty
    if (null == status) {
      status = new HashMap<>();
    }
    if (null == errors) {
      errors = new ArrayList<>();
    }
  }

  /**
   * Get a builder for the {@link CommandResult} for a single document response, see {@link
   * CommandResultBuilder}
   */
  public static CommandResultBuilder singleDocumentBuilder(RequestTracing requestTracing) {
    return new CommandResultBuilder(
        CommandResultBuilder.ResponseType.SINGLE_DOCUMENT, requestTracing);
  }

  /** See {@link #singleDocumentBuilder(RequestTracing)} */
  public static CommandResultBuilder multiDocumentBuilder(RequestTracing requestTracing) {
    return new CommandResultBuilder(
        CommandResultBuilder.ResponseType.MULTI_DOCUMENT, requestTracing);
  }

  /** See {@link #singleDocumentBuilder(RequestTracing)} */
  public static CommandResultBuilder statusOnlyBuilder(RequestTracing requestTracing) {
    return new CommandResultBuilder(CommandResultBuilder.ResponseType.STATUS_ONLY, requestTracing);
  }

  /**
   * Create the {@link RestResponse} based on the state of this CommandResult.
   *
   * <p>The HTTP response will be 200, unless there is a single error in the errors list with a
   * non-200 status, in which case the first of those will be used for the response status code.
   */
  public RestResponse<CommandResult> toRestResponse() {

    Optional<RestResponse<CommandResult>> maybeErrorResponse =
        errors == null
            ? Optional.empty()
            : errors().stream()
                .filter(error -> error.httpStatus() != Response.Status.OK)
                .findFirst()
                .map(
                    firstError ->
                        RestResponse.ResponseBuilder.create(firstError.httpStatus(), this).build());

    return maybeErrorResponse.orElseGet(() -> RestResponse.ok(this));
  }

  /**
   * Create a {@link ToolResponse} from this {@link CommandResult} for MCP tool responses.
   *
   * <p>Mapping rules:
   *
   * <ul>
   *   <li>{@link #data()}, {@link #status()} and {@link #errors()} → {@link
   *       ToolResponse#structuredContent()}, and the same JSON as text in {@link
   *       ToolResponse#content()}
   *   <li>{@link #errors()} → {@link ToolResponse#isError()}
   *   <li>{@link #status()} → also {@link ToolResponse#_meta()} with key {@code "status"}
   * </ul>
   *
   * @return A new {@link ToolResponse} representing this command result.
   */
  public ToolResponse toToolResponse() {

    // Clients show their model the text or the structured content, never _meta. Both hold the whole
    // result, as the MCP spec recommends, otherwise the model reads an empty reply.
    Map<String, Object> result = new LinkedHashMap<>();
    if (data instanceof ResponseData.MultiResponseData multi) {
      result.put("documents", multi.documents());
      result.put("nextPageState", multi.nextPageState());
    } else if (data instanceof ResponseData.SingleResponseData single) {
      result.put("document", single.document());
    }

    // status also stays in _meta for clients that already read it there
    Map<MetaKey, Object> meta = Map.of();
    if (status != null && !status.isEmpty()) {
      result.put("status", status);
      meta = Map.of(MetaKey.of("status"), status);
    }

    boolean hasErrors = errors != null && !errors.isEmpty();
    if (hasErrors) {
      result.put("errors", errors);
    }

    return new ToolResponse(hasErrors, List.of(new TextContent(Json.encode(result))), result, meta);
  }

  /**
   * Adds a warning to this CommandResult's status map.
   *
   * @param warning message
   */
  public void addWarning(CommandError warning) {
    List<CommandError> warnings =
        (List<CommandError>) status.computeIfAbsent(CommandStatus.WARNINGS, k -> new ArrayList<>());
    warnings.add(warning);
  }
}
