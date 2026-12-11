package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.supermemory;

import io.quarkiverse.mcp.server.McpServer;
import io.quarkiverse.mcp.server.Tool;
import io.quarkiverse.mcp.server.ToolArg;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Uni;
import jakarta.inject.Inject;
import java.util.List;

/**
 * Supermemory-compatible memory tools, served by the {@code supermemory} MCP server at {@code
 * /v1/mcp/common/supermemory} when {@code stargate.jsonapi.mcp.common.frameworks} lists {@code
 * supermemory}. Tool and argument names follow Supermemory's MCP server, so an agent written for
 * Supermemory can use this endpoint. Each tool passes its arguments one-to-one to {@link
 * SupermemoryAdapter}, which applies the defaults, validates the arguments and runs the commands.
 *
 * <p>Every argument these tools take is declared, because undeclared arguments are dropped before
 * the tool sees them.
 */
@McpServer("supermemory")
public class SupermemoryTools {
  private static final String NAMESPACE =
      "Container that holds the memories, at most 128 characters. Defaults to \"default\".";
  private static final String CONTAINER_TAG =
      "Older name for namespace. When both are given they must be equal.";

  @Inject SupermemoryAdapter adapter;

  @Tool(
      name = "add_memory",
      description =
          "Supermemory-compatible. Saves one fact, preference or decision as a new memory in a"
              + " container, stored in this database. It never changes or deletes existing"
              + " memories, and the memory can be searched as soon as the call returns. Returns"
              + " the memory id. To remove outdated information, use forget_memory.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = false,
              destructiveHint = false,
              idempotentHint = false,
              openWorldHint = false))
  public Uni<ToolResponse> addMemory(
      @ToolArg(description = "The text to remember, at most 200,000 characters") String content,
      @ToolArg(description = NAMESPACE, required = false) String namespace,
      @ToolArg(name = "containerTag", description = CONTAINER_TAG, required = false)
          String containerTag) {
    return adapter.add(content, namespace, containerTag);
  }

  @Tool(
      name = "search_memory",
      description =
          "Supermemory-compatible. Finds the memories in one container closest in meaning to a"
              + " query, at most 10, most similar first. Each result carries the memory id that"
              + " forget_memory takes. passages is always empty, because this endpoint stores"
              + " memories, not documents.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = true,
              destructiveHint = false,
              idempotentHint = true,
              openWorldHint = false))
  public Uni<ToolResponse> searchMemory(
      @ToolArg(description = "Text describing what to look for, at most 1,000 characters")
          String query,
      @ToolArg(
              name = "includeStructuredPassages",
              description =
                  "Accepted for compatibility. It changes nothing: passages is always empty here.",
              required = false)
          Boolean includeStructuredPassages,
      @ToolArg(description = NAMESPACE, required = false) String namespace,
      @ToolArg(name = "containerTag", description = CONTAINER_TAG, required = false)
          String containerTag) {
    return adapter.search(query, includeStructuredPassages, namespace, containerTag);
  }

  @Tool(
      name = "list_memories",
      description =
          "Supermemory-compatible. Lists the memories in one container, newest first, one page"
              + " at a time, with their ids. Use search_memory instead to find memories by"
              + " meaning.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = true,
              destructiveHint = false,
              idempotentHint = true,
              openWorldHint = false))
  public Uni<ToolResponse> listMemories(
      @ToolArg(description = "Page number, starting at 1. Defaults to 1.", required = false)
          Integer page,
      @ToolArg(description = "Memories per page, 1 to 50. Defaults to 10.", required = false)
          Integer limit,
      @ToolArg(description = NAMESPACE, required = false) String namespace,
      @ToolArg(name = "containerTag", description = CONTAINER_TAG, required = false)
          String containerTag) {
    return adapter.list(page, limit, namespace, containerTag);
  }

  @Tool(
      name = "forget_memory",
      description =
          "Supermemory-compatible. Permanently deletes memories from one container. Pass ids"
              + " from search_memory or list_memories in the same container. Without ids, pass"
              + " content: the closest memory whose text equals it, ignoring surrounding"
              + " whitespace, is deleted; when none matches, nothing is deleted and the closest"
              + " memories come back as candidates.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = false,
              destructiveHint = true,
              idempotentHint = false,
              openWorldHint = false))
  public Uni<ToolResponse> forgetMemory(
      @ToolArg(
              description = "Ids of the memories to forget, 1 to 100, from search or list results",
              required = false)
          List<String> ids,
      @ToolArg(
              description =
                  "Text of the memory to forget, at most 200,000 characters. Used only when ids"
                      + " is not given.",
              required = false)
          String content,
      @ToolArg(description = NAMESPACE, required = false) String namespace,
      @ToolArg(name = "containerTag", description = CONTAINER_TAG, required = false)
          String containerTag) {
    return adapter.forget(ids, content, namespace, containerTag);
  }
}
