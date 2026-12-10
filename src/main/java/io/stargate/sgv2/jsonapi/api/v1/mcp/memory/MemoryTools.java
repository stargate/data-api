package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import io.quarkiverse.mcp.server.McpServer;
import io.quarkiverse.mcp.server.Tool;
import io.quarkiverse.mcp.server.ToolArg;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Uni;
import jakarta.inject.Inject;
import java.util.Map;

/**
 * MCP tools for agent long-term memory, served by the {@code memory} MCP server at {@code
 * /v1/mcp/memory}. Each tool passes its arguments one-to-one to {@link MemoryService}, which
 * applies the defaults, validates the arguments and runs the commands.
 */
@McpServer("memory")
public class MemoryTools {
  private static final int DEFAULT_TOP_K = 5;
  private static final int DEFAULT_LIMIT = 20;

  @Inject MemoryService memoryService;

  @Tool(
      name = "store_memory",
      description =
          "Saves a new long-term memory. Call it when you learn a durable fact, preference or"
              + " decision worth remembering across conversations. Search first so you do not"
              + " store duplicates. Keep each memory short and self-contained, under about 300"
              + " words. Returns the memory_id.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = false,
              destructiveHint = false,
              idempotentHint = false,
              openWorldHint = false))
  public Uni<ToolResponse> storeMemory(
      @ToolArg(description = "The text of the memory: one short, self-contained fact")
          String content,
      @ToolArg(
              description = "Label that groups related memories. Defaults to \"default\".",
              required = false)
          String namespace,
      @ToolArg(
              description = "Optional string key-value pairs to attach, usable as a search filter",
              required = false)
          Map<String, String> metadata,
      @ToolArg(
              description = "Keyspace holding the memories. Defaults to \"default_keyspace\".",
              required = false)
          String keyspace) {
    return memoryService.store(keyspace, namespace, content, metadata);
  }

  @Tool(
      name = "search_memory",
      description =
          "Finds the stored memories most similar in meaning to a query. Call it before answering"
              + " from memory and before storing a new memory. Results are ordered from most to"
              + " least similar.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = true,
              destructiveHint = false,
              idempotentHint = true,
              openWorldHint = false))
  public Uni<ToolResponse> searchMemory(
      @ToolArg(description = "Text describing what to look for") String query,
      @ToolArg(
              description = "Label that groups related memories. Defaults to \"default\".",
              required = false)
          String namespace,
      @ToolArg(
              name = "top_k",
              description = "Maximum number of memories to return, 1 to 50. Defaults to 5.",
              required = false)
          Integer topK,
      @ToolArg(
              description =
                  "Optional string key-value pairs; only memories whose metadata contains every"
                      + " entry are returned",
              required = false)
          Map<String, String> metadata,
      @ToolArg(
              description = "Keyspace holding the memories. Defaults to \"default_keyspace\".",
              required = false)
          String keyspace) {
    return memoryService.search(
        keyspace, namespace, query, topK == null ? DEFAULT_TOP_K : topK, metadata);
  }

  @Tool(
      name = "list_memories",
      description =
          "Lists the most recently stored memories in a namespace, newest first. Call it to browse"
              + " what is stored or to find a memory_id when you have no query.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = true,
              destructiveHint = false,
              idempotentHint = true,
              openWorldHint = false))
  public Uni<ToolResponse> listMemories(
      @ToolArg(
              description = "Label that groups related memories. Defaults to \"default\".",
              required = false)
          String namespace,
      @ToolArg(
              description = "Maximum number of memories to return, 1 to 100. Defaults to 20.",
              required = false)
          Integer limit,
      @ToolArg(
              description = "Keyspace holding the memories. Defaults to \"default_keyspace\".",
              required = false)
          String keyspace) {
    return memoryService.list(keyspace, namespace, limit == null ? DEFAULT_LIMIT : limit);
  }

  @Tool(
      name = "update_memory",
      description =
          "Changes the content, the metadata or both of an existing memory. Call it instead of"
              + " storing a near-copy when a fact has changed. Take memory_id and namespace from a"
              + " search_memory or list_memories result. Provide at least one of content and"
              + " metadata.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = false,
              destructiveHint = true,
              idempotentHint = true,
              openWorldHint = false))
  public Uni<ToolResponse> updateMemory(
      @ToolArg(name = "memory_id", description = "Id of the memory, from a search or list result")
          String memoryId,
      @ToolArg(
              description =
                  "Namespace of the memory, from the same result. Defaults to \"default\".",
              required = false)
          String namespace,
      @ToolArg(
              description = "New text for the memory. Omit to keep the current text.",
              required = false)
          String content,
      @ToolArg(
              description = "New metadata for the memory. Omit to keep the current metadata.",
              required = false)
          Map<String, String> metadata,
      @ToolArg(
              description = "Keyspace holding the memories. Defaults to \"default_keyspace\".",
              required = false)
          String keyspace) {
    return memoryService.update(keyspace, namespace, memoryId, content, metadata);
  }

  @Tool(
      name = "delete_memory",
      description =
          "Permanently deletes one memory. Call it when a memory is wrong or no longer true. Take"
              + " memory_id and namespace from a search_memory or list_memories result.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = false,
              destructiveHint = true,
              idempotentHint = true,
              openWorldHint = false))
  public Uni<ToolResponse> deleteMemory(
      @ToolArg(name = "memory_id", description = "Id of the memory, from a search or list result")
          String memoryId,
      @ToolArg(
              description =
                  "Namespace of the memory, from the same result. Defaults to \"default\".",
              required = false)
          String namespace,
      @ToolArg(
              description = "Keyspace holding the memories. Defaults to \"default_keyspace\".",
              required = false)
          String keyspace) {
    return memoryService.delete(keyspace, namespace, memoryId);
  }
}
