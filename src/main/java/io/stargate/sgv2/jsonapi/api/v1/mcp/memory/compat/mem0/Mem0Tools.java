package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0;

import com.fasterxml.jackson.databind.JsonNode;
import io.quarkiverse.mcp.server.McpServer;
import io.quarkiverse.mcp.server.Tool;
import io.quarkiverse.mcp.server.ToolArg;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0.Mem0Adapter.Ids;
import jakarta.inject.Inject;
import java.util.List;

/**
 * Mem0-compatible memory tools, served by the {@code mem0} MCP server at {@code
 * /v1/mcp/common/mem0} when {@code stargate.jsonapi.mcp.common.frameworks} lists {@code mem0}. Tool
 * and argument names follow Mem0's MCP server, so an agent written for Mem0 can use this endpoint.
 * Each tool passes its arguments one-to-one to {@link Mem0Adapter}, which applies the defaults,
 * validates the arguments and runs the commands.
 *
 * <p>Every argument these tools take is declared, including the ones this endpoint does not
 * support, because the server refuses a call with an undeclared argument.
 */
@McpServer("mem0")
public class Mem0Tools {
  private static final String FILTERS =
      "Which memories to read, as an object. Supported keys: user_id, agent_id, app_id and run_id"
          + " (a value, or {\"in\": [values]}), created_at and updated_at (with gte, gt, lte or"
          + " lt), and metadata (exact values). Keys in one object must all match; \"AND\" and"
          + " \"OR\" take lists of such objects, one level deep. Any branch without user_id,"
          + " agent_id or run_id defaults to user_id \"mem0-mcp\". To read two scopes at once, use"
          + " OR, for example {\"OR\":[{\"user_id\":\"alice\"},{\"agent_id\":\"planner\"}]}";
  private static final String READ_USER =
      "Reads only memories of this user. It is ANDed into filters.";
  private static final String READ_AGENT =
      "Reads only memories of this agent. It is ANDed into filters.";
  private static final String READ_APP =
      "Reads only memories of this app. It is ANDed into filters; without user_id, agent_id or"
          + " run_id the read defaults to user_id \"mem0-mcp\".";
  private static final String READ_RUN =
      "Reads only memories of this run. It is ANDed into filters.";
  private static final String GRAPH =
      "Accepted for compatibility. This endpoint has no graph memory, so only false, the default,"
          + " is supported.";
  private static final String MEMORY_ID =
      "Id of the memory, as add_memory, search_memories or get_memories returned it.";

  @Inject Mem0Adapter adapter;

  @Tool(
      name = "add_memory",
      description =
          "Mem0-compatible. Stores memories in this database exactly as given and returns their"
              + " ids: text becomes one memory, and each turn in messages but system turns"
              + " becomes another. Nothing is extracted or rewritten. Scope memories with"
              + " user_id, agent_id, app_id or run_id; with none of user_id, agent_id or run_id,"
              + " they belong to the user \"mem0-mcp\".",
      annotations =
          @Tool.Annotations(
              readOnlyHint = false,
              destructiveHint = false,
              idempotentHint = false,
              openWorldHint = false))
  public Uni<ToolResponse> addMemory(
      @ToolArg(
              description =
                  "Text stored as one memory with role \"user\", at most 10,000 characters."
                      + " Give text, messages, or both.",
              required = false)
          String text,
      @ToolArg(
              description =
                  "Conversation turns, at most 100, each an object with role, content (at most"
                      + " 10,000 characters) and an optional name. Every turn but system turns is"
                      + " stored as its own memory, after text, with its role and name (as"
                      + " actor_id) added to its metadata.",
              required = false)
          List<JsonNode> messages,
      @ToolArg(name = "user_id", description = "User the memories belong to.", required = false)
          String userId,
      @ToolArg(name = "agent_id", description = "Agent the memories belong to.", required = false)
          String agentId,
      @ToolArg(
              name = "app_id",
              description =
                  "App the memories belong to. It does not scope memories on its own, so with"
                      + " only app_id they also belong to the user \"mem0-mcp\".",
              required = false)
          String appId,
      @ToolArg(name = "run_id", description = "Run the memories belong to.", required = false)
          String runId,
      @ToolArg(
              description =
                  "Object stored with every memory of this call and returned with it. Values"
                      + " keep their JSON types and can be matched in filters.",
              required = false)
          JsonNode metadata,
      @ToolArg(
              description =
                  "Accepted for compatibility. Memories are always stored as given, whatever the"
                      + " value; nothing is extracted.",
              required = false)
          Boolean infer,
      @ToolArg(name = "enable_graph", description = GRAPH, required = false) Boolean enableGraph) {
    return adapter.add(
        text, messages, new Ids(userId, agentId, appId, runId), metadata, infer, enableGraph);
  }

  @Tool(
      name = "search_memories",
      description =
          "Mem0-compatible. Finds the memories closest in meaning to a query, most similar"
              + " first, within the scopes set by filters and the id arguments. Results carry no"
              + " score.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = true,
              destructiveHint = false,
              idempotentHint = true,
              openWorldHint = false))
  public Uni<ToolResponse> searchMemories(
      @ToolArg(description = "Text saying what to look for, at most 10,000 characters.")
          String query,
      @ToolArg(description = FILTERS, required = false) JsonNode filters,
      @ToolArg(name = "user_id", description = READ_USER, required = false) String userId,
      @ToolArg(name = "agent_id", description = READ_AGENT, required = false) String agentId,
      @ToolArg(name = "app_id", description = READ_APP, required = false) String appId,
      @ToolArg(name = "run_id", description = READ_RUN, required = false) String runId,
      @ToolArg(
              name = "top_k",
              description = "How many memories to return, 1 to 100. Defaults to 10.",
              required = false)
          Integer topK,
      @ToolArg(
              description = "Another name for top_k. When both are given they must be equal.",
              required = false)
          Integer limit,
      @ToolArg(
              description =
                  "Accepted for compatibility. Results carry no score, so no cutoff applies:"
                      + " only 0 and 0.1, Mem0's default, are accepted.",
              required = false)
          Double threshold,
      @ToolArg(name = "enable_graph", description = GRAPH, required = false) Boolean enableGraph) {
    return adapter.search(
        query,
        filters,
        new Ids(userId, agentId, appId, runId),
        topK,
        limit,
        threshold,
        enableGraph);
  }

  @Tool(
      name = "get_memories",
      description =
          "Mem0-compatible. Lists the memories in the scopes set by filters and the id"
              + " arguments, newest first, one page at a time, with the number that match (up to"
              + " 10,000) and the next and previous page numbers. The list is sorted in memory,"
              + " so it fails when more than 10,000 memories match.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = true,
              destructiveHint = false,
              idempotentHint = true,
              openWorldHint = false))
  public Uni<ToolResponse> getMemories(
      @ToolArg(description = FILTERS, required = false) JsonNode filters,
      @ToolArg(name = "user_id", description = READ_USER, required = false) String userId,
      @ToolArg(name = "agent_id", description = READ_AGENT, required = false) String agentId,
      @ToolArg(name = "app_id", description = READ_APP, required = false) String appId,
      @ToolArg(name = "run_id", description = READ_RUN, required = false) String runId,
      @ToolArg(description = "Page to return, counting from 1. Defaults to 1.", required = false)
          Integer page,
      @ToolArg(
              name = "page_size",
              description = "Memories on a page, 1 to 100. Defaults to 10.",
              required = false)
          Integer pageSize,
      @ToolArg(
              name = "top_k",
              description = "Returns at most this many memories of the page, 1 to 100.",
              required = false)
          Integer topK,
      @ToolArg(name = "enable_graph", description = GRAPH, required = false) Boolean enableGraph) {
    return adapter.list(
        filters, new Ids(userId, agentId, appId, runId), page, pageSize, topK, enableGraph);
  }

  @Tool(
      name = "get_memory",
      description = "Mem0-compatible. Returns one memory, with its scopes and metadata, by its id.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = true,
              destructiveHint = false,
              idempotentHint = true,
              openWorldHint = false))
  public Uni<ToolResponse> getMemory(
      @ToolArg(name = "memory_id", description = MEMORY_ID) String memoryId) {
    return adapter.get(memoryId);
  }

  @Tool(
      name = "update_memory",
      description =
          "Mem0-compatible. Changes the text of a memory, its metadata, or both, and returns the"
              + " memory. New text is embedded again; new metadata replaces what was stored. The"
              + " ids that scope the memory stay as they were.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = false,
              destructiveHint = true,
              idempotentHint = true,
              openWorldHint = false))
  public Uni<ToolResponse> updateMemory(
      @ToolArg(name = "memory_id", description = MEMORY_ID) String memoryId,
      @ToolArg(description = "New text of the memory, at most 10,000 characters.", required = false)
          String text,
      @ToolArg(
              description =
                  "Another name for text, at most 10,000 characters. When both are given they must"
                      + " be equal.",
              required = false)
          String data,
      @ToolArg(
              description =
                  "New metadata object. It replaces all the stored metadata; an empty object"
                      + " removes it.",
              required = false)
          JsonNode metadata) {
    return adapter.update(memoryId, text, data, metadata);
  }

  @Tool(
      name = "delete_memory",
      description = "Mem0-compatible. Deletes the memory with this id. This cannot be undone.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = false,
              destructiveHint = true,
              idempotentHint = true,
              openWorldHint = false))
  public Uni<ToolResponse> deleteMemory(
      @ToolArg(name = "memory_id", description = MEMORY_ID) String memoryId) {
    return adapter.delete(memoryId);
  }

  @Tool(
      name = "delete_all_memories",
      description =
          "Mem0-compatible. Deletes every memory that has all the given ids; at least one of"
              + " user_id, agent_id, app_id or run_id is needed. One call deletes up to 10,000"
              + " memories. When more match, it returns an error after deleting those, and"
              + " calling again deletes more. This cannot be undone.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = false,
              destructiveHint = true,
              idempotentHint = true,
              openWorldHint = false))
  public Uni<ToolResponse> deleteAllMemories(
      @ToolArg(
              name = "user_id",
              description = "Deletes only memories of this user.",
              required = false)
          String userId,
      @ToolArg(
              name = "agent_id",
              description = "Deletes only memories of this agent.",
              required = false)
          String agentId,
      @ToolArg(
              name = "app_id",
              description = "Deletes only memories of this app.",
              required = false)
          String appId,
      @ToolArg(
              name = "run_id",
              description = "Deletes only memories of this run.",
              required = false)
          String runId) {
    return adapter.deleteAll(new Ids(userId, agentId, appId, runId));
  }
}
