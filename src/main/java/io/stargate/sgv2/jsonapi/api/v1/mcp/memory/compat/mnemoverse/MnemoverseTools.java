package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mnemoverse;

import io.quarkiverse.mcp.server.McpServer;
import io.quarkiverse.mcp.server.Tool;
import io.quarkiverse.mcp.server.ToolArg;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Uni;
import jakarta.inject.Inject;
import java.util.List;

/**
 * Mnemoverse-compatible memory tools, served by the {@code mnemoverse} MCP server at {@code
 * /v1/mcp/common/mnemoverse} when {@code stargate.jsonapi.mcp.common.frameworks} lists {@code
 * mnemoverse}. Tool and argument names follow Mnemoverse's MCP server, so an agent written for
 * Mnemoverse can use this endpoint. Each tool passes its arguments one-to-one to {@link
 * MnemoverseAdapter}, which applies the defaults, validates the arguments and runs the commands.
 *
 * <p>Every argument these tools take is declared, including the ones this endpoint does not
 * support, because the server refuses a call with an undeclared argument.
 */
@McpServer("mnemoverse")
public class MnemoverseTools {
  private static final String SINCE =
      "ISO-8601 date and time. Memories created before it are left out. Without an offset or"
          + " zone it is read as UTC.";
  private static final String UNTIL =
      "ISO-8601 date and time. Memories created after it are left out. Without an offset or zone"
          + " it is read as UTC.";
  private static final String EXCLUDE_AUTHOR =
      "Accepted for compatibility but not supported: this endpoint does not record who wrote a"
          + " memory. Leave it out.";
  private static final String CONCEPT_FILTER =
      "Accepted for compatibility but not supported: filtering by concept is not supported on this"
          + " endpoint. Leave it out.";

  @Inject MnemoverseAdapter adapter;

  @Tool(
      name = "memory_write",
      description =
          "Mnemoverse-compatible. Saves one memory in a domain of this database and returns its"
              + " memory_id. Phrase the content so a reader with no other context understands"
              + " it. When the new memory replaces older ones, list their ids in supersedes:"
              + " they stay stored, but memory_read leaves them out unless include_history is"
              + " true. Every write is saved; near-copies are not refused.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = false,
              destructiveHint = false,
              idempotentHint = false,
              openWorldHint = false))
  public Uni<ToolResponse> memoryWrite(
      @ToolArg(description = "Text of the memory, 1 to 10,000 characters") String content,
      @ToolArg(
              description =
                  "Up to 256 non-blank keywords (at most 200 characters each) saved with the"
                      + " memory and returned on reads. Search does not filter by them yet.",
              required = false)
          List<String> concepts,
      @ToolArg(
              description =
                  "Domain to save the memory in, at most 100 characters and matched exactly."
                      + " Defaults to \"general\".",
              required = false)
          String domain,
      @ToolArg(
              description =
                  "Ids of 1 to 32 memories that this one replaces, as memory_read or"
                      + " memory_list_recent return them. The ids may be in any domain. Each is"
                      + " marked with the new id. Ids that match no memory or could not be marked"
                      + " are named in reason; the new memory is stored either way.",
              required = false)
          List<String> supersedes,
      @ToolArg(
              name = "occurred_at",
              description =
                  "Accepted for compatibility but not supported: this endpoint records creation"
                      + " time only, not separate event times. Leave it out.",
              required = false)
          String occurredAt) {
    return adapter.write(content, concepts, domain, supersedes, occurredAt);
  }

  @Tool(
      name = "memory_read",
      description =
          "Mnemoverse-compatible. Finds the memories closest in meaning to a query, in one domain"
              + " or in all of them, most similar first, with their ids. With order_by"
              + " \"recency\" the same matches come back newest first. Memories replaced through"
              + " supersedes are left out unless include_history is true. Results carry no"
              + " score.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = true,
              destructiveHint = false,
              idempotentHint = true,
              openWorldHint = false))
  public Uni<ToolResponse> memoryRead(
      @ToolArg(description = "Text describing what to look for, at most 5,000 characters")
          String query,
      @ToolArg(
              name = "top_k",
              description = "How many memories to return, 1 to 100. Defaults to 5.",
              required = false)
          Integer topK,
      @ToolArg(
              description =
                  "Domain to search, matched exactly. Leave it out to search every domain.",
              required = false)
          String domain,
      @ToolArg(description = CONCEPT_FILTER, required = false) String concept,
      @ToolArg(
              name = "order_by",
              description =
                  "\"relevance\", the default, puts the most similar first; \"recency\" puts the"
                      + " same matches newest first.",
              required = false)
          String orderBy,
      @ToolArg(description = SINCE, required = false) String since,
      @ToolArg(description = UNTIL, required = false) String until,
      @ToolArg(
              name = "include_history",
              description =
                  "When true, memories replaced through supersedes come back too, and their"
                      + " superseded_by holds the id of the replacement. Defaults to false.",
              required = false)
          Boolean includeHistory,
      @ToolArg(
              description =
                  "Accepted for compatibility. Only 0, the default, is supported: results are"
                      + " not reordered for variety.",
              required = false)
          Double diversity,
      @ToolArg(name = "exclude_author", description = EXCLUDE_AUTHOR, required = false)
          String excludeAuthor) {
    return adapter.read(
        query,
        topK,
        domain,
        concept,
        orderBy,
        since,
        until,
        includeHistory,
        diversity,
        excludeAuthor);
  }

  @Tool(
      name = "memory_list_recent",
      description =
          "Mnemoverse-compatible. Pages through memories from newest to oldest, in one domain or"
              + " in all of them, with no query. To get the next page, pass the next_cursor of"
              + " this page as cursor, with the same domain; next_cursor is null on the last"
              + " page. Across all domains the list is sorted in memory, so it fails when more"
              + " than 10,000 memories match.",
      annotations =
          @Tool.Annotations(
              readOnlyHint = true,
              destructiveHint = false,
              idempotentHint = true,
              openWorldHint = false))
  public Uni<ToolResponse> memoryListRecent(
      @ToolArg(
              description = "Domain to list, matched exactly. Leave it out to list every domain.",
              required = false)
          String domain,
      @ToolArg(description = CONCEPT_FILTER, required = false) String concept,
      @ToolArg(description = SINCE, required = false) String since,
      @ToolArg(description = UNTIL, required = false) String until,
      @ToolArg(
              name = "time_basis",
              description =
                  "Accepted for compatibility. Only \"added\", the default, is supported;"
                      + " \"event\" is not supported because separate event times are not"
                      + " recorded.",
              required = false)
          String timeBasis,
      @ToolArg(description = "Page size, 1 to 100. Defaults to 20.", required = false)
          Integer limit,
      @ToolArg(
              description =
                  "The next_cursor of the previous page, to continue with older memories. Pass"
                      + " the same domain, or none, as that page did.",
              required = false)
          String cursor,
      @ToolArg(name = "exclude_author", description = EXCLUDE_AUTHOR, required = false)
          String excludeAuthor) {
    return adapter.listRecent(
        domain, concept, since, until, timeBasis, limit, cursor, excludeAuthor);
  }
}
