package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import com.fasterxml.jackson.databind.JsonNode;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.ResponseData;
import io.stargate.sgv2.jsonapi.exception.ServerException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Reads a memory table page by page. One table read returns one database page and, when there are
 * more rows, a {@code nextPageState}. {@link #forEach} reads the pages in order without nesting one
 * {@link Uni} per page, so a long read does not grow the call stack, and it hands each page to the
 * caller as it arrives, so the caller keeps only the rows it needs.
 */
public final class TablePages {
  private TablePages() {}

  /**
   * Reads pages in order. {@code readPage} reads the page at the given page state, which is null
   * for the first page. {@code onPage} receives each page's rows and returns whether to read the
   * next page. Reading stops when {@code onPage} returns false, when there is no next page, or when
   * the table is missing on the first page (an empty read). A missing table on a later page or a
   * repeating paging state ends the read with an error instead of silently returning truncated
   * results.
   *
   * @return the failure that ended the reading, or empty when it ended normally
   */
  public static Uni<Optional<ToolResponse>> forEach(
      Function<String, Uni<MemoryOutcome<Optional<CommandResult>>>> readPage,
      Predicate<List<JsonNode>> onPage) {
    return Uni.createFrom()
        .deferred(
            () -> {
              Cursor cursor = new Cursor();
              return Multi.createBy()
                  .repeating()
                  .uni(
                      () -> cursor,
                      c -> readPage.apply(c.pageState).map(outcome -> c.advance(outcome, onPage)))
                  .whilst(c -> !c.done)
                  .collect()
                  .last()
                  .map(ignored -> Optional.ofNullable(cursor.failure));
            });
  }

  /** The rows of a result. A find-one without a match has none. */
  public static List<JsonNode> documents(CommandResult result) {
    if (result == null) {
      return List.of();
    }
    ResponseData data = result.data();
    if (data == null) {
      return List.of();
    }
    // A findOne without a match carries a null document, which getResponseDocuments() cannot hold.
    if (data instanceof ResponseData.SingleResponseData single) {
      JsonNode doc = single.document();
      return doc == null || doc.isNull() ? List.of() : List.of(doc);
    }
    List<JsonNode> docs = new ArrayList<>();
    for (JsonNode doc : data.getResponseDocuments()) {
      if (doc != null && !doc.isNull()) {
        docs.add(doc);
      }
    }
    return docs;
  }

  /** The page state of the next page, empty on the last page. */
  public static Optional<String> nextPageState(CommandResult result) {
    return result != null && result.data() instanceof ResponseData.MultiResponseData multi
        ? Optional.ofNullable(multi.nextPageState()).filter(state -> !state.isBlank())
        : Optional.empty();
  }

  /** Error returned when a memory table disappears after the first page or chunk of a read. */
  public static ToolResponse tableUnavailableDuringRead() {
    return MemoryResults.error(
        ServerException.Code.UNEXPECTED_SERVER_ERROR.withPreformattedMessage(
            "The memory table became unavailable while reading additional pages. Retry the"
                + " request."));
  }

  /** Where the reading is: the next page state, and whether and why it stopped. */
  private static final class Cursor {
    private final Set<String> seenPageStates = new HashSet<>();
    private String pageState;
    private boolean firstPage = true;
    private boolean done;
    private ToolResponse failure;

    private Cursor advance(
        MemoryOutcome<Optional<CommandResult>> outcome, Predicate<List<JsonNode>> onPage) {
      boolean wasFirstPage = firstPage;
      firstPage = false;
      if (outcome.isFailed()) {
        failure = outcome.failure();
        done = true;
      } else if (outcome.value().isEmpty()) {
        if (!wasFirstPage) {
          failure = tableUnavailableDuringRead();
        }
        done = true;
      } else {
        CommandResult result = outcome.value().get();
        boolean more = onPage.test(documents(result));
        Optional<String> next = nextPageState(result);
        if (!more || next.isEmpty()) {
          done = true;
        } else if (!seenPageStates.add(next.get())) {
          failure =
              MemoryResults.error(
                  ServerException.Code.UNEXPECTED_SERVER_ERROR.withPreformattedMessage(
                      "Paging state did not advance while reading memories. Retry the request."));
          done = true;
        } else {
          pageState = next.get();
        }
      }
      return this;
    }
  }
}
