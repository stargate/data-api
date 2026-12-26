package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.quarkiverse.mcp.server.ToolResponse;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.ResponseData;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class TablePagesTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static ObjectNode doc(String id) {
    return MAPPER.createObjectNode().put("memory_id", id);
  }

  private static CommandResult page(String nextPageState, String... ids) {
    List<JsonNode> docs = new ArrayList<>();
    for (String id : ids) {
      docs.add(doc(id));
    }
    return new CommandResult(new ResponseData.MultiResponseData(docs, nextPageState), null, null);
  }

  private static String errorCode(ToolResponse failure) {
    assertThat(failure.isError()).isTrue();
    return MAPPER.valueToTree(failure.structuredContent()).at("/errors/0/errorCode").asText();
  }

  @Test
  void walksFirstMiddleAndPartialLastPagesInOrder() {
    List<String> requestedStates = new ArrayList<>();
    List<String> collected = new ArrayList<>();

    Optional<ToolResponse> failure =
        TablePages.forEach(
                state -> {
                  requestedStates.add(state);
                  CommandResult result =
                      state == null
                          ? page("p2", "a", "b")
                          : "p2".equals(state) ? page("p3", "c", "d") : page(null, "e");
                  return Uni.createFrom().item(MemoryOutcome.ok(Optional.of(result)));
                },
                rows -> {
                  rows.forEach(row -> collected.add(row.get("memory_id").asText()));
                  return true;
                })
            .await()
            .indefinitely();

    assertThat(failure).isEmpty();
    assertThat(requestedStates).containsExactly(null, "p2", "p3");
    assertThat(collected).containsExactly("a", "b", "c", "d", "e");
  }

  @Test
  void stopsOnBlankNextPageStateAndSkipsEmptyMiddlePage() {
    List<String> collected = new ArrayList<>();

    Optional<ToolResponse> failure =
        TablePages.forEach(
                state -> {
                  CommandResult result =
                      state == null
                          ? page("p2", "a")
                          : "p2".equals(state) ? page("p3") : page("   ", "b");
                  return Uni.createFrom().item(MemoryOutcome.ok(Optional.of(result)));
                },
                rows -> {
                  rows.forEach(row -> collected.add(row.get("memory_id").asText()));
                  return true;
                })
            .await()
            .indefinitely();

    assertThat(failure).isEmpty();
    assertThat(collected).containsExactly("a", "b");
  }

  @Test
  void stopsEarlyWhenCallbackReturnsFalse() {
    AtomicInteger reads = new AtomicInteger();
    List<String> collected = new ArrayList<>();

    Optional<ToolResponse> failure =
        TablePages.forEach(
                state -> {
                  reads.incrementAndGet();
                  return Uni.createFrom().item(MemoryOutcome.ok(Optional.of(page("p2", "a", "b"))));
                },
                rows -> {
                  rows.forEach(row -> collected.add(row.get("memory_id").asText()));
                  return false;
                })
            .await()
            .indefinitely();

    assertThat(failure).isEmpty();
    assertThat(reads.get()).isEqualTo(1);
    assertThat(collected).containsExactly("a", "b");
  }

  @Test
  void missingTableOnFirstPageEndsCleanly() {
    AtomicInteger callbacks = new AtomicInteger();

    Optional<ToolResponse> failure =
        TablePages.forEach(
                state -> Uni.createFrom().item(MemoryOutcome.ok(Optional.empty())),
                rows -> {
                  callbacks.incrementAndGet();
                  return true;
                })
            .await()
            .indefinitely();

    assertThat(failure).isEmpty();
    assertThat(callbacks.get()).isZero();
  }

  @Test
  void missingTableOnLaterPageFailsInsteadOfTruncating() {
    List<String> collected = new ArrayList<>();

    Optional<ToolResponse> failure =
        TablePages.forEach(
                state ->
                    state == null
                        ? Uni.createFrom().item(MemoryOutcome.ok(Optional.of(page("p2", "a"))))
                        : Uni.createFrom().item(MemoryOutcome.ok(Optional.empty())),
                rows -> {
                  rows.forEach(row -> collected.add(row.get("memory_id").asText()));
                  return true;
                })
            .await()
            .indefinitely();

    assertThat(collected).containsExactly("a");
    assertThat(failure).isPresent();
    assertThat(errorCode(failure.get())).isEqualTo("UNEXPECTED_SERVER_ERROR");
  }

  @Test
  void repeatingPageStateFailsInsteadOfLooping() {
    Optional<ToolResponse> failure =
        TablePages.forEach(
                state -> Uni.createFrom().item(MemoryOutcome.ok(Optional.of(page("stuck", "a")))),
                rows -> true)
            .await()
            .indefinitely();

    assertThat(failure).isPresent();
    assertThat(errorCode(failure.get())).isEqualTo("UNEXPECTED_SERVER_ERROR");
  }

  @Test
  void runnerFailureOnFirstOrMiddlePageIsReturned() {
    ToolResponse err =
        MemoryResults.error(
            SchemaException.Code.UNKNOWN_KEYSPACE.get("keyspace", "ks", "allKeyspaces", "none"));

    assertThat(
            TablePages.forEach(
                    state -> Uni.createFrom().item(MemoryOutcome.failed(err)), rows -> true)
                .await()
                .indefinitely())
        .containsSame(err);

    assertThat(
            TablePages.forEach(
                    state ->
                        state == null
                            ? Uni.createFrom().item(MemoryOutcome.ok(Optional.of(page("p2", "a"))))
                            : Uni.createFrom().item(MemoryOutcome.failed(err)),
                    rows -> true)
                .await()
                .indefinitely())
        .containsSame(err);
  }

  @Test
  void deferredUniCanBeResubscribed() {
    Uni<Optional<ToolResponse>> uni =
        TablePages.forEach(
            state ->
                Uni.createFrom()
                    .item(
                        MemoryOutcome.ok(
                            Optional.of(state == null ? page("p2", "a") : page(null, "b")))),
            rows -> true);

    assertThat(uni.await().indefinitely()).isEmpty();
    assertThat(uni.await().indefinitely()).isEmpty();
  }

  @Test
  void documentsHandlesSingleAndNullResponseData() {
    assertThat(TablePages.documents(null)).isEmpty();
    assertThat(TablePages.documents(new CommandResult(null, null, null))).isEmpty();
    assertThat(
            TablePages.documents(
                new CommandResult(new ResponseData.SingleResponseData(null), null, null)))
        .isEmpty();
    assertThat(
            TablePages.documents(
                new CommandResult(new ResponseData.SingleResponseData(doc("x")), null, null)))
        .containsExactly(doc("x"));
    assertThat(TablePages.nextPageState(null)).isEmpty();
    assertThat(TablePages.nextPageState(page("   ", "a"))).isEmpty();
    assertThat(TablePages.nextPageState(page("p2", "a"))).contains("p2");
  }
}
