package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.quarkiverse.mcp.server.TextContent;
import io.quarkiverse.mcp.server.ToolResponse;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryOutcome;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

public class Mem0FiltersTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String TOOL = "search_memories";

  private static JsonNode json(String text) {
    try {
      return MAPPER.readTree(text);
    } catch (Exception e) {
      throw new IllegalArgumentException(e);
    }
  }

  private static MemoryOutcome<List<Mem0Scope>> parse(String filters) {
    return Mem0Filters.parse(TOOL, filters == null ? null : json(filters), Map.of());
  }

  private static MemoryOutcome<List<Mem0Scope>> parse(String filters, Map<String, String> ids) {
    return Mem0Filters.parse(TOOL, filters == null ? null : json(filters), ids);
  }

  private static List<Mem0Scope> scopes(MemoryOutcome<List<Mem0Scope>> outcome) {
    assertThat(outcome.isFailed()).as("outcome failed: %s", outcome.failure()).isFalse();
    return outcome.value();
  }

  private static String errorText(MemoryOutcome<?> outcome) {
    assertThat(outcome.isFailed()).isTrue();
    ToolResponse failure = outcome.failure();
    assertThat(failure.isError()).isTrue();
    return ((TextContent) failure.content().get(0)).text();
  }

  private static void assertInvalid(MemoryOutcome<?> outcome, String... mentions) {
    assertThat(errorText(outcome)).contains("MCP_MEMORY_INVALID_ARGUMENT").contains(mentions);
  }

  private static void assertNotSupported(MemoryOutcome<?> outcome, String... mentions) {
    assertThat(errorText(outcome))
        .contains("MCP_MEMORY_ARGUMENT_NOT_SUPPORTED")
        .contains(TOOL)
        .contains(mentions);
  }

  @Test
  void flatObjectIsAnd() {
    List<Mem0Scope> scopes =
        scopes(parse("{\"user_id\":\"alice\",\"agent_id\":\"bot\",\"run_id\":\"r1\"}"));
    assertThat(scopes).hasSize(1);
    assertThat(scopes.get(0).ids())
        .containsExactlyInAnyOrderEntriesOf(
            Map.of("user_id", Set.of("alice"), "agent_id", Set.of("bot"), "run_id", Set.of("r1")));
  }

  @Test
  void andListIsOneScope() {
    List<Mem0Scope> scopes =
        scopes(parse("{\"AND\":[{\"user_id\":\"alice\"},{\"app_id\":\"app\"}]}"));
    assertThat(scopes).hasSize(1);
    assertThat(scopes.get(0).ids())
        .containsExactlyInAnyOrderEntriesOf(
            Map.of("user_id", Set.of("alice"), "app_id", Set.of("app")));
  }

  @Test
  void orMakesOneScopePerBranch() {
    List<Mem0Scope> scopes = scopes(parse("{\"OR\":[{\"user_id\":\"a\"},{\"agent_id\":\"b\"}]}"));
    assertThat(scopes).hasSize(2);
    assertThat(scopes.get(0).ids()).containsExactlyEntriesOf(Map.of("user_id", Set.of("a")));
    assertThat(scopes.get(1).ids()).containsExactlyEntriesOf(Map.of("agent_id", Set.of("b")));
  }

  @Test
  void inEmitsDataApiInWithoutCartesianOrExplosion() {
    List<Mem0Scope> scopes = scopes(parse("{\"user_id\":{\"in\":[\"a\",\"b\",\"c\"]}}"));
    assertThat(scopes).hasSize(1);
    assertThat(scopes.get(0).ids().get("user_id")).containsExactly("a", "b", "c");
    assertThat((JsonNode) Mem0Filters.toSingleFilter(scopes))
        .isEqualTo(json("{\"user_id\":{\"$in\":[\"a\",\"b\",\"c\"]}}"));
  }

  @Test
  void inOnTwoKeysKeepsSingleBranchWithinExpressionBudget() {
    List<Mem0Scope> scopes =
        scopes(parse("{\"user_id\":{\"in\":[\"a\",\"b\"]},\"agent_id\":{\"in\":[\"x\",\"y\"]}}"));
    assertThat(scopes).hasSize(1);
    assertThat(scopes.get(0).expressionCount()).isEqualTo(2);
    assertThat((JsonNode) Mem0Filters.toSingleFilter(scopes))
        .isEqualTo(
            json("{\"user_id\":{\"$in\":[\"a\",\"b\"]},\"agent_id\":{\"$in\":[\"x\",\"y\"]}}"));
  }

  @Test
  void tenValueInWithAllOtherFieldsFitsUnder64FilterProperties() {
    List<Mem0Scope> scopes =
        scopes(
            parse(
                "{\"user_id\":{\"in\":[\"1\",\"2\",\"3\",\"4\",\"5\",\"6\",\"7\",\"8\",\"9\",\"10\"]},"
                    + "\"agent_id\":\"a\",\"app_id\":\"p\",\"run_id\":\"r\","
                    + "\"created_at\":{\"gte\":\"2026-01-01T00:00:00Z\",\"lte\":\"2026-02-01T00:00:00Z\"},"
                    + "\"updated_at\":{\"gte\":\"2026-01-01T00:00:00Z\",\"lte\":\"2026-02-01T00:00:00Z\"},"
                    + "\"metadata\":{\"k\":\"v\"}}"));
    assertThat(scopes).hasSize(1);
    assertThat(scopes.get(0).expressionCount()).isEqualTo(9);
  }

  @Test
  void filterExceedingMaxFilterPropertiesIsNotSupported() {
    String branch =
        "{\"user_id\":\"u%d\",\"agent_id\":\"a\",\"app_id\":\"p\",\"run_id\":\"r\","
            + "\"created_at\":{\"gte\":\"2026-01-01T00:00:00Z\",\"lte\":\"2026-02-01T00:00:00Z\"},"
            + "\"updated_at\":{\"gte\":\"2026-01-01T00:00:00Z\",\"lte\":\"2026-02-01T00:00:00Z\"},"
            + "\"metadata\":{\"k\":\"v\"}}";
    StringBuilder or = new StringBuilder("{\"OR\":[");
    for (int i = 0; i < 8; i++) {
      if (i > 0) or.append(",");
      or.append(branch.formatted(i));
    }
    or.append("]}");
    // 8 branches * 9 expressions = 72 > 64 default limit
    assertNotSupported(parse(or.toString()), "64");
  }

  @Test
  void topLevelIdsAreAndedIntoEveryBranch() {
    List<Mem0Scope> scopes =
        scopes(
            parse(
                "{\"OR\":[{\"agent_id\":\"a1\"},{\"agent_id\":\"a2\"}]}",
                Map.of("user_id", "alice", "app_id", "app")));
    assertThat(scopes).hasSize(2);
    for (Mem0Scope scope : scopes) {
      assertThat(scope.ids())
          .containsEntry("user_id", Set.of("alice"))
          .containsEntry("app_id", Set.of("app"));
    }
    assertThat(scopes)
        .extracting(s -> s.ids().get("agent_id").iterator().next())
        .containsExactly("a1", "a2");
  }

  /** An OR inside filters must not escape the root ids beside it. */
  @Test
  void rootIdsBesideOrInFiltersAreAndedIntoEveryBranch() {
    List<Mem0Scope> scopes =
        scopes(
            parse("{\"user_id\":\"alice\",\"OR\":[{\"agent_id\":\"a1\"},{\"agent_id\":\"a2\"}]}"));

    assertThat(scopes).hasSize(2);
    assertThat(scopes)
        .allSatisfy(s -> assertThat(s.ids()).containsEntry("user_id", Set.of("alice")));
    assertThat(scopes)
        .extracting(s -> s.ids().get("agent_id").iterator().next())
        .containsExactly("a1", "a2");
    JsonNode or = Mem0Filters.toSingleFilter(scopes).get("$or");
    assertThat(or).hasSize(2);
    assertThat((Iterable<JsonNode>) or.get(0).get("$and"))
        .containsExactlyInAnyOrder(json("{\"user_id\":\"alice\"}"), json("{\"agent_id\":\"a1\"}"));
    assertThat((Iterable<JsonNode>) or.get(1).get("$and"))
        .containsExactlyInAnyOrder(json("{\"user_id\":\"alice\"}"), json("{\"agent_id\":\"a2\"}"));
  }

  @Test
  void topLevelIdsWithoutFiltersMakeOneScope() {
    List<Mem0Scope> scopes = scopes(Mem0Filters.parse(TOOL, null, Map.of("user_id", "alice")));
    assertThat(scopes).hasSize(1);
    assertThat(scopes.get(0).ids()).containsExactlyEntriesOf(Map.of("user_id", Set.of("alice")));
  }

  @Test
  void sameIdWithEqualValueAtTopLevelAndInBranchIsFine() {
    List<Mem0Scope> scopes =
        scopes(parse("{\"OR\":[{\"user_id\":\"alice\"}]}", Map.of("user_id", "alice")));
    assertThat(scopes).hasSize(1);
    assertThat(scopes.get(0).ids()).containsExactlyEntriesOf(Map.of("user_id", Set.of("alice")));
  }

  @Test
  void sameIdWithDifferentValueAtTopLevelAndInBranchIsInvalid() {
    assertInvalid(
        parse("{\"OR\":[{\"user_id\":\"bob\"}]}", Map.of("user_id", "alice")),
        "user_id",
        "alice",
        "bob");
    assertInvalid(parse("{\"user_id\":\"bob\"}", Map.of("user_id", "alice")), "alice", "bob");
  }

  @Test
  void topLevelIdInsideInSetNarrowsToThatValue() {
    List<Mem0Scope> scopes =
        scopes(parse("{\"user_id\":{\"in\":[\"alice\",\"bob\"]}}", Map.of("user_id", "bob")));
    assertThat(scopes).hasSize(1);
    assertThat(scopes.get(0).ids()).containsEntry("user_id", Set.of("bob"));
  }

  @Test
  void idsBecomeColumnEquality() {
    Mem0Scope scope =
        scopes(parse("{\"user_id\":\"alice\",\"app_id\":\"app\",\"run_id\":\"r1\"}")).get(0);
    ObjectNode filter = scope.toFilter();
    assertThat((JsonNode) filter)
        .isEqualTo(json("{\"user_id\":\"alice\",\"app_id\":\"app\",\"run_id\":\"r1\"}"));
  }

  @Test
  void readBranchWithoutUserAgentOrRunDefaultsToDefaultUser() {
    List<Mem0Scope> appOnly = scopes(parse("{\"app_id\":\"app\"}"));
    assertThat(appOnly).hasSize(1);
    assertThat(appOnly.get(0).ids())
        .containsExactlyInAnyOrderEntriesOf(
            Map.of("user_id", Set.of(Mem0Filters.DEFAULT_USER), "app_id", Set.of("app")));

    List<Mem0Scope> topLevelAppOnly =
        scopes(Mem0Filters.parse(TOOL, null, Map.of("app_id", "app")));
    assertThat(topLevelAppOnly).hasSize(1);
    assertThat(topLevelAppOnly.get(0).ids())
        .containsExactlyInAnyOrderEntriesOf(
            Map.of("user_id", Set.of(Mem0Filters.DEFAULT_USER), "app_id", Set.of("app")));

    List<Mem0Scope> orWithAppOnly =
        scopes(parse("{\"OR\":[{\"user_id\":\"a\"},{\"app_id\":\"app\"}]}"));
    assertThat(orWithAppOnly).hasSize(2);
    assertThat(orWithAppOnly.get(0).ids()).containsExactlyEntriesOf(Map.of("user_id", Set.of("a")));
    assertThat(orWithAppOnly.get(1).ids())
        .containsExactlyInAnyOrderEntriesOf(
            Map.of("user_id", Set.of(Mem0Filters.DEFAULT_USER), "app_id", Set.of("app")));

    List<Mem0Scope> rangeOnly =
        scopes(parse("{\"created_at\":{\"gte\":\"2026-01-01T00:00:00Z\"}}"));
    assertThat(rangeOnly).hasSize(1);
    assertThat(rangeOnly.get(0).ids())
        .containsExactlyEntriesOf(Map.of("user_id", Set.of(Mem0Filters.DEFAULT_USER)));
  }

  @Test
  void createdAtOperatorsMapToRange() {
    Mem0Scope scope =
        scopes(
                parse(
                    "{\"user_id\":\"u\",\"created_at\":{\"gte\":\"2026-01-01T00:00:00Z\","
                        + "\"lt\":\"2026-02-01T00:00:00Z\"}}"))
            .get(0);
    assertThat(scope.createdAt())
        .isEqualTo(
            new Mem0Scope.TimeRange(
                Instant.parse("2026-01-01T00:00:00Z"),
                true,
                Instant.parse("2026-02-01T00:00:00Z"),
                false));
    assertThat(scope.updatedAt()).isNull();
    assertThat((JsonNode) scope.toFilter())
        .isEqualTo(
            json(
                "{\"user_id\":\"u\",\"created_at\":{\"$gte\":\"2026-01-01T00:00:00Z\","
                    + "\"$lt\":\"2026-02-01T00:00:00Z\"}}"));
  }

  @Test
  void greaterAndLessThanAreExclusive() {
    Mem0Scope scope =
        scopes(
                parse(
                    "{\"user_id\":\"u\",\"updated_at\":{\"gt\":\"2026-01-01T00:00:00Z\","
                        + "\"lte\":\"2026-02-01T00:00:00Z\"}}"))
            .get(0);
    assertThat(scope.updatedAt().fromInclusive()).isFalse();
    assertThat(scope.updatedAt().toInclusive()).isTrue();
    assertThat((JsonNode) scope.toFilter())
        .isEqualTo(
            json(
                "{\"user_id\":\"u\",\"updated_at\":{\"$gt\":\"2026-01-01T00:00:00Z\","
                    + "\"$lte\":\"2026-02-01T00:00:00Z\"}}"));
  }

  @Test
  void timestampsAcceptOffsetsAndDates() {
    Mem0Scope scope =
        scopes(
                parse(
                    "{\"user_id\":\"u\",\"created_at\":{\"gte\":\"2026-01-01\","
                        + "\"lt\":\"2026-02-01T01:00:00+01:00\"}}"))
            .get(0);
    assertThat(scope.createdAt().from()).isEqualTo(Instant.parse("2026-01-01T00:00:00Z"));
    assertThat(scope.createdAt().to()).isEqualTo(Instant.parse("2026-02-01T00:00:00Z"));
  }

  @Test
  void rangesInAndListsTighten() {
    Mem0Scope scope =
        scopes(
                parse(
                    "{\"AND\":[{\"user_id\":\"u\",\"created_at\":{\"gte\":\"2026-01-01T00:00:00Z\"}},"
                        + "{\"created_at\":{\"gte\":\"2026-03-01T00:00:00Z\","
                        + "\"lte\":\"2026-04-01T00:00:00Z\"}}]}"))
            .get(0);
    assertThat(scope.createdAt().from()).isEqualTo(Instant.parse("2026-03-01T00:00:00Z"));
    assertThat(scope.createdAt().to()).isEqualTo(Instant.parse("2026-04-01T00:00:00Z"));
  }

  @Test
  void unparsableOrOutOfRangeTimestampIsInvalidNamingTheField() {
    assertInvalid(
        parse("{\"user_id\":\"u\",\"created_at\":{\"gte\":\"yesterday\"}}"), "created_at");
    assertInvalid(
        parse("{\"user_id\":\"u\",\"created_at\":{\"gte\":\"+999999999-01-01T00:00:00Z\"}}"),
        "created_at");
    assertInvalid(parse("{\"user_id\":\"u\",\"updated_at\":{\"lt\":12}}"), "updated_at");
    assertInvalid(parse("{\"user_id\":\"u\",\"updated_at\":\"2026-01-01\"}"), "updated_at");
  }

  @Test
  void unknownTimeOperatorIsNotSupportedEvenWithNonStringValue() {
    assertNotSupported(parse("{\"user_id\":\"u\",\"created_at\":{\"ne\":\"2026-01-01\"}}"), "ne");
    assertNotSupported(parse("{\"user_id\":\"u\",\"created_at\":{\"in\":[\"2026-01-01\"]}}"), "in");
  }

  @Test
  void metadataFilterEncodesValuesAsJsonText() {
    Mem0Scope scope =
        scopes(
                parse(
                    "{\"user_id\":\"u\",\"metadata\":{\"topic\":\"food\",\"n\":3,\"ok\":true,"
                        + "\"o\":{\"a\":1}}}"))
            .get(0);
    assertThat(scope.metadata())
        .containsExactlyInAnyOrderEntriesOf(
            Map.of("topic", "\"food\"", "n", "3", "ok", "true", "o", "{\"a\":1}"));
    JsonNode filter = scope.toFilter();
    assertThat(filter.get("user_id").asText()).isEqualTo("u");
    JsonNode all = filter.get("metadata").get("$all");
    assertThat(all.isArray()).isTrue();
    assertThat(all).hasSize(4);
    assertThat((JsonNode) all)
        .contains(
            json("[\"topic\",\"\\\"food\\\"\"]"),
            json("[\"n\",\"3\"]"),
            json("[\"ok\",\"true\"]"),
            json("[\"o\",\"{\\\"a\\\":1}\"]"));
    assertThat(filter.get("metadata").size()).isEqualTo(1);
  }

  @Test
  void metadataConflictInAndListIsInvalid() {
    assertInvalid(
        parse("{\"AND\":[{\"user_id\":\"u\",\"metadata\":{\"k\":1}},{\"metadata\":{\"k\":2}}]}"),
        "metadata",
        "k");
  }

  @Test
  void metadataMustBeAnObject() {
    assertInvalid(parse("{\"user_id\":\"u\",\"metadata\":[1]}"), "metadata");
  }

  @Test
  void metadataOperatorIsNotSupported() {
    assertNotSupported(
        parse("{\"user_id\":\"u\",\"metadata\":{\"k\":{\"contains\":\"x\"}}}"), "contains");
    assertNotSupported(parse("{\"user_id\":\"u\",\"metadata\":{\"k\":{\"nin\":[\"x\"]}}}"), "nin");
  }

  @Test
  void metadataOperatorObjectWithSeveralKeysIsNotSupported() {
    assertNotSupported(
        parse("{\"user_id\":\"u\",\"metadata\":{\"price\":{\"gte\":1,\"lte\":5}}}"), "gte");
    assertNotSupported(
        parse("{\"user_id\":\"u\",\"metadata\":{\"k\":{\"gte\":1,\"x\":2}}}"), "gte");
    assertNotSupported(parse("{\"user_id\":\"u\",\"metadata\":{\"k\":{\"x\":2,\"ne\":1}}}"), "ne");
  }

  @Test
  void metadataPlainObjectValueIsStillEquality() {
    Mem0Scope scope =
        scopes(parse("{\"user_id\":\"u\",\"metadata\":{\"k\":{\"a\":1,\"b\":2}}}")).get(0);
    assertThat(scope.metadata()).containsEntry("k", "{\"a\":1,\"b\":2}");
  }

  @Test
  void andBesideOrIsRejectedWithoutContradictoryAdvice() {
    MemoryOutcome<List<Mem0Scope>> outcome =
        parse("{\"AND\":[{\"user_id\":\"a\"}],\"OR\":[{\"agent_id\":\"b\"}]}");
    assertNotSupported(outcome, "AND", "OR");
    assertThat(errorText(outcome)).doesNotContain("nest them as separate branches");
  }

  @Test
  void deeperNestingIsNotSupported() {
    assertNotSupported(
        parse("{\"OR\":[{\"AND\":[{\"user_id\":\"a\"},{\"agent_id\":\"b\"}]}]}"), "AND");
    assertNotSupported(parse("{\"AND\":[{\"OR\":[{\"user_id\":\"a\"}]}]}"), "OR");
  }

  @Test
  void wildcardIsNotSupported() {
    assertNotSupported(parse("{\"user_id\":\"*\"}"), "*");
    assertNotSupported(parse("{\"user_id\":{\"in\":[\"a\",\"*\"]}}"), "*");
  }

  @Test
  void icontainsIsNotSupported() {
    assertNotSupported(parse("{\"user_id\":{\"icontains\":\"ali\"}}"), "icontains");
  }

  @Test
  void otherOperatorsAndFieldsAreNotSupported() {
    assertNotSupported(parse("{\"user_id\":{\"ne\":\"a\"}}"), "ne");
    assertNotSupported(
        parse("{\"user_id\":\"u\",\"categories\":{\"contains\":\"x\"}}"), "categories");
    assertNotSupported(parse("{\"NOT\":[{\"user_id\":\"a\"}]}"), "NOT");
  }

  @Test
  void moreThanTenScopesIsNotSupported() {
    assertNotSupported(
        parse(
            "{\"user_id\":{\"in\":[\"1\",\"2\",\"3\",\"4\",\"5\",\"6\",\"7\",\"8\",\"9\",\"10\","
                + "\"11\"]}}"),
        "10");
    assertNotSupported(
        parse(
            "{\"user_id\":{\"in\":[\"1\",\"2\",\"3\",\"4\"]},"
                + "\"agent_id\":{\"in\":[\"1\",\"2\",\"3\"]}}"),
        "10");
    StringBuilder or = new StringBuilder("{\"OR\":[");
    for (int i = 0; i < 11; i++) {
      or.append(i > 0 ? "," : "").append("{\"user_id\":\"u").append(i).append("\"}");
    }
    assertNotSupported(parse(or.append("]}").toString()), "10");
  }

  @Test
  void exactlyTenScopesIsFine() {
    List<Mem0Scope> scopes =
        scopes(
            parse(
                "{\"user_id\":{\"in\":[\"1\",\"2\",\"3\",\"4\",\"5\",\"6\",\"7\",\"8\",\"9\","
                    + "\"10\"]}}"));
    assertThat(scopes).hasSize(1);
    assertThat(scopes.get(0).ids().get("user_id")).hasSize(10);
  }

  @Test
  void noFiltersNoIdsIsDefaultUser() {
    for (MemoryOutcome<List<Mem0Scope>> outcome :
        List.of(
            Mem0Filters.parse(TOOL, null, Map.of()),
            Mem0Filters.parse(TOOL, json("null"), Map.of()),
            Mem0Filters.parse(TOOL, json("{}"), Map.of()),
            Mem0Filters.parse(TOOL, null, null))) {
      List<Mem0Scope> scopes = scopes(outcome);
      assertThat(scopes).hasSize(1);
      assertThat(scopes.get(0).ids())
          .containsExactlyEntriesOf(Map.of("user_id", Set.of("mem0-mcp")));
    }
  }

  @Test
  void blankUserIdIsInvalid() {
    assertInvalid(parse("{\"user_id\":\"  \"}"), "user_id");
    assertInvalid(parse("{\"user_id\":\"\"}"), "user_id");
    assertInvalid(parse("{\"user_id\":{\"in\":[\"a\",\" \"]}}"), "user_id");
    assertInvalid(Mem0Filters.parse(TOOL, null, Map.of("user_id", " ")), "user_id");
    assertInvalid(parse("{\"OR\":[{\"agent_id\":\"\"}]}", Map.of("user_id", "u")), "agent_id");
  }

  @Test
  void nonTextIdIsInvalid() {
    assertInvalid(parse("{\"user_id\":5}"), "user_id");
  }

  @Test
  void nonObjectFiltersIsInvalid() {
    assertInvalid(parse("[\"user_id\"]"), "filters");
    assertInvalid(parse("\"user_id\""), "filters");
    assertInvalid(parse("7"), "filters");
  }

  @Test
  void emptyAndOrListsAreInvalid() {
    assertInvalid(parse("{\"OR\":[]}"), "OR");
    assertInvalid(parse("{\"AND\":[]}"), "AND");
    assertInvalid(parse("{\"OR\":{\"user_id\":\"a\"}}"), "OR");
    assertInvalid(parse("{\"user_id\":{\"in\":[]}}"), "user_id");
  }

  @Test
  void toSingleFilterIsTheFilterForOneScope() {
    List<Mem0Scope> scopes = scopes(parse("{\"user_id\":\"alice\"}"));
    assertThat((JsonNode) Mem0Filters.toSingleFilter(scopes))
        .isEqualTo(json("{\"user_id\":\"alice\"}"));
  }

  @Test
  void toSingleFilterIsOneOrForSeveralScopes() {
    List<Mem0Scope> scopes =
        scopes(parse("{\"OR\":[{\"user_id\":\"a\"},{\"agent_id\":\"b\",\"run_id\":\"r\"}]}"));
    assertThat((JsonNode) Mem0Filters.toSingleFilter(scopes))
        .isEqualTo(
            json(
                "{\"$or\":[{\"user_id\":\"a\"},"
                    + "{\"$and\":[{\"agent_id\":\"b\"},{\"run_id\":\"r\"}]}]}"));
  }

  @Test
  void toSingleFilterMakesEachOrBranchOneAndOfEveryCondition() {
    List<Mem0Scope> scopes =
        scopes(
            parse(
                "{\"OR\":[{\"user_id\":\"a\"},"
                    + "{\"agent_id\":\"b\",\"run_id\":\"r\","
                    + "\"created_at\":{\"gte\":\"2026-01-01T00:00:00Z\",\"lt\":\"2026-02-01T00:00:00Z\"},"
                    + "\"metadata\":{\"k\":1,\"j\":\"x\"}}]}"));

    JsonNode or = Mem0Filters.toSingleFilter(scopes).get("$or");

    assertThat(or).hasSize(2);
    assertThat(or.get(0)).isEqualTo(json("{\"user_id\":\"a\"}"));
    JsonNode branch = or.get(1);
    assertThat(branch.size()).as("one $and and nothing else: %s", branch).isEqualTo(1);
    assertThat((Iterable<JsonNode>) branch.get("$and"))
        .as("one condition per entry, every condition kept")
        .containsExactlyInAnyOrder(
            json("{\"agent_id\":\"b\"}"),
            json("{\"run_id\":\"r\"}"),
            json("{\"created_at\":{\"$gte\":\"2026-01-01T00:00:00Z\"}}"),
            json("{\"created_at\":{\"$lt\":\"2026-02-01T00:00:00Z\"}}"),
            json("{\"metadata\":{\"$all\":[[\"k\",\"1\"],[\"j\",\"\\\"x\\\"\"]]}}"));
  }

  @Test
  void toSingleFilterKeepsTopLevelIdsInEveryBranch() {
    List<Mem0Scope> scopes =
        scopes(
            parse(
                "{\"OR\":[{\"agent_id\":\"planner\"},{\"metadata\":{\"k\":1}}]}",
                Map.of("user_id", "alice")));

    assertThat((JsonNode) Mem0Filters.toSingleFilter(scopes))
        .isEqualTo(
            json(
                "{\"$or\":[{\"$and\":[{\"user_id\":\"alice\"},{\"agent_id\":\"planner\"}]},"
                    + "{\"$and\":[{\"user_id\":\"alice\"},"
                    + "{\"metadata\":{\"$all\":[[\"k\",\"1\"]]}}]}]}"));
  }

  @Test
  void subMillisecondTimestampsRoundToCassandraMillisecondPrecision() {
    // Exact milliseconds stay unchanged for every operator.
    JsonNode exact =
        Mem0Filters.toSingleFilter(
            scopes(
                parse(
                    "{\"user_id\":\"u\","
                        + "\"created_at\":{\"gte\":\"2026-01-01T00:00:00.123000Z\","
                        + "\"lt\":\"2026-01-01T00:00:00.456000Z\"},"
                        + "\"updated_at\":{\"gt\":\"2026-01-01T00:00:00.123000Z\","
                        + "\"lte\":\"2026-01-01T00:00:00.456000Z\"}}")));
    assertThat(exact.get("created_at"))
        .isEqualTo(
            json("{\"$gte\":\"2026-01-01T00:00:00.123Z\",\"$lt\":\"2026-01-01T00:00:00.456Z\"}"));
    assertThat(exact.get("updated_at"))
        .isEqualTo(
            json("{\"$gt\":\"2026-01-01T00:00:00.123Z\",\"$lte\":\"2026-01-01T00:00:00.456Z\"}"));

    // Sub-millisecond nanos: gte and lt round up (+1 ms); gt and lte truncate down.
    JsonNode subMs =
        Mem0Filters.toSingleFilter(
            scopes(
                parse(
                    "{\"user_id\":\"u\","
                        + "\"created_at\":{\"gte\":\"2026-01-01T00:00:00.123500Z\","
                        + "\"lte\":\"2026-01-01T00:00:00.123900Z\"},"
                        + "\"updated_at\":{\"gt\":\"2026-01-01T00:00:00.123500Z\","
                        + "\"lt\":\"2026-01-01T00:00:00.123500Z\"}}")));
    assertThat(subMs.get("created_at"))
        .isEqualTo(
            json("{\"$gte\":\"2026-01-01T00:00:00.124Z\",\"$lte\":\"2026-01-01T00:00:00.123Z\"}"));
    assertThat(subMs.get("updated_at"))
        .isEqualTo(
            json("{\"$gt\":\"2026-01-01T00:00:00.123Z\",\"$lt\":\"2026-01-01T00:00:00.124Z\"}"));

    // Rounding up past Long.MAX_VALUE epoch millis is rejected cleanly as invalid.
    assertInvalid(
        parse(
            "{\"user_id\":\"u\","
                + "\"created_at\":{\"gte\":\"+292278994-08-17T07:12:55.807500Z\"}}"),
        "created_at.gte");
  }

  @Test
  void toSingleFilterKeepsOneScopeFlat() {
    List<Mem0Scope> scopes =
        scopes(
            parse(
                "{\"user_id\":\"u\",\"run_id\":\"r\","
                    + "\"created_at\":{\"gte\":\"2026-01-01T00:00:00Z\",\"lt\":\"2026-02-01T00:00:00Z\"},"
                    + "\"metadata\":{\"k\":1}}"));

    // At the top level the Data API ANDs the keys, so one scope needs no rewrite.
    assertThat((JsonNode) Mem0Filters.toSingleFilter(scopes)).isEqualTo(scopes.get(0).toFilter());
  }
}
