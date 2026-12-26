package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mnemoverse;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.stargate.sgv2.jsonapi.api.model.command.CollectionCommand;
import io.stargate.sgv2.jsonapi.api.model.command.KeyspaceCommand;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableSpec;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class MnemoverseCommandsTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final UUID ID = UUID.fromString("0193b2c4-1111-7000-8000-000000000001");
  private static final UUID NEW_ID = UUID.fromString("0193b2c4-1111-7000-8000-000000000002");
  private static final Instant NOW = Instant.parse("2026-12-10T10:15:30Z");
  private static final Instant SINCE = Instant.parse("2026-12-01T00:00:00Z");
  private static final Instant UNTIL = Instant.parse("2026-12-09T00:00:00.123Z");

  private static JsonNode json(String text) throws Exception {
    return MAPPER.readTree(text);
  }

  private static ObjectNode index(String command, String name, String column) throws Exception {
    return (ObjectNode)
        json(
            "{\""
                + command
                + "\":{\"name\":\""
                + name
                + "\",\"definition\":{\"column\":\""
                + column
                + "\"},\"options\":{\"ifNotExists\":true}}}");
  }

  @Test
  void tableSpecMatchesSpec() throws Exception {
    MemoryTableSpec spec = MnemoverseCommands.SPEC;

    assertThat(spec.table()).isEqualTo("memories");
    assertThat(spec.createsKeyspace()).isTrue();
    assertThat(spec.optionalIndexCommands()).isEmpty();
    assertThat(spec.indexes())
        .containsExactly(
            index("createIndex", "memories_memory_id", "memory_id"),
            index("createIndex", "memories_created_at", "created_at"),
            index("createVectorIndex", "memories_content_vector", "content_vector"));
    assertThat(spec.createTable().create("nvidia", "NV-Embed-QA", 1024))
        .isEqualTo(
            json(
                "{\"createTable\":{\"name\":\"memories\",\"definition\":{"
                    + "\"columns\":{"
                    + "\"domain\":{\"type\":\"text\"},"
                    + "\"memory_id\":{\"type\":\"uuid\"},"
                    + "\"content\":{\"type\":\"text\"},"
                    + "\"content_vector\":{\"type\":\"vector\",\"dimension\":1024,"
                    + "\"service\":{\"provider\":\"nvidia\",\"modelName\":\"NV-Embed-QA\"}},"
                    + "\"concepts\":{\"type\":\"list\",\"valueType\":\"text\"},"
                    + "\"superseded_by\":{\"type\":\"uuid\"},"
                    + "\"created_at\":{\"type\":\"timestamp\"},"
                    + "\"updated_at\":{\"type\":\"timestamp\"}},"
                    + "\"primaryKey\":{\"partitionBy\":[\"domain\"],"
                    + "\"partitionSort\":{\"memory_id\":-1}}},"
                    + "\"options\":{\"ifNotExists\":true}}}"));
  }

  @Test
  void insertStoresConceptsOnlyWhenGiven() throws Exception {
    JsonNode withConcepts =
        MnemoverseCommands.insert("work", ID, "tea", List.of("drinks", "tea"), NOW)
            .get("insertOne")
            .get("document");
    assertThat(withConcepts)
        .isEqualTo(
            json(
                "{\"domain\":\"work\",\"memory_id\":\""
                    + ID
                    + "\",\"content\":\"tea\",\"content_vector\":\"tea\","
                    + "\"concepts\":[\"drinks\",\"tea\"],"
                    + "\"created_at\":\"2026-12-10T10:15:30Z\","
                    + "\"updated_at\":\"2026-12-10T10:15:30Z\"}"));

    assertThat(
            MnemoverseCommands.insert("work", ID, "tea", List.of(), NOW)
                .at("/insertOne/document")
                .has("concepts"))
        .isFalse();
  }

  @Test
  void searchFiltersOnDomainAndCreatedAtAndSortsByVector() throws Exception {
    JsonNode body = MnemoverseCommands.search("work", "tea", SINCE, UNTIL, 10, null).get("find");

    assertThat(body.get("filter"))
        .isEqualTo(
            json(
                "{\"domain\":\"work\",\"created_at\":{\"$gte\":\"2026-12-01T00:00:00Z\","
                    + "\"$lte\":\"2026-12-09T00:00:00.123Z\"}}"));
    assertThat(body.get("sort")).isEqualTo(json("{\"content_vector\":\"tea\"}"));
    assertThat(body.get("options")).isEqualTo(json("{\"limit\":10}"));
    assertThat(body.get("projection"))
        .isEqualTo(
            json(
                "{\"domain\":1,\"memory_id\":1,\"content\":1,\"concepts\":1,\"superseded_by\":1,"
                    + "\"created_at\":1}"));

    JsonNode everywhere =
        MnemoverseCommands.search(null, "tea", null, null, 10, "page-2").get("find");
    assertThat(everywhere.get("filter")).isEqualTo(json("{}"));
    assertThat(everywhere.get("options"))
        .isEqualTo(json("{\"limit\":10,\"pageState\":\"page-2\"}"));
  }

  @Test
  void listInDomainFiltersBeforeTheCursorIdWithoutSorting() throws Exception {
    JsonNode body =
        MnemoverseCommands.listInDomain("work", ID, SINCE, null, 11, "page-2").get("find");

    assertThat(body.get("filter"))
        .isEqualTo(
            json(
                "{\"domain\":\"work\",\"memory_id\":{\"$lt\":\""
                    + ID
                    + "\"},\"created_at\":{\"$gte\":\"2026-12-01T00:00:00Z\"}}"));
    assertThat(body.has("sort")).isFalse();
    assertThat(body.get("options")).isEqualTo(json("{\"limit\":11,\"pageState\":\"page-2\"}"));

    assertThat(
            MnemoverseCommands.listInDomain("work", null, null, null, 21, null)
                .get("find")
                .get("filter"))
        .isEqualTo(json("{\"domain\":\"work\"}"));
  }

  @Test
  void listAcrossDomainsSortsNewestFirstAndSkips() throws Exception {
    JsonNode body = MnemoverseCommands.listAcrossDomains(null, UNTIL, 3, 21).get("find");

    assertThat(body.get("filter"))
        .isEqualTo(json("{\"created_at\":{\"$lte\":\"2026-12-09T00:00:00.123Z\"}}"));
    assertThat(body.get("sort")).isEqualTo(json("{\"created_at\":-1,\"memory_id\":-1}"));
    assertThat(body.get("options")).isEqualTo(json("{\"skip\":3,\"limit\":21}"));
    assertThat(body.get("projection"))
        .isEqualTo(
            json("{\"domain\":1,\"memory_id\":1,\"content\":1,\"concepts\":1,\"created_at\":1}"));

    // No skip on a first chunk.
    assertThat(MnemoverseCommands.listAcrossDomains(null, null, 0, 21).get("find").get("options"))
        .isEqualTo(json("{\"limit\":21}"));
  }

  @Test
  void supersedeFindsByIdAloneAndUpdatesByFullKey() throws Exception {
    assertThat(MnemoverseCommands.findById(ID))
        .isEqualTo(
            json(
                "{\"findOne\":{\"filter\":{\"memory_id\":\""
                    + ID
                    + "\"},\"projection\":{\"domain\":1,\"memory_id\":1}}}"));
    assertThat(MnemoverseCommands.supersede("work", ID, NEW_ID, NOW))
        .isEqualTo(
            json(
                "{\"updateOne\":{\"filter\":{\"domain\":\"work\",\"memory_id\":\""
                    + ID
                    + "\"},\"update\":{\"$set\":{\"superseded_by\":\""
                    + NEW_ID
                    + "\",\"updated_at\":\"2026-12-10T10:15:30Z\"}}}}"));
  }

  @Test
  void everyCommandDeserializes() throws Exception {
    assertThat(
            MAPPER.treeToValue(
                MnemoverseCommands.SPEC.createTable().create("nvidia", "NV-Embed-QA", 1024),
                KeyspaceCommand.class))
        .isNotNull();
    List<JsonNode> tableCommands = new ArrayList<>(MnemoverseCommands.SPEC.indexes());
    tableCommands.add(MnemoverseCommands.insert("work", ID, "tea", List.of("a"), NOW));
    tableCommands.add(MnemoverseCommands.search("work", "tea", SINCE, UNTIL, 10, null));
    tableCommands.add(MnemoverseCommands.search(null, "tea", null, null, 10, "page-2"));
    tableCommands.add(MnemoverseCommands.listInDomain("work", ID, SINCE, UNTIL, 11, "page-2"));
    tableCommands.add(MnemoverseCommands.listInDomain("work", null, null, null, 11, null));
    tableCommands.add(MnemoverseCommands.listAcrossDomains(SINCE, UNTIL, 3, 21));
    tableCommands.add(MnemoverseCommands.listAcrossDomains(null, null, 0, 21));
    tableCommands.add(MnemoverseCommands.findById(ID));
    tableCommands.add(MnemoverseCommands.supersede("work", ID, NEW_ID, NOW));
    for (JsonNode command : tableCommands) {
      assertThat(MAPPER.treeToValue(command, CollectionCommand.class))
          .as(command.toString())
          .isNotNull();
    }
  }
}
