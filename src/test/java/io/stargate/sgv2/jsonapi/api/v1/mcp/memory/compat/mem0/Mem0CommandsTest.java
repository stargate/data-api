package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.stargate.sgv2.jsonapi.api.model.command.CollectionCommand;
import io.stargate.sgv2.jsonapi.api.model.command.KeyspaceCommand;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryTableSpec;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class Mem0CommandsTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final UUID ID = UUID.fromString("0193b2c4-1111-7000-8000-000000000001");
  private static final Instant NOW = Instant.parse("2026-12-10T10:15:30Z");

  private static JsonNode json(String text) throws Exception {
    return MAPPER.readTree(text);
  }

  private static ObjectNode filter() throws Exception {
    return (ObjectNode)
        json("{\"$or\":[{\"user_id\":\"alice\"},{\"agent_id\":\"planner\",\"run_id\":\"r1\"}]}");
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

  private static final String PROJECTION =
      "{\"memory_id\":1,\"memory\":1,\"user_id\":1,\"agent_id\":1,\"app_id\":1,\"run_id\":1,"
          + "\"metadata\":1,\"created_at\":1,\"updated_at\":1}";

  @Test
  void tableSpecMatchesSpec() throws Exception {
    MemoryTableSpec spec = Mem0Commands.SPEC;

    assertThat(spec.table()).isEqualTo("memories");
    assertThat(spec.createsKeyspace()).isTrue();
    assertThat(spec.optionalIndexCommands()).isEmpty();
    assertThat(spec.indexes())
        .containsExactly(
            index("createVectorIndex", "memories_memory_vector", "memory_vector"),
            index("createIndex", "memories_user_id", "user_id"),
            index("createIndex", "memories_agent_id", "agent_id"),
            index("createIndex", "memories_app_id", "app_id"),
            index("createIndex", "memories_run_id", "run_id"),
            index("createIndex", "memories_metadata", "metadata"),
            index("createIndex", "memories_created_at", "created_at"),
            index("createIndex", "memories_updated_at", "updated_at"));
    assertThat(spec.createTable().create("nvidia", "NV-Embed-QA", 1024))
        .isEqualTo(
            json(
                "{\"createTable\":{\"name\":\"memories\",\"definition\":{"
                    + "\"columns\":{"
                    + "\"memory_id\":{\"type\":\"uuid\"},"
                    + "\"memory\":{\"type\":\"text\"},"
                    + "\"memory_vector\":{\"type\":\"vector\",\"dimension\":1024,"
                    + "\"service\":{\"provider\":\"nvidia\",\"modelName\":\"NV-Embed-QA\"}},"
                    + "\"user_id\":{\"type\":\"text\"},"
                    + "\"agent_id\":{\"type\":\"text\"},"
                    + "\"app_id\":{\"type\":\"text\"},"
                    + "\"run_id\":{\"type\":\"text\"},"
                    + "\"metadata\":{\"type\":\"map\",\"keyType\":\"text\",\"valueType\":\"text\"},"
                    + "\"created_at\":{\"type\":\"timestamp\"},"
                    + "\"updated_at\":{\"type\":\"timestamp\"}},"
                    + "\"primaryKey\":\"memory_id\"},"
                    + "\"options\":{\"ifNotExists\":true}}}"));
  }

  @Test
  void insertStoresGivenIdsAndMetadataOnly() throws Exception {
    Map<String, String> ids = new LinkedHashMap<>();
    ids.put("run_id", "r1");
    ids.put("user_id", "alice");
    JsonNode document =
        Mem0Commands.insert(ID, "likes tea", ids, Map.of("role", "\"user\""), NOW)
            .get("insertOne")
            .get("document");

    assertThat(document)
        .isEqualTo(
            json(
                "{\"memory_id\":\""
                    + ID
                    + "\",\"memory\":\"likes tea\",\"memory_vector\":\"likes tea\","
                    + "\"user_id\":\"alice\",\"run_id\":\"r1\","
                    + "\"metadata\":{\"role\":\"\\\"user\\\"\"},"
                    + "\"created_at\":\"2026-12-10T10:15:30Z\","
                    + "\"updated_at\":\"2026-12-10T10:15:30Z\"}"));

    JsonNode bare =
        Mem0Commands.insert(ID, "x", Map.of("agent_id", "a"), Map.of(), NOW)
            .get("insertOne")
            .get("document");
    assertThat(bare.has("metadata")).isFalse();
    assertThat(bare.has("user_id")).isFalse();
    assertThat(bare.get("agent_id").asText()).isEqualTo("a");
  }

  @Test
  void searchSortsByVectorOverTheFilter() throws Exception {
    JsonNode body = Mem0Commands.search(filter(), "tea", 7, null).get("find");

    assertThat(body.get("filter")).isEqualTo(filter());
    assertThat(body.get("sort")).isEqualTo(json("{\"memory_vector\":\"tea\"}"));
    assertThat(body.get("options")).isEqualTo(json("{\"limit\":7}"));
    assertThat(body.get("projection")).isEqualTo(json(PROJECTION));
    assertThat(Mem0Commands.search(filter(), "tea", 7, "p2").at("/find/options"))
        .isEqualTo(json("{\"limit\":7,\"pageState\":\"p2\"}"));
  }

  @Test
  void listSortsNewestFirstWithSkip() throws Exception {
    JsonNode body = Mem0Commands.list(filter(), 20, 10).get("find");

    assertThat(body.get("filter")).isEqualTo(filter());
    assertThat(body.get("sort")).isEqualTo(json("{\"created_at\":-1,\"memory_id\":-1}"));
    assertThat(fieldNames(body.get("sort"))).containsExactly("created_at", "memory_id");
    assertThat(body.get("options")).isEqualTo(json("{\"skip\":20,\"limit\":10}"));
    assertThat(body.get("projection")).isEqualTo(json(PROJECTION));
    assertThat(Mem0Commands.list(filter(), 0, 10).at("/find/options"))
        .isEqualTo(json("{\"limit\":10}"));
  }

  @Test
  void listIdsReadsOnlyIds() throws Exception {
    JsonNode body = Mem0Commands.listIds(filter(), 10_000, "p2").get("find");

    assertThat(body.get("filter")).isEqualTo(filter());
    assertThat(body.get("projection")).isEqualTo(json("{\"memory_id\":1}"));
    assertThat(body.get("options")).isEqualTo(json("{\"limit\":10000,\"pageState\":\"p2\"}"));
    assertThat(body.has("sort")).isFalse();
  }

  @Test
  void commandsDoNotShareTheFilter() throws Exception {
    ObjectNode filter = filter();
    ObjectNode command = Mem0Commands.search(filter, "tea", 7, null);
    filter.put("user_id", "changed");
    assertThat(command.at("/find/filter")).isEqualTo(filter());
  }

  @Test
  void updateSetsTextAndReplacesMetadataButNeverIds() throws Exception {
    JsonNode both = Mem0Commands.update(ID, "new text", Map.of("k", "1"), NOW).get("updateOne");
    assertThat(both.get("filter")).isEqualTo(json("{\"memory_id\":\"" + ID + "\"}"));
    assertThat(both.get("update"))
        .isEqualTo(
            json(
                "{\"$set\":{\"memory\":\"new text\",\"memory_vector\":\"new text\","
                    + "\"metadata\":{\"k\":\"1\"},\"updated_at\":\"2026-12-10T10:15:30Z\"}}"));

    JsonNode textOnly = Mem0Commands.update(ID, "t", null, NOW).at("/updateOne/update");
    assertThat(textOnly)
        .isEqualTo(
            json(
                "{\"$set\":{\"memory\":\"t\",\"memory_vector\":\"t\","
                    + "\"updated_at\":\"2026-12-10T10:15:30Z\"}}"));

    JsonNode cleared = Mem0Commands.update(ID, null, Map.of(), NOW).at("/updateOne/update");
    assertThat(cleared)
        .isEqualTo(
            json(
                "{\"$set\":{\"updated_at\":\"2026-12-10T10:15:30Z\"},"
                    + "\"$unset\":{\"metadata\":\"\"}}"));

    for (JsonNode update : List.of(both.get("update"), textOnly, cleared)) {
      for (String id : Mem0Commands.ID_COLUMNS) {
        assertThat(update.findParent(id)).as(id).isNull();
      }
    }
    assertThatThrownBy(() -> Mem0Commands.update(ID, null, null, NOW))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void findAndDeleteUseThePrimaryKey() throws Exception {
    assertThat(Mem0Commands.findById(ID))
        .isEqualTo(
            json(
                "{\"findOne\":{\"filter\":{\"memory_id\":\""
                    + ID
                    + "\"},\"projection\":"
                    + PROJECTION
                    + "}}"));
    assertThat(Mem0Commands.delete(ID))
        .isEqualTo(json("{\"deleteOne\":{\"filter\":{\"memory_id\":\"" + ID + "\"}}}"));
  }

  @Test
  void everyCommandDeserializes() throws Exception {
    assertThat(
            MAPPER.treeToValue(
                Mem0Commands.SPEC.createTable().create("nvidia", "NV-Embed-QA", 1024),
                KeyspaceCommand.class))
        .isNotNull();
    List<JsonNode> tableCommands = new ArrayList<>(Mem0Commands.SPEC.indexes());
    tableCommands.add(
        Mem0Commands.insert(ID, "tea", Map.of("user_id", "u"), Map.of("k", "\"v\""), NOW));
    tableCommands.add(Mem0Commands.search(filter(), "tea", 10, null));
    tableCommands.add(Mem0Commands.search(filter(), "tea", 10, "page-2"));
    tableCommands.add(Mem0Commands.list(filter(), 0, 10));
    tableCommands.add(Mem0Commands.list(filter(), 30, 10));
    tableCommands.add(Mem0Commands.listIds(filter(), 10_000, null));
    tableCommands.add(Mem0Commands.listIds(filter(), 10_001, "page-2"));
    tableCommands.add(Mem0Commands.findById(ID));
    tableCommands.add(Mem0Commands.update(ID, "t", Map.of("k", "1"), NOW));
    tableCommands.add(Mem0Commands.update(ID, null, Map.of(), NOW));
    tableCommands.add(Mem0Commands.delete(ID));
    for (JsonNode command : tableCommands) {
      assertThat(MAPPER.treeToValue(command, CollectionCommand.class))
          .as(command.toString())
          .isNotNull();
    }
  }

  private static List<String> fieldNames(JsonNode node) {
    List<String> names = new ArrayList<>();
    node.fieldNames().forEachRemaining(names::add);
    return names;
  }
}
