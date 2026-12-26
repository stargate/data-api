package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.uuid.Generators;
import io.quarkus.test.junit.QuarkusTest;
import io.stargate.sgv2.jsonapi.api.model.command.CollectionCommand;
import io.stargate.sgv2.jsonapi.api.model.command.KeyspaceCommand;
import jakarta.inject.Inject;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

@QuarkusTest
class MemoryCommandsTest {
  private static final UUID ID = Generators.timeBasedEpochGenerator().generate();
  private static final Instant NOW = Instant.parse("2026-12-10T10:15:30Z");

  @Inject ObjectMapper objectMapper;

  private JsonNode json(String text) throws Exception {
    return objectMapper.readTree(text);
  }

  @Test
  void createTableHasNamespacePartitionAndNewestFirst() throws Exception {
    JsonNode body = MemoryCommands.createTable("nvidia", "NV-Embed-QA", 1024).get("createTable");

    assertThat(body.get("name").asText()).isEqualTo("agent_memory");
    JsonNode definition = body.get("definition");
    assertThat(definition.get("primaryKey"))
        .isEqualTo(json("{\"partitionBy\":[\"namespace\"],\"partitionSort\":{\"memory_id\":-1}}"));
    JsonNode columns = definition.get("columns");
    assertThat(columns.get("content_vector"))
        .isEqualTo(
            json(
                "{\"type\":\"vector\",\"dimension\":1024,\"service\":{\"provider\":\"nvidia\",\"modelName\":\"NV-Embed-QA\"}}"));
    assertThat(columns.get("namespace")).isEqualTo(json("{\"type\":\"text\"}"));
    assertThat(columns.get("memory_id")).isEqualTo(json("{\"type\":\"uuid\"}"));
    assertThat(columns.get("content")).isEqualTo(json("{\"type\":\"text\"}"));
    assertThat(columns.get("metadata"))
        .isEqualTo(json("{\"type\":\"map\",\"keyType\":\"text\",\"valueType\":\"text\"}"));
    assertThat(columns.get("created_at")).isEqualTo(json("{\"type\":\"timestamp\"}"));
    assertThat(columns.get("updated_at")).isEqualTo(json("{\"type\":\"timestamp\"}"));
    assertThat(body.get("options").get("ifNotExists").asBoolean()).isTrue();
  }

  @Test
  void createIndexesAreIdempotentAndOrdered() {
    List<com.fasterxml.jackson.databind.node.ObjectNode> commands = MemoryCommands.createIndexes();

    assertThat(commands).hasSize(3);
    // A search creates missing indexes only when the vector index is missing, so it is last.
    String[] names = {"createIndex", "createTextIndex", "createVectorIndex"};
    String[] columns = {"metadata", "content", "content_vector"};
    String[] indexNames = {
      "agent_memory_metadata", "agent_memory_content_text", "agent_memory_content_vector"
    };
    for (int i = 0; i < 3; i++) {
      JsonNode command = commands.get(i);
      assertThat(command.fieldNames()).toIterable().containsExactly(names[i]);
      JsonNode body = command.get(names[i]);
      assertThat(body.get("name").asText()).isEqualTo(indexNames[i]);
      assertThat(body.get("definition").get("column").asText()).isEqualTo(columns[i]);
      assertThat(body.get("options").get("ifNotExists").asBoolean()).isTrue();
    }
  }

  @Test
  void insertWritesContentToBothColumns() {
    JsonNode document =
        MemoryCommands.insert("n", ID, "hello", Map.of("k", "v"), NOW)
            .get("insertOne")
            .get("document");

    assertThat(document.get("namespace").asText()).isEqualTo("n");
    assertThat(document.get("memory_id").asText()).isEqualTo(ID.toString());
    assertThat(document.get("content").asText()).isEqualTo("hello");
    assertThat(document.get("content_vector").asText()).isEqualTo("hello");
    assertThat(document.get("metadata").get("k").asText()).isEqualTo("v");
    assertThat(document.get("created_at").asText()).isEqualTo("2026-12-10T10:15:30Z");
    assertThat(document.get("updated_at").asText()).isEqualTo("2026-12-10T10:15:30Z");
  }

  @Test
  void insertUsesEmptyMetadataWhenNull() throws Exception {
    JsonNode document =
        MemoryCommands.insert("n", ID, "hello", null, NOW).get("insertOne").get("document");

    assertThat(document.get("metadata")).isEqualTo(json("{}"));
  }

  @Test
  void searchFiltersNamespaceAndMetadataEntries() throws Exception {
    JsonNode body = MemoryCommands.search("n", "q", 5, Map.of("k", "v")).get("find");

    assertThat(body.get("filter"))
        .isEqualTo(json("{\"namespace\":\"n\",\"metadata\":{\"$all\":[[\"k\",\"v\"]]}}"));
    assertThat(body.get("sort")).isEqualTo(json("{\"content_vector\":\"q\"}"));
    assertThat(body.get("options")).isEqualTo(json("{\"limit\":5,\"includeSimilarity\":true}"));
    assertReadProjection(body.get("projection"));
  }

  @Test
  void searchWithoutMetadataFiltersNamespaceOnly() throws Exception {
    assertThat(MemoryCommands.search("n", "q", 5, null).get("find").get("filter"))
        .isEqualTo(json("{\"namespace\":\"n\"}"));
    assertThat(MemoryCommands.search("n", "q", 5, Map.of()).get("find").get("filter"))
        .isEqualTo(json("{\"namespace\":\"n\"}"));
  }

  @Test
  void listHasNoSortAndUsesLimit() throws Exception {
    JsonNode body = MemoryCommands.list("n", 20).get("find");

    assertThat(body.has("sort")).isFalse();
    assertThat(body.get("filter")).isEqualTo(json("{\"namespace\":\"n\"}"));
    assertThat(body.get("options").get("limit").asInt()).isEqualTo(20);
    assertReadProjection(body.get("projection"));
  }

  @Test
  void listContinuesFromAPageState() throws Exception {
    JsonNode body = MemoryCommands.list("n", 20, "page-2").get("find");

    assertThat(body.get("options")).isEqualTo(json("{\"limit\":20,\"pageState\":\"page-2\"}"));
    assertThat(body.get("filter")).isEqualTo(json("{\"namespace\":\"n\"}"));
    assertThat(MemoryCommands.list("n", 20, null)).isEqualTo(MemoryCommands.list("n", 20));
  }

  @Test
  void findByKeyFiltersBothKeyColumns() throws Exception {
    JsonNode body = MemoryCommands.findByKey("n", ID).get("findOne");

    assertThat(body.get("filter"))
        .isEqualTo(json("{\"namespace\":\"n\",\"memory_id\":\"" + ID + "\"}"));
    assertReadProjection(body.get("projection"));
  }

  @Test
  void updateSetsOnlyProvidedFields() throws Exception {
    JsonNode contentOnly = MemoryCommands.update("n", ID, "new", null, NOW).get("updateOne");
    assertThat(contentOnly.get("filter"))
        .isEqualTo(json("{\"namespace\":\"n\",\"memory_id\":\"" + ID + "\"}"));
    assertThat(contentOnly.get("update"))
        .isEqualTo(
            json(
                "{\"$set\":{\"content\":\"new\",\"content_vector\":\"new\",\"updated_at\":\"2026-12-10T10:15:30Z\"}}"));

    JsonNode metadataOnly =
        MemoryCommands.update("n", ID, null, Map.of("a", "b"), NOW).get("updateOne");
    assertThat(metadataOnly.get("update"))
        .isEqualTo(
            json(
                "{\"$set\":{\"metadata\":{\"a\":\"b\"},\"updated_at\":\"2026-12-10T10:15:30Z\"}}"));
  }

  @Test
  void updateRejectsNothingToChange() {
    assertThatThrownBy(() -> MemoryCommands.update("n", ID, null, null, NOW))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void deleteFiltersBothKeyColumns() throws Exception {
    assertThat(MemoryCommands.delete("n", ID).get("deleteOne").get("filter"))
        .isEqualTo(json("{\"namespace\":\"n\",\"memory_id\":\"" + ID + "\"}"));
  }

  @Test
  void everyCommandDeserializes() throws Exception {
    assertThat(
            objectMapper.treeToValue(
                MemoryCommands.createTable("nvidia", "NV-Embed-QA", 1024), KeyspaceCommand.class))
        .isNotNull();
    var tableCommands = new java.util.ArrayList<JsonNode>(MemoryCommands.createIndexes());
    tableCommands.add(MemoryCommands.insert("n", ID, "c", Map.of("k", "v"), NOW));
    tableCommands.add(MemoryCommands.search("n", "q", 5, Map.of("k", "v")));
    tableCommands.add(MemoryCommands.search("n", "q", 5, null));
    tableCommands.add(MemoryCommands.list("n", 20));
    tableCommands.add(MemoryCommands.list("n", 20, "page-2"));
    tableCommands.add(MemoryCommands.findByKey("n", ID));
    tableCommands.add(MemoryCommands.update("n", ID, "c", null, NOW));
    tableCommands.add(MemoryCommands.update("n", ID, null, Map.of("a", "b"), NOW));
    tableCommands.add(MemoryCommands.delete("n", ID));
    for (JsonNode command : tableCommands) {
      assertThat(objectMapper.treeToValue(command, CollectionCommand.class))
          .as(command.toString())
          .isNotNull();
    }
  }

  private void assertReadProjection(JsonNode projection) throws Exception {
    assertThat(projection)
        .isEqualTo(
            json(
                "{\"namespace\":1,\"memory_id\":1,\"content\":1,\"metadata\":1,\"created_at\":1,\"updated_at\":1}"));
    assertThat(projection.has("content_vector")).isFalse();
  }
}
