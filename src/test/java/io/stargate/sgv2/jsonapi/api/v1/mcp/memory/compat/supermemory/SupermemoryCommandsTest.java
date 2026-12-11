package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.supermemory;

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

class SupermemoryCommandsTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final UUID ID = UUID.fromString("0193b2c4-1111-7000-8000-000000000001");
  private static final Instant NOW = Instant.parse("2026-12-10T10:15:30Z");

  private static JsonNode json(String text) throws Exception {
    return MAPPER.readTree(text);
  }

  @Test
  void tableSpecMatchesSpec() throws Exception {
    MemoryTableSpec spec = SupermemoryCommands.SPEC;

    assertThat(spec.table()).isEqualTo("memories");
    assertThat(spec.createsKeyspace()).isTrue();
    assertThat(spec.optionalIndexCommands()).isEmpty();
    assertThat(spec.indexes())
        .containsExactly(
            (ObjectNode)
                json(
                    "{\"createVectorIndex\":{\"name\":\"memories_content_vector\","
                        + "\"definition\":{\"column\":\"content_vector\"},"
                        + "\"options\":{\"ifNotExists\":true}}}"));
    assertThat(spec.createTable().create("nvidia", "NV-Embed-QA", 1024))
        .isEqualTo(
            json(
                "{\"createTable\":{\"name\":\"memories\",\"definition\":{"
                    + "\"columns\":{"
                    + "\"container_tag\":{\"type\":\"text\"},"
                    + "\"memory_id\":{\"type\":\"uuid\"},"
                    + "\"content\":{\"type\":\"text\"},"
                    + "\"content_vector\":{\"type\":\"vector\",\"dimension\":1024,"
                    + "\"service\":{\"provider\":\"nvidia\",\"modelName\":\"NV-Embed-QA\"}},"
                    + "\"created_at\":{\"type\":\"timestamp\"},"
                    + "\"updated_at\":{\"type\":\"timestamp\"}},"
                    + "\"primaryKey\":{\"partitionBy\":[\"container_tag\"],"
                    + "\"partitionSort\":{\"memory_id\":-1}}},"
                    + "\"options\":{\"ifNotExists\":true}}}"));
  }

  @Test
  void searchFiltersOnContainerAndSortsByVector() throws Exception {
    JsonNode body = SupermemoryCommands.search("work", "tea", 10).get("find");

    assertThat(body.get("filter")).isEqualTo(json("{\"container_tag\":\"work\"}"));
    assertThat(body.get("sort")).isEqualTo(json("{\"content_vector\":\"tea\"}"));
    assertThat(body.get("options")).isEqualTo(json("{\"limit\":10}"));
    assertThat(body.get("projection"))
        .isEqualTo(
            json(
                "{\"container_tag\":1,\"memory_id\":1,\"content\":1,\"created_at\":1,"
                    + "\"updated_at\":1}"));
  }

  @Test
  void everyCommandDeserializes() throws Exception {
    assertThat(
            MAPPER.treeToValue(
                SupermemoryCommands.SPEC.createTable().create("nvidia", "NV-Embed-QA", 1024),
                KeyspaceCommand.class))
        .isNotNull();
    List<JsonNode> tableCommands = new ArrayList<>(SupermemoryCommands.SPEC.indexes());
    tableCommands.add(SupermemoryCommands.insert("work", ID, "tea", NOW));
    tableCommands.add(SupermemoryCommands.search("work", "tea", 10));
    tableCommands.add(SupermemoryCommands.list("work", 20, null));
    tableCommands.add(SupermemoryCommands.list("work", 20, "page-2"));
    tableCommands.add(SupermemoryCommands.listIds("work", null));
    tableCommands.add(SupermemoryCommands.listIds("work", "page-2"));
    tableCommands.add(SupermemoryCommands.findByKey("work", ID));
    tableCommands.add(SupermemoryCommands.delete("work", ID));
    for (JsonNode command : tableCommands) {
      assertThat(MAPPER.treeToValue(command, CollectionCommand.class))
          .as(command.toString())
          .isNotNull();
    }
  }
}
