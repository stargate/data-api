package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Optional;
import org.junit.jupiter.api.Test;

public class MemoryFrameworkTest {

  @Test
  void keyspaceAndPropertiesPerFramework() {
    assertThat(MemoryFramework.MEM0.id()).isEqualTo("mem0");
    assertThat(MemoryFramework.MEM0.keyspace()).isEqualTo("mcp_mem0");
    assertThat(MemoryFramework.SUPERMEMORY.keyspace()).isEqualTo("mcp_supermemory");
    assertThat(MemoryFramework.MNEMOVERSE.keyspace()).isEqualTo("mcp_mnemoverse");
    assertThat(MemoryFramework.SUPERMEMORY.rootPathProperty())
        .isEqualTo("quarkus.mcp.server.supermemory.http.root-path");
    assertThat(MemoryFramework.MNEMOVERSE.endpointPathProperty())
        .isEqualTo("stargate.jsonapi.mcp.mnemoverse-endpoint-path");
    assertThat(MemoryFramework.fromId("mem0")).contains(MemoryFramework.MEM0);
    assertThat(MemoryFramework.fromId("MEM0")).isEmpty();
    assertThat(MemoryFramework.fromId(" mem0")).isEmpty();
    assertThat(MemoryFramework.fromId("nope")).isEqualTo(Optional.empty());
    assertThat(MemoryFramework.fromId(null)).isEmpty();
  }
}
