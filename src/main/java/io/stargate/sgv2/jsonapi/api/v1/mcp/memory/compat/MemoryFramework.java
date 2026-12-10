package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat;

import java.util.Arrays;
import java.util.Optional;

/** The agent-memory frameworks that get their own MCP endpoint under {@code /v1/mcp/common}. */
public enum MemoryFramework {
  MEM0("mem0"),
  SUPERMEMORY("supermemory"),
  MNEMOVERSE("mnemoverse");

  private final String id;

  MemoryFramework(String id) {
    this.id = id;
  }

  /** The framework id, also used as the MCP server name. */
  public String id() {
    return id;
  }

  /** The keyspace that holds this framework's memory table. */
  public String keyspace() {
    return "mcp_" + id;
  }

  /** The Quarkus MCP server root-path property for this framework. */
  public String rootPathProperty() {
    return "quarkus.mcp.server." + id + ".http.root-path";
  }

  /** The Data API property holding this framework's endpoint path. */
  public String endpointPathProperty() {
    return "stargate.jsonapi.mcp." + id + "-endpoint-path";
  }

  public static Optional<MemoryFramework> fromId(String id) {
    return Arrays.stream(values()).filter(f -> f.id.equals(id)).findFirst();
  }
}
