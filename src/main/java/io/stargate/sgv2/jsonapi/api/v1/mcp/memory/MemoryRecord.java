package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Map;

/**
 * One agent memory as returned to MCP clients. JSON field names are snake_case; {@code score} is
 * present when the backend returns {@code $similarity} (currently omitted for table vectorize-text
 * sorts).
 */
public record MemoryRecord(
    @JsonProperty("memory_id") String memoryId,
    @JsonProperty("namespace") String namespace,
    @JsonProperty("content") String content,
    @JsonProperty("metadata") Map<String, String> metadata,
    @JsonProperty("score") @JsonInclude(JsonInclude.Include.NON_NULL) Double score,
    @JsonProperty("created_at") String createdAt,
    @JsonProperty("updated_at") String updatedAt) {}
