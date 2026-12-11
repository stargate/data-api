package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * One scope of a Mem0 read: the rows that have all the given ids, fall in the time ranges and carry
 * the metadata entries. Several scopes are alternatives (OR).
 *
 * @param ids the given ones of {@code user_id}, {@code agent_id}, {@code app_id}, {@code run_id};
 *     at least one
 * @param createdAt range on {@code created_at}, or null for none
 * @param updatedAt range on {@code updated_at}, or null for none
 * @param metadata metadata entries that must be present, each value already encoded as JSON text by
 *     {@link Mem0Metadata}
 */
public record Mem0Scope(
    Map<String, String> ids,
    TimeRange createdAt,
    TimeRange updatedAt,
    Map<String, String> metadata) {

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  /**
   * @throws IllegalArgumentException when {@code ids} is null or empty: such a scope would select
   *     every memory
   */
  public Mem0Scope {
    if (ids == null || ids.isEmpty()) {
      throw new IllegalArgumentException(
          "A Mem0 scope needs at least one id; without one it would select every memory.");
    }
    ids = Collections.unmodifiableMap(new LinkedHashMap<>(ids));
    metadata =
        metadata == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(metadata));
  }

  /**
   * A time range; either end is nullable (open).
   *
   * @param from lower bound, or null
   * @param fromInclusive true for {@code $gte}, false for {@code $gt}
   * @param to upper bound, or null
   * @param toInclusive true for {@code $lte}, false for {@code $lt}
   */
  public record TimeRange(Instant from, boolean fromInclusive, Instant to, boolean toInclusive) {

    ObjectNode toFilter() {
      ObjectNode range = F.objectNode();
      if (from != null) {
        range.put(fromInclusive ? "$gte" : "$gt", from.toString());
      }
      if (to != null) {
        range.put(toInclusive ? "$lte" : "$lt", to.toString());
      }
      return range;
    }
  }

  /**
   * The Data API table filter for this scope: ids as column equality, ranges as {@code $gt}/{@code
   * $gte}/{@code $lt}/{@code $lte}, and metadata as one map-entries {@code $all} of {@code [key,
   * value]} pairs. The keys are ANDed.
   */
  public ObjectNode toFilter() {
    ObjectNode filter = F.objectNode();
    ids.forEach(filter::put);
    putRange(filter, "created_at", createdAt);
    putRange(filter, "updated_at", updatedAt);
    if (!metadata.isEmpty()) {
      ArrayNode entries = F.arrayNode();
      metadata.forEach((key, value) -> entries.add(F.arrayNode().add(key).add(value)));
      filter.set("metadata", F.objectNode().set("$all", entries));
    }
    return filter;
  }

  private static void putRange(ObjectNode filter, String column, TimeRange range) {
    if (range != null && (range.from() != null || range.to() != null)) {
      filter.set(column, range.toFilter());
    }
  }
}
