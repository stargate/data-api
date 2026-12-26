package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * One branch of a Mem0 read or delete filter: the rows that match all the given id columns (each
 * with one value or a non-empty {@code $in} value set), fall in the time ranges and carry the
 * metadata entries. Several branches are alternatives ({@code $or}).
 *
 * @param ids the given ones of {@code user_id}, {@code agent_id}, {@code app_id}, {@code run_id},
 *     each mapped to a non-empty set of non-blank values; at least one id column is required
 * @param createdAt range on {@code created_at}, or null for none
 * @param updatedAt range on {@code updated_at}, or null for none
 * @param metadata metadata entries that must be present, each value already encoded as JSON text by
 *     {@link Mem0Metadata}
 */
public record Mem0Scope(
    Map<String, Set<String>> ids,
    TimeRange createdAt,
    TimeRange updatedAt,
    Map<String, String> metadata) {

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  /**
   * @throws IllegalArgumentException when {@code ids} is empty, contains unknown id column names or
   *     blank values, or {@code metadata} contains null keys or values
   */
  public Mem0Scope {
    if (ids == null || ids.isEmpty()) {
      throw new IllegalArgumentException(
          "A Mem0 scope needs at least one id; without one it would select every memory.");
    }
    Map<String, Set<String>> validatedIds = new LinkedHashMap<>();
    for (Map.Entry<String, Set<String>> entry : ids.entrySet()) {
      String key = entry.getKey();
      if (key == null || !Mem0Commands.ID_COLUMNS.contains(key)) {
        throw new IllegalArgumentException("Unknown Mem0 id column: " + key);
      }
      Set<String> values = entry.getValue();
      if (values == null || values.isEmpty()) {
        throw new IllegalArgumentException(
            "Mem0 id column '" + key + "' must have at least one value.");
      }
      Set<String> copy = new LinkedHashSet<>();
      for (String value : values) {
        if (value == null || value.isBlank()) {
          throw new IllegalArgumentException(
              "Mem0 id column '" + key + "' must not contain null or blank values.");
        }
        copy.add(value);
      }
      validatedIds.put(key, Collections.unmodifiableSet(copy));
    }
    ids = Collections.unmodifiableMap(validatedIds);
    if (metadata == null || metadata.isEmpty()) {
      metadata = Map.of();
    } else {
      Map<String, String> validatedMeta = new LinkedHashMap<>();
      for (Map.Entry<String, String> entry : metadata.entrySet()) {
        if (entry.getKey() == null || entry.getValue() == null) {
          throw new IllegalArgumentException(
              "Mem0 scope metadata keys and values must not be null.");
        }
        validatedMeta.put(entry.getKey(), entry.getValue());
      }
      metadata = Collections.unmodifiableMap(validatedMeta);
    }
  }

  /** Builds a scope whose ids each match one exact value. */
  public static Mem0Scope ofExactIds(
      Map<String, String> exactIds,
      TimeRange createdAt,
      TimeRange updatedAt,
      Map<String, String> metadata) {
    if (exactIds == null || exactIds.isEmpty()) {
      throw new IllegalArgumentException(
          "A Mem0 scope needs at least one id; without one it would select every memory.");
    }
    Map<String, Set<String>> multi = new LinkedHashMap<>();
    for (Map.Entry<String, String> entry : exactIds.entrySet()) {
      String value = entry.getValue();
      if (value == null || value.isBlank()) {
        throw new IllegalArgumentException(
            "Mem0 id column '" + entry.getKey() + "' must not be null or blank.");
      }
      multi.put(entry.getKey(), Set.of(value));
    }
    return new Mem0Scope(multi, createdAt, updatedAt, metadata);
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

    int boundCount() {
      return (from != null ? 1 : 0) + (to != null ? 1 : 0);
    }
  }

  /** Number of Data API comparison expressions emitted by {@link #toFilter()}. */
  public int expressionCount() {
    return ids.size()
        + (createdAt != null ? createdAt.boundCount() : 0)
        + (updatedAt != null ? updatedAt.boundCount() : 0)
        + (metadata.isEmpty() ? 0 : 1);
  }

  /**
   * The Data API table filter for this scope: single-value ids as column equality, multi-value ids
   * as {@code $in}, ranges as {@code $gt}/{@code $gte}/{@code $lt}/{@code $lte}, and metadata as
   * one map-entries {@code $all} of {@code [key, value]} pairs. The keys are ANDed.
   */
  public ObjectNode toFilter() {
    ObjectNode filter = F.objectNode();
    ids.forEach(
        (column, values) -> {
          if (values.size() == 1) {
            filter.put(column, values.iterator().next());
          } else {
            ArrayNode in = F.arrayNode();
            values.forEach(in::add);
            filter.set(column, F.objectNode().set("$in", in));
          }
        });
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
