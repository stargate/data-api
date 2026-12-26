package io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.mem0;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.quarkiverse.mcp.server.ToolResponse;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.MemoryOutcome;
import io.stargate.sgv2.jsonapi.api.v1.mcp.memory.compat.CompatArgs;
import io.stargate.sgv2.jsonapi.config.OperationsConfig;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Parses the subset of Mem0's filter language the Mem0-compatible endpoint supports into scopes.
 *
 * <p>Shapes are a flat object (keys ANDed), {@code {"AND":[...]}} and {@code {"OR":[...]}}. Leaves
 * are the four ids (equality or {@code in}), {@code created_at} and {@code updated_at} ({@code
 * gte}, {@code lte}, {@code gt}, {@code lt}) and {@code metadata} equality. Each {@code OR} branch
 * becomes one {@link Mem0Scope} (emitting {@code $in} for multi-value id lists); the total scope
 * combinations across all branches are capped at {@value #MAX_SCOPES}, and the total Data API
 * comparison expressions are bounded by {@code maxFilterProperties}.
 */
public final class Mem0Filters {

  /** The user a read or add falls back to when a branch names none of user, agent, or run. */
  public static final String DEFAULT_USER = "mem0-mcp";

  /**
   * The most scope combinations one call may cover across all {@code OR} branches and {@code in}
   * lists.
   */
  public static final int MAX_SCOPES = 10;

  private static final JsonNodeFactory F = JsonNodeFactory.instance;
  private static final List<String> ID_KEYS = List.of("user_id", "agent_id", "app_id", "run_id");
  private static final List<String> READ_ID_KEYS = List.of("user_id", "agent_id", "run_id");
  private static final Set<String> RANGE_OPERATORS = Set.of("gte", "gt", "lte", "lt");
  private static final Set<String> METADATA_OPERATORS =
      Set.of("in", "nin", "ne", "gt", "gte", "lt", "lte", "contains", "icontains", "eq");

  private Mem0Filters() {}

  /**
   * Parses {@code filters} and ANDs {@code topLevelIds} into every branch using the default Data
   * API filter-expression limit ({@value OperationsConfig#DEFAULT_MAX_FILTER_SIZE}).
   */
  public static MemoryOutcome<List<Mem0Scope>> parse(
      String tool, JsonNode filters, Map<String, String> topLevelIds) {
    return parse(tool, filters, topLevelIds, OperationsConfig.DEFAULT_MAX_FILTER_SIZE);
  }

  /**
   * Parses {@code filters} and ANDs {@code topLevelIds} into every branch.
   *
   * @param tool name of the calling tool, used in not-supported errors
   * @param filters the Mem0 {@code filters} argument; null, JSON null or an empty object mean none
   * @param topLevelIds the id arguments given beside {@code filters} (a null map or null values
   *     mean not given)
   * @param maxFilterProperties maximum Data API comparison expressions permitted in one filter
   * @return 1 to {@value #MAX_SCOPES} branch scopes covering at most {@value #MAX_SCOPES} scope
   *     combinations, or a failed outcome
   */
  public static MemoryOutcome<List<Mem0Scope>> parse(
      String tool, JsonNode filters, Map<String, String> topLevelIds, int maxFilterProperties) {
    try {
      return MemoryOutcome.ok(new Parser(tool, maxFilterProperties).parse(filters, topLevelIds));
    } catch (Reject r) {
      return MemoryOutcome.failed(r.response);
    }
  }

  /**
   * One Data API filter that selects the rows of all the scopes: the scope's own filter for one
   * scope, else one {@code $or} with one branch per scope.
   *
   * <p>A branch with more than one condition is one {@code $and}, one condition per entry, and a
   * range's two bounds are two entries. The Data API does not AND the keys of an object inside
   * {@code $or}: it adds every key, and every operator of a key, to the {@code $or} itself, so
   * {@code {"$or":[{"a":1,"b":2},{"c":3}]}} reads as {@code a=1 OR b=2 OR c=3} and would return
   * rows of other scopes. At the top level the keys are ANDed, so one scope needs no rewrite.
   */
  public static ObjectNode toSingleFilter(List<Mem0Scope> scopes) {
    if (scopes == null || scopes.isEmpty()) {
      throw new IllegalArgumentException("At least one scope is needed.");
    }
    if (scopes.size() == 1) {
      return scopes.get(0).toFilter();
    }
    ArrayNode branches = F.arrayNode();
    scopes.forEach(scope -> branches.add(orBranch(scope.toFilter())));
    return F.objectNode().set("$or", branches);
  }

  /**
   * The scope filter as one {@code $or} branch: itself for one condition, else {@code
   * {"$and":[...]}} with one condition per entry. An object of operators on one key (a range) is
   * split into one entry per operator.
   */
  private static ObjectNode orBranch(ObjectNode filter) {
    ArrayNode conditions = F.arrayNode();
    filter
        .properties()
        .forEach(
            field -> {
              JsonNode value = field.getValue();
              boolean operators =
                  value.isObject()
                      && value.size() > 1
                      && value.propertyStream().allMatch(op -> op.getKey().startsWith("$"));
              if (operators) {
                value
                    .properties()
                    .forEach(
                        op ->
                            conditions.add(
                                F.objectNode()
                                    .set(
                                        field.getKey(),
                                        F.objectNode().set(op.getKey(), op.getValue()))));
              } else {
                conditions.add(F.objectNode().set(field.getKey(), value));
              }
            });
    return conditions.size() == 1
        ? (ObjectNode) conditions.get(0)
        : F.objectNode().set("$and", conditions);
  }

  /** Carries the ready-made error response out of the parsing code. */
  private static final class Reject extends RuntimeException {
    private final transient ToolResponse response;

    Reject(ToolResponse response) {
      super(null, null, false, false);
      this.response = response;
    }
  }

  /** The conditions of one branch: id value sets, time ranges and metadata entries. */
  private static final class Conditions {
    final Map<String, Set<String>> ids = new LinkedHashMap<>();
    Mem0Scope.TimeRange createdAt;
    Mem0Scope.TimeRange updatedAt;
    final Map<String, String> metadata = new LinkedHashMap<>();

    /** Both sets of conditions must hold; a combination that can match nothing is rejected. */
    Conditions and(Conditions other) {
      Conditions merged = new Conditions();
      ids.forEach((k, v) -> merged.ids.put(k, new LinkedHashSet<>(v)));
      other.ids.forEach(
          (key, values) -> {
            Set<String> mine = merged.ids.get(key);
            if (mine == null) {
              merged.ids.put(key, new LinkedHashSet<>(values));
              return;
            }
            Set<String> common = new LinkedHashSet<>(mine);
            common.retainAll(values);
            if (common.isEmpty()) {
              throw new Reject(
                  CompatArgs.invalid(
                      "'"
                          + key
                          + "' is given as "
                          + mine
                          + " and as "
                          + values
                          + " for one scope; the two cannot both hold, so nothing could match."
                          + " Top-level id arguments are ANDed into every branch of 'filters'."));
            }
            merged.ids.put(key, common);
          });
      merged.createdAt = intersect(createdAt, other.createdAt);
      merged.updatedAt = intersect(updatedAt, other.updatedAt);
      merged.metadata.putAll(metadata);
      other.metadata.forEach(
          (key, value) -> {
            String existing = merged.metadata.putIfAbsent(key, value);
            if (existing != null && !existing.equals(value)) {
              throw new Reject(
                  CompatArgs.invalid(
                      "'metadata' key '"
                          + key
                          + "' is given as "
                          + existing
                          + " and as "
                          + value
                          + " for one scope, so nothing could match."));
            }
          });
      return merged;
    }

    private static Mem0Scope.TimeRange intersect(Mem0Scope.TimeRange a, Mem0Scope.TimeRange b) {
      if (a == null) {
        return b;
      }
      if (b == null) {
        return a;
      }
      Instant from = a.from();
      boolean fromInclusive = a.fromInclusive();
      if (b.from() != null) {
        if (from == null || b.from().isAfter(from)) {
          from = b.from();
          fromInclusive = b.fromInclusive();
        } else if (b.from().equals(from)) {
          fromInclusive &= b.fromInclusive();
        }
      }
      Instant to = a.to();
      boolean toInclusive = a.toInclusive();
      if (b.to() != null) {
        if (to == null || b.to().isBefore(to)) {
          to = b.to();
          toInclusive = b.toInclusive();
        } else if (b.to().equals(to)) {
          toInclusive &= b.toInclusive();
        }
      }
      return new Mem0Scope.TimeRange(from, fromInclusive, to, toInclusive);
    }
  }

  private static final class Parser {
    private final String tool;
    private final int maxFilterProperties;

    Parser(String tool, int maxFilterProperties) {
      this.tool = tool;
      this.maxFilterProperties = maxFilterProperties;
    }

    List<Mem0Scope> parse(JsonNode filters, Map<String, String> topLevelIds) {
      Conditions top = topLevel(topLevelIds);
      boolean noFilters =
          filters == null
              || filters.isNull()
              || filters.isMissingNode()
              || (filters.isObject() && filters.isEmpty());
      if (noFilters) {
        return buildScopes(List.of(top));
      }
      if (!filters.isObject()) {
        throw new Reject(CompatArgs.invalid("'filters' must be an object."));
      }
      return buildScopes(branches(filters, top));
    }

    private Conditions topLevel(Map<String, String> topLevelIds) {
      Conditions top = new Conditions();
      if (topLevelIds == null) {
        return top;
      }
      for (String key : ID_KEYS) {
        String value = topLevelIds.get(key);
        if (value == null) {
          continue;
        }
        CompatArgs.requireNonBlank(key, value).ifPresent(Parser::thrower);
        top.ids.put(key, new LinkedHashSet<>(List.of(value)));
      }
      return top;
    }

    private List<Conditions> branches(JsonNode filters, Conditions top) {
      boolean hasAnd = filters.has("AND");
      boolean hasOr = filters.has("OR");
      if (hasAnd && hasOr) {
        throw new Reject(
            CompatArgs.notSupported(
                tool,
                "filters",
                "'AND' beside 'OR' in one object is not supported (Mem0 silently drops the 'OR');"
                    + " send only 'AND' or 'OR', repeat shared conditions in each 'OR' branch, or"
                    + " pass shared ids as top-level arguments."));
      }
      Conditions base = top.and(leaves(filters, true));
      if (hasAnd) {
        Conditions all = base;
        for (JsonNode item : list(filters, "AND")) {
          all = all.and(leaves(item, false));
        }
        return List.of(all);
      }
      if (hasOr) {
        List<JsonNode> items = list(filters, "OR");
        if (items.size() > MAX_SCOPES) {
          throw tooMany();
        }
        List<Conditions> branches = new ArrayList<>(items.size());
        for (JsonNode item : items) {
          branches.add(base.and(leaves(item, false)));
        }
        return branches;
      }
      return List.of(base);
    }

    private List<JsonNode> list(JsonNode filters, String operator) {
      JsonNode list = filters.get(operator);
      if (list == null || !list.isArray() || list.isEmpty()) {
        throw new Reject(CompatArgs.invalid("'" + operator + "' must be a non-empty list."));
      }
      List<JsonNode> items = new ArrayList<>();
      list.forEach(
          item -> {
            if (!item.isObject()) {
              throw new Reject(
                  CompatArgs.invalid("Each '" + operator + "' entry must be an object."));
            }
            items.add(item);
          });
      return items;
    }

    /**
     * Reads the leaf conditions of one object; at the root, {@code AND} and {@code OR} are skipped.
     */
    private Conditions leaves(JsonNode node, boolean root) {
      Conditions conditions = new Conditions();
      Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
      while (fields.hasNext()) {
        Map.Entry<String, JsonNode> field = fields.next();
        String key = field.getKey();
        JsonNode value = field.getValue();
        if (ID_KEYS.contains(key)) {
          conditions.ids.put(key, idValues(key, value));
        } else if (key.equals("created_at")) {
          conditions.createdAt = range(key, value);
        } else if (key.equals("updated_at")) {
          conditions.updatedAt = range(key, value);
        } else if (key.equals("metadata")) {
          conditions.metadata.putAll(metadata(value));
        } else if (root && (key.equals("AND") || key.equals("OR"))) {
          continue;
        } else if (key.equals("AND") || key.equals("OR")) {
          throw new Reject(
              CompatArgs.notSupported(
                  tool,
                  "filters",
                  "'"
                      + key
                      + "' nested inside an 'AND' or 'OR' branch is not supported; only one level"
                      + " of nesting is."));
        } else {
          throw new Reject(
              CompatArgs.notSupported(
                  tool, "filters", "'" + key + "' is not a supported filter field."));
        }
      }
      return conditions;
    }

    private Set<String> idValues(String key, JsonNode value) {
      Set<String> values = new LinkedHashSet<>();
      if (value.isObject()) {
        Iterator<String> operators = value.fieldNames();
        while (operators.hasNext()) {
          String operator = operators.next();
          if (!operator.equals("in")) {
            throw new Reject(
                CompatArgs.notSupported(
                    tool,
                    "filters",
                    "The operator '"
                        + operator
                        + "' on '"
                        + key
                        + "' is not supported; use an exact value or 'in'."));
          }
        }
        JsonNode in = value.get("in");
        if (in == null || !in.isArray() || in.isEmpty()) {
          throw new Reject(
              CompatArgs.invalid("'" + key + "' with 'in' needs a non-empty list of values."));
        }
        in.forEach(item -> values.add(idValue(key, item)));
      } else {
        values.add(idValue(key, value));
      }
      return values;
    }

    private String idValue(String key, JsonNode value) {
      if (!value.isTextual()) {
        throw new Reject(CompatArgs.invalid("'" + key + "' values must be strings."));
      }
      String text = value.asText();
      CompatArgs.requireNonBlank(key, text).ifPresent(Parser::thrower);
      if (text.equals("*")) {
        throw new Reject(
            CompatArgs.notSupported(
                tool, "filters", "The wildcard \"*\" on '" + key + "' is not supported."));
      }
      return text;
    }

    private Mem0Scope.TimeRange range(String field, JsonNode value) {
      if (value.isTextual() && value.asText().equals("*")) {
        throw new Reject(
            CompatArgs.notSupported(
                tool, "filters", "The wildcard \"*\" on '" + field + "' is not supported."));
      }
      if (!value.isObject() || value.isEmpty()) {
        throw new Reject(
            CompatArgs.invalid(
                "'" + field + "' must be an object with 'gte', 'lte', 'gt' or 'lt'."));
      }
      Mem0Scope.TimeRange range = null;
      Iterator<Map.Entry<String, JsonNode>> fields = value.fields();
      while (fields.hasNext()) {
        Map.Entry<String, JsonNode> operator = fields.next();
        String op = operator.getKey();
        if (!RANGE_OPERATORS.contains(op)) {
          throw new Reject(
              CompatArgs.notSupported(
                  tool,
                  "filters",
                  "The operator '"
                      + op
                      + "' on '"
                      + field
                      + "' is not supported; use 'gte', 'lte', 'gt' or 'lt'."));
        }
        Instant instant = instant(field, op, operator.getValue());
        Mem0Scope.TimeRange one =
            switch (op) {
              case "gte" -> new Mem0Scope.TimeRange(instant, true, null, false);
              case "gt" -> new Mem0Scope.TimeRange(instant, false, null, false);
              case "lte" -> new Mem0Scope.TimeRange(null, false, instant, true);
              case "lt" -> new Mem0Scope.TimeRange(null, false, instant, false);
              default -> throw new IllegalStateException("Unexpected range operator: " + op);
            };
        range = range == null ? one : Conditions.intersect(range, one);
      }
      return range;
    }

    private Instant instant(String field, String operator, JsonNode value) {
      String where = field + "." + operator;
      if (!value.isTextual()) {
        throw new Reject(
            CompatArgs.invalid("'" + where + "' must be an ISO-8601 timestamp or date string."));
      }
      String text = value.asText().trim();
      Instant parsed = parseInstant(text);
      if (parsed == null) {
        throw new Reject(
            CompatArgs.invalid(
                "'" + where + "' is not an ISO-8601 timestamp or date: '" + text + "'."));
      }
      // Cassandra stores millisecond timestamps. For a timestamp with sub-millisecond nanos
      // (m < p < m + 1ms), integer-millisecond rows match:
      //   gte p  <=>  >= m + 1ms    gt p  <=>  > m
      //   lte p  <=>  <= m          lt p  <=>  < m + 1ms
      boolean roundUp = operator.equals("gte") || operator.equals("lt");
      Instant millis;
      try {
        millis = parsed.truncatedTo(ChronoUnit.MILLIS);
        if (roundUp && parsed.getNano() % 1_000_000 != 0) {
          millis = millis.plusMillis(1);
        }
        millis.toEpochMilli();
      } catch (ArithmeticException | DateTimeException e) {
        throw new Reject(
            CompatArgs.invalid(
                "'" + where + "' timestamp is out of supported range: '" + text + "'."));
      }
      return millis;
    }

    private static Instant parseInstant(String text) {
      try {
        return Instant.parse(text);
      } catch (DateTimeParseException ignored) {
        // try the other accepted forms
      }
      try {
        return OffsetDateTime.parse(text).toInstant();
      } catch (DateTimeParseException ignored) {
        // try the other accepted forms
      }
      try {
        return LocalDateTime.parse(text).toInstant(ZoneOffset.UTC);
      } catch (DateTimeParseException ignored) {
        // try the other accepted forms
      }
      try {
        return LocalDate.parse(text).atStartOfDay().toInstant(ZoneOffset.UTC);
      } catch (DateTimeParseException ignored) {
        return null;
      }
    }

    private Map<String, String> metadata(JsonNode value) {
      if (!value.isObject()) {
        throw new Reject(CompatArgs.invalid("'metadata' must be an object."));
      }
      Map<String, String> entries = new LinkedHashMap<>();
      Iterator<Map.Entry<String, JsonNode>> fields = value.fields();
      while (fields.hasNext()) {
        Map.Entry<String, JsonNode> field = fields.next();
        JsonNode entry = field.getValue();
        if (entry.isTextual() && entry.asText().equals("*")) {
          throw new Reject(
              CompatArgs.notSupported(
                  tool,
                  "filters",
                  "The wildcard \"*\" on metadata '" + field.getKey() + "' is not supported."));
        }
        if (entry.isObject()) {
          for (Iterator<String> names = entry.fieldNames(); names.hasNext(); ) {
            String operator = names.next();
            if (METADATA_OPERATORS.contains(operator)) {
              throw new Reject(
                  CompatArgs.notSupported(
                      tool,
                      "filters",
                      "The operator '"
                          + operator
                          + "' on metadata '"
                          + field.getKey()
                          + "' is not supported; metadata filters are exact matches."));
            }
          }
        }
        entries.put(field.getKey(), Mem0Metadata.encodeValue(entry));
      }
      return entries;
    }

    private List<Mem0Scope> buildScopes(List<Conditions> branches) {
      List<Mem0Scope> scopes = new ArrayList<>(branches.size());
      long totalCombinations = 0;
      int totalExpressions = 0;
      for (Conditions branch : branches) {
        Map<String, Set<String>> branchIds = new LinkedHashMap<>(branch.ids);
        if (READ_ID_KEYS.stream().noneMatch(branchIds::containsKey)) {
          // Match add_memory and upstream mem0-mcp: reads without user_id, agent_id, or run_id
          // scope to the default user so app_id or date-only filters stay bounded.
          Map<String, Set<String>> withDefault = new LinkedHashMap<>();
          withDefault.put(Mem0Commands.USER_ID, new LinkedHashSet<>(List.of(DEFAULT_USER)));
          withDefault.putAll(branchIds);
          branchIds = withDefault;
        }
        long count = 1;
        for (Set<String> values : branchIds.values()) {
          count *= values.size();
          if (count > MAX_SCOPES) {
            break;
          }
        }
        totalCombinations += count;
        if (totalCombinations > MAX_SCOPES) {
          throw tooMany();
        }
        Mem0Scope scope =
            new Mem0Scope(branchIds, branch.createdAt, branch.updatedAt, branch.metadata);
        totalExpressions += scope.expressionCount();
        if (totalExpressions > maxFilterProperties) {
          throw new Reject(
              CompatArgs.notSupported(
                  tool,
                  "filters",
                  "The filters produce "
                      + totalExpressions
                      + " filter conditions, exceeding the server limit of "
                      + maxFilterProperties
                      + "."));
        }
        scopes.add(scope);
      }
      return scopes;
    }

    private Reject tooMany() {
      return new Reject(
          CompatArgs.notSupported(
              tool,
              "filters",
              "The filters expand to more than "
                  + MAX_SCOPES
                  + " scopes (each 'OR' branch adds scopes and 'in' list lengths multiply within"
                  + " a branch); at most "
                  + MAX_SCOPES
                  + " are supported."));
    }

    private static void thrower(ToolResponse response) {
      throw new Reject(response);
    }
  }
}
