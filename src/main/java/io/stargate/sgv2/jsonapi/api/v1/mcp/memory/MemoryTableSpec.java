package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Describes one server-managed memory table: how to create it and its indexes, which columns it
 * must have, and whether the runner may also create its keyspace.
 *
 * @param table the table name
 * @param createTable builds the {@code createTable} command for the configured embedding service
 * @param indexes the index commands, run in list order after the table is created. The vector index
 *     must be last, because a search creates missing indexes only when it finds no vector index
 * @param optionalIndexCommands names of index commands (for example {@code createTextIndex}) whose
 *     failure does not fail the setup
 * @param columns column names that must exist on the table; verified before executing commands or
 *     repairing indexes so an unrelated user table is never altered
 * @param createsKeyspace whether a missing keyspace is a setup trigger for writes and "no memories"
 *     for reads; when false a missing-keyspace error passes through unchanged
 */
public record MemoryTableSpec(
    String table,
    VectorizeTableFactory createTable,
    List<ObjectNode> indexes,
    Set<String> optionalIndexCommands,
    Set<String> columns,
    boolean createsKeyspace) {

  public MemoryTableSpec {
    if (table == null || table.isBlank()) {
      throw new IllegalArgumentException("table must not be blank");
    }
    Objects.requireNonNull(createTable, "createTable must not be null");
    Objects.requireNonNull(indexes, "indexes must not be null");
    if (indexes.isEmpty()) {
      throw new IllegalArgumentException("indexes must not be empty");
    }
    indexes = List.copyOf(indexes);
    optionalIndexCommands =
        Set.copyOf(
            Objects.requireNonNull(
                optionalIndexCommands, "optionalIndexCommands must not be null"));
    Objects.requireNonNull(columns, "columns must not be null");
    if (columns.isEmpty()) {
      throw new IllegalArgumentException("columns must not be empty");
    }
    columns = Set.copyOf(columns);
  }

  /** Builds the {@code createTable} command for an embedding provider, model and dimension. */
  @FunctionalInterface
  public interface VectorizeTableFactory {
    ObjectNode create(String provider, String modelName, int dimension);
  }
}
