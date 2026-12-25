package io.stargate.sgv2.jsonapi.api.v1.mcp.memory;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Set;

/**
 * Describes one server-managed memory table: how to create it and its indexes, and whether the
 * runner may also create its keyspace.
 *
 * @param table the table name
 * @param createTable builds the {@code createTable} command for the configured embedding service
 * @param indexes the index commands, run in list order after the table is created. The vector index
 *     must be last, because a search creates missing indexes only when it finds no vector index
 * @param optionalIndexCommands names of index commands (for example {@code createTextIndex}) whose
 *     failure does not fail the setup
 * @param createsKeyspace whether a missing keyspace is a setup trigger for writes and "no memories"
 *     for reads; when false a missing-keyspace error passes through unchanged
 */
public record MemoryTableSpec(
    String table,
    VectorizeTableFactory createTable,
    List<ObjectNode> indexes,
    Set<String> optionalIndexCommands,
    boolean createsKeyspace) {

  /** Builds the {@code createTable} command for an embedding provider, model and dimension. */
  @FunctionalInterface
  public interface VectorizeTableFactory {
    ObjectNode create(String provider, String modelName, int dimension);
  }
}
