package io.stargate.sgv2.jsonapi.service.operation.tables;

import static com.datastax.oss.driver.api.querybuilder.QueryBuilder.literal;

import com.datastax.oss.driver.api.querybuilder.select.Select;
import com.datastax.oss.driver.api.querybuilder.select.Selector;
import io.stargate.sgv2.jsonapi.api.model.command.CommandContext;
import io.stargate.sgv2.jsonapi.api.model.command.Projectable;
import io.stargate.sgv2.jsonapi.api.model.command.VectorSortable;
import io.stargate.sgv2.jsonapi.service.operation.query.OrderByCqlClause;
import io.stargate.sgv2.jsonapi.service.schema.tables.TableSchemaObject;
import io.stargate.sgv2.jsonapi.service.shredding.CqlVectorNamedValue;
import java.util.Objects;
import java.util.function.Function;

public interface TableSimilarityFunction extends Function<Select, Select> {

  TableSimilarityFunction NO_OP = new TableSimilarityFunctionNoOp();

  // Make a unique constant string as similarity score function alias in cql statement
  // E.G. SELECT id,similarity_euclidean(vector_type,[0.2, 0.15, 0.3]) AS
  // similarityScore1699123456789 from xxx;
  String SIMILARITY_SCORE_ALIAS = "similarityScore" + System.currentTimeMillis();

  /**
   * Uses the vector from the resolved ANN sort, not the command's sort clause, because a vectorize
   * sort only gets its vector when the embedding task runs, after the command is resolved.
   */
  static <CmdT extends Projectable> TableSimilarityFunction from(
      CommandContext<TableSchemaObject> ctx, CmdT command, OrderByCqlClause orderBy) {

    if (!(command instanceof VectorSortable vectorSortable)
        || !vectorSortable.includeSimilarityScore().orElse(false)) {
      return NO_OP;
    }
    if (!(orderBy instanceof TableOrderByANNCqlClause annOrderBy)) {
      // nothing to score rows against even if they asked for the similarity score
      return NO_OP;
    }

    var sortVector = annOrderBy.sortVector();
    // the sort resolver only builds an ANN sort on a vector column
    var vectorColDefinition =
        ctx.schemaObject()
            .vectorConfig()
            .getColumnDefinition(sortVector.name())
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "No vector column definition for ANN sort column: "
                            + sortVector.name().asCql(true)));

    // similarityFunction is from index, default to cosine.
    return new TableSimilarityFunctionImpl(
        sortVector, vectorColDefinition.similarityFunction().cqlProjectionFunction());
  }

  boolean canProjectSimilarity();

  class TableSimilarityFunctionImpl implements TableSimilarityFunction {
    private final CqlVectorNamedValue sortVector;
    private final String function;

    public TableSimilarityFunctionImpl(CqlVectorNamedValue sortVector, String function) {
      this.sortVector = Objects.requireNonNull(sortVector, "sortVector must not be null");
      this.function = Objects.requireNonNull(function, "function must not be null");
    }

    @Override
    public Select apply(Select select) {
      // read the vector here, the statement is built after any vectorize sort is embedded
      return select
          .function(function, Selector.column(sortVector.name()), literal(sortVector.cqlVector()))
          .as(SIMILARITY_SCORE_ALIAS);
    }

    @Override
    public boolean canProjectSimilarity() {
      return true;
    }
  }

  public class TableSimilarityFunctionNoOp implements TableSimilarityFunction {
    @Override
    public Select apply(Select select) {
      return select;
    }

    @Override
    public boolean canProjectSimilarity() {
      return false;
    }
  }
}
