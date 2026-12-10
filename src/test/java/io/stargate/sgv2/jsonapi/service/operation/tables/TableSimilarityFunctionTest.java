package io.stargate.sgv2.jsonapi.service.operation.tables;

import static com.datastax.oss.driver.api.querybuilder.QueryBuilder.selectFrom;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import io.stargate.sgv2.jsonapi.api.model.command.CommandContext;
import io.stargate.sgv2.jsonapi.api.model.command.impl.FindOneAndDeleteCommand;
import io.stargate.sgv2.jsonapi.api.model.command.impl.FindOneCommand;
import io.stargate.sgv2.jsonapi.fixtures.testdata.TestData;
import io.stargate.sgv2.jsonapi.service.operation.embeddings.EmbeddingDeferredAction;
import io.stargate.sgv2.jsonapi.service.operation.query.OrderByCqlClause;
import io.stargate.sgv2.jsonapi.service.schema.tables.TableSchemaObject;
import io.stargate.sgv2.jsonapi.service.shredding.NamedValue;
import org.junit.jupiter.api.Test;

class TableSimilarityFunctionTest {

  private static final TestData TEST_DATA = new TestData();

  private static final float[] VECTOR = {0.1f, 0.2f, 0.3f};

  private final TableSchemaObject table = TEST_DATA.schemaObject().tableWithVectorizeVector();
  private final CommandContext<TableSchemaObject> ctx =
      TEST_DATA.commandContext().tableSchemaObjectCommandContext(table);

  @Test
  void vectorizeSortUsesVectorEmbeddedAfterResolve() {
    var orderBy =
        TEST_DATA.annSort().annOrderBy(table, JsonNodeFactory.instance.textNode("text to embed"));
    assertThat(orderBy.sortVector().state()).isEqualTo(NamedValue.NamedValueState.DEFERRED);

    var similarityFunction = TableSimilarityFunction.from(ctx, findOne(true), orderBy);
    assertThat(similarityFunction.canProjectSimilarity()).isTrue();

    // the embedding task supplies the vector after the command is resolved
    ((EmbeddingDeferredAction) orderBy.sortVector().deferredAction()).onSuccess(VECTOR);

    assertThat(selectWith(similarityFunction)).isEqualTo(expectedSelect());
  }

  @Test
  void vectorSortUsesSortVector() {
    var vectorNode = JsonNodeFactory.instance.arrayNode().add(0.1f).add(0.2f).add(0.3f);
    var orderBy = TEST_DATA.annSort().annOrderBy(table, vectorNode);

    var similarityFunction = TableSimilarityFunction.from(ctx, findOne(true), orderBy);

    assertThat(similarityFunction.canProjectSimilarity()).isTrue();
    assertThat(selectWith(similarityFunction)).isEqualTo(expectedSelect());
  }

  @Test
  void noSimilarityWhenNotRequested() {
    var orderBy =
        TEST_DATA.annSort().annOrderBy(table, JsonNodeFactory.instance.textNode("text to embed"));

    var similarityFunction = TableSimilarityFunction.from(ctx, findOne(false), orderBy);

    assertThat(similarityFunction).isSameAs(TableSimilarityFunction.NO_OP);
  }

  @Test
  void noSimilarityWithoutAnnSort() {
    var similarityFunction =
        TableSimilarityFunction.from(ctx, findOne(true), OrderByCqlClause.NO_OP);

    assertThat(similarityFunction).isSameAs(TableSimilarityFunction.NO_OP);
  }

  @Test
  void noSimilarityForCommandWithoutVectorSort() {
    var orderBy =
        TEST_DATA.annSort().annOrderBy(table, JsonNodeFactory.instance.textNode("text to embed"));

    var similarityFunction =
        TableSimilarityFunction.from(ctx, new FindOneAndDeleteCommand(null, null, null), orderBy);

    assertThat(similarityFunction).isSameAs(TableSimilarityFunction.NO_OP);
  }

  @Test
  void annSortOnColumnWithoutVectorDefinitionFails() {
    var orderBy =
        TEST_DATA.annSort().annOrderBy(table, JsonNodeFactory.instance.textNode("text to embed"));
    // a table with no vector columns, the resolver never builds an ANN sort for it
    var keyValueCtx =
        TEST_DATA
            .commandContext()
            .tableSchemaObjectCommandContext(TEST_DATA.schemaObject().keyValue());

    assertThatThrownBy(() -> TableSimilarityFunction.from(keyValueCtx, findOne(true), orderBy))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "No vector column definition for ANN sort column: "
                + TEST_DATA.names.CQL_VECTOR_COLUMN.asCql(true));
  }

  private static FindOneCommand findOne(boolean includeSimilarity) {
    return new FindOneCommand(
        null, null, null, new FindOneCommand.Options(includeSimilarity, false));
  }

  private String selectWith(TableSimilarityFunction similarityFunction) {
    var select =
        selectFrom(TEST_DATA.names.KEYSPACE_NAME, TEST_DATA.names.TABLE_NAME)
            .column(TEST_DATA.names.COL_PARTITION_KEY_1);
    return similarityFunction.apply(select).asCql();
  }

  private String expectedSelect() {
    return "SELECT %s,similarity_cosine(%s,[0.1, 0.2, 0.3]) AS %s FROM %s.%s"
        .formatted(
            TEST_DATA.names.COL_PARTITION_KEY_1.asCql(true),
            TEST_DATA.names.CQL_VECTOR_COLUMN.asCql(true),
            CqlIdentifier.fromCql(TableSimilarityFunction.SIMILARITY_SCORE_ALIAS).asCql(true),
            TEST_DATA.names.KEYSPACE_NAME.asCql(true),
            TEST_DATA.names.TABLE_NAME.asCql(true));
  }
}
