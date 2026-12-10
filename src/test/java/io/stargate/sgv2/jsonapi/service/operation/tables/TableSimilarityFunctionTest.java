package io.stargate.sgv2.jsonapi.service.operation.tables;

import static com.datastax.oss.driver.api.querybuilder.QueryBuilder.selectFrom;
import static org.assertj.core.api.Assertions.assertThat;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import io.stargate.sgv2.jsonapi.api.model.command.CommandContext;
import io.stargate.sgv2.jsonapi.api.model.command.impl.FindOneCommand;
import io.stargate.sgv2.jsonapi.exception.ErrorCode;
import io.stargate.sgv2.jsonapi.exception.SortException;
import io.stargate.sgv2.jsonapi.fixtures.testdata.TestData;
import io.stargate.sgv2.jsonapi.service.operation.embeddings.EmbeddingDeferredAction;
import io.stargate.sgv2.jsonapi.service.operation.filters.table.codecs.JSONCodecRegistries;
import io.stargate.sgv2.jsonapi.service.operation.query.OrderByCqlClause;
import io.stargate.sgv2.jsonapi.service.schema.tables.TableSchemaObject;
import io.stargate.sgv2.jsonapi.service.shredding.CqlNamedValue;
import io.stargate.sgv2.jsonapi.service.shredding.CqlNamedValueContainer;
import io.stargate.sgv2.jsonapi.service.shredding.CqlVectorNamedValue;
import io.stargate.sgv2.jsonapi.service.shredding.JsonNamedValue;
import io.stargate.sgv2.jsonapi.service.shredding.JsonNodeDecoder;
import io.stargate.sgv2.jsonapi.service.shredding.NamedValue;
import io.stargate.sgv2.jsonapi.service.shredding.collections.JsonPath;
import org.junit.jupiter.api.Test;

class TableSimilarityFunctionTest {

  private static final TestData TEST_DATA = new TestData();

  private static final float[] VECTOR = {0.1f, 0.2f, 0.3f};

  // the sort values are valid, so no named value error is expected
  private static final CqlNamedValue.ErrorStrategy<SortException> NO_ERRORS_EXPECTED =
      new CqlNamedValue.ErrorStrategy<>() {
        @Override
        public ErrorCode<SortException> codeForUnknownColumn() {
          throw new UnsupportedOperationException();
        }

        @Override
        public ErrorCode<SortException> codeForMissingVectorize() {
          throw new UnsupportedOperationException();
        }

        @Override
        public ErrorCode<SortException> codeForMissingCodec() {
          throw new UnsupportedOperationException();
        }

        @Override
        public ErrorCode<SortException> codeForCodecError() {
          throw new UnsupportedOperationException();
        }

        @Override
        public void allChecks(
            TableSchemaObject tableSchemaObject, CqlNamedValueContainer allColumns) {
          throw new UnsupportedOperationException();
        }
      };

  private final TableSchemaObject table =
      TableSchemaObject.from(
          TEST_DATA.tenant().defaultTenant(),
          TEST_DATA.tableMetadata().keyAndVectorizeVector(),
          new ObjectMapper());
  private final CommandContext<TableSchemaObject> ctx =
      TEST_DATA.commandContext().tableSchemaObjectCommandContext(table);

  @Test
  void vectorizeSortUsesVectorEmbeddedAfterResolve() {
    var sortVector = sortVector(JsonNodeFactory.instance.textNode("text to embed"));
    assertThat(sortVector.state()).isEqualTo(NamedValue.NamedValueState.DEFERRED);

    var similarityFunction =
        TableSimilarityFunction.from(
            ctx, findOne(true), new TableOrderByANNCqlClause(sortVector, 100));
    assertThat(similarityFunction.canProjectSimilarity()).isTrue();

    // the embedding task supplies the vector after the command is resolved
    ((EmbeddingDeferredAction) sortVector.deferredAction()).onSuccess(VECTOR);

    assertThat(selectWith(similarityFunction)).isEqualTo(expectedSelect());
  }

  @Test
  void vectorSortUsesSortVector() {
    var vectorNode = JsonNodeFactory.instance.arrayNode().add(0.1f).add(0.2f).add(0.3f);
    var sortVector = sortVector(vectorNode);

    var similarityFunction =
        TableSimilarityFunction.from(
            ctx, findOne(true), new TableOrderByANNCqlClause(sortVector, 100));

    assertThat(similarityFunction.canProjectSimilarity()).isTrue();
    assertThat(selectWith(similarityFunction)).isEqualTo(expectedSelect());
  }

  @Test
  void noSimilarityWhenNotRequested() {
    var sortVector = sortVector(JsonNodeFactory.instance.textNode("text to embed"));

    var similarityFunction =
        TableSimilarityFunction.from(
            ctx, findOne(false), new TableOrderByANNCqlClause(sortVector, 100));

    assertThat(similarityFunction).isSameAs(TableSimilarityFunction.NO_OP);
  }

  @Test
  void noSimilarityWithoutAnnSort() {
    var similarityFunction =
        TableSimilarityFunction.from(ctx, findOne(true), OrderByCqlClause.NO_OP);

    assertThat(similarityFunction).isSameAs(TableSimilarityFunction.NO_OP);
  }

  private static FindOneCommand findOne(boolean includeSimilarity) {
    return new FindOneCommand(
        null, null, null, new FindOneCommand.Options(includeSimilarity, false));
  }

  /** Builds the sort vector the same way the table sort resolver does. */
  private CqlVectorNamedValue sortVector(JsonNode sortValue) {
    var vectorColumn = TEST_DATA.names.CQL_VECTOR_COLUMN;

    var jsonNamedValue =
        new JsonNamedValue(JsonPath.from(vectorColumn.asInternal()), JsonNodeDecoder.DEFAULT);
    jsonNamedValue.bind(table);
    jsonNamedValue.prepare(sortValue);

    var sortVector =
        new CqlVectorNamedValue(
            vectorColumn, JSONCodecRegistries.DEFAULT_REGISTRY, NO_ERRORS_EXPECTED);
    sortVector.bind(table);
    sortVector.prepare(jsonNamedValue);
    return sortVector;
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
