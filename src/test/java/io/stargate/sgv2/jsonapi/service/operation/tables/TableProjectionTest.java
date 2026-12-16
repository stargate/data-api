package io.stargate.sgv2.jsonapi.service.operation.tables;

import static com.datastax.oss.driver.api.querybuilder.QueryBuilder.selectFrom;
import static org.assertj.core.api.Assertions.assertThat;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import io.stargate.sgv2.jsonapi.api.model.command.impl.FindOneCommand;
import io.stargate.sgv2.jsonapi.fixtures.testdata.TestData;
import io.stargate.sgv2.jsonapi.service.operation.embeddings.EmbeddingDeferredAction;
import org.junit.jupiter.api.Test;

class TableProjectionTest {

  private static final TestData TEST_DATA = new TestData();

  @Test
  void selectScoresRowsAgainstVectorizeSortAfterEmbedding() {
    var table = TEST_DATA.schemaObject().tableWithVectorizeVector();
    var ctx = TEST_DATA.commandContext().tableSchemaObjectCommandContext(table);
    var orderBy =
        TEST_DATA.annSort().annOrderBy(table, JsonNodeFactory.instance.textNode("text to embed"));
    // project only the key so the select has one fixed column
    var projection =
        JsonNodeFactory.instance
            .objectNode()
            .put(TEST_DATA.names.COL_PARTITION_KEY_1.asInternal(), 1);
    var command =
        new FindOneCommand(null, projection, null, new FindOneCommand.Options(true, false));

    var tableProjection = TableProjection.fromDefinition(ctx, new ObjectMapper(), command, orderBy);
    // the embedding task supplies the vector after the projection is built
    ((EmbeddingDeferredAction) orderBy.sortVector().deferredAction())
        .onSuccess(new float[] {0.1f, 0.2f, 0.3f});

    var select =
        tableProjection.apply(
            selectFrom(TEST_DATA.names.KEYSPACE_NAME, TEST_DATA.names.TABLE_NAME));
    assertThat(select.asCql())
        .isEqualTo(
            "SELECT %s,similarity_cosine(%s,[0.1, 0.2, 0.3]) AS %s FROM %s.%s"
                .formatted(
                    TEST_DATA.names.COL_PARTITION_KEY_1.asCql(true),
                    TEST_DATA.names.CQL_VECTOR_COLUMN.asCql(true),
                    CqlIdentifier.fromCql(TableSimilarityFunction.SIMILARITY_SCORE_ALIAS)
                        .asCql(true),
                    TEST_DATA.names.KEYSPACE_NAME.asCql(true),
                    TEST_DATA.names.TABLE_NAME.asCql(true)));
  }
}
