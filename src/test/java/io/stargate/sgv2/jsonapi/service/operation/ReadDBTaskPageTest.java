package io.stargate.sgv2.jsonapi.service.operation;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.stargate.sgv2.jsonapi.api.model.command.CommandContext;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.CommandStatus;
import io.stargate.sgv2.jsonapi.api.model.command.impl.FindOneCommand;
import io.stargate.sgv2.jsonapi.exception.ErrorCode;
import io.stargate.sgv2.jsonapi.exception.SortException;
import io.stargate.sgv2.jsonapi.fixtures.testdata.TestData;
import io.stargate.sgv2.jsonapi.service.operation.embeddings.EmbeddingDeferredAction;
import io.stargate.sgv2.jsonapi.service.operation.filters.table.codecs.JSONCodecRegistries;
import io.stargate.sgv2.jsonapi.service.operation.query.OrderByCqlClause;
import io.stargate.sgv2.jsonapi.service.operation.tables.TableOrderByANNCqlClause;
import io.stargate.sgv2.jsonapi.service.schema.tables.TableSchemaObject;
import io.stargate.sgv2.jsonapi.service.shredding.CqlNamedValue;
import io.stargate.sgv2.jsonapi.service.shredding.CqlNamedValueContainer;
import io.stargate.sgv2.jsonapi.service.shredding.CqlVectorNamedValue;
import io.stargate.sgv2.jsonapi.service.shredding.JsonNamedValue;
import io.stargate.sgv2.jsonapi.service.shredding.JsonNodeDecoder;
import io.stargate.sgv2.jsonapi.service.shredding.NamedValue;
import io.stargate.sgv2.jsonapi.service.shredding.collections.JsonPath;
import io.stargate.sgv2.jsonapi.testresource.NoGlobalResourcesTestProfile;
import org.junit.jupiter.api.Test;

// Quarkus provides the config the command context reads for request tracing
@QuarkusTest
@TestProfile(NoGlobalResourcesTestProfile.Impl.class)
public class ReadDBTaskPageTest {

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
  void vectorizeSortReturnsVectorEmbeddedAfterResolve() {
    var sortVector = sortVector(JsonNodeFactory.instance.textNode("text to embed"));
    assertThat(sortVector.state()).isEqualTo(NamedValue.NamedValueState.DEFERRED);

    var accumulator =
        ReadDBTaskPage.accumulator(ctx)
            .mayReturnVector(findOne(true), new TableOrderByANNCqlClause(sortVector, 100));

    // the embedding task supplies the vector after the command is resolved
    ((EmbeddingDeferredAction) sortVector.deferredAction()).onSuccess(VECTOR);

    assertThat(resultFrom(accumulator).status().get(CommandStatus.SORT_VECTOR)).isEqualTo(VECTOR);
  }

  @Test
  void vectorSortReturnsSortVector() {
    var vectorNode = JsonNodeFactory.instance.arrayNode().add(0.1f).add(0.2f).add(0.3f);
    var sortVector = sortVector(vectorNode);

    var accumulator =
        ReadDBTaskPage.accumulator(ctx)
            .mayReturnVector(findOne(true), new TableOrderByANNCqlClause(sortVector, 100));

    assertThat(resultFrom(accumulator).status().get(CommandStatus.SORT_VECTOR)).isEqualTo(VECTOR);
  }

  @Test
  void noSortVectorWhenNotRequested() {
    var vectorNode = JsonNodeFactory.instance.arrayNode().add(0.1f).add(0.2f).add(0.3f);
    var sortVector = sortVector(vectorNode);

    var accumulator =
        ReadDBTaskPage.accumulator(ctx)
            .mayReturnVector(findOne(false), new TableOrderByANNCqlClause(sortVector, 100));

    assertThat(resultFrom(accumulator).status()).doesNotContainKey(CommandStatus.SORT_VECTOR);
  }

  @Test
  void noSortVectorWithoutAnnSort() {
    var accumulator =
        ReadDBTaskPage.accumulator(ctx).mayReturnVector(findOne(true), OrderByCqlClause.NO_OP);

    assertThat(resultFrom(accumulator).status()).doesNotContainKey(CommandStatus.SORT_VECTOR);
  }

  private static FindOneCommand findOne(boolean includeSortVector) {
    return new FindOneCommand(
        null, null, null, new FindOneCommand.Options(false, includeSortVector));
  }

  private static CommandResult resultFrom(ReadDBTaskPage.Accumulator<TableSchemaObject> acc) {
    return acc.singleResponse(true).getResults().get();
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
}
