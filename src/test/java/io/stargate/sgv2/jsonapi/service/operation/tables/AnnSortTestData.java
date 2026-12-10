package io.stargate.sgv2.jsonapi.service.operation.tables;

import com.fasterxml.jackson.databind.JsonNode;
import io.stargate.sgv2.jsonapi.exception.ErrorCode;
import io.stargate.sgv2.jsonapi.exception.SortException;
import io.stargate.sgv2.jsonapi.fixtures.testdata.TestData;
import io.stargate.sgv2.jsonapi.fixtures.testdata.TestDataSuplier;
import io.stargate.sgv2.jsonapi.service.operation.filters.table.codecs.JSONCodecRegistries;
import io.stargate.sgv2.jsonapi.service.schema.tables.TableSchemaObject;
import io.stargate.sgv2.jsonapi.service.shredding.CqlNamedValue;
import io.stargate.sgv2.jsonapi.service.shredding.CqlNamedValueContainer;
import io.stargate.sgv2.jsonapi.service.shredding.CqlVectorNamedValue;
import io.stargate.sgv2.jsonapi.service.shredding.JsonNamedValue;
import io.stargate.sgv2.jsonapi.service.shredding.JsonNodeDecoder;
import io.stargate.sgv2.jsonapi.service.shredding.collections.JsonPath;

/** Builds an ANN sort on the vector column the same way the table sort resolver does. */
public class AnnSortTestData extends TestDataSuplier {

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

  public AnnSortTestData(TestData testData) {
    super(testData);
  }

  /**
   * ANN sort on {@link io.stargate.sgv2.jsonapi.fixtures.testdata.TestDataNames#CQL_VECTOR_COLUMN},
   * the sort vector is deferred when the sort value is text to vectorize.
   */
  public TableOrderByANNCqlClause annOrderBy(TableSchemaObject table, JsonNode sortValue) {
    var jsonNamedValue =
        new JsonNamedValue(
            JsonPath.from(names.CQL_VECTOR_COLUMN.asInternal()), JsonNodeDecoder.DEFAULT);
    jsonNamedValue.bind(table);
    jsonNamedValue.prepare(sortValue);

    var sortVector =
        new CqlVectorNamedValue(
            names.CQL_VECTOR_COLUMN, JSONCodecRegistries.DEFAULT_REGISTRY, NO_ERRORS_EXPECTED);
    sortVector.bind(table);
    sortVector.prepare(jsonNamedValue);
    return new TableOrderByANNCqlClause(sortVector, 100);
  }
}
