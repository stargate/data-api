package io.stargate.sgv2.jsonapi.exception;

import static io.stargate.sgv2.jsonapi.util.CqlIdentifierUtil.cqlIdentifierToMessageString;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.metadata.schema.ColumnMetadata;
import com.datastax.oss.driver.api.core.metadata.schema.TableMetadata;
import com.datastax.oss.driver.api.core.type.DataType;
import io.stargate.sgv2.jsonapi.api.model.command.table.definition.datatype.ColumnDesc;
import io.stargate.sgv2.jsonapi.config.constants.ErrorConstants.TemplateVars;
import io.stargate.sgv2.jsonapi.service.schema.SchemaObject;
import io.stargate.sgv2.jsonapi.service.schema.UnscopedSchemaObjectIdentifier;
import io.stargate.sgv2.jsonapi.service.schema.tables.ApiColumnDef;
import io.stargate.sgv2.jsonapi.service.schema.tables.ApiColumnDefContainer;
import io.stargate.sgv2.jsonapi.service.schema.tables.ApiDataType;
import io.stargate.sgv2.jsonapi.service.schema.tables.ApiTypeName;
import io.stargate.sgv2.jsonapi.service.shredding.CqlNamedValue;
import io.stargate.sgv2.jsonapi.util.CqlIdentifierUtil;
import java.util.*;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Static helper functions to consistently format objects into strings when building error messages.
 *
 * <p>This is a utility class and should not be instantiated, do static function imports to make it
 * easier to use.
 *
 * <p>Probably want to use the {@link #errVars(SchemaObject, Consumer)} normally, and then call the
 * others from the consumer.
 */
public abstract class ErrorFormatters {

  private ErrorFormatters() {}

  public static final String DELIMITER = ", ";

  public static <T> String errFmtJoin(T[] list, Function<T, String> formatter) {
    return errFmtJoin(Arrays.stream(list).map(formatter).toList());
  }

  public static <T> String errFmtJoin(Collection<T> list, Function<T, String> formatter) {
    return errFmtJoin(list.stream().map(formatter).toList());
  }

  public static <T> String errFmtJoin(Collection<String> list) {
    if (list.isEmpty()) {
      return "[None]";
    }
    return String.join(DELIMITER, list);
  }

  public static String errFmtColumnMetadata(Collection<ColumnMetadata> columns) {
    return errFmtJoin(columns, ErrorFormatters::errFmt);
  }

  public static String errFmtCqlIdentifier(Collection<CqlIdentifier> identifiers) {
    return errFmtJoin(identifiers, ErrorFormatters::errFmt);
  }

  public static String errFmtApiDataType(Collection<? extends ApiDataType> apiDataTypes) {
    return errFmtJoin(apiDataTypes, ErrorFormatters::errFmt);
  }

  public static String errFmtApiColumnDef(ApiColumnDefContainer apiColumnDefs) {
    return errFmtApiColumnDef(apiColumnDefs.values());
  }

  public static String errFmtApiColumnDef(Collection<ApiColumnDef> apiColumnDefs) {
    return errFmtJoin(apiColumnDefs, ErrorFormatters::errFmt);
  }

  public static String errFmtApiTypeName(Collection<ApiTypeName> apiTypeNames) {
    return errFmtJoin(apiTypeNames, ApiTypeName::apiName);
  }

  public static String errFmtColumnDesc(Collection<ColumnDesc> columnDescs) {
    return errFmtJoin(columnDescs, ErrorFormatters::errFmt);
  }

  public static String errFmtCqlNamedValue(Collection<CqlNamedValue> cqlNamedValues) {
    return errFmtJoin(cqlNamedValues, ErrorFormatters::errFmt);
  }

  private static <T> String nullSafe(T target, Function<T, String> toString) {
    return target == null ? "null" : toString.apply(target);
  }

  public static String errFmt(ColumnMetadata column) {
    return nullSafe(column, c -> String.format("%s(%s)", errFmt(c.getName()), errFmt(c.getType())));
  }

  public static String errFmt(CqlIdentifier identifier) {
    return nullSafe(identifier, CqlIdentifierUtil::cqlIdentifierToMessageString);
  }

  public static String errFmt(ApiColumnDef apiColumnDef) {
    return nullSafe(apiColumnDef, a -> String.format("%s(%s)", errFmt(a.name()), errFmt(a.type())));
  }

  public static String errFmt(CqlNamedValue cqlNamedValue) {
    // If there is a bind error we did not have the ApiColumnDef
    return nullSafe(
        cqlNamedValue,
        c ->
            c.state().equals(CqlNamedValue.NamedValueState.BIND_ERROR)
                ? errFmt(c.name())
                : errFmt(c.apiColumnDef()));
  }

  public static String errFmt(ColumnDesc columnDesc) {
    // NOTE: call apiName on the ColumnDesc so unsupported types can return a string
    return nullSafe(columnDesc, ColumnDesc::getApiName);
  }

  /**
   * NOTE: no formatter for a ApiTypeName because unsupported types, so we want to call apiName on
   * the ApDataType
   */
  public static String errFmt(ApiDataType apiDataType) {
    // the safe way to get the  name when the type may be unsupported
    return nullSafe(apiDataType, ApiDataType::apiName);
  }

  public static String errFmt(DataType dataType) {
    // pass false for includeFrozen to avoid using frozen<> when not needed.
    return nullSafe(dataType, d -> d.asCql(false, true));
  }

  public static Map<String, String> errVars(SchemaObject schemaObject) {
    return errVars(schemaObject, null, null);
  }

  public static Map<String, String> errVars(
      SchemaObject schemaObject, Consumer<Map<String, String>> consumer) {
    return errVars(schemaObject, null, consumer);
  }

  public static Map<String, String> errVars(Throwable exception) {
    return errVars(null, exception, null);
  }

  public static Map<String, String> errVars(
      Throwable exception, Consumer<Map<String, String>> consumer) {
    return errVars(null, exception, consumer);
  }

  public static Map<String, String> errVars(SchemaObject schemaObject, Throwable exception) {
    return errVars(schemaObject, exception, null);
  }

  public static Map<String, String> errVars(UnscopedSchemaObjectIdentifier name) {
    return errVars(name, null);
  }

  public static Map<String, String> errVars(
      UnscopedSchemaObjectIdentifier name, Consumer<Map<String, String>> consumer) {

    Map<String, String> map = new HashMap<>();

    String keyspace = cqlIdentifierToMessageString(name.keyspace());
    String table = name.objectName() == null ? "" : cqlIdentifierToMessageString(name.objectName());
    map.put(TemplateVars.KEYSPACE, keyspace);
    map.put(TemplateVars.TABLE, table);
    putKeyspaceAndTable(map, keyspace, table);

    if (consumer != null) {
      consumer.accept(map);
    }
    return map;
  }

  /**
   * Adds variables to a map for the <code>schemaObject</code> and <code>Throwable</code> then calls
   * the consumer to add more.
   *
   * <p>This makes it easy to get basic schema variables into the map and then add more as needed.
   * Remember, we can have more variables in the maps for the template that the template uses, but
   * not the other way around. Example:
   *
   * <pre>
   *     public RuntimeException handle(TableSchemaObject schemaObject, WriteTimeoutException exception) {
   *     return DatabaseException.Code.TABLE_WRITE_TIMEOUT.get(
   *         errVars(
   *             schemaObject, exception,
   *             m -> {
   *               m.put("blockFor", String.valueOf(exception.getBlockFor()));
   *               m.put("received", String.valueOf(exception.getReceived()));
   *             }));
   *   }
   * </pre>
   *
   * @param schemaObject The schema object to get the basic variables from, variables are added for
   *     <code>schemaType</code>, <code>keyspace</code>, and <code>table</code>. May be null.
   * @param exception The exception to get the basic variables from, variables are added for <code>
   *     exceptionClass</code> and <code>errorMessage</code>. May be null.
   * @param consumer The consumer to add more variables to the map. May be null.
   * @return Map with the basic schema object variables and any additional variables added by the
   *     consumer.
   */
  public static Map<String, String> errVars(
      SchemaObject schemaObject, Throwable exception, Consumer<Map<String, String>> consumer) {

    Map<String, String> map = new HashMap<>();
    if (schemaObject != null) {
      map.put(TemplateVars.SCHEMA_TYPE, schemaObject.type().name());
      String keyspace = cqlIdentifierToMessageString(schemaObject.identifier().keyspace());
      CqlIdentifier tableIdentifier = schemaObject.identifier().table();
      String table = tableIdentifier == null ? "" : cqlIdentifierToMessageString(tableIdentifier);
      map.put(TemplateVars.KEYSPACE, keyspace);
      map.put(TemplateVars.TABLE, table);
      putKeyspaceAndTable(map, keyspace, table);
    }
    if (exception != null) {
      map.put(TemplateVars.ERROR_CLASS, exception.getClass().getSimpleName());
      map.put(TemplateVars.ERROR_MESSAGE, exception.getMessage());
    }
    if (consumer != null) {
      consumer.accept(map);
    }

    return map;
  }

  public static Map<String, String> errVars(
      TableMetadata table, Consumer<Map<String, String>> consumer) {

    Map<String, String> map = new HashMap<>();
    String keyspace = CqlIdentifierUtil.cqlIdentifierToMessageString(table.getKeyspace());
    String tableName = CqlIdentifierUtil.cqlIdentifierToMessageString(table.getName());
    map.put(TemplateVars.KEYSPACE, keyspace);
    map.put(TemplateVars.TABLE, tableName);
    putKeyspaceAndTable(map, keyspace, tableName);
    if (consumer != null) {
      consumer.accept(map);
    }

    return map;
  }

  private static void putKeyspaceAndTable(Map<String, String> map, String keyspace, String table) {
    map.put(
        TemplateVars.KEYSPACE_AND_TABLE,
        table == null || table.isEmpty() ? keyspace : keyspace + "." + table);
  }
}
