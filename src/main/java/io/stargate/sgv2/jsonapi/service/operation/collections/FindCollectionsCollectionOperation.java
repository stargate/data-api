package io.stargate.sgv2.jsonapi.service.operation.collections;

import static io.stargate.sgv2.jsonapi.exception.ErrorFormatters.errFmtKeyspaces;
import static io.stargate.sgv2.jsonapi.exception.ErrorFormatters.errVars;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.smallrye.mutiny.Uni;
import io.stargate.sgv2.jsonapi.api.model.command.CommandContext;
import io.stargate.sgv2.jsonapi.api.model.command.CommandResult;
import io.stargate.sgv2.jsonapi.api.model.command.CommandStatus;
import io.stargate.sgv2.jsonapi.api.model.command.impl.CreateCollectionCommand;
import io.stargate.sgv2.jsonapi.api.model.command.tracing.RequestTracing;
import io.stargate.sgv2.jsonapi.api.request.RequestContext;
import io.stargate.sgv2.jsonapi.exception.SchemaException;
import io.stargate.sgv2.jsonapi.service.cqldriver.CQLSessionCache;
import io.stargate.sgv2.jsonapi.service.cqldriver.executor.QueryExecutor;
import io.stargate.sgv2.jsonapi.service.operation.Operation;
import io.stargate.sgv2.jsonapi.service.schema.KeyspaceSchemaObject;
import io.stargate.sgv2.jsonapi.service.schema.collections.CollectionSchemaObject;
import io.stargate.sgv2.jsonapi.service.schema.collections.spec.SuperShreddingTablePredicate;
import java.util.List;
import java.util.function.Supplier;

/**
 * Find collection operation. Uses {@link CQLSessionCache} to fetch all valid jsonapi tables for a
 * namespace. The schema check against the table is done in the {@link
 * SuperShreddingTablePredicate}.
 *
 * @param explain - returns collection options if `true`; returns only collection names if `false`
 * @param objectMapper {@link ObjectMapper}
 * @param cqlSessionCache {@link CQLSessionCache}
 * @param tableMatcher {@link SuperShreddingTablePredicate}
 * @param commandContext {@link CommandContext}
 */
public record FindCollectionsCollectionOperation(
    boolean explain,
    ObjectMapper objectMapper,
    CQLSessionCache cqlSessionCache,
    SuperShreddingTablePredicate tableMatcher,
    CommandContext<KeyspaceSchemaObject> commandContext)
    implements Operation {

  // shared table matcher instance
  // TODO: if this is static why does the record that have an instance variable passed by the ctor
  // below ?
  private static final SuperShreddingTablePredicate TABLE_MATCHER =
      new SuperShreddingTablePredicate();

  public FindCollectionsCollectionOperation(
      boolean explain,
      ObjectMapper objectMapper,
      CQLSessionCache cqlSessionCache,
      CommandContext<KeyspaceSchemaObject> commandContext) {
    this(explain, objectMapper, cqlSessionCache, TABLE_MATCHER, commandContext);
  }

  /** {@inheritDoc} */
  @Override
  public Uni<Supplier<CommandResult>> execute(
      RequestContext requestContext, QueryExecutor queryExecutor) {

    return queryExecutor
        .getDriverMetadata(requestContext)
        .map(
            metadata -> {
              var keyspaceMetadata =
                  metadata
                      .getKeyspaces()
                      .get(commandContext.schemaObject().identifier().keyspace());
              if (keyspaceMetadata == null) {
                throw SchemaException.Code.UNKNOWN_KEYSPACE.get(
                    errVars(
                        commandContext.schemaObject(),
                        vars -> vars.put("allKeyspaces", errFmtKeyspaces(metadata))));
              }
              var collections =
                  keyspaceMetadata.getTables().values().stream()
                      .filter(tableMatcher)
                      .map(
                          table ->
                              CollectionSchemaObject.getCollectionSettings(
                                  requestContext, table, objectMapper))
                      .toList();
              return new Result(explain, collections);
            });
  }

  // simple result wrapper
  private record Result(boolean explain, List<CollectionSchemaObject> collections)
      implements Supplier<CommandResult> {

    @Override
    public CommandResult get() {

      var builder = CommandResult.statusOnlyBuilder(RequestTracing.NO_OP);
      if (explain) {
        final List<CreateCollectionCommand> createCollectionCommands =
            collections.stream()
                .map(CollectionSchemaObject::collectionSettingToCreateCollectionCommand)
                .toList();
        builder.addStatus(CommandStatus.EXISTING_COLLECTIONS, createCollectionCommands);
      } else {
        List<String> tables =
            collections.stream()
                .map(schemaObject -> (schemaObject.identifier().table().asInternal()))
                .toList();
        builder.addStatus(CommandStatus.EXISTING_COLLECTIONS, tables);
      }
      return builder.build();
    }
  }
}
