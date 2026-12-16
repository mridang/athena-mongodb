package io.github.mridang.athena.mongodb;

import com.amazonaws.athena.connector.lambda.QueryStatusChecker;
import com.amazonaws.athena.connector.lambda.data.BlockAllocator;
import com.amazonaws.athena.connector.lambda.data.BlockWriter;
import com.amazonaws.athena.connector.lambda.data.SchemaBuilder;
import com.amazonaws.athena.connector.lambda.domain.Split;
import com.amazonaws.athena.connector.lambda.domain.TableName;
import com.amazonaws.athena.connector.lambda.domain.predicate.ValueSet;
import com.amazonaws.athena.connector.lambda.handlers.GlueMetadataHandler;
import com.amazonaws.athena.connector.lambda.metadata.GetDataSourceCapabilitiesRequest;
import com.amazonaws.athena.connector.lambda.metadata.GetDataSourceCapabilitiesResponse;
import com.amazonaws.athena.connector.lambda.metadata.GetSplitsRequest;
import com.amazonaws.athena.connector.lambda.metadata.GetSplitsResponse;
import com.amazonaws.athena.connector.lambda.metadata.GetTableLayoutRequest;
import com.amazonaws.athena.connector.lambda.metadata.GetTableRequest;
import com.amazonaws.athena.connector.lambda.metadata.GetTableResponse;
import com.amazonaws.athena.connector.lambda.metadata.ListSchemasRequest;
import com.amazonaws.athena.connector.lambda.metadata.ListSchemasResponse;
import com.amazonaws.athena.connector.lambda.metadata.ListTablesRequest;
import com.amazonaws.athena.connector.lambda.metadata.ListTablesResponse;
import com.amazonaws.athena.connector.lambda.metadata.MetadataRequest;
import com.amazonaws.athena.connector.lambda.metadata.glue.GlueFieldLexer;
import com.amazonaws.athena.connector.lambda.metadata.optimizations.DataSourceOptimizations;
import com.amazonaws.athena.connector.lambda.metadata.optimizations.OptimizationSubType;
import com.amazonaws.athena.connector.lambda.metadata.optimizations.pushdown.LimitPushdownSubType;
import com.amazonaws.athena.connector.lambda.security.EncryptionKeyFactory;
import com.google.common.collect.ImmutableMap;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Aggregates;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.jetbrains.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.athena.AthenaClient;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;

/** Answers Athena's questions about databases, tables, columns and splits. */
public final class MongoMetadataHandler extends GlueMetadataHandler {

  static final String CONNECTION_PROPERTY = "connStr";
  static final String COLLECTIONS_PROPERTY = "collections";
  static final String DEFAULT_CONNECTION = "default_mongodb";

  private static final Logger logger = LoggerFactory.getLogger(MongoMetadataHandler.class);
  private static final String SOURCE_TYPE = "mongodb";
  private static final String METADATA_FLAG = "mongodb-metadata-flag";
  private static final TableFilter TABLE_FILTER =
      table -> table.parameters().containsKey(METADATA_FLAG);

  private final MongoQueryPassthrough passthrough = new MongoQueryPassthrough();
  private final MongoConnectionFactory connections;
  private final GlobHandler globs;
  private final int sampleSize;
  private final int maxSplits;

  /**
   * Creates the handler for a Lambda function.
   *
   * @param config the environment of the function
   */
  public MongoMetadataHandler(Map<String, String> config) {
    super(SOURCE_TYPE, config);
    this.connections = MongoConnectionFactory.registered(config);
    this.globs = new GlobHandler(config.getOrDefault("GLOB_PATTERN", ""));
    this.sampleSize = Integer.parseInt(config.getOrDefault("SCHEMA_INFERENCE_NUM_DOCS", "100"));
    this.maxSplits = Integer.parseInt(config.getOrDefault("MAX_SPLITS", "10"));
  }

  MongoMetadataHandler(
      GlueClient glue,
      MongoConnectionFactory connections,
      EncryptionKeyFactory keys,
      SecretsManagerClient secrets,
      AthenaClient athena,
      Map<String, String> config) {
    super(glue, keys, secrets, athena, SOURCE_TYPE, "spill-bucket", "spill-prefix", config);
    this.connections = connections;
    this.globs = new GlobHandler(config.getOrDefault("GLOB_PATTERN", ""));
    this.sampleSize = Integer.parseInt(config.getOrDefault("SCHEMA_INFERENCE_NUM_DOCS", "100"));
    this.maxSplits = Integer.parseInt(config.getOrDefault("MAX_SPLITS", "10"));
  }

  private String connectionTemplate(MetadataRequest request) {
    String template =
        configOptions.getOrDefault(request.getCatalogName(), configOptions.get(DEFAULT_CONNECTION));
    if (template == null) {
      throw new IllegalStateException(
          "Set the " + DEFAULT_CONNECTION + " environment variable to a connection string");
    }
    return template;
  }

  private MongoClient client(MetadataRequest request) {
    return connections.getOrCreate(
        MongoConnectionFactory.resolve(
            connectionTemplate(request), getCachableSecretsManager()::getSecret));
  }

  private static Stream<String> userCollections(MongoDatabase database) {
    return database
        .listCollectionNames()
        .authorizedCollections(true)
        .into(new ArrayList<>())
        .stream()
        .filter(name -> !name.startsWith("system."));
  }

  private List<String> collectionsOf(MongoDatabase database, String table) {
    return userCollections(database).filter(name -> globs.belongsTo(table, name)).sorted().toList();
  }

  @Override
  public GetDataSourceCapabilitiesResponse doGetDataSourceCapabilities(
      BlockAllocator allocator, GetDataSourceCapabilitiesRequest request) {
    ImmutableMap.Builder<String, List<OptimizationSubType>> capabilities = ImmutableMap.builder();
    capabilities.put(
        DataSourceOptimizations.SUPPORTS_LIMIT_PUSHDOWN.withSupportedSubTypes(
            LimitPushdownSubType.INTEGER_CONSTANT));
    if (MongoQueryPassthrough.enabled(configOptions)) {
      passthrough.addQueryPassthroughCapabilityIfEnabled(capabilities, configOptions);
    }
    return new GetDataSourceCapabilitiesResponse(request.getCatalogName(), capabilities.build());
  }

  @Override
  public ListSchemasResponse doListSchemaNames(
      BlockAllocator allocator, ListSchemasRequest request) {
    Collection<String> names =
        client(request).listDatabaseNames().into(new LinkedHashSet<String>());
    return new ListSchemasResponse(request.getCatalogName(), names);
  }

  @Override
  public ListTablesResponse doListTables(BlockAllocator allocator, ListTablesRequest request) {
    List<String> names =
        userCollections(MongoConnectionFactory.database(client(request), request.getSchemaName()))
            .map(globs::tableFor)
            .distinct()
            .sorted()
            .toList();
    int from =
        request.getNextToken() == null
            ? 0
            : Math.min(names.size(), Integer.parseInt(request.getNextToken()));
    int to =
        request.getPageSize() < 0
            ? names.size()
            : (int) Math.min(names.size(), (long) from + request.getPageSize());
    return new ListTablesResponse(
        request.getCatalogName(),
        names.subList(from, to).stream()
            .map(table -> new TableName(request.getSchemaName(), table))
            .toList(),
        to < names.size() ? Integer.toString(to) : null);
  }

  @Override
  public GetTableResponse doGetTable(BlockAllocator allocator, GetTableRequest request) {
    if (request.isQueryPassthrough()) {
      return doGetQueryPassthroughSchema(allocator, request);
    }
    Schema glue = glueSchema(allocator, request);
    String table = request.getTableName().getTableName();
    MongoDatabase database =
        MongoConnectionFactory.database(client(request), request.getTableName().getSchemaName());
    Schema schema =
        glue != null
            ? glue
            : inferSchema(database, collectionsOf(database, table), globs.fieldsOf(table));
    return new GetTableResponse(request.getCatalogName(), request.getTableName(), schema);
  }

  @Override
  public GetTableResponse doGetQueryPassthroughSchema(
      BlockAllocator allocator, GetTableRequest request) {
    Map<String, String> arguments =
        passthrough.verified(configOptions, request.getQueryPassthroughArguments());
    MongoDatabase database =
        MongoConnectionFactory.database(
            client(request), arguments.get(MongoQueryPassthrough.DATABASE));
    return new GetTableResponse(
        request.getCatalogName(),
        request.getTableName(),
        inferSchema(database, List.of(arguments.get(MongoQueryPassthrough.COLLECTION)), Set.of()));
  }

  private @Nullable Schema glueSchema(BlockAllocator allocator, GetTableRequest request) {
    if (getAwsGlue() == null) {
      return null;
    }
    try {
      return super.doGetTable(allocator, request, TABLE_FILTER).getSchema();
    } catch (Exception e) {
      logger.info("No Glue table for {}, inferring the schema", request.getTableName());
      return null;
    }
  }

  private Schema inferSchema(
      MongoDatabase database, List<String> collections, Set<String> derived) {
    SchemaInferrer inferrer = new SchemaInferrer();
    for (String collection : collections) {
      database
          .getCollection(collection)
          .aggregate(List.of(Aggregates.sample(sampleSize)))
          .forEach(inferrer::add);
    }
    List<Field> fields = inferrer.fields();
    if (fields.isEmpty()) {
      throw new IllegalArgumentException(
          "No documents found to infer the columns of " + collections);
    }
    SchemaBuilder schema = SchemaBuilder.newBuilder();
    fields.stream().filter(field -> !derived.contains(field.getName())).forEach(schema::addField);
    derived.forEach(schema::addStringField);
    return schema.build();
  }

  @Override
  protected Field convertField(String name, String glueType) {
    return GlueFieldLexer.lex(name, glueType);
  }

  @Override
  public void getPartitions(
      BlockWriter writer, GetTableLayoutRequest request, QueryStatusChecker checker) {
    // Tables are not partitioned. Parallelism comes from splits.
  }

  @Override
  public GetSplitsResponse doGetSplits(BlockAllocator allocator, GetSplitsRequest request) {
    String table = request.getTableName().getTableName();
    String source =
        request.getSchema().getCustomMetadata().getOrDefault(SOURCE_TABLE_PROPERTY, table);
    List<String> collections =
        request.getConstraints().isQueryPassThrough()
            ? List.of(
                passthrough
                    .verified(
                        configOptions, request.getConstraints().getQueryPassthroughArguments())
                    .get(MongoQueryPassthrough.COLLECTION))
            : collectionsOf(
                    MongoConnectionFactory.database(
                        client(request), request.getTableName().getSchemaName()),
                    source)
                .stream()
                .filter(name -> mayMatch(name, request.getConstraints().getSummary()))
                .toList();

    int count = Math.max(1, Math.min(maxSplits, collections.size()));
    Set<Split> splits =
        IntStream.range(0, count)
            .mapToObj(
                offset ->
                    IntStream.iterate(offset, i -> i < collections.size(), i -> i + count)
                        .mapToObj(collections::get)
                        .collect(Collectors.joining("\n")))
            .map(
                group ->
                    Split.newBuilder(makeSpillLocation(request), makeEncryptionKey())
                        .add(CONNECTION_PROPERTY, connectionTemplate(request))
                        .add(COLLECTIONS_PROPERTY, group)
                        .build())
            .collect(Collectors.toUnmodifiableSet());
    return new GetSplitsResponse(request.getCatalogName(), splits);
  }

  private boolean mayMatch(String collection, Map<String, ValueSet> constraints) {
    return globs.valuesOf(collection).entrySet().stream()
        .allMatch(
            entry -> {
              ValueSet constraint = constraints.get(entry.getKey());
              return constraint == null || constraint.containsValue(entry.getValue());
            });
  }
}
