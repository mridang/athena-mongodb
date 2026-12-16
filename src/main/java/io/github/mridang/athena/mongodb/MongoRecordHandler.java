package io.github.mridang.athena.mongodb;

import com.amazonaws.athena.connector.lambda.QueryStatusChecker;
import com.amazonaws.athena.connector.lambda.data.BlockSpiller;
import com.amazonaws.athena.connector.lambda.domain.Split;
import com.amazonaws.athena.connector.lambda.domain.predicate.ValueSet;
import com.amazonaws.athena.connector.lambda.handlers.RecordHandler;
import com.amazonaws.athena.connector.lambda.records.ReadRecordsRequest;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.Field;
import org.bson.Document;
import software.amazon.awssdk.services.athena.AthenaClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;

/** Streams the documents of a split back to Athena. */
public final class MongoRecordHandler extends RecordHandler {

  private static final String SOURCE_TYPE = "mongodb";

  private final MongoQueryPassthrough passthrough = new MongoQueryPassthrough();
  private final MongoConnectionFactory connections;
  private final GlobHandler globs;
  private final int batchSize;
  private final boolean caseInsensitive;

  /**
   * Creates the handler for a Lambda function.
   *
   * @param config the environment of the function
   */
  public MongoRecordHandler(Map<String, String> config) {
    this(
        S3Client.create(),
        SecretsManagerClient.create(),
        AthenaClient.create(),
        MongoConnectionFactory.registered(config),
        config);
  }

  MongoRecordHandler(
      S3Client s3,
      SecretsManagerClient secrets,
      AthenaClient athena,
      MongoConnectionFactory connections,
      Map<String, String> config) {
    super(s3, secrets, athena, SOURCE_TYPE, config);
    this.connections = connections;
    this.globs = new GlobHandler(config.getOrDefault("GLOB_PATTERN", ""));
    this.batchSize = Integer.parseInt(config.getOrDefault("MONGO_QUERY_BATCH_SIZE", "1000"));
    this.caseInsensitive =
        Boolean.parseBoolean(config.getOrDefault("disable_projection_and_casing", "false"));
  }

  @Override
  protected void readWithConstraint(
      BlockSpiller spiller, ReadRecordsRequest request, QueryStatusChecker checker) {
    Split split = request.getSplit();
    String template = split.getProperty(MongoMetadataHandler.CONNECTION_PROPERTY);
    String collections = split.getProperty(MongoMetadataHandler.COLLECTIONS_PROPERTY);
    if (template == null || collections == null) {
      throw new IllegalArgumentException("The split has no connection or collections");
    }
    if (collections.isEmpty()) {
      return;
    }

    Optional<Map<String, String>> nativeQuery =
        request.getConstraints().isQueryPassThrough()
            ? Optional.of(
                passthrough.verified(
                    configOptions, request.getConstraints().getQueryPassthroughArguments()))
            : Optional.empty();
    MongoDatabase database =
        MongoConnectionFactory.database(
            connections.getOrCreate(
                MongoConnectionFactory.resolve(template, getCachableSecretsManager()::getSecret)),
            nativeQuery
                .map(arguments -> arguments.get(MongoQueryPassthrough.DATABASE))
                .orElseGet(() -> request.getTableName().getSchemaName()));
    long remaining =
        request.getConstraints().hasLimit() ? request.getConstraints().getLimit() : Long.MAX_VALUE;
    AtomicLong written = new AtomicLong();
    List<String> targets =
        nativeQuery
            .map(arguments -> List.of(arguments.get(MongoQueryPassthrough.COLLECTION)))
            .orElseGet(() -> List.of(collections.split("\n")));
    for (String collection : targets) {
      if (!checker.isQueryRunning() || written.get() >= remaining) {
        return;
      }
      Map<String, String> derived = globs.valuesOf(collection);
      Map<String, ValueSet> pushable =
          request.getConstraints().getSummary().entrySet().stream()
              .filter(entry -> !derived.containsKey(entry.getKey()))
              .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue));

      try (MongoCursor<Document> cursor =
          database
              .getCollection(collection)
              .find(
                  nativeQuery
                      .map(arguments -> Document.parse(arguments.get(MongoQueryPassthrough.FILTER)))
                      .orElseGet(
                          () -> caseInsensitive ? new Document() : QueryUtils.makeQuery(pushable)))
              .projection(caseInsensitive ? null : QueryUtils.makeProjection(request.getSchema()))
              .limit(serverLimit(pushable, remaining - written.get()))
              .batchSize((int) Math.min(batchSize, remaining - written.get()))
              .iterator()) {
        while (written.get() < remaining && checker.isQueryRunning() && cursor.hasNext()) {
          Map<String, Object> row = asRow(cursor.next(), derived);
          spiller.writeRows(
              (block, rowNum) -> {
                boolean matched = true;
                for (Field field : request.getSchema().getFields()) {
                  Object value = TypeUtils.coerce(field, row.get(field.getName()));
                  Types.MinorType type = Types.getMinorTypeForArrowType(field.getType());
                  matched &=
                      type == Types.MinorType.LIST || type == Types.MinorType.STRUCT
                          ? block.offerComplexValue(
                              field.getName(), rowNum, DocumentFieldResolver.INSTANCE, value)
                          : block.offerValue(field.getName(), rowNum, value);
                  if (!matched) {
                    return 0;
                  }
                }
                written.incrementAndGet();
                return 1;
              });
        }
      }
    }
  }

  /**
   * MongoDB can apply the limit itself only if no row can be rejected after it is returned. Zero
   * means no limit.
   */
  private static int serverLimit(Map<String, ValueSet> pushable, long remaining) {
    return pushable.isEmpty() && remaining <= Integer.MAX_VALUE ? (int) remaining : 0;
  }

  private Map<String, Object> asRow(Document document, Map<String, String> derived) {
    Map<String, Object> row =
        caseInsensitive ? new TreeMap<>(String.CASE_INSENSITIVE_ORDER) : new HashMap<>();
    row.putAll(document);
    row.putAll(derived);
    return row;
  }
}
