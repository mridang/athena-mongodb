package io.github.mridang.athena.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

import com.amazonaws.athena.connector.lambda.data.BlockAllocatorImpl;
import com.amazonaws.athena.connector.lambda.data.BlockUtils;
import com.amazonaws.athena.connector.lambda.domain.TableName;
import com.amazonaws.athena.connector.lambda.domain.predicate.Constraints;
import com.amazonaws.athena.connector.lambda.domain.predicate.EquatableValueSet;
import com.amazonaws.athena.connector.lambda.domain.predicate.ValueSet;
import com.amazonaws.athena.connector.lambda.metadata.GetDataSourceCapabilitiesRequest;
import com.amazonaws.athena.connector.lambda.metadata.GetSplitsRequest;
import com.amazonaws.athena.connector.lambda.metadata.GetTableRequest;
import com.amazonaws.athena.connector.lambda.metadata.ListSchemasRequest;
import com.amazonaws.athena.connector.lambda.metadata.ListTablesRequest;
import com.amazonaws.athena.connector.lambda.security.FederatedIdentity;
import com.amazonaws.athena.connector.lambda.security.LocalKeyFactory;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.arrow.vector.types.Types.MinorType;
import org.apache.arrow.vector.types.pojo.Field;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.services.athena.AthenaClient;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;

@Testcontainers
class MongoMetadataHandlerTest {

  @Container
  private static final MongoDBContainer MONGO =
      new MongoDBContainer(DockerImageName.parse("mongo:8.0"));

  private static final FederatedIdentity IDENTITY =
      new FederatedIdentity(
          "arn", "account", Collections.emptyMap(), Collections.emptyList(), Map.of());

  private final BlockAllocatorImpl allocator = new BlockAllocatorImpl();
  private MongoMetadataHandler handler;

  @BeforeEach
  void seed() {
    try (MongoClient client = MongoClients.create(MONGO.getConnectionString())) {
      client.getDatabase("shop").drop();
      for (String tenant : List.of("1", "2", "3")) {
        client
            .getDatabase("shop")
            .getCollection("orders_" + tenant)
            .insertOne(new Document("total", 10));
      }
      client.getDatabase("shop").getCollection("users").insertOne(new Document("name", "jo"));
    }
    handler = handler(Map.of("GLOB_PATTERN", "orders_{{tenant}}", "MAX_SPLITS", "2"));
  }

  @AfterEach
  void close() {
    allocator.close();
  }

  private MongoMetadataHandler handler(Map<String, String> extra) {
    Map<String, String> config = new java.util.HashMap<>(extra);
    config.put("default_mongodb", MONGO.getConnectionString());
    return new MongoMetadataHandler(
        mock(GlueClient.class),
        new MongoConnectionFactory(Map.of()),
        new LocalKeyFactory(),
        mock(SecretsManagerClient.class),
        mock(AthenaClient.class),
        config);
  }

  @Test
  void advertisesLimitPushdown() {
    assertEquals(
        Set.of("supports_limit_pushdown"),
        handler
            .doGetDataSourceCapabilities(
                allocator, new GetDataSourceCapabilitiesRequest(IDENTITY, "q", "c"))
            .getCapabilities()
            .keySet());
  }

  @Test
  void listsDatabases() {
    assertEquals(
        true,
        handler
            .doListSchemaNames(allocator, new ListSchemasRequest(IDENTITY, "q", "c"))
            .getSchemas()
            .contains("shop"));
  }

  @Test
  void listsTenantCollectionsAsOneTable() {
    assertEquals(
        Set.of(new TableName("shop", "orders_tenant"), new TableName("shop", "users")),
        Set.copyOf(
            handler
                .doListTables(
                    allocator, new ListTablesRequest(IDENTITY, "q", "c", "shop", null, -1))
                .getTables()));
  }

  @Test
  void doesNotListSystemCollections() {
    try (MongoClient client = MongoClients.create(MONGO.getReplicaSetUrl())) {
      MongoDatabase database = client.getDatabase("shop");
      database.runCommand(new Document("profile", 2));
      database.getCollection("users").find().first();
      database.runCommand(new Document("profile", 0));
    }
    assertEquals(
        Set.of(new TableName("shop", "orders_tenant"), new TableName("shop", "users")),
        Set.copyOf(
            handler
                .doListTables(
                    allocator, new ListTablesRequest(IDENTITY, "q", "c", "shop", null, -1))
                .getTables()));
  }

  @Test
  void infersColumnsIncludingTheTenant() throws Exception {
    assertEquals(
        List.of("_id", "total", "tenant"),
        handler
            .doGetTable(allocator, tableRequest("orders_tenant"))
            .getSchema()
            .getFields()
            .stream()
            .map(Field::getName)
            .toList());
  }

  @Test
  void refusesATableWithoutDocuments() {
    assertThrows(
        IllegalArgumentException.class, () -> handler.doGetTable(allocator, tableRequest("nope")));
  }

  @Test
  void spreadsCollectionsOverAtMostMaxSplits() {
    assertEquals(2, splitsFor(Map.of()).size());
  }

  @Test
  void coversEveryCollectionExactlyOnce() {
    assertEquals(
        List.of("orders_1", "orders_2", "orders_3"),
        splitsFor(Map.of()).stream()
            .flatMap(s -> List.of(s.split("\n")).stream())
            .sorted()
            .toList());
  }

  @Test
  void prunesCollectionsByTenant() {
    ValueSet onlyTwo =
        EquatableValueSet.newBuilder(allocator, MinorType.VARCHAR.getType(), true, false)
            .add("2")
            .build();
    assertEquals(List.of("orders_2"), splitsFor(Map.of("tenant", onlyTwo)));
  }

  private List<String> splitsFor(Map<String, ValueSet> constraints) {
    return handler
        .doGetSplits(
            allocator,
            new GetSplitsRequest(
                IDENTITY,
                "q",
                "c",
                new TableName("shop", "orders_tenant"),
                BlockUtils.newEmptyBlock(allocator, "p", MinorType.INT.getType()),
                List.of(),
                new Constraints(constraints, List.of(), List.of(), -1, Map.of(), null),
                null))
        .getSplits()
        .stream()
        .map(split -> split.getProperty("collections"))
        .collect(Collectors.toList());
  }

  private GetTableRequest tableRequest(String table) {
    return new GetTableRequest(IDENTITY, "q", "c", new TableName("shop", table), Map.of());
  }

  @Test
  void findsADatabaseWhoseNameHasCapitals() {
    try (MongoClient client = MongoClients.create(MONGO.getReplicaSetUrl())) {
      client.getDatabase("MixedCase").getCollection("events").insertOne(new Document("a", 1));
      try {
        assertEquals(
            Set.of(new TableName("mixedcase", "events")),
            Set.copyOf(
                handler
                    .doListTables(
                        allocator, new ListTablesRequest(IDENTITY, "q", "c", "mixedcase", null, -1))
                    .getTables()));
      } finally {
        client.getDatabase("MixedCase").drop();
      }
    }
  }

  @Test
  void pagesThroughTables() {
    com.amazonaws.athena.connector.lambda.metadata.ListTablesResponse first =
        handler.doListTables(allocator, new ListTablesRequest(IDENTITY, "q", "c", "shop", null, 1));
    assertEquals(List.of(new TableName("shop", "orders_tenant")), List.copyOf(first.getTables()));
    com.amazonaws.athena.connector.lambda.metadata.ListTablesResponse second =
        handler.doListTables(
            allocator, new ListTablesRequest(IDENTITY, "q", "c", "shop", first.getNextToken(), 1));
    assertEquals(List.of(new TableName("shop", "users")), List.copyOf(second.getTables()));
    assertEquals(null, second.getNextToken());
  }

  @Test
  void advertisesQueryPassthroughWhenEnabled() {
    assertEquals(
        2,
        handler(Map.of("enable_query_passthrough", "true"))
            .doGetDataSourceCapabilities(
                allocator, new GetDataSourceCapabilitiesRequest(IDENTITY, "q", "c"))
            .getCapabilities()
            .size());
  }

  @Test
  void infersTheSchemaOfAPassthroughQuery() {
    assertEquals(
        List.of("_id", "name"),
        handler(Map.of("enable_query_passthrough", "true"))
            .doGetTable(allocator, passthroughRequest())
            .getSchema()
            .getFields()
            .stream()
            .map(Field::getName)
            .toList());
  }

  @Test
  void refusesPassthroughQueriesByDefault() {
    assertThrows(
        IllegalArgumentException.class, () -> handler.doGetTable(allocator, passthroughRequest()));
  }

  private GetTableRequest passthroughRequest() {
    return new GetTableRequest(
        IDENTITY,
        "q",
        "c",
        new TableName("system", "query"),
        Map.of(
            "schemaFunctionName", "SYSTEM.QUERY",
            "DATABASE", "shop",
            "COLLECTION", "users",
            "FILTER", "{}"));
  }
}
