package io.github.mridang.athena.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

import com.amazonaws.athena.connector.lambda.data.Block;
import com.amazonaws.athena.connector.lambda.data.BlockAllocatorImpl;
import com.amazonaws.athena.connector.lambda.data.BlockUtils;
import com.amazonaws.athena.connector.lambda.data.FieldBuilder;
import com.amazonaws.athena.connector.lambda.data.SchemaBuilder;
import com.amazonaws.athena.connector.lambda.domain.Split;
import com.amazonaws.athena.connector.lambda.domain.TableName;
import com.amazonaws.athena.connector.lambda.domain.predicate.Constraints;
import com.amazonaws.athena.connector.lambda.domain.predicate.EquatableValueSet;
import com.amazonaws.athena.connector.lambda.domain.predicate.ValueSet;
import com.amazonaws.athena.connector.lambda.domain.spill.S3SpillLocation;
import com.amazonaws.athena.connector.lambda.records.ReadRecordsRequest;
import com.amazonaws.athena.connector.lambda.records.ReadRecordsResponse;
import com.amazonaws.athena.connector.lambda.security.FederatedIdentity;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.arrow.vector.complex.reader.FieldReader;
import org.apache.arrow.vector.types.Types.MinorType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.services.athena.AthenaClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;

@Testcontainers
class MongoRecordHandlerTest {

  @Container
  private static final MongoDBContainer MONGO =
      new MongoDBContainer(DockerImageName.parse("mongo:8.0"));

  private final BlockAllocatorImpl allocator = new BlockAllocatorImpl();
  private long limit = -1;
  private Map<String, String> passthrough = Map.of();
  private final Schema schema =
      SchemaBuilder.newBuilder()
          .addStringField("name")
          .addIntField("age")
          .addStringField("tenant")
          .addField(
              FieldBuilder.newBuilder("address", MinorType.STRUCT.getType())
                  .addStringField("city")
                  .build())
          .addField(
              FieldBuilder.newBuilder("tags", MinorType.LIST.getType()).addStringField("").build())
          .build();

  @BeforeEach
  void seed() {
    try (MongoClient client = MongoClients.create(MONGO.getConnectionString())) {
      client.getDatabase("crm").drop();
      client
          .getDatabase("crm")
          .getCollection("people_1")
          .insertMany(List.of(person("john", 2), person("jack", 40)));
      client.getDatabase("crm").getCollection("people_2").insertOne(person("kate", 33));
    }
  }

  @AfterEach
  void close() {
    allocator.close();
  }

  private static Document person(String name, int age) {
    return new Document("name", name)
        .append("age", age)
        .append("address", new Document("city", "oslo"))
        .append("tags", List.of("vip"));
  }

  @Test
  void readsEveryCollectionInTheSplit() throws Exception {
    assertEquals(List.of("jack", "john", "kate"), namesFor(Map.of()));
  }

  @Test
  void filtersOnARegularColumn() throws Exception {
    assertEquals(List.of("kate"), namesFor(Map.of("name", equalTo("kate"))));
  }

  @Test
  void filtersOnAColumnDerivedFromTheCollectionName() throws Exception {
    assertEquals(List.of("kate"), namesFor(Map.of("tenant", equalTo("2"))));
  }

  @Test
  void stopsAtTheLimit() throws Exception {
    limit = 1;
    assertEquals(1, namesFor(Map.of()).size());
  }

  @Test
  void runsANativeFilter() throws Exception {
    passthrough =
        Map.of(
            "schemaFunctionName", "SYSTEM.QUERY",
            "DATABASE", "crm",
            "COLLECTION", "people_1",
            "FILTER", "{age: {$gt: 30}}");
    assertEquals(List.of("jack"), namesFor(Map.of()));
  }

  @Test
  void readsStructs() throws Exception {
    try (Block block = read(Map.of("name", equalTo("kate")))) {
      assertEquals(
          "{[city : oslo]}",
          BlockUtils.fieldToString(block.getFieldReader("address")).replace("address : ", ""));
    }
  }

  private ValueSet equalTo(String value) {
    return EquatableValueSet.newBuilder(allocator, MinorType.VARCHAR.getType(), true, false)
        .add(value)
        .build();
  }

  private List<String> namesFor(Map<String, ValueSet> constraints) throws Exception {
    List<String> names = new ArrayList<>();
    try (Block block = read(constraints)) {
      FieldReader reader = block.getFieldReader("name");
      for (int i = 0; i < block.getRowCount(); i++) {
        reader.setPosition(i);
        names.add(reader.readText().toString());
      }
    }
    Collections.sort(names);
    return names;
  }

  private Block read(Map<String, ValueSet> constraints) throws Exception {
    MongoRecordHandler handler =
        new MongoRecordHandler(
            mock(S3Client.class),
            mock(SecretsManagerClient.class),
            mock(AthenaClient.class),
            new MongoConnectionFactory(Map.of()),
            Map.of("GLOB_PATTERN", "people_{{tenant}}", "enable_query_passthrough", "true"));
    Split split =
        Split.newBuilder(
                S3SpillLocation.newBuilder()
                    .withBucket("bucket")
                    .withPrefix("prefix")
                    .withQueryId("q")
                    .withSplitId("s")
                    .withIsDirectory(true)
                    .build(),
                null)
            .add("connStr", MONGO.getConnectionString())
            .add("collections", "people_1\npeople_2")
            .build();
    ReadRecordsResponse response =
        (ReadRecordsResponse)
            handler.doReadRecords(
                allocator,
                new ReadRecordsRequest(
                    new FederatedIdentity("arn", "account", Map.of(), List.of(), Map.of()),
                    "c",
                    "q",
                    new TableName("crm", "people_tenant"),
                    schema,
                    split,
                    new Constraints(constraints, List.of(), List.of(), limit, passthrough, null),
                    1_000_000L,
                    1_000_000L));
    return response.getRecords();
  }
}
