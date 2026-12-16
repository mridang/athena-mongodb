package io.github.mridang.athena.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.amazonaws.athena.connector.lambda.data.BlockAllocatorImpl;
import com.amazonaws.athena.connector.lambda.data.SchemaBuilder;
import com.amazonaws.athena.connector.lambda.domain.predicate.EquatableValueSet;
import com.amazonaws.athena.connector.lambda.domain.predicate.Range;
import com.amazonaws.athena.connector.lambda.domain.predicate.SortedRangeSet;
import com.amazonaws.athena.connector.lambda.domain.predicate.ValueSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.arrow.vector.types.Types.MinorType;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class QueryUtilsTest {

  private static final ArrowType TEXT = MinorType.VARCHAR.getType();
  private static final ArrowType INT = MinorType.INT.getType();

  private final BlockAllocatorImpl allocator = new BlockAllocatorImpl();

  @AfterEach
  void close() {
    allocator.close();
  }

  private ValueSet oneOf(boolean whitelist, String... values) {
    EquatableValueSet.Builder builder =
        EquatableValueSet.newBuilder(allocator, TEXT, whitelist, false);
    for (String value : values) {
      builder.add(value);
    }
    return builder.build();
  }

  @Test
  void pushesDownInLists() {
    assertEquals(
        new Document("name", new Document("$in", List.of("jack", "john"))),
        QueryUtils.makePredicate("name", oneOf(true, "jack", "john")).orElseThrow());
  }

  @Test
  void pushesDownNotInLists() {
    assertEquals(
        new Document("name", new Document("$nin", List.of("jack"))),
        QueryUtils.makePredicate("name", oneOf(false, "jack")).orElseThrow());
  }

  @Test
  void matchesObjectIdsOnTheIdField() {
    String hex = "65f000000000000000000001";
    assertEquals(
        new Document("_id", new Document("$in", List.of(hex, new ObjectId(hex)))),
        QueryUtils.makePredicate("_id", oneOf(true, hex)).orElseThrow());
  }

  @Test
  void pushesDownRanges() {
    ValueSet range = SortedRangeSet.of(Range.greaterThan(allocator, INT, 5));
    assertEquals(
        new Document("age", new Document("$gt", 5)),
        QueryUtils.makePredicate("age", range).orElseThrow());
  }

  @Test
  void pushesDownIsNull() {
    assertEquals(
        new Document("age", null),
        QueryUtils.makePredicate("age", SortedRangeSet.onlyNull(INT)).orElseThrow());
  }

  @Test
  void pushesDownIsNotNull() {
    assertEquals(
        new Document("age", new Document("$ne", null)),
        QueryUtils.makePredicate("age", SortedRangeSet.notNull(allocator, INT)).orElseThrow());
  }

  @Test
  void combinesColumnsWithAnd() {
    Map<String, ValueSet> constraints = new LinkedHashMap<>();
    constraints.put("name", oneOf(true, "jack"));
    constraints.put("city", oneOf(true, "oslo"));
    assertEquals(
        new Document(
            "$and",
            List.of(
                new Document("name", new Document("$in", List.of("jack"))),
                new Document("city", new Document("$in", List.of("oslo"))))),
        QueryUtils.makeQuery(constraints));
  }

  @Test
  void projectsRequestedColumns() {
    assertEquals(
        new Document("name", 1),
        QueryUtils.makeProjection(SchemaBuilder.newBuilder().addStringField("name").build()));
  }
}
