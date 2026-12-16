package io.github.mridang.athena.mongodb;

import com.amazonaws.athena.connector.lambda.data.Block;
import com.amazonaws.athena.connector.lambda.domain.predicate.EquatableValueSet;
import com.amazonaws.athena.connector.lambda.domain.predicate.Marker;
import com.amazonaws.athena.connector.lambda.domain.predicate.Range;
import com.amazonaws.athena.connector.lambda.domain.predicate.ValueSet;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.arrow.vector.complex.reader.FieldReader;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.Text;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.jetbrains.annotations.Nullable;

/** Translates Athena constraints and projections into MongoDB query documents. */
public final class QueryUtils {

  private QueryUtils() {
    //
  }

  /**
   * Builds a projection that fetches only the requested columns.
   *
   * @param schema the requested columns
   * @return the projection document
   */
  public static Document makeProjection(Schema schema) {
    Document projection = new Document();
    schema.getFields().forEach(field -> projection.append(field.getName(), 1));
    return projection;
  }

  /**
   * Builds the filter for a set of constraints. Athena re-applies every constraint to the returned
   * rows, so a constraint that cannot be expressed is left out.
   *
   * @param constraints constraints keyed by column name
   * @return the filter document
   */
  public static Document makeQuery(Map<String, ValueSet> constraints) {
    List<Document> conjuncts = new ArrayList<>();
    constraints.forEach((name, values) -> makePredicate(name, values).ifPresent(conjuncts::add));
    if (conjuncts.isEmpty()) {
      return new Document();
    }
    return conjuncts.size() == 1 ? conjuncts.get(0) : new Document("$and", conjuncts);
  }

  static Optional<Document> makePredicate(String name, ValueSet constraint) {
    if (constraint.isNone()) {
      return constraint.isNullAllowed() ? Optional.of(new Document(name, null)) : Optional.empty();
    }
    if (constraint.isNullAllowed()) {
      return Optional.empty();
    }
    if (constraint.isAll()) {
      return Optional.of(new Document(name, new Document("$ne", null)));
    }
    if (constraint instanceof EquatableValueSet equatable) {
      Block block = equatable.getValues();
      FieldReader reader = block.getFieldReaders().get(0);
      List<Object> values = new ArrayList<>();
      for (int i = 0; i < block.getRowCount(); i++) {
        reader.setPosition(i);
        values.addAll(candidates(name, reader.readObject()));
      }
      return Optional.of(
          new Document(name, new Document(equatable.isWhiteList() ? "$in" : "$nin", values)));
    }

    List<Object> points = new ArrayList<>();
    List<Document> disjuncts = new ArrayList<>();
    for (Range range : constraint.getRanges().getOrderedRanges()) {
      if (range.isSingleValue()) {
        points.addAll(candidates(name, range.getSingleValue()));
        continue;
      }
      Document bounds = new Document();
      if (!range.getLow().isLowerUnbounded()) {
        boolean inclusive = range.getLow().getBound() == Marker.Bound.EXACTLY;
        bounds.put(inclusive ? "$gte" : "$gt", convert(range.getLow().getValue()));
      }
      if (!range.getHigh().isUpperUnbounded()) {
        boolean inclusive = range.getHigh().getBound() == Marker.Bound.EXACTLY;
        bounds.put(inclusive ? "$lte" : "$lt", convert(range.getHigh().getValue()));
      }
      if ("_id".equals(name) || bounds.isEmpty()) {
        return Optional.empty();
      }
      disjuncts.add(new Document(name, bounds));
    }
    if (!points.isEmpty()) {
      disjuncts.add(new Document(name, new Document("$in", points)));
    }
    if (disjuncts.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(disjuncts.size() == 1 ? disjuncts.get(0) : new Document("$or", disjuncts));
  }

  private static List<Object> candidates(String name, @Nullable Object value) {
    Object converted = convert(value);
    if ("_id".equals(name) && converted instanceof String text && ObjectId.isValid(text)) {
      return List.of(text, new ObjectId(text));
    }
    return Collections.singletonList(converted);
  }

  private static @Nullable Object convert(@Nullable Object value) {
    if (value instanceof Text) {
      return value.toString();
    }
    if (value instanceof LocalDateTime time) {
      return Date.from(time.toInstant(ZoneOffset.UTC));
    }
    return value;
  }
}
