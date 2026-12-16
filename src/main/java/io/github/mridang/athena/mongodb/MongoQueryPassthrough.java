package io.github.mridang.athena.mongodb;

import com.amazonaws.athena.connector.lambda.metadata.optimizations.querypassthrough.QueryPassthroughSignature;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The {@code system.query} table function, which runs a native MongoDB filter. It is off unless the
 * {@code enable_query_passthrough} environment variable is {@code true}, because a native filter
 * can contain server-side JavaScript.
 */
final class MongoQueryPassthrough implements QueryPassthroughSignature {

  static final String DATABASE = "DATABASE";
  static final String COLLECTION = "COLLECTION";
  static final String FILTER = "FILTER";

  private static final Logger logger = LoggerFactory.getLogger(MongoQueryPassthrough.class);

  static boolean enabled(Map<String, String> config) {
    return Boolean.parseBoolean(config.getOrDefault("enable_query_passthrough", "false"));
  }

  Map<String, String> verified(Map<String, String> config, Map<String, String> arguments) {
    if (!enabled(config)) {
      throw new IllegalArgumentException("Query passthrough is disabled");
    }
    verify(arguments);
    return arguments;
  }

  @Override
  public String getFunctionSchema() {
    return "system";
  }

  @Override
  public String getFunctionName() {
    return "query";
  }

  @Override
  public List<String> getFunctionArguments() {
    return List.of(DATABASE, COLLECTION, FILTER);
  }

  @Override
  public Logger getLogger() {
    return logger;
  }
}
