package io.github.mridang.athena.mongodb;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCompressor;
import com.mongodb.ReadPreference;
import com.mongodb.Tag;
import com.mongodb.TagSet;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.crac.Context;
import org.crac.Core;
import org.crac.Resource;

/**
 * Creates and caches one MongoDB client per connection string. Clients are closed before a
 * SnapStart snapshot is taken, so that a restored function opens fresh sockets and reads the
 * availability zone it was restored into.
 */
public class MongoConnectionFactory implements Resource {

  private static final Pattern SECRET = Pattern.compile("\\$\\{([^}]+)}");
  private static final ObjectMapper JSON = new ObjectMapper();

  static final String AZ_TAG_KEY = "AZ_TAG_KEY";
  static final String AZ_TAG_VALUES = "AZ_TAG_VALUES";

  private final Map<String, MongoClient> clients = new HashMap<>();
  private final Map<String, String> env;
  private final Supplier<Optional<String>> zone;

  /**
   * Creates a factory for the given environment.
   *
   * @param env the environment of the function
   */
  public MongoConnectionFactory(Map<String, String> env) {
    this(env, () -> AvailabilityZone.lookup(env));
  }

  MongoConnectionFactory(Map<String, String> env, Supplier<Optional<String>> zone) {
    this.env = Map.copyOf(env);
    this.zone = zone;
  }

  /**
   * Creates a factory that takes part in SnapStart snapshots.
   *
   * @param env the environment of the function
   * @return the registered factory
   */
  public static MongoConnectionFactory registered(Map<String, String> env) {
    MongoConnectionFactory factory = new MongoConnectionFactory(env);
    Core.getGlobalContext().register(factory);
    return factory;
  }

  /**
   * Returns the client for a connection string, creating it on first use.
   *
   * @param connectionString the resolved connection string
   * @return the client
   */
  public synchronized MongoClient getOrCreate(String connectionString) {
    return clients.computeIfAbsent(connectionString, key -> MongoClients.create(settings(key)));
  }

  /** Finds a database by the name Athena uses for it, which is always lowercase. */
  static MongoDatabase database(MongoClient client, String name) {
    return client.getDatabase(
        client.listDatabaseNames().into(new ArrayList<>()).stream()
            .filter(candidate -> candidate.equalsIgnoreCase(name))
            .findFirst()
            .orElse(name));
  }

  /**
   * Replaces every {@code ${name}} in a connection string with the credentials held in that secret,
   * percent-encoded so that characters such as {@code @} and {@code /} cannot change the URI.
   */
  static String resolve(String template, UnaryOperator<String> secrets) {
    return SECRET
        .matcher(template)
        .replaceAll(match -> Matcher.quoteReplacement(userInfo(secrets.apply(match.group(1)))));
  }

  private static String userInfo(String secret) {
    try {
      JsonNode json = JSON.readTree(secret);
      return encode(json, "username") + ":" + encode(json, "password");
    } catch (IOException e) {
      // The cause is dropped on purpose: a parser message can quote the secret.
      throw new UncheckedIOException(new IOException("The secret is not valid JSON"));
    }
  }

  private static String encode(JsonNode json, String key) {
    String value = json.path(key).textValue();
    if (value == null || value.isEmpty()) {
      throw new IllegalArgumentException("The secret has no " + key);
    }
    return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
  }

  MongoClientSettings settings(String connectionString) {
    ConnectionString parsed = new ConnectionString(connectionString);
    MongoClientSettings.Builder builder =
        MongoClientSettings.builder().applyConnectionString(parsed);
    if (parsed.getCompressorList().isEmpty()) {
      builder.compressorList(
          List.of(
              MongoCompressor.createZstdCompressor(),
              MongoCompressor.createSnappyCompressor(),
              MongoCompressor.createZlibCompressor()));
    }
    if (parsed.getApplicationName() == null) {
      builder.applicationName("athena-mongodb");
    }
    String key = env.getOrDefault(AZ_TAG_KEY, "");
    if (!key.isBlank()) {
      zone.get()
          .ifPresent(
              id ->
                  builder.readPreference(
                      ReadPreference.nearest(
                          List.of(new TagSet(new Tag(key, tagValue(id))), new TagSet()))));
    }
    return builder.build();
  }

  private String tagValue(String zoneId) {
    for (String pair : env.getOrDefault(AZ_TAG_VALUES, "").split(",", -1)) {
      String[] parts = pair.split("=", 2);
      if (parts.length == 2 && parts[0].trim().equals(zoneId)) {
        return parts[1].trim();
      }
    }
    return zoneId;
  }

  @Override
  public synchronized void beforeCheckpoint(Context<? extends Resource> context) {
    clients.values().forEach(MongoClient::close);
    clients.clear();
  }

  @Override
  public void afterRestore(Context<? extends Resource> context) {
    // Clients are created lazily, so there is nothing to reopen.
  }
}
