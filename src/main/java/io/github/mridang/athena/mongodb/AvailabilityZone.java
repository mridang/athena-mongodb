package io.github.mridang.athena.mongodb;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Looks up the availability zone of the current Lambda execution environment. */
public final class AvailabilityZone {

  private static final Logger logger = LoggerFactory.getLogger(AvailabilityZone.class);

  private AvailabilityZone() {
    //
  }

  /**
   * Asks the Lambda metadata endpoint for the ID of the availability zone, such as {@code
   * use1-az1}.
   *
   * @param env the environment of the function
   * @return the zone ID, or empty outside Lambda or when the lookup fails
   */
  public static Optional<String> lookup(Map<String, String> env) {
    String api = env.get("AWS_LAMBDA_METADATA_API");
    if (api == null) {
      return Optional.empty();
    }
    HttpRequest request =
        HttpRequest.newBuilder(
                URI.create("http://" + api + "/2026-01-15/metadata/execution-environment"))
            .header("Authorization", "Bearer " + env.getOrDefault("AWS_LAMBDA_METADATA_TOKEN", ""))
            .timeout(Duration.ofSeconds(1))
            .build();
    try (HttpClient client = HttpClient.newHttpClient()) {
      HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() != 200) {
        logger.warn("Availability zone lookup returned status {}", response.statusCode());
        return Optional.empty();
      }
      return Optional.ofNullable(
          new ObjectMapper().readTree(response.body()).path("AvailabilityZoneID").textValue());
    } catch (IOException e) {
      logger.warn("Availability zone lookup failed", e);
      return Optional.empty();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return Optional.empty();
    }
  }
}
