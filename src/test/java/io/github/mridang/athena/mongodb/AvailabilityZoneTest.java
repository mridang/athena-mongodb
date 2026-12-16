package io.github.mridang.athena.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AvailabilityZoneTest {

  private HttpServer server;

  @BeforeEach
  void start() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/2026-01-15/metadata/execution-environment",
        exchange -> {
          boolean authorised =
              "Bearer secret".equals(exchange.getRequestHeaders().getFirst("Authorization"));
          byte[] body = "{\"AvailabilityZoneID\":\"use1-az1\"}".getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(authorised ? 200 : 403, body.length);
          exchange.getResponseBody().write(body);
          exchange.close();
        });
    server.start();
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  private String api() {
    return "127.0.0.1:" + server.getAddress().getPort();
  }

  @Test
  void readsTheZoneId() {
    assertEquals(
        Optional.of("use1-az1"),
        AvailabilityZone.lookup(
            Map.of("AWS_LAMBDA_METADATA_API", api(), "AWS_LAMBDA_METADATA_TOKEN", "secret")));
  }

  @Test
  void isEmptyWhenTheEndpointRefuses() {
    assertEquals(
        Optional.empty(), AvailabilityZone.lookup(Map.of("AWS_LAMBDA_METADATA_API", api())));
  }

  @Test
  void isEmptyWhenTheEndpointIsUnreachable() {
    String api = api();
    server.stop(0);
    assertEquals(Optional.empty(), AvailabilityZone.lookup(Map.of("AWS_LAMBDA_METADATA_API", api)));
  }

  @Test
  void isEmptyOutsideLambda() {
    assertEquals(Optional.empty(), AvailabilityZone.lookup(Map.of()));
  }
}
