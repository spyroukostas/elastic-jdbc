package gr.uoa.di.madgik.elastic;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.elasticsearch.client.ResponseException;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/** The queryTimeout URL option, and how expired queries are reported. */
class QueryTimeoutTest {

    private static ConnectionUrl parse(String suffix) throws SQLException {
        return ConnectionUrl.parse("jdbc:elastic://" + suffix);
    }

    @Test
    void urlsWithoutOptionsUseTheDefault() throws Exception {
        for (String address : new String[]{"es:9200", "es:9200/", "http://es:9200", "es:9200?", "es:9200/?"}) {
            ConnectionUrl url = parse(address);

            assertEquals("http://es:9200", url.getHost().toURI(), address);
            assertEquals(Duration.ofMinutes(5), url.getQueryTimeout());
        }
        assertEquals("https://es:9243", parse("https://es:9243").getHost().toURI());
        assertEquals("http://httpbox:9200", parse("httpbox:9200").getHost().toURI());
    }

    @Test
    void queryTimeoutIsReadFromTheUrl() throws Exception {
        assertEquals(Duration.ofMillis(500), parse("es:9200?queryTimeout=500ms").getQueryTimeout());
        assertEquals(Duration.ofSeconds(45), parse("es:9200?queryTimeout=45s").getQueryTimeout());
        assertEquals(Duration.ofHours(1), parse("es:9200/?queryTimeout=1h").getQueryTimeout());
        assertEquals(Duration.ofMinutes(2), parse("https://es:9200?queryTimeout=2m").getQueryTimeout());
    }

    @Test
    void invalidOptionsAreRejected() {
        for (String value : new String[]{"", "90", "0s", "-1s", "abc", "1.5m", "25h", "999999999h"}) {
            SQLException e = assertThrows(SQLException.class, () -> parse("es:9200?queryTimeout=" + value), value);
            assertTrue(e.getMessage().contains("queryTimeout"), e.getMessage());
        }
        assertThrows(SQLException.class, () -> parse("es:9200?queryTimeout"));
        assertThrows(SQLException.class, () -> parse("es:abc"));
        assertThrows(SQLException.class, () -> parse("es1:9200,es2:9200"));
        assertThrows(SQLException.class, () -> parse("es:9200?queryTimeout=1s&queryTimeout=2s"));

        SQLException e = assertThrows(SQLException.class, () -> parse("es:9200?password=secret"));
        assertTrue(e.getMessage().contains("password"), e.getMessage());
        assertFalse(e.getMessage().contains("secret"), e.getMessage());
    }

    @Test
    void credentialsInTheUrlAreRejectedWithoutShowingThem() {
        for (String address : new String[]{"user:secret@es:9200", "user:secret@es", "user:secret?secret@es", "https://user:secret@es:9200/"}) {
            SQLException e = assertThrows(SQLException.class, () -> parse(address), address);

            assertFalse(e.toString().contains("secret"), e.toString());
            assertNull(e.getCause());
        }
    }

    @Test
    void theTimeoutIsSentToElasticsearch() throws Exception {
        AtomicReference<byte[]> request = new AtomicReference<>();
        String rows = "{\"columns\":[{\"name\":\"x\",\"type\":\"keyword\"}],\"rows\":[]}";
        HttpServer server = serve(200, rows, request);
        try (Connection connection = connect(server.getAddress().getPort(), "?queryTimeout=2m")) {
            connection.createStatement().executeQuery("SELECT x FROM t");

            assertEquals("120000ms", new ObjectMapper().readTree(request.get()).path("request_timeout").asText());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void queriesStoppedByElasticsearchAreTimeouts() throws Exception {
        HttpServer server = serve(500, "{\"error\":{\"root_cause\":[{\"type\":\"query_phase_execution_exception\","
            + "\"reason\":\"Time exceeded\"}],\"type\":\"search_phase_execution_exception\","
            + "\"reason\":\"Partial shards failure\",\"phase\":\"query\"},\"status\":500}", new AtomicReference<>());
        try (Connection connection = connect(server.getAddress().getPort(), "")) {
            Statement st = connection.createStatement();

            SQLTimeoutException e = assertThrows(SQLTimeoutException.class, () -> st.executeQuery("SELECT x FROM t"));

            assertTrue(e.getMessage().contains("SELECT x FROM t"), e.getMessage());
            assertInstanceOf(ResponseException.class, e.getCause());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void aServerThatNeverAnswersIsATimeout() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger requests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        ExecutorService executor = Executors.newCachedThreadPool();
        server.setExecutor(executor);
        server.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            if (requests.incrementAndGet() == 1) {
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            byte[] bytes = "{\"columns\":[{\"name\":\"x\",\"type\":\"keyword\"}],\"rows\":[]}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        try (Connection connection = connect(server.getAddress().getPort(), "?queryTimeout=2s")) {
            Statement st = connection.createStatement();

            assertTimeoutPreemptively(Duration.ofSeconds(20), () ->
                assertThrows(SQLTimeoutException.class, () -> st.executeQuery("SELECT x FROM t")));

            assertFalse(connection.createStatement().executeQuery("SELECT x FROM t").next(), "the connection still works");
        } finally {
            release.countDown();
            server.stop(0);
            executor.shutdownNow();
        }
    }

    private static JdbcConnection connect(int port, String options) throws SQLException {
        return new JdbcConnection("jdbc:elastic://127.0.0.1:" + port + options, new Properties());
    }

    private static HttpServer serve(int status, String body, AtomicReference<byte[]> request) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            request.set(exchange.getRequestBody().readAllBytes());
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        return server;
    }
}
