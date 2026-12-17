package gr.uoa.di.madgik.elastic;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.elasticsearch.client.RestClient;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.sql.SQLClientInfoException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class JdbcConnectionTest {

    private static final String IO_WORKER = "org.apache.http.impl.nio.reactor.AbstractMultiworkerIOReactor$Worker";

    private HttpServer server;

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] bytes = "{\"columns\":[{\"name\":\"x\",\"type\":\"keyword\"}],\"rows\":[]}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
    }

    @AfterEach
    void tearDown() {
        server.stop(0);
    }

    private JdbcConnection connect() throws SQLException {
        return new JdbcConnection("jdbc:elastic://127.0.0.1:" + server.getAddress().getPort(), new Properties());
    }

    @Test
    void closingTwiceDoesNothing() throws Exception {
        JdbcConnection connection = connect();

        connection.close();
        assertDoesNotThrow(connection::close);

        assertTrue(connection.isClosed());
        assertThrows(SQLException.class, connection::createStatement);
        assertThrows(SQLException.class, connection::getMetaData);
    }

    @Test
    void metadataIsAnUnsupportedFeature() throws Exception {
        try (JdbcConnection connection = connect()) {
            assertThrows(SQLFeatureNotSupportedException.class, connection::getMetaData);
        }
    }

    @Test
    void connectionsWithTheSameSettingsShareOneClient() throws Exception {
        Set<Thread> before = ioThreads();
        JdbcConnection first = connect();
        JdbcConnection second = connect();
        assertSame(first.getClient(), second.getClient());
        first.createStatement().executeQuery("SELECT x FROM t");
        second.createStatement().executeQuery("SELECT x FROM t");

        Set<Thread> started = ioThreads();
        started.removeAll(before);
        assertEquals(1, started.size(), started.toString());

        first.close();
        first.close();
        second.createStatement().executeQuery("SELECT x FROM t");

        RestClient closed = second.getClient();
        second.close();
        assertFalse(closed.isRunning());
        try (JdbcConnection third = connect()) {
            assertNotSame(closed, third.getClient());
            third.createStatement().executeQuery("SELECT x FROM t");
        }
    }

    @Test
    void otherCredentialsOrOptionsUseAnotherClient() throws Exception {
        String url = "jdbc:elastic://127.0.0.1:" + server.getAddress().getPort();
        Properties user = new Properties();
        user.setProperty("user", "user");
        user.setProperty("password", "one");
        Properties otherPassword = new Properties();
        otherPassword.setProperty("user", "user");
        otherPassword.setProperty("password", "two");

        try (JdbcConnection a = connect(); JdbcConnection b = new JdbcConnection(url, user);
             JdbcConnection c = new JdbcConnection(url, otherPassword);
             JdbcConnection d = new JdbcConnection(url + "/path", new Properties());
             JdbcConnection e = new JdbcConnection(url + "?verifyHostname=false", new Properties())) {
            assertEquals(5, Stream.of(a, b, c, d, e).map(JdbcConnection::getClient).distinct().count());
        }
    }

    @Test
    void aStoppedClientIsReplaced() throws Exception {
        try (JdbcConnection first = connect()) {
            first.getClient().close();
            assertFalse(first.isValid(5));
            assertThrows(SQLException.class, () -> first.createStatement().executeQuery("SELECT x FROM t"));

            try (JdbcConnection second = connect()) {
                assertTrue(second.isValid(5));
                first.close();
                assertTrue(second.isValid(5));
                assertTrue(second.getClient().isRunning());
            }
        }
    }

    @Test
    void moreThanTenQueriesRunAtTheSameTime() throws Exception {
        int queries = 15;
        CountDownLatch allReceived = new CountDownLatch(queries);
        ExecutorService executor = Executors.newCachedThreadPool();
        HttpServer parallel = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        parallel.setExecutor(executor);
        parallel.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            allReceived.countDown();
            try {
                allReceived.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exchange.sendResponseHeaders(500, -1);
            exchange.close();
        });
        parallel.start();
        List<JdbcConnection> connections = new ArrayList<>();
        try {
            for (int i = 0; i < queries; i++) {
                JdbcConnection connection = new JdbcConnection("jdbc:elastic://127.0.0.1:" + parallel.getAddress().getPort(), new Properties());
                connections.add(connection);
                executor.submit(() -> connection.createStatement().executeQuery("SELECT x FROM t"));
            }
            assertTrue(allReceived.await(5, TimeUnit.SECONDS));
        } finally {
            for (JdbcConnection connection : connections) {
                connection.close();
            }
            parallel.stop(0);
            executor.shutdownNow();
        }
    }

    @Test
    void theDriverRegistersItself() {
        assertTrue(ServiceLoader.load(java.sql.Driver.class).stream()
            .anyMatch(provider -> provider.type() == Driver.class));
        assertDoesNotThrow(() -> DriverManager.getConnection("jdbc:elastic://localhost").close());
    }

    @Test
    void incompleteCredentialsAreRejected() throws Exception {
        for (String name : new String[]{"user", "password"}) {
            Properties incomplete = new Properties();
            incomplete.setProperty(name, "secret");

            SQLException e = assertThrows(SQLException.class, () -> new JdbcConnection("jdbc:elastic://localhost", incomplete), name);

            assertEquals("28000", e.getSQLState());
            assertFalse(e.getMessage().contains("secret"), e.getMessage());

            incomplete.setProperty(name.equals("user") ? "password" : "user", "");
            assertThrows(SQLException.class, () -> new JdbcConnection("jdbc:elastic://localhost", incomplete), name);
        }
    }

    @Test
    void noLoginIsSentWithoutCredentials() throws Exception {
        List<String> authorizations = new CopyOnWriteArrayList<>();
        server.createContext("/_sql", exchange -> {
            authorizations.add(String.valueOf(exchange.getRequestHeaders().getFirst("Authorization")));
            exchange.getRequestBody().readAllBytes();
            exchange.sendResponseHeaders(500, -1);
            exchange.close();
        });
        Properties empty = new Properties();
        empty.setProperty("user", "");
        empty.setProperty("password", "");
        Properties emptyUser = new Properties();
        emptyUser.setProperty("user", "");

        for (Properties properties : List.of(new Properties(), empty, emptyUser)) {
            try (JdbcConnection connection = new JdbcConnection("jdbc:elastic://127.0.0.1:" + server.getAddress().getPort(), properties)) {
                assertThrows(SQLException.class, () -> connection.createStatement().executeQuery("SELECT x FROM t"));
            }
        }
        assertEquals(List.of("null", "null", "null"), authorizations);
    }

    @Test
    void clientInfoIsStored() throws Exception {
        JdbcConnection connection = connect();
        connection.setClientInfo("ApplicationName", "app");
        assertEquals("app", connection.getClientInfo("ApplicationName"));
        assertEquals("1", connection.getClientInfo("numServers"));

        Properties replacement = new Properties();
        replacement.setProperty("ClientUser", "someone");
        connection.setClientInfo(replacement);
        assertNull(connection.getClientInfo("ApplicationName"));
        assertEquals("someone", connection.getClientInfo("ClientUser"));

        connection.setClientInfo("ClientUser", null);
        assertNull(connection.getClientInfo("ClientUser"));

        connection.close();
        assertThrows(SQLClientInfoException.class, () -> connection.setClientInfo("ApplicationName", "app"));
        assertThrows(SQLException.class, connection::getClientInfo);
    }

    @Test
    void redirectsAreNotFollowed() throws Exception {
        List<String> authorizations = new CopyOnWriteArrayList<>();
        AtomicInteger redirected = new AtomicInteger();
        server.createContext("/other", exchange -> {
            redirected.incrementAndGet();
            exchange.sendResponseHeaders(401, -1);
            exchange.close();
        });
        server.createContext("/_sql", exchange -> {
            exchange.getRequestBody().readAllBytes();
            authorizations.add(String.valueOf(exchange.getRequestHeaders().getFirst("Authorization")));
            exchange.getResponseHeaders().add("Location", "http://localhost:" + server.getAddress().getPort() + "/other");
            exchange.sendResponseHeaders(303, -1);
            exchange.close();
        });
        Properties credentials = new Properties();
        credentials.setProperty("user", "user");
        credentials.setProperty("password", "secret");

        try (JdbcConnection connection = new JdbcConnection("jdbc:elastic://127.0.0.1:" + server.getAddress().getPort(), credentials)) {
            SQLException e = assertThrows(SQLException.class, () -> connection.createStatement().executeQuery("SELECT x FROM t"));
            assertEquals(303, e.getErrorCode());
        }
        assertEquals(1, authorizations.size());
        assertTrue(authorizations.get(0).startsWith("Basic "), authorizations.toString());
        assertEquals(0, redirected.get());
    }

    private static Set<Thread> ioThreads() {
        return Thread.getAllStackTraces().entrySet().stream()
            .filter(thread -> Arrays.stream(thread.getValue()).anyMatch(frame -> frame.getClassName().equals(IO_WORKER)))
            .map(Map.Entry::getKey)
            .collect(Collectors.toSet());
    }
}
