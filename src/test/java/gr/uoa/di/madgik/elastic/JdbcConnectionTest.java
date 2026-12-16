package gr.uoa.di.madgik.elastic;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Arrays;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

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
    void eachConnectionUsesOneIoThread() throws Exception {
        Set<Thread> before = ioThreads();
        try (JdbcConnection connection = connect()) {
            connection.createStatement().executeQuery("SELECT x FROM t");

            Set<Thread> started = ioThreads();
            started.removeAll(before);
            assertEquals(1, started.size(), started.toString());
        }
    }

    private static Set<Thread> ioThreads() {
        return Thread.getAllStackTraces().entrySet().stream()
            .filter(thread -> Arrays.stream(thread.getValue()).anyMatch(frame -> frame.getClassName().equals(IO_WORKER)))
            .map(Map.Entry::getKey)
            .collect(Collectors.toSet());
    }
}
