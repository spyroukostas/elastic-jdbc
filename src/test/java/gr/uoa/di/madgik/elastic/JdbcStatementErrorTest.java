package gr.uoa.di.madgik.elastic;

import com.sun.net.httpserver.HttpServer;
import org.elasticsearch.client.ResponseException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

/** Elasticsearch failures surface as SQLExceptions that carry the error and the SQL. */
class JdbcStatementErrorTest {

    private static final String SQL = "SELECT COUNT(*), x FROM t GROUP BY x";

    private HttpServer server;
    private JdbcConnection connection;

    private JdbcConnection serve(int status, String contentType, String body) throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", contentType);
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        server.start();
        connection = new JdbcConnection("jdbc:elastic://127.0.0.1:" + server.getAddress().getPort(), new Properties());
        return connection;
    }

    @AfterEach
    void tearDown() throws Exception {
        if (connection != null) connection.close();
        if (server != null) server.stop(0);
    }

    @Test
    void badRequestBecomesSyntaxErrorWithTheReason() throws Exception {
        String body = "{\"error\":{\"root_cause\":[{\"type\":\"verification_exception\",\"reason\":\"root\"}],"
            + "\"type\":\"verification_exception\",\"reason\":\"Found 1 problem\\nline 1:30: Field [x] of data type [text] "
            + "cannot be used for grouping\"},\"status\":400}";
        Statement st = serve(400, "application/json", body).createStatement();

        SQLSyntaxErrorException e = assertThrows(SQLSyntaxErrorException.class, () -> st.executeQuery(SQL));

        assertTrue(e.getMessage().contains("HTTP 400"), e.getMessage());
        assertTrue(e.getMessage().contains("verification_exception"), e.getMessage());
        assertTrue(e.getMessage().contains("cannot be used for grouping"), e.getMessage());
        assertTrue(e.getMessage().contains(SQL), e.getMessage());
        assertEquals("42000", e.getSQLState());
        assertInstanceOf(ResponseException.class, e.getCause());
    }

    @Test
    void reasonFallsBackToRootCause() throws Exception {
        String body = "{\"error\":{\"root_cause\":[{\"type\":\"parsing_exception\",\"reason\":\"bad token\"}]},\"status\":400}";
        Statement st = serve(400, "application/json", body).createStatement();

        SQLException e = assertThrows(SQLException.class, () -> st.executeQuery(SQL));

        assertTrue(e.getMessage().contains("parsing_exception: bad token"), e.getMessage());
    }

    @Test
    void unauthorizedBecomesAuthorizationError() throws Exception {
        String body = "{\"error\":{\"type\":\"security_exception\",\"reason\":\"missing authentication credentials\"},\"status\":401}";
        Statement st = serve(401, "application/json", body).createStatement();

        SQLInvalidAuthorizationSpecException e =
            assertThrows(SQLInvalidAuthorizationSpecException.class, () -> st.executeQuery(SQL));

        assertTrue(e.getMessage().contains("missing authentication credentials"), e.getMessage());
    }

    @Test
    void serverErrorKeepsTheRawBody() throws Exception {
        Statement st = serve(502, "text/plain", "Bad Gateway from proxy").createStatement();

        SQLException e = assertThrows(SQLException.class, () -> st.executeQuery(SQL));

        assertTrue(e.getMessage().contains("HTTP 502"), e.getMessage());
        assertTrue(e.getMessage().contains("Bad Gateway from proxy"), e.getMessage());
        assertEquals(502, e.getErrorCode());
    }

    @Test
    void jsonThatIsNotAnSqlResultIsReported() throws Exception {
        for (String body : new String[]{"{}", "null", "{\"rows\":[]}", "{\"columns\":[]}"}) {
            Statement st = serve(200, "application/json", body).createStatement();

            SQLException e = assertThrows(SQLException.class, () -> st.executeQuery(SQL), body);

            assertTrue(e.getMessage().contains("not an Elasticsearch SQL result"), e.getMessage());
            tearDown();
        }
    }

    @Test
    void unreachableServerIsATransientConnectionError() throws Exception {
        Statement st = serve(200, "application/json", "{}").createStatement();
        server.stop(0);
        server = null;

        SQLTransientConnectionException e =
            assertThrows(SQLTransientConnectionException.class, () -> st.executeQuery(SQL));

        assertEquals("08001", e.getSQLState());
        assertTrue(e.getMessage().contains(SQL), e.getMessage());
    }

    @Test
    void successfulQueryReturnsRows() throws Exception {
        String body = "{\"columns\":[{\"name\":\"c\",\"type\":\"long\"},{\"name\":\"x\",\"type\":\"keyword\"}],"
            + "\"rows\":[[3,\"a\"],[1,\"b\"]]}";
        Statement st = serve(200, "application/json", body).createStatement();

        ResultSet rs = st.executeQuery(SQL);

        assertTrue(rs.next());
        assertEquals("a", rs.getString(2));
        assertTrue(rs.next());
        assertFalse(rs.next());
    }

    @Test
    void preparedQueryWithoutGroupByRuns() throws Exception {
        String body = "{\"columns\":[{\"name\":\"c\",\"type\":\"long\"}],\"rows\":[[7]]}";
        PreparedStatement ps = serve(200, "application/json", body)
            .prepareStatement("SELECT COUNT(*) FROM t WHERE p=?");
        ps.setString(1, "obi");

        ResultSet rs = ps.executeQuery();

        assertTrue(rs.next());
        assertEquals(7, rs.getLong(1));
    }
}
