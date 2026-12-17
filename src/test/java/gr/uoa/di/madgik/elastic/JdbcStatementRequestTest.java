package gr.uoa.di.madgik.elastic;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

/** The request sent to /_sql, and how the response is decoded. */
class JdbcStatementRequestTest {

    // Escaped, so the test doesn't depend on the compiler's encoding.
    private static final String GREEK = "Αθήνα";

    private HttpServer server;
    private JdbcConnection connection;

    private volatile String method;
    private volatile String uri;
    private volatile byte[] requestBody;
    private volatile int status = 200;
    private volatile String contentType = "application/json";
    private volatile String responseBody = "{\"columns\":[{\"name\":\"x\",\"type\":\"keyword\"}],\"rows\":[]}";

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            method = exchange.getRequestMethod();
            uri = exchange.getRequestURI().toString();
            requestBody = exchange.getRequestBody().readAllBytes();
            byte[] bytes = responseBody.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", contentType);
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        server.start();
        connection = new JdbcConnection("jdbc:elastic://127.0.0.1:" + server.getAddress().getPort(), new Properties());
    }

    @AfterEach
    void tearDown() throws Exception {
        connection.close();
        server.stop(0);
    }

    private void assertSentUnchanged(String sql) throws Exception {
        connection.createStatement().executeQuery(sql);

        JsonNode body = new ObjectMapper().readTree(requestBody);
        assertEquals(sql, body.path("query").asText());
        assertEquals(1, body.size(), "nothing else is sent: " + body);
    }

    @Test
    void postsToTheSqlEndpoint() throws Exception {
        assertSentUnchanged("SELECT x FROM t");

        assertEquals("POST", method);
        assertEquals("/_sql?format=json", uri);
    }

    @Test
    void sqlSurvivesJsonSpecialCharacters() throws Exception {
        assertSentUnchanged("SELECT \"x\" FROM \"index-name\"");
        assertSentUnchanged("SELECT x\n\tFROM t\r\nWHERE x LIKE 'a\\_b' ESCAPE '\\'");
        assertSentUnchanged("SELECT x FROM t WHERE x = '" + GREEK + "'");
    }

    @Test
    void aSemicolonAtTheEndIsRemoved() throws Exception {
        for (String sql : new String[]{"SELECT x FROM t;", "SELECT x FROM t; \n"}) {
            connection.createStatement().executeQuery(sql);
            assertEquals("SELECT x FROM t", new ObjectMapper().readTree(requestBody).path("query").asText(), sql);

            requestBody = null;
            connection.prepareStatement(sql).executeQuery();
            assertEquals("SELECT x FROM t", new ObjectMapper().readTree(requestBody).path("query").asText(), sql);
        }
        assertSentUnchanged("SELECT x FROM t WHERE x = 'a;b;'");
        assertSentUnchanged("SELECT x FROM t \n");
    }

    @Test
    void sqlCannotAddRequestFields() throws Exception {
        assertSentUnchanged("SELECT x FROM t\", \"fetch_size\": \"1");
    }

    @Test
    void readsUtf8RowsAndIgnoresOtherResponseFields() throws Exception {
        responseBody = "{\"columns\":[{\"name\":\"x\",\"type\":\"keyword\"}],\"rows\":[[\"" + GREEK + "\"]],"
            + "\"unknown\":\"abc\"}";

        ResultSet rs = connection.createStatement().executeQuery("SELECT x FROM t");

        assertTrue(rs.next());
        assertEquals(GREEK, rs.getString(1));
    }

    @Test
    void readsUtf8ErrorsWithoutADeclaredCharset() throws Exception {
        status = 400;
        contentType = "application/vnd.elasticsearch+json;compatible-with=8";
        responseBody = "{\"error\":{\"type\":\"parsing_exception\",\"reason\":\"" + GREEK + "\"},\"status\":400}";
        Statement st = connection.createStatement();

        SQLException e = assertThrows(SQLException.class, () -> st.executeQuery("SELECT x FROM t"));

        assertTrue(e.getMessage().contains("parsing_exception: " + GREEK), e.getMessage());
    }

    @Test
    void valuesKeepTheirJavaTypes() throws Exception {
        responseBody = "{\"columns\":[{\"name\":\"a\",\"type\":\"long\"},{\"name\":\"b\",\"type\":\"long\"},"
            + "{\"name\":\"c\",\"type\":\"double\"},{\"name\":\"d\",\"type\":\"boolean\"},{\"name\":\"e\",\"type\":\"keyword\"}],"
            + "\"rows\":[[3,5000000000,1.5,true,null]]}";

        ResultSet rs = connection.createStatement().executeQuery("SELECT a, b, c, d, e FROM t");

        assertTrue(rs.next());
        assertEquals(3L, rs.getObject(1));
        assertEquals(5000000000L, rs.getObject(2));
        assertEquals(1.5, rs.getObject(3));
        assertEquals(true, rs.getObject(4));
        assertNull(rs.getObject(5));
        assertTrue(rs.wasNull());
        assertEquals("3", rs.getString(1));
        assertEquals("1.5", rs.getString(3));
    }
}
