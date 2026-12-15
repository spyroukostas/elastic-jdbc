package gr.uoa.di.madgik.elastic;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

/** Parameters are sent in the params array, never inside the SQL. */
class JdbcPreparedStatementTest {

    private HttpServer server;
    private JdbcConnection connection;

    private volatile byte[] requestBody;
    private volatile int status = 200;
    private volatile String responseBody = "{\"columns\":[{\"name\":\"x\",\"type\":\"keyword\"}],\"rows\":[]}";

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requestBody = exchange.getRequestBody().readAllBytes();
            byte[] bytes = responseBody.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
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

    private PreparedStatement prepare(String sql, Object... values) throws SQLException {
        PreparedStatement ps = connection.prepareStatement(sql);
        for (int i = 0; i < values.length; i++) {
            ps.setObject(i + 1, values[i]);
        }
        return ps;
    }

    private void assertSent(PreparedStatement ps, String sql, String params) throws Exception {
        ps.executeQuery();
        JsonNode body = new ObjectMapper().readTree(requestBody);
        assertEquals(sql, body.path("query").asText());
        assertEquals(params, body.path("params").toString());
    }

    @Test
    void specialCharactersReachElasticsearchUnchanged() throws Exception {
        String sql = "SELECT x FROM t WHERE a=? AND b IN (?,?,?) AND c LIKE ?";
        Object[] values = {"O'Reilly", "US$1", "a\\b", "why?", "say \"hi\"\n"};

        assertSent(prepare(sql, values), sql, new ObjectMapper().writeValueAsString(values));
    }

    @Test
    void valuesCannotChangeTheQuery() throws Exception {
        String sql = "SELECT x FROM t WHERE a=? AND b=?";

        assertSent(prepare(sql, "?", "' OR 1=1 OR 'a'='"), sql, "[\"?\",\"' OR 1=1 OR 'a'='\"]");
    }

    @Test
    void valuesKeepTheirType() throws Exception {
        String sql = "SELECT x FROM t WHERE a IN (?,?,?,?,?,?,?,?)";

        assertSent(prepare(sql, "007", "2020", 2020, -5, 5000000000L, true, 1.5, new BigInteger("7")), sql,
            "[\"007\",\"2020\",2020,-5,5000000000,true,1.5,7]");
    }

    @Test
    void floatsAreNotWidened() throws Exception {
        PreparedStatement ps = prepare("SELECT x FROM t WHERE a=?");
        ps.setFloat(1, 0.1f);

        assertSent(ps, "SELECT x FROM t WHERE a=?", "[0.1]");
    }

    @Test
    void typedSettersAndTargetTypes() throws Exception {
        String sql = "SELECT x FROM t WHERE a IN (?,?,?,?,?)";
        PreparedStatement ps = prepare(sql);
        ps.setString(1, "a");
        ps.setInt(2, -1);
        ps.setBoolean(3, false);
        ps.setObject(4, "2020", Types.INTEGER);
        ps.setObject(5, "2020", Types.VARCHAR);

        assertSent(ps, sql, "[\"a\",-1,false,2020,\"2020\"]");
        assertThrows(SQLDataException.class, () -> ps.setObject(1, "abc", Types.INTEGER));
    }

    @Test
    void datesAreIsoText() throws Exception {
        String sql = "SELECT x FROM t WHERE a IN (?,?,?,?,?,?)";
        Instant instant = Instant.parse("2020-01-02T03:04:05Z");
        PreparedStatement ps = prepare(sql, null, null, LocalDate.of(2020, 1, 2), LocalDateTime.of(2020, 1, 2, 3, 4, 5),
            instant, new java.util.Date(instant.toEpochMilli()));
        ps.setDate(1, Date.valueOf("2020-01-02"));
        ps.setTimestamp(2, Timestamp.from(instant));

        String time = "\"2020-01-02T03:04:05Z\"";
        assertSent(ps, sql, "[\"2020-01-02\"," + time + ",\"2020-01-02\"," + time + "," + time + "," + time + "]");
    }

    @Test
    void valuesElasticsearchCannotReadAreRejected() throws Exception {
        PreparedStatement ps = prepare("SELECT x FROM t WHERE a=?");

        assertThrows(SQLDataException.class, () -> ps.setObject(1, new BigInteger("9223372036854775808")));
        assertThrows(SQLDataException.class, () -> ps.setBigDecimal(1, new BigDecimal("9223372036854775808")));
        assertThrows(SQLDataException.class, () -> ps.setDouble(1, Double.NaN));
        assertThrows(SQLFeatureNotSupportedException.class, () -> ps.setObject(1, new Object()));
        assertThrows(SQLFeatureNotSupportedException.class, () -> ps.setBytes(1, new byte[1]));
    }

    @Test
    void comparisonsWithNullTextBecomeIsNull() throws Exception {
        assertSent(prepare("SELECT x FROM t WHERE a=? AND b=? AND c!=? AND d=?", "v", "null", "null", "w"),
            "SELECT x FROM t WHERE a=? AND b IS NULL  AND c IS NOT NULL  AND d=?", "[\"v\",\"w\"]");
        assertSent(prepare("SELECT x FROM t WHERE (a = ? OR b != ?)", "null", "null"),
            "SELECT x FROM t WHERE (a  IS NULL  OR b  IS NOT NULL )", "");
    }

    @Test
    void comparisonsWithNullBecomeIsNull() throws Exception {
        PreparedStatement ps = prepare("SELECT x FROM t WHERE a=? AND b=?", (Object) null);
        ps.setNull(2, Types.VARCHAR);

        assertSent(ps, "SELECT x FROM t WHERE a IS NULL  AND b IS NULL ", "");
    }

    @Test
    void nullTextElsewhereIsAnOrdinaryValue() throws Exception {
        String sql = "SELECT x FROM t WHERE a>=? AND b<=? AND c IN (?,?) AND d LIKE ?";

        assertSent(prepare(sql, "null", "null", "null", "b", "null"), sql,
            "[\"null\",\"null\",\"null\",\"b\",\"null\"]");
    }

    @Test
    void questionMarksInLiteralsIdentifiersAndCommentsAreNotParameters() throws Exception {
        String sql = "SELECT \"a?\", 'it''s ?' -- ?\n FROM `t?` /* ? */ WHERE b='=?' AND a=?";

        assertSent(prepare(sql, "v"), sql, "[\"v\"]");
    }

    @Test
    void parameterCountMustMatch() throws Exception {
        String sql = "SELECT x FROM t WHERE a=? AND b=?";
        PreparedStatement gap = prepare(sql);
        gap.setObject(2, "b");

        assertThrows(SQLException.class, () -> gap.executeQuery());
        assertThrows(SQLException.class, () -> prepare(sql).executeQuery());
        assertThrows(SQLException.class, () -> prepare(sql, "a").executeQuery());
        assertThrows(SQLException.class, () -> prepare(sql, "a", "b", "c").executeQuery());
        assertThrows(SQLException.class, () -> gap.setObject(0, "a"));
        assertNull(requestBody, "nothing is sent");
    }

    @Test
    void statementsCanBeReused() throws Exception {
        String sql = "SELECT x FROM t WHERE a=? AND b=?";
        PreparedStatement ps = prepare(sql, "null", "b");

        assertSent(ps, "SELECT x FROM t WHERE a IS NULL  AND b=?", "[\"b\"]");
        ps.setObject(1, "a");
        assertSent(ps, sql, "[\"a\",\"b\"]");
    }

    @Test
    void clausesAfterGroupByAreKept() throws Exception {
        String sql = "SELECT p0.pid.type FROM t p0 WHERE a=? GROUP BY p0.pid.type HAVING COUNT(*)>? "
            + "ORDER BY p0.pid.type LIMIT 30";

        assertSent(prepare(sql, "v", 3), sql, "[\"v\",3]");
    }

    @Test
    void valuesFollowTheirPlaceholderWhenOrderByIsAliased() throws Exception {
        String sum = "SUM(CASE WHEN a=? THEN 1 END)";
        String sql = "SELECT " + sum + ", b FROM t WHERE c=? GROUP BY b ORDER BY " + sum + " DESC, SUM(d+?)";

        assertSent(prepare(sql, "v", "w", "v", 2),
            "SELECT " + sum + " AS __ob0, b FROM t WHERE c=? GROUP BY b ORDER BY __ob0 DESC, SUM(d+?)", "[\"v\",\"w\",2]");
    }

    @Test
    void orderByIsNotAliasedWhenItsValueDiffers() throws Exception {
        String sql = "SELECT SUM(a+?) FROM t GROUP BY b ORDER BY SUM(a+?)";

        assertSent(prepare(sql, 1, 2), sql, "[1,2]");
    }

    @Test
    void errorsShowTheValues() throws Exception {
        status = 400;
        responseBody = "{\"error\":{\"type\":\"parsing_exception\",\"reason\":\"bad\"},\"status\":400}";

        SQLException e = assertThrows(SQLException.class, () -> prepare("SELECT x FROM t WHERE a=?", "v").executeQuery());

        assertTrue(e.getMessage().contains("WHERE a=?; parameters: [v]"), e.getMessage());
    }
}
