package gr.uoa.di.madgik.elastic;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.Properties;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.*;

class JdbcResultSetTest {

    private HttpServer server;
    private JdbcConnection connection;
    private TimeZone defaultZone;
    private String response;

    @BeforeEach
    void setUp() throws Exception {
        defaultZone = TimeZone.getDefault();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        connection = new JdbcConnection("jdbc:elastic://127.0.0.1:" + server.getAddress().getPort(), new Properties());
    }

    @AfterEach
    void tearDown() throws Exception {
        TimeZone.setDefault(defaultZone);
        connection.close();
        server.stop(0);
    }

    /** Columns are given as {@code name:type}. */
    private ResultSet query(String columns, String rows) throws SQLException {
        StringBuilder json = new StringBuilder("{\"columns\":[");
        for (String column : columns.split(",")) {
            String[] nameAndType = column.split(":");
            json.append(json.charAt(json.length() - 1) == '[' ? "" : ",")
                .append("{\"name\":\"").append(nameAndType[0]).append("\",\"type\":\"").append(nameAndType[1]).append("\"}");
        }
        response = json.append("],\"rows\":[").append(rows).append("]}").toString();
        return connection.createStatement().executeQuery("SELECT x FROM t");
    }

    private ResultSet firstRow(String columns, String row) throws SQLException {
        ResultSet rs = query(columns, row);
        assertTrue(rs.next());
        return rs;
    }

    @Test
    void readsColumnsByName() throws Exception {
        ResultSet rs = firstRow("name:keyword,n:long,N:long", "[\"a\",1,2]");

        assertEquals("a", rs.getString("name"));
        assertEquals("a", rs.getString("NAME"));
        assertEquals(1, rs.getInt("n"));
        assertEquals(2, rs.getLong("N"));
        assertEquals(1, rs.getByte("n"));
        assertEquals(1, rs.findColumn("name"));
        SQLException e = assertThrows(SQLException.class, () -> rs.getString("missing"));
        assertTrue(e.getMessage().contains("missing"), e.getMessage());
        assertThrows(SQLException.class, () -> rs.findColumn(null));
    }

    @Test
    void nullsAreZeroFalseOrNull() throws Exception {
        ResultSet rs = firstRow("x:keyword,y:long", "[null,1]");

        assertEquals(0, rs.getInt(1));
        assertTrue(rs.wasNull());
        assertEquals(0, rs.getLong("x"));
        assertEquals(0, rs.getShort(1));
        assertEquals(0, rs.getByte(1));
        assertEquals(0, rs.getFloat(1));
        assertEquals(0, rs.getDouble(1));
        assertFalse(rs.getBoolean(1));
        assertNull(rs.getString(1));
        assertNull(rs.getBigDecimal(1));
        assertNull(rs.getBigDecimal(1, 2));
        assertNull(rs.getDate(1));
        assertNull(rs.getTime(1));
        assertNull(rs.getTimestamp(1));
        assertNull(rs.getObject(1, Instant.class));
        assertNull(rs.getBytes(1));
        assertNull(rs.getURL(1));
        assertEquals(1, rs.getInt(2));
        assertFalse(rs.wasNull());
    }

    @Test
    void readsDatesIndependentlyOfTheJvmTimeZone() throws Exception {
        for (String zone : new String[]{"UTC", "America/New_York", "Asia/Tokyo"}) {
            TimeZone.setDefault(TimeZone.getTimeZone(zone));
            ResultSet rs = firstRow("d:datetime", "[\"2020-01-01T23:30:15.123Z\"]");

            assertEquals(Instant.parse("2020-01-01T23:30:15.123Z"), rs.getTimestamp("d").toInstant(), zone);
            assertEquals("2020-01-01", rs.getDate(1).toString(), zone);
            assertEquals("23:30:15", rs.getTime(1).toString(), zone);
            assertEquals(Instant.parse("2020-01-01T23:30:15.123Z"), rs.getObject(1, Instant.class));
            assertEquals(LocalDate.of(2020, 1, 1), rs.getObject(1, LocalDate.class));
            assertEquals(LocalDateTime.parse("2020-01-01T23:30:15.123"), rs.getObject(1, LocalDateTime.class));
            assertEquals(OffsetDateTime.parse("2020-01-01T23:30:15.123Z"), rs.getObject(1, OffsetDateTime.class));
            assertEquals("2020-01-01T23:30:15.123Z", rs.getString(1));
        }
    }

    @Test
    void readsDatesAndTimesWithoutZoneOrDate() throws Exception {
        ResultSet rs = firstRow("d:date,t:time,s:keyword,o:keyword",
            "[\"2020-01-01\",\"10:20:30.000Z\",\"2020-01-01 10:20:30\",\"2020-01-01T01:00:00+02:00\"]");

        assertEquals("2020-01-01", rs.getDate(1).toString());
        assertEquals("2020-01-01 00:00:00.0", rs.getTimestamp(1).toString());
        assertEquals("10:20:30", rs.getTime(2).toString());
        assertEquals(LocalTime.of(10, 20, 30), rs.getObject(2, LocalTime.class));
        assertEquals("2020-01-01 10:20:30.0", rs.getTimestamp(3).toString());
        assertEquals("2019-12-31", rs.getDate(4).toString());
        assertThrows(SQLException.class, () -> rs.getObject(1, Instant.class));
    }

    @Test
    void valuesThatCannotBeConvertedAreReported() throws Exception {
        ResultSet rs = firstRow("x:keyword,big:long", "[\"abc\",3000000000]");

        SQLException e = assertThrows(SQLDataException.class, () -> rs.getInt(1));
        assertTrue(e.getMessage().contains("abc"), e.getMessage());
        assertThrows(SQLDataException.class, () -> rs.getInt(2));
        assertThrows(SQLDataException.class, () -> rs.getTimestamp(1));
        assertThrows(SQLDataException.class, () -> rs.getTimestamp(2));
        assertThrows(SQLDataException.class, () -> rs.getURL(1));
    }

    @Test
    void bigDecimalIsRoundedToTheScale() throws Exception {
        assertEquals(new BigDecimal("1.24"), firstRow("x:double", "[1.235]").getBigDecimal(1, 2));
    }

    @Test
    void thereIsNoRowBeforeTheFirstOrAfterTheLast() throws Exception {
        ResultSet rs = query("x:long", "[1]");

        assertThrows(SQLException.class, () -> rs.getInt(1));
        assertTrue(rs.next());
        assertEquals(1, rs.getInt(1));
        assertThrows(SQLException.class, () -> rs.getInt(2));
        assertFalse(rs.next());
        assertThrows(SQLException.class, () -> rs.getInt(1));

        rs.close();
        assertNotNull(assertThrows(SQLException.class, rs::next).getMessage());
    }

    @Test
    void describesTheColumns() throws Exception {
        ResultSetMetaData md = query("name:keyword,n:integer,avg:double,d:datetime,shape:geo_shape", "").getMetaData();

        assertEquals(5, md.getColumnCount());
        assertEquals("name", md.getColumnName(1));
        assertEquals("name", md.getColumnLabel(1));
        assertEquals("keyword", md.getColumnTypeName(1));
        int[] types = {Types.VARCHAR, Types.INTEGER, Types.DOUBLE, Types.TIMESTAMP, Types.OTHER};
        Class<?>[] classes = {String.class, Long.class, Double.class, String.class, Object.class};
        for (int i = 0; i < types.length; i++) {
            assertEquals(types[i], md.getColumnType(i + 1));
            assertEquals(classes[i].getName(), md.getColumnClassName(i + 1));
        }
        assertTrue(md.isSigned(2));
        assertFalse(md.isSigned(1));
        assertEquals("", md.getTableName(1));
        assertEquals(0, md.getPrecision(1));
        assertThrows(SQLException.class, () -> md.getColumnName(6));
    }
}
