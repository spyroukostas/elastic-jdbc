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
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

/** Results that span several pages. */
class JdbcPagingTest {

    private static final String SQL = "SELECT x FROM t";
    private static final String COLUMNS = "\"columns\":[{\"name\":\"x\",\"type\":\"long\"}],";
    private static final String ERROR = "{\"error\":{\"type\":\"some_exception\",\"reason\":\"broken\"},\"status\":500}";

    private final ObjectMapper mapper = new ObjectMapper();
    private final Queue<Reply> replies = new ConcurrentLinkedQueue<>();
    private final List<JsonNode> requests = new CopyOnWriteArrayList<>();
    private final List<JsonNode> closeRequests = new CopyOnWriteArrayList<>();
    private final List<String> warnings = new CopyOnWriteArrayList<>();
    private final CountDownLatch testEnd = new CountDownLatch(1);
    private final Logger logger = Logger.getLogger(JdbcStatement.class.getName());
    private final Handler warningCollector = new Handler() {
        @Override
        public void publish(LogRecord record) {
            if (record.getLevel().intValue() >= Level.WARNING.intValue()) {
                warnings.add(record.getMessage());
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
    };

    private volatile int closeStatus = 200;
    private volatile boolean closeHangs;
    private ExecutorService executor;
    private HttpServer server;
    private JdbcConnection connection;

    private static final class Reply {
        final int status;
        final String body;
        final long delayMillis;

        Reply(int status, String body, long delayMillis) {
            this.status = status;
            this.body = body;
            this.delayMillis = delayMillis;
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        executor = Executors.newCachedThreadPool();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(executor);
        server.createContext("/", exchange -> {
            JsonNode request = mapper.readTree(exchange.getRequestBody().readAllBytes());
            Reply reply;
            if (exchange.getRequestURI().getPath().equals("/_sql/close")) {
                closeRequests.add(request);
                reply = new Reply(closeStatus, "{\"succeeded\":true}", closeHangs ? 60000 : 0);
            } else {
                requests.add(request);
                reply = replies.remove();
            }
            try {
                testEnd.await(reply.delayMillis, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            byte[] bytes = reply.body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(reply.status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        server.start();
        connection = connect("");
        logger.addHandler(warningCollector);
    }

    @AfterEach
    void tearDown() throws Exception {
        logger.removeHandler(warningCollector);
        testEnd.countDown();
        connection.close();
        server.stop(0);
        executor.shutdownNow();
    }

    private JdbcConnection connect(String options) throws SQLException {
        return new JdbcConnection("jdbc:elastic://127.0.0.1:" + server.getAddress().getPort() + options, new Properties());
    }

    /** Queues a page with the numbers from (inclusive) to (exclusive). */
    private void page(String columns, int from, int to, String cursor, long delayMillis) {
        String rows = IntStream.range(from, to).mapToObj(i -> "[" + i + "]").collect(Collectors.joining(",", "[", "]"));
        replies.add(new Reply(200, "{" + columns + "\"rows\":" + rows
            + (cursor == null ? "" : ",\"cursor\":\"" + cursor + "\"") + "}", delayMillis));
    }

    private void firstPage(int rows, String cursor) {
        page(COLUMNS, 0, rows, cursor, 0);
    }

    private void nextPage(int from, int to, String cursor) {
        page("", from, to, cursor, 0);
    }

    private void assertRows(int expected, ResultSet rs) throws SQLException {
        List<Long> values = new ArrayList<>();
        while (rs.next()) {
            values.add((Long) rs.getObject(1));
        }
        assertEquals(IntStream.range(0, expected).mapToObj(Long::valueOf).collect(Collectors.toList()), values);
    }

    @Test
    void pagesAreJoinedInOrder() throws Exception {
        firstPage(1000, "c1");
        nextPage(1000, 2000, "c2");
        nextPage(2000, 2500, null);

        ResultSet rs = connection.createStatement().executeQuery(SQL);

        assertEquals(1, rs.getMetaData().getColumnCount());
        assertRows(2500, rs);
        assertEquals(3, requests.size());
        assertEquals(SQL, requests.get(0).path("query").asText());
        assertEquals("c1", requests.get(1).path("cursor").asText());
        assertEquals("c2", requests.get(2).path("cursor").asText());
        assertEquals(List.of("cursor", "request_timeout"), fields(requests.get(1)));
        assertTrue(closeRequests.isEmpty());
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void aResultWithoutACursorNeedsOneRequest() throws Exception {
        firstPage(3, null);

        assertRows(3, connection.createStatement().executeQuery(SQL));
        assertEquals(1, requests.size());
    }

    @Test
    void emptyPagesWithACursorAreNotTheEnd() throws Exception {
        firstPage(0, "c1");
        nextPage(0, 0, "c2");
        nextPage(0, 2, null);

        assertRows(2, connection.createStatement().executeQuery(SQL));
    }

    @Test
    void stopsAtTheMaximumWithAWarning() throws Exception {
        firstPage(9999, "c1");
        nextPage(9999, 10999, "c2");
        PreparedStatement ps = connection.prepareStatement("SELECT x FROM t WHERE a=?");
        ps.setObject(1, "secret");

        assertRows(10000, ps.executeQuery());

        assertEquals(1, closeRequests.size());
        assertEquals(mapper.readTree("{\"cursor\":\"c2\"}"), closeRequests.get(0));
        assertEquals(1, warnings.size());
        assertTrue(warnings.get(0).contains("10000") && warnings.get(0).contains("WHERE a=?"), warnings.get(0));
        assertFalse(warnings.get(0).contains("secret"), warnings.get(0));
    }

    @Test
    void exactlyTheMaximumWarnsOnlyWithACursor() throws Exception {
        firstPage(10000, null);
        assertRows(10000, connection.createStatement().executeQuery(SQL));
        assertTrue(warnings.isEmpty());
        assertTrue(closeRequests.isEmpty());

        firstPage(10000, "c1");
        assertRows(10000, connection.createStatement().executeQuery(SQL));
        assertEquals(1, warnings.size());
        assertEquals(1, closeRequests.size());
    }

    @Test
    void aFailedCloseIsIgnored() throws Exception {
        closeStatus = 500;
        firstPage(10000, "c1");

        assertRows(10000, connection.createStatement().executeQuery(SQL));
        assertEquals(1, closeRequests.size());
    }

    @Test
    void aHangingCloseDoesNotHoldTheResult() throws Exception {
        closeHangs = true;
        firstPage(10000, "c1");
        long start = System.nanoTime();

        assertRows(10000, connection.createStatement().executeQuery(SQL));

        assertTrue(System.nanoTime() - start < 15_000_000_000L);
    }

    @Test
    void maxRowsLimitsTheResultWithoutAWarning() throws Exception {
        Statement st = connection.createStatement();
        st.setMaxRows(1500);
        firstPage(1000, "c1");
        nextPage(1000, 2000, "c2");
        assertRows(1500, st.executeQuery(SQL));
        assertEquals(1, closeRequests.size());

        st.setMaxRows(2);
        firstPage(5, null);
        assertRows(2, st.executeQuery(SQL));
        assertEquals(1, closeRequests.size());

        st.setMaxRows(10000);
        firstPage(10000, "c1");
        assertRows(10000, st.executeQuery(SQL));
        assertTrue(warnings.isEmpty(), warnings.toString());

        assertThrows(SQLException.class, () -> st.setMaxRows(-1));
        assertThrows(SQLException.class, () -> st.setLargeMaxRows(-1));
    }

    @Test
    void maxRowsAboveTheMaximumDoesNotRaiseIt() throws Exception {
        Statement st = connection.createStatement();
        st.setMaxRows(20000);
        firstPage(10000, "c1");

        assertRows(10000, st.executeQuery(SQL));
        assertEquals(1, warnings.size());
    }

    @Test
    void fetchSizeIsSentOnlyAboveTheDefault() throws Exception {
        assertEquals(0, sentFetchSize(SQL, 0));
        assertEquals(0, sentFetchSize(SQL, 500));
        assertEquals(0, sentFetchSize(SQL, 1000));
        assertEquals(5000, sentFetchSize(SQL, 5000));
        assertEquals(10000, sentFetchSize(SQL, 50000));
        assertEquals(10000, sentFetchSize("SELECT COUNT(*), SUM(a), AVG(b), minimum, x_max FROM t GROUP BY c", 10000));
    }

    @Test
    void memoryHeavyAggregatesKeepTheDefaultPageSize() throws Exception {
        for (String aggregate : new String[]{"COUNT(DISTINCT a)", "count( distinct a)", "COUNT(/**/DISTINCT a)", "MIN(a)",
            "max(a)", "FIRST(a)", "FIRST_VALUE(a)", "LAST(a)", "LAST_VALUE(a)", "PERCENTILE(a, 50)", "PERCENTILE_RANK(a, 5)",
            "MAD(a)"}) {
            assertEquals(0, sentFetchSize("SELECT " + aggregate + ", b FROM t GROUP BY b", 10000), aggregate);
        }
    }

    /** The fetch_size in the request, or 0 if there is none. */
    private int sentFetchSize(String sql, int fetchSize) throws Exception {
        firstPage(1, null);
        Statement st = connection.createStatement();
        st.setFetchSize(fetchSize);
        st.executeQuery(sql);
        return requests.get(requests.size() - 1).path("fetch_size").asInt(0);
    }

    @Test
    void aFailedPageFailsTheQuery() throws Exception {
        Statement st = connection.createStatement();
        firstPage(1000, "c1");
        replies.add(new Reply(500, ERROR, 0));

        SQLException e = assertThrows(SQLException.class, () -> st.executeQuery(SQL));

        assertTrue(e.getMessage().contains("broken") && e.getMessage().contains("page: 2"), e.getMessage());
        firstPage(3, null);
        assertRows(3, st.executeQuery(SQL));
    }

    @Test
    void theTimeoutCoversAllPages() throws Exception {
        try (JdbcConnection limited = connect("?queryTimeout=3s")) {
            Statement st = limited.createStatement();
            page(COLUMNS, 0, 1000, "c1", 1000);
            page("", 1000, 2000, "c2", 30000);
            long start = System.nanoTime();

            SQLTimeoutException e = assertThrows(SQLTimeoutException.class, () -> st.executeQuery(SQL));

            assertTrue(e.getMessage().contains("page: 2"), e.getMessage());
            assertTrue(System.nanoTime() - start < 10_000_000_000L);
            assertEquals("3000ms", requests.get(0).path("request_timeout").asText());
            int remaining = Integer.parseInt(requests.get(1).path("request_timeout").asText().replace("ms", ""));
            assertTrue(remaining > 0 && remaining <= 2000, "remaining: " + remaining);
        }
    }

    @Test
    void endlessPagesRunIntoTheTimeout() throws Exception {
        try (JdbcConnection limited = connect("?queryTimeout=1s")) {
            page(COLUMNS, 0, 0, "c", 0);
            for (int i = 0; i < 100; i++) {
                page("", 0, 0, "c", 100);
            }

            assertThrows(SQLTimeoutException.class, () -> limited.createStatement().executeQuery(SQL));
            assertTrue(requests.size() < 30, "requests: " + requests.size());
        }
    }

    @Test
    void tooManyRequestsIsTransient() throws Exception {
        replies.add(new Reply(429, "{\"error\":{\"type\":\"circuit_breaking_exception\",\"reason\":\"Data too large\"},"
            + "\"status\":429}", 0));

        SQLTransientException e = assertThrows(SQLTransientException.class,
            () -> connection.createStatement().executeQuery(SQL));

        assertTrue(e.getMessage().contains("Data too large"), e.getMessage());
        assertEquals(429, e.getErrorCode());
    }

    private static List<String> fields(JsonNode node) {
        List<String> names = new ArrayList<>();
        node.fieldNames().forEachRemaining(names::add);
        return names;
    }
}
