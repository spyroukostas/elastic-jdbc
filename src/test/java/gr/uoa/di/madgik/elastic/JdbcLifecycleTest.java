package gr.uoa.di.madgik.elastic;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** Closing connections, statements and result sets in any order, and the settings a pool or tool applies to them. */
@Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class JdbcLifecycleTest {

    private static final String SQL = "SELECT x FROM t";

    private final CountDownLatch requestReceived = new CountDownLatch(1);
    private final CountDownLatch testEnd = new CountDownLatch(1);

    private volatile boolean hang;
    private volatile long declaredLength;
    private ExecutorService executor;
    private HttpServer server;
    private JdbcConnection connection;

    @BeforeEach
    void setUp() throws Exception {
        executor = Executors.newCachedThreadPool();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(executor);
        server.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            requestReceived.countDown();
            byte[] bytes = "{\"columns\":[{\"name\":\"x\",\"type\":\"long\"}],\"rows\":[[1]]}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            if (hang) {
                awaitTestEnd();
            }
            exchange.sendResponseHeaders(200, declaredLength > 0 ? declaredLength : bytes.length);
            exchange.getResponseBody().write(bytes);
            if (declaredLength > 0) {
                exchange.getResponseBody().flush();
                awaitTestEnd();
            }
            exchange.close();
        });
        server.start();
        connection = new JdbcConnection("jdbc:elastic://127.0.0.1:" + server.getAddress().getPort(), new Properties());
    }

    private void awaitTestEnd() {
        try {
            testEnd.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        testEnd.countDown();
        connection.close();
        server.stop(0);
        executor.shutdownNow();
    }

    @Test
    void autoCommitCanOnlyBeOn() throws Exception {
        connection.setAutoCommit(true);

        assertThrows(SQLFeatureNotSupportedException.class, () -> connection.setAutoCommit(false));
        assertTrue(connection.getAutoCommit());
    }

    @Test
    void bothHoldabilitiesAreAcceptedAndReportedAsHold() throws Exception {
        int type = ResultSet.TYPE_FORWARD_ONLY;
        int concurrency = ResultSet.CONCUR_READ_ONLY;
        Statement[] statements = {
            connection.createStatement(),
            connection.createStatement(type, concurrency),
            connection.prepareStatement(SQL, type, concurrency),
            connection.createStatement(type, concurrency, ResultSet.HOLD_CURSORS_OVER_COMMIT),
            connection.createStatement(type, concurrency, ResultSet.CLOSE_CURSORS_AT_COMMIT),
            connection.prepareStatement(SQL, type, concurrency, ResultSet.CLOSE_CURSORS_AT_COMMIT)
        };

        for (Statement statement : statements) {
            assertEquals(ResultSet.HOLD_CURSORS_OVER_COMMIT, statement.getResultSetHoldability());
        }
        assertThrows(SQLException.class, () -> connection.createStatement(type, concurrency, 99));
    }

    @Test
    void closingAStatementClosesItsOpenResultSet() throws Exception {
        Statement st = connection.createStatement();
        ResultSet rs = st.executeQuery(SQL);

        st.close();

        assertTrue(rs.isClosed());
        assertDoesNotThrow(rs::close);
    }

    @Test
    void closingAResultSetKeepsTheStatementOpen() throws Exception {
        Statement st = connection.createStatement();

        st.executeQuery(SQL).close();

        assertFalse(st.isClosed());
        assertFalse(st.isCloseOnCompletion());
        assertTrue(st.executeQuery(SQL).next());
    }

    @Test
    void closeOnCompletionFollowsTheCurrentResultSet() throws Exception {
        Statement st = connection.createStatement();
        st.closeOnCompletion();
        ResultSet previous = st.executeQuery(SQL);
        ResultSet current = st.executeQuery(SQL);

        previous.close();
        assertFalse(st.isClosed());

        current.close();
        assertTrue(st.isClosed());
    }

    @Test
    void preparedStatementHasNoMetadataBeforeExecution() throws Exception {
        PreparedStatement ps = connection.prepareStatement(SQL);
        assertNull(ps.getMetaData());

        ps.executeQuery();
        assertEquals(1, ps.getMetaData().getColumnCount());

        ps.close();
        assertThrows(SQLException.class, ps::getMetaData);
    }

    @Test
    void aStatementOfAClosedConnectionCannotRun() throws Exception {
        Statement st = connection.createStatement();
        connection.close();

        assertEquals("08003", assertThrows(SQLException.class, () -> st.executeQuery(SQL)).getSQLState());
        assertEquals("08003", assertThrows(SQLException.class, connection::createStatement).getSQLState());
    }

    @Test
    void closingTheConnectionEndsARunningQuery() throws Exception {
        hang = true;
        Statement st = connection.createStatement();
        Future<ResultSet> query = executor.submit(() -> st.executeQuery(SQL));
        assertTrue(requestReceived.await(10, TimeUnit.SECONDS));

        connection.close();

        ExecutionException e = assertThrows(ExecutionException.class, () -> query.get(10, TimeUnit.SECONDS));
        assertEquals("08003", assertInstanceOf(SQLException.class, e.getCause()).getSQLState());
    }

    @Test
    void closingTheConnectionEndsAQueryThatIsStillConnecting() throws Exception {
        List<Socket> waiting = new ArrayList<>();
        try (ServerSocket full = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            fillBacklog(full, waiting);
            JdbcConnection connecting = new JdbcConnection("jdbc:elastic://127.0.0.1:" + full.getLocalPort(), new Properties());
            Statement st = connecting.createStatement();
            Future<ResultSet> query = executor.submit(() -> st.executeQuery(SQL));
            Thread.sleep(300);
            assertFalse(query.isDone());

            connecting.close();

            ExecutionException e = assertThrows(ExecutionException.class, () -> query.get(10, TimeUnit.SECONDS));
            assertEquals("08003", assertInstanceOf(SQLException.class, e.getCause()).getSQLState());
        } finally {
            for (Socket socket : waiting) {
                socket.close();
            }
        }
    }

    /** Opens connections that are never accepted until the server stops answering new ones. */
    private static void fillBacklog(ServerSocket server, List<Socket> waiting) throws IOException {
        while (true) {
            Socket socket = new Socket();
            waiting.add(socket);
            try {
                socket.connect(server.getLocalSocketAddress(), 200);
            } catch (SocketTimeoutException e) {
                return;
            }
        }
    }

    @Test
    void closingAConnectionKeepsTheQueriesOfOthers() throws Exception {
        hang = true;
        JdbcConnection other = new JdbcConnection("jdbc:elastic://127.0.0.1:" + server.getAddress().getPort(), new Properties());
        Statement st = connection.createStatement();
        Future<ResultSet> query = executor.submit(() -> st.executeQuery(SQL));
        assertTrue(requestReceived.await(10, TimeUnit.SECONDS));

        other.close();
        testEnd.countDown();

        assertTrue(query.get(10, TimeUnit.SECONDS).next());
    }

    @Test
    void queryTimeoutEndsTheWait() throws Exception {
        hang = true;
        Statement st = connection.createStatement();
        assertEquals(0, st.getQueryTimeout());
        assertThrows(SQLException.class, () -> st.setQueryTimeout(-1));
        st.setQueryTimeout(1);

        assertThrows(SQLTimeoutException.class, () -> st.executeQuery(SQL));

        hang = false;
        assertTrue(st.executeQuery(SQL).next());
    }

    @Test
    void isValidNeedsAnAnswerInTime() throws Exception {
        assertTrue(connection.isValid(5));
        assertTrue(connection.isValid(0));
        assertThrows(SQLException.class, () -> connection.isValid(-1));

        hang = true;
        assertFalse(connection.isValid(1));

        server.stop(0);
        assertFalse(connection.isValid(5));

        connection.close();
        assertFalse(connection.isValid(5));
    }

    @Test
    void hintsAreAcceptedAndOtherFeaturesAreReportedAsUnsupported() throws Exception {
        Statement st = connection.createStatement();
        st.setPoolable(true);
        assertTrue(st.isPoolable());
        st.setFetchDirection(ResultSet.FETCH_FORWARD);
        st.setMaxFieldSize(0);
        assertNull(st.getWarnings());
        assertNull(connection.getWarnings());
        assertNull(connection.getSchema());

        assertThrows(SQLFeatureNotSupportedException.class, () -> st.setFetchDirection(ResultSet.FETCH_REVERSE));
        assertThrows(SQLFeatureNotSupportedException.class, () -> st.setMaxFieldSize(1));
        assertThrows(SQLFeatureNotSupportedException.class, connection::commit);
        SQLException e = assertThrows(SQLFeatureNotSupportedException.class, () -> st.executeUpdate(SQL));
        assertEquals("executeUpdate is not supported", e.getMessage());
    }

    @Test
    void aResponseOverTheBufferLimitIsReportedAsTooLarge() throws Exception {
        declaredLength = 200L * 1024 * 1024;
        Statement st = connection.createStatement();

        SQLNonTransientException e = assertThrows(SQLNonTransientException.class, () -> st.executeQuery(SQL));

        assertTrue(e.getMessage().contains("too large"), e.getMessage());
        assertTrue(e.getMessage().contains(SQL), e.getMessage());
    }
}
