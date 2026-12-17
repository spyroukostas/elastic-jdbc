package gr.uoa.di.madgik.elastic;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import gr.uoa.di.madgik.elastic.sql.BoundSql;
import gr.uoa.di.madgik.elastic.sql.SqlResponseResults;
import org.apache.http.ContentTooLongException;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestClientBuilder;

import javax.net.ssl.SSLException;
import javax.net.ssl.SSLPeerUnverifiedException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Pattern;

public class JdbcStatement extends JdbcWrapper implements Statement {

    private static final Logger logger = Logger.getLogger(JdbcStatement.class.getName());
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** The most rows a query returns unless {@link #setMaxRows} is used. They are all kept in memory. */
    static final int DEFAULT_MAX_ROWS = 10000;
    /** Elasticsearch's page size when none is sent. */
    private static final int DEFAULT_PAGE_SIZE = 1000;
    /** Elasticsearch rejects larger pages (index.max_result_window). */
    private static final int MAX_PAGE_SIZE = 10000;
    /** Aggregates that need a lot of memory per group; larger pages can exceed the memory limit of a node. */
    private static final Pattern MEMORY_HEAVY = Pattern.compile(
        "\\b(DISTINCT|MIN|MAX|FIRST|FIRST_VALUE|LAST|LAST_VALUE|PERCENTILE|PERCENTILE_RANK|MAD)\\b", Pattern.CASE_INSENSITIVE);
    private static final int CLOSE_TIMEOUT_MILLIS = 5000;

    protected Connection connection;
    protected RestClient client;
    protected ResultSet resultSet;
    protected long maxRows = 0;
    protected int fetchSize = 0;

    private volatile boolean closed;
    private boolean closeOnCompletion;

    public JdbcStatement(JdbcConnection connection) {
        this.connection = connection;
        this.client = connection.getClient();
    }

    public JdbcStatement(JdbcConnection connection, int rsType, int rsConcurrency, int rsHoldability) throws SQLException {
        this.connection = connection;
        this.client = connection.getClient();

        if (rsType != ResultSet.TYPE_FORWARD_ONLY) {
            throw new SQLFeatureNotSupportedException("rsType supports only ResultSet.TYPE_FORWARD_ONLY");
        }
        if (rsConcurrency != ResultSet.CONCUR_READ_ONLY) {
            throw new SQLFeatureNotSupportedException("rsConcurrency supports only ResultSet.CONCUR_READ_ONLY");
        }
        // There are no transactions and all rows are in memory, so both values behave the same.
        if (rsHoldability != ResultSet.HOLD_CURSORS_OVER_COMMIT && rsHoldability != ResultSet.CLOSE_CURSORS_AT_COMMIT) {
            throw new SQLException("Invalid result set holdability: " + rsHoldability);
        }
    }

    protected void checkClosed() throws SQLException {
        if (isClosed()) {
            throw new SQLException("This statement has been closed.");
        }
    }

    @Override
    public ResultSet executeQuery(String sql) throws SQLException {
        execute(sql);
        return resultSet;
    }

    @Override
    public int executeUpdate(String sql) throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public void close() throws SQLException {
        if (!closed) {
            closed = true;
            if (resultSet != null) {
                resultSet.close();
            }
        }
    }

    /** Closes this statement if {@link #closeOnCompletion()} was requested and its current result set was closed. */
    void resultSetClosed(ResultSet closedResultSet) throws SQLException {
        if (closeOnCompletion && closedResultSet == resultSet) {
            close();
        }
    }

    @Override
    public int getMaxFieldSize() throws SQLException {
        checkClosed();
        return 0;
    }

    @Override
    public void setMaxFieldSize(int max) throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    /** Returns {@link Integer#MAX_VALUE} for larger limits. */
    @Override
    public int getMaxRows() throws SQLException {
        checkClosed();
        return (int) Math.min(maxRows, Integer.MAX_VALUE);
    }

    /** Limits the rows of a result, which are all kept in memory. 0 restores the driver's default of 10000. */
    @Override
    public void setMaxRows(int max) throws SQLException {
        checkClosed();
        if (max < 0) {
            throw new SQLException("Max rows must be >= 0, got " + max);
        }
        this.maxRows = max;
    }

    @Override
    public long getLargeMaxRows() throws SQLException {
        checkClosed();
        return maxRows;
    }

    @Override
    public void setLargeMaxRows(long max) throws SQLException {
        checkClosed();
        if (max < 0) {
            throw new SQLException("Max rows must be >= 0, got " + max);
        }
        this.maxRows = max;
    }

    @Override
    public void setEscapeProcessing(boolean enable) throws SQLException {
        checkClosed();
    }

    @Override
    public int getQueryTimeout() throws SQLException {
        checkClosed();
        return 0;
    }

    @Override
    public void setQueryTimeout(int seconds) throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public void cancel() throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public SQLWarning getWarnings() throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public void clearWarnings() throws SQLException {
        checkClosed();
        // no-op
    }

    @Override
    public void setCursorName(String name) throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public boolean execute(String sql) throws SQLException {
        checkClosed();
        execute(BoundSql.of(connection.nativeSQL(sql)));
        return true;
    }

    /**
     * Runs the query and reads its pages until the last one, or until {@code maxRows} rows, or
     * {@link #DEFAULT_MAX_ROWS} if it isn't set.
     */
    protected void execute(BoundSql query) throws SQLException {
        boolean limitedByCaller = maxRows > 0;
        int limit = limitedByCaller ? (int) Math.min(maxRows, Integer.MAX_VALUE) : DEFAULT_MAX_ROWS;
        String sql = query.getParams().isEmpty() ? query.getSql() : query.getSql() + "; parameters: " + query.getParams();

        SqlResponseResults results = fetchPage(firstPageBody(query), sql);
        List<List<Object>> rows = results.getRows();
        String cursor = results.getCursor();
        for (int page = 2; cursor != null && rows.size() < limit; page++) {
            SqlResponseResults next = fetchPage(MAPPER.createObjectNode().put("cursor", cursor), sql + "; page: " + page);
            rows.addAll(next.getRows());
            cursor = next.getCursor();
        }

        if (cursor != null) {
            closeCursor(cursor);
            if (!limitedByCaller) {
                logger.warning("The result may be cut off: only the first " + DEFAULT_MAX_ROWS
                    + " rows are returned; use setMaxRows for more; SQL: "
                    + query.getSql());
            }
        }
        if (rows.size() > limit) {
            results.setRows(new ArrayList<>(rows.subList(0, limit)));
        }
        this.resultSet = new JdbcResultSet(this, results);
    }

    private ObjectNode firstPageBody(BoundSql query) {
        ObjectNode body = MAPPER.createObjectNode().put("query", query.getSql());
        if (!query.getParams().isEmpty()) {
            body.set("params", MAPPER.valueToTree(query.getParams()));
        }
        // The page size is also the number of groups Elasticsearch aggregates at once, even for a smaller LIMIT.
        if (fetchSize > DEFAULT_PAGE_SIZE && !MEMORY_HEAVY.matcher(query.getSql()).find()) {
            body.put("fetch_size", Math.min(fetchSize, MAX_PAGE_SIZE));
        }
        return body;
    }

    private SqlResponseResults fetchPage(ObjectNode body, String sql) throws SQLException {
        try {
            return JdbcResultSet.parse(this.client.performRequest(post("/_sql", body)));
        } catch (ResponseException e) {
            logger.log(Level.FINE, "Elasticsearch rejected: " + sql, e);
            throw toSqlException(e, sql);
        } catch (IOException | RuntimeException e) {
            logger.log(Level.FINE, "Elasticsearch request failed: " + sql, e);
            if (connection.isClosed()) {
                throw new SQLNonTransientConnectionException("The connection has been closed; SQL: " + sql, "08003", e);
            }
            if (e instanceof RuntimeException) {
                throw (RuntimeException) e;
            }
            ContentTooLongException tooLong = findCause(e, ContentTooLongException.class);
            if (tooLong != null) {
                throw new SQLNonTransientException("The response of Elasticsearch is too large: " + tooLong.getMessage()
                    + "; SQL: " + sql, e);
            }
            SSLException tlsFailure = findCause(e, SSLException.class);
            if (tlsFailure != null) {
                String hint = tlsFailure instanceof SSLPeerUnverifiedException
                    ? ". If the server is trusted, the URL option " + ConnectionUrl.VERIFY_HOSTNAME + "=false skips this check" : "";
                throw new SQLNonTransientConnectionException("Could not establish a secure connection to Elasticsearch: "
                    + tlsFailure.getMessage() + hint + "; SQL: " + sql, "08001", e);
            }
            throw new SQLTransientConnectionException("Could not reach Elasticsearch: " + e + "; SQL: " + sql, "08001", e);
        }
    }

    /** The first exception of the given type in the chain of causes, or null. */
    private static <T extends Throwable> T findCause(Throwable e, Class<T> type) {
        for (Throwable cause = e; cause != null; cause = cause.getCause()) {
            if (type.isInstance(cause)) {
                return type.cast(cause);
            }
        }
        return null;
    }

    /** Frees what the server keeps for the cursor. It expires by itself if this fails. */
    private void closeCursor(String cursor) {
        Request request = post("/_sql/close", MAPPER.createObjectNode().put("cursor", cursor));
        // Replaces the client's whole configuration, so the connect timeout is set here too.
        request.setOptions(RequestOptions.DEFAULT.toBuilder().setRequestConfig(RequestConfig.custom()
            .setConnectTimeout(RestClientBuilder.DEFAULT_CONNECT_TIMEOUT_MILLIS)
            .setSocketTimeout(CLOSE_TIMEOUT_MILLIS)
            .build()));
        try {
            this.client.performRequest(request);
        } catch (IOException | RuntimeException e) {
            logger.log(Level.FINE, "Could not close the cursor", e);
        }
    }

    private static Request post(String endpoint, ObjectNode body) {
        Request request = new Request("POST", endpoint);
        request.addParameter("format", "json");
        request.setJsonEntity(body.toString());
        return request;
    }

    /**
     * Turns an Elasticsearch error response into an SQLException carrying the error type and reason:
     * 400 is a syntax/verification error, 401/403 an authorization error. A query that ran out of time is reported by
     * Elasticsearch as a shard failure with the reason "Time exceeded". 429 means it is overloaded or out of memory.
     */
    static SQLException toSqlException(ResponseException e, String sql) {
        Response response = e.getResponse();
        int status = response.getStatusLine().getStatusCode();
        String body = "";
        try {
            if (response.getEntity() != null) {
                body = EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);
            }
        } catch (IOException | RuntimeException ignored) {
            // the status code alone still identifies the failure
        }

        String detail = body;
        boolean timedOut = false;
        try {
            JsonNode error = MAPPER.readTree(body).path("error");
            if (error.isObject()) {
                for (JsonNode cause : error.path("root_cause")) {
                    timedOut |= "Time exceeded".equals(cause.path("reason").asText());
                }
                JsonNode source = error.hasNonNull("reason") ? error : error.path("root_cause").path(0);
                if (source.hasNonNull("reason")) {
                    detail = source.path("type").asText("error") + ": " + source.path("reason").asText();
                }
            } else if (error.isTextual()) {
                detail = error.asText();
            }
        } catch (IOException | RuntimeException ignored) {
            // not JSON: keep the raw body
        }

        if (timedOut) {
            return new SQLTimeoutException("Elasticsearch stopped the query: a search took longer than the server's time limit; SQL: " + sql,
                "HYT00", status, e);
        }
        String message = "Elasticsearch rejected the query (HTTP " + status + "): " + detail + "; SQL: " + sql;
        if (status == 400) {
            return new SQLSyntaxErrorException(message, "42000", e);
        }
        if (status == 401 || status == 403) {
            return new SQLInvalidAuthorizationSpecException(message, "28000", e);
        }
        if (status == 429) {
            return new SQLTransientException(message, null, status, e);
        }
        return new SQLException(message, null, status, e);
    }

    @Override
    public ResultSet getResultSet() throws SQLException {
        checkClosed();
        return this.resultSet;
    }

    @Override
    public int getUpdateCount() throws SQLException {
        checkClosed();
        return -1;
    }

    @Override
    public boolean getMoreResults() throws SQLException {
        checkClosed();
        return false;
    }

    @Override
    public void setFetchDirection(int direction) throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public int getFetchDirection() throws SQLException {
        checkClosed();
        return ResultSet.FETCH_FORWARD;
    }

    /** A hint for the number of rows to fetch per request; 0 leaves the choice to the driver. */
    @Override
    public void setFetchSize(int rows) throws SQLException {
        checkClosed();
        if (rows < 0) {
            throw new SQLException("Fetch size must be >= 0, got " + rows);
        }
        this.fetchSize = rows;
    }

    @Override
    public int getFetchSize() throws SQLException {
        checkClosed();
        return fetchSize;
    }

    @Override
    public int getResultSetConcurrency() throws SQLException {
        checkClosed();
        return ResultSet.CONCUR_READ_ONLY;
    }

    @Override
    public int getResultSetType() throws SQLException {
        checkClosed();
        return ResultSet.TYPE_FORWARD_ONLY;
    }

    @Override
    public void addBatch(String sql) throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public void clearBatch() throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public int[] executeBatch() throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public Connection getConnection() throws SQLException {
        checkClosed();
        return this.connection;
    }

    @Override
    public boolean getMoreResults(int current) throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public ResultSet getGeneratedKeys() throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public int executeUpdate(String sql, int autoGeneratedKeys) throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public int executeUpdate(String sql, int[] columnIndexes) throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public int executeUpdate(String sql, String[] columnNames) throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public boolean execute(String sql, int autoGeneratedKeys) throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public boolean execute(String sql, int[] columnIndexes) throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public boolean execute(String sql, String[] columnNames) throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public int getResultSetHoldability() throws SQLException {
        checkClosed();
        return ResultSet.HOLD_CURSORS_OVER_COMMIT;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void setPoolable(boolean poolable) throws SQLException {
        checkClosed();
        throw new UnsupportedOperationException("Unsupported Operation");
    }

    @Override
    public boolean isPoolable() throws SQLException {
        checkClosed();
        return false;
    }

    @Override
    public void closeOnCompletion() throws SQLException {
        checkClosed();
        closeOnCompletion = true;
    }

    @Override
    public boolean isCloseOnCompletion() throws SQLException {
        checkClosed();
        return closeOnCompletion;
    }
}
