package gr.uoa.di.madgik.elastic;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import gr.uoa.di.madgik.elastic.sql.BoundSql;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Duration;
import java.util.logging.Level;
import java.util.logging.Logger;

public class JdbcStatement extends JdbcWrapper implements Statement {

    private static final Logger logger = Logger.getLogger(JdbcStatement.class.getName());
    private static final ObjectMapper MAPPER = new ObjectMapper();

    protected Connection connection;
    protected RestClient client;
    private final Duration queryTimeout;
    protected ResultSet resultSet;
    protected long maxRows = 0;
    protected int fetchSize = 0;

    private volatile boolean closed;
    private boolean closeOnCompletion;

    public JdbcStatement(JdbcConnection connection) {
        this.connection = connection;
        this.client = connection.getClient();
        this.queryTimeout = connection.getQueryTimeout();
    }

    public JdbcStatement(JdbcConnection connection, int rsType, int rsConcurrency, int rsHoldability) throws SQLException {
        this.connection = connection;
        this.client = connection.getClient();
        this.queryTimeout = connection.getQueryTimeout();

        if (rsType != ResultSet.TYPE_FORWARD_ONLY) {
            throw new SQLFeatureNotSupportedException("rsType supports only ResultSet.TYPE_FORWARD_ONLY");
        }
        if (rsConcurrency != ResultSet.CONCUR_READ_ONLY) {
            throw new SQLFeatureNotSupportedException("rsConcurrency supports only ResultSet.CONCUR_READ_ONLY");
        }
        if (rsHoldability != ResultSet.CLOSE_CURSORS_AT_COMMIT) {
            throw new SQLFeatureNotSupportedException("rsHoldability supports only ResultSet.CLOSE_CURSORS_AT_COMMIT");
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

    @Override
    public int getMaxRows() throws SQLException {
        checkClosed();
        return Math.toIntExact(maxRows);
    }

    @Override
    public void setMaxRows(int max) throws SQLException {
        checkClosed();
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
        execute(BoundSql.of(sql));
        return true;
    }

    protected void execute(BoundSql query) throws SQLException {
        Request request = new Request("POST", "/_sql");
        request.addParameter("format", "json");
        request.setJsonEntity(requestBody(query));

        String sql = query.getParams().isEmpty() ? query.getSql() : query.getSql() + "; parameters: " + query.getParams();

        Response response;
        try {
            response = this.client.performRequest(request);
        } catch (ResponseException e) {
            logger.log(Level.FINE, "Elasticsearch rejected: " + sql, e);
            throw toSqlException(e, sql);
        } catch (SocketTimeoutException e) {
            logger.log(Level.FINE, "No response from Elasticsearch: " + sql, e);
            throw new SQLTimeoutException("No response from Elasticsearch within the queryTimeout of "
                + queryTimeout.toMillis() + " ms; SQL: " + sql, "HYT00", e);
        } catch (IOException e) {
            logger.log(Level.FINE, "Elasticsearch request failed: " + sql, e);
            throw new SQLTransientConnectionException("Could not reach Elasticsearch: " + e + "; SQL: " + sql, "08001", e);
        }
        this.resultSet = new JdbcResultSet(this, response);
    }

    private String requestBody(BoundSql query) {
        ObjectNode body = MAPPER.createObjectNode().put("query", query.getSql());
        if (!query.getParams().isEmpty()) {
            body.set("params", MAPPER.valueToTree(query.getParams()));
        }
        // Elasticsearch applies this to each search it runs for the query, not to the query as a whole. The socket timeout
        // limits the total wait.
        body.put("request_timeout", queryTimeout.toMillis() + "ms");
        return body.toString();
    }

    /**
     * Turns an Elasticsearch error response into an SQLException carrying the error type and reason:
     * 400 is a syntax/verification error, 401/403 an authorization error. A query that ran out of time is reported by
     * Elasticsearch as a shard failure with the reason "Time exceeded".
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
            return new SQLTimeoutException("Elasticsearch stopped the query: a search took longer than the queryTimeout; SQL: " + sql,
                "HYT00", status, e);
        }
        String message = "Elasticsearch rejected the query (HTTP " + status + "): " + detail + "; SQL: " + sql;
        if (status == 400) {
            return new SQLSyntaxErrorException(message, "42000", e);
        }
        if (status == 401 || status == 403) {
            return new SQLInvalidAuthorizationSpecException(message, "28000", e);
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
        return ResultSet.CLOSE_CURSORS_AT_COMMIT;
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
