package gr.uoa.di.madgik.elastic;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import gr.uoa.di.madgik.elastic.sql.BoundSql;
import gr.uoa.di.madgik.elastic.sql.SqlResponseResults;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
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

    protected JdbcConnection connection;
    protected ResultSet resultSet;
    protected long maxRows = 0;
    protected int fetchSize = 0;
    private int queryTimeout = 0;
    private boolean poolable = false;

    private volatile boolean closed;
    private boolean closeOnCompletion;

    public JdbcStatement(JdbcConnection connection) {
        this.connection = connection;
    }

    public JdbcStatement(JdbcConnection connection, int rsType, int rsConcurrency, int rsHoldability) throws SQLException {
        this.connection = connection;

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
        throw new SQLFeatureNotSupportedException("executeUpdate is not supported");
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

    /** Accepts only 0, which means no limit. */
    @Override
    public void setMaxFieldSize(int max) throws SQLException {
        checkClosed();
        if (max != 0) {
            throw new SQLFeatureNotSupportedException("A maximum field size is not supported");
        }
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
        return queryTimeout;
    }

    /**
     * Limits how long {@code execute} waits for all rows; 0 means no limit. When the time runs out, the request is dropped,
     * but Elasticsearch may keep working on the query for a while.
     */
    @Override
    public void setQueryTimeout(int seconds) throws SQLException {
        checkClosed();
        if (seconds < 0) {
            throw new SQLException("Query timeout must be >= 0, got " + seconds);
        }
        this.queryTimeout = seconds;
    }

    @Override
    public void cancel() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("cancel is not supported");
    }

    @Override
    public SQLWarning getWarnings() throws SQLException {
        checkClosed();
        return null;
    }

    @Override
    public void clearWarnings() throws SQLException {
        checkClosed();
        // no-op
    }

    @Override
    public void setCursorName(String name) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setCursorName is not supported");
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

        SqlClient client = connection.getSqlClient();
        Deadline deadline = Deadline.inSeconds(queryTimeout);
        SqlResponseResults results = client.fetchPage(firstPageBody(query), sql, deadline);
        List<List<Object>> rows = results.getRows();
        String cursor = results.getCursor();
        for (int page = 2; cursor != null && rows.size() < limit; page++) {
            SqlResponseResults next = client.fetchPage(MAPPER.createObjectNode().put("cursor", cursor),
                sql + "; page: " + page, deadline);
            rows.addAll(next.getRows());
            cursor = next.getCursor();
        }

        if (cursor != null) {
            client.closeCursor(cursor);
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
        if (direction != ResultSet.FETCH_FORWARD) {
            throw new SQLFeatureNotSupportedException("Only FETCH_FORWARD is supported");
        }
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
        throw new SQLFeatureNotSupportedException("addBatch is not supported");
    }

    @Override
    public void clearBatch() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("clearBatch is not supported");
    }

    @Override
    public int[] executeBatch() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("executeBatch is not supported");
    }

    @Override
    public Connection getConnection() throws SQLException {
        checkClosed();
        return this.connection;
    }

    @Override
    public boolean getMoreResults(int current) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getMoreResults is not supported");
    }

    @Override
    public ResultSet getGeneratedKeys() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getGeneratedKeys is not supported");
    }

    @Override
    public int executeUpdate(String sql, int autoGeneratedKeys) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("executeUpdate is not supported");
    }

    @Override
    public int executeUpdate(String sql, int[] columnIndexes) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("executeUpdate is not supported");
    }

    @Override
    public int executeUpdate(String sql, String[] columnNames) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("executeUpdate is not supported");
    }

    @Override
    public boolean execute(String sql, int autoGeneratedKeys) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("execute is not supported");
    }

    @Override
    public boolean execute(String sql, int[] columnIndexes) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("execute is not supported");
    }

    @Override
    public boolean execute(String sql, String[] columnNames) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("execute is not supported");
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
        this.poolable = poolable;
    }

    @Override
    public boolean isPoolable() throws SQLException {
        checkClosed();
        return poolable;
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
