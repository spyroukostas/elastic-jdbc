/*
 * Copyright 2004-2023 H2 Group. Multiple-Licensed under the MPL 2.0, and the
 * EPL 1.0 (https://h2database.com/html/license.html). Initial Developer: H2
 * Group
 *
 * Based on org.h2.jdbc.JdbcConnection and modified for Elasticsearch. This
 * file is available under the MPL 2.0: https://mozilla.org/MPL/2.0/
 */
package gr.uoa.di.madgik.elastic;

import org.elasticsearch.client.RestClient;

import java.sql.*;
import java.util.*;
import java.util.concurrent.Executor;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Logger;
import java.util.stream.Collectors;


public class JdbcConnection extends JdbcWrapper implements Connection {

    private static final Logger logger = Logger.getLogger(JdbcConnection.class.getName());

    private static final String NUM_SERVERS = "numServers";
    private static final String PREFIX_SERVER = "server";

    private final ReentrantLock lock = new ReentrantLock();

    private final SqlClient client;
    private Map<String, Class<?>> typeMap = new HashMap<>();

    private String catalog = null;
    private boolean autoCommit = true;

    private int holdability = ResultSet.HOLD_CURSORS_OVER_COMMIT;

    private final Map<String, String> clientInfo = new HashMap<>();

    public JdbcConnection(String url, Properties properties) throws SQLException {
        this(ConnectionUrl.parse(url), properties);
    }

    JdbcConnection(ConnectionUrl connectionUrl, Properties properties) throws SQLException {
        String username = get(properties, "user");
        String password = get(properties, "password");
        checkCredentials(username, password);
        try {
            client = new SqlClient(connectionUrl, username, password);
            logger.fine("Connected to: " + connectionUrl.getHost() + connectionUrl.getPath());
        } catch (Exception e) {
            throw logAndConvert(e);
        }
    }

    /** Returns the value of a property, or null if it is missing or empty. */
    private static String get(Properties properties, String name) {
        String value = properties.getProperty(name);
        return value == null || value.isEmpty() ? null : value;
    }

    /** Rejects a user without a password, and a password without a user. */
    private static void checkCredentials(String username, String password) throws SQLException {
        if (username != null && password == null) {
            throw new SQLInvalidAuthorizationSpecException("The user property is set, but the password is missing", "28000");
        }
        if (username == null && password != null) {
            throw new SQLInvalidAuthorizationSpecException("The password property is set, but the user is missing", "28000");
        }
    }

    /**
     * The REST client may be shared with other connections, so it must not be closed.
     *
     * @return Elasticsearch rest client, or null if this connection is closed
     */
    public RestClient getClient() {
        return client.isClosed() ? null : client.getRestClient();
    }

    SqlClient getSqlClient() {
        return client;
    }

    /**
     * Locks this connection with a reentrant lock.
     *
     * <pre>
     * lock();
     * try {
     *     ...
     * } finally {
     *     unlock();
     * }
     * </pre>
     */
    protected final void lock() {
        lock.lock();
    }

    /**
     * Unlocks this connection.
     *
     * @see #lock()
     */
    protected final void unlock() {
        lock.unlock();
    }

    /**
     * Checks whether the connection is closed.
     *
     * @throws SQLException if the connection is closed
     */
    private void checkClosed() throws SQLException {
        if (isClosed()) {
            throw new SQLException("Connection has been closed.", "08003");
        }
    }

    /**
     * Creates a new statement.
     *
     * @return the new statement
     * @throws SQLException if the connection is closed
     */
    @Override
    public Statement createStatement() throws SQLException {
        checkClosed();
        return new JdbcStatement(this);
    }

    /**
     * Creates a statement with the specified result set type and concurrency.
     *
     * @param resultSetType        the result set type (ResultSet.TYPE_*)
     * @param resultSetConcurrency the concurrency (ResultSet.CONCUR_*)
     * @return the statement
     * @throws SQLException if the connection is closed or the result set type
     *                      or concurrency are not supported
     */
    @Override
    public Statement createStatement(int resultSetType,
                                     int resultSetConcurrency) throws SQLException {
        checkClosed();
        return new JdbcStatement(this, resultSetType, resultSetConcurrency, holdability);
    }

    /**
     * Creates a statement with the specified result set type, concurrency, and
     * holdability.
     *
     * @param resultSetType        the result set type (ResultSet.TYPE_*)
     * @param resultSetConcurrency the concurrency (ResultSet.CONCUR_*)
     * @param resultSetHoldability the holdability (ResultSet.HOLD* / CLOSE*)
     * @return the statement
     * @throws SQLException if the connection is closed or the result set type,
     *                      concurrency, or holdability are not supported
     */
    @Override
    public Statement createStatement(int resultSetType,
                                     int resultSetConcurrency,
                                     int resultSetHoldability) throws SQLException {
        checkClosed();
        return new JdbcStatement(this, resultSetType, resultSetConcurrency, resultSetHoldability);
    }

    /**
     * Creates a new prepared statement.
     *
     * @param sql the SQL statement
     * @return the prepared statement
     * @throws SQLException if the connection is closed
     */
    @Override
    public PreparedStatement prepareStatement(String sql) throws SQLException {
        checkClosed();
        return new JdbcPreparedStatement(this, nativeSQL(sql));
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     *
     * @throws SQLFeatureNotSupportedException always, unless the connection is closed
     * @throws SQLException if the connection is closed
     */
    @Override
    public DatabaseMetaData getMetaData() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("Database metadata is not supported");
    }

    /**
     * Closes this connection. All open statements, prepared statements and
     * result sets that where created by this connection become invalid after
     * calling this method, and running queries fail. Closing a closed
     * connection does nothing.
     *
     * @throws SQLException if there is a problem when closing the connection
     */
    @Override
    public void close() throws SQLException {
        lock();
        try {
            client.close();
        } catch (Throwable e) {
            throw logAndConvert(e);
        } finally {
            unlock();
        }
    }

    /**
     * Accepts only auto commit on.
     *
     * @param autoCommit true for auto commit on, false for off
     * @throws SQLFeatureNotSupportedException if auto commit is switched off
     * @throws SQLException if the connection is closed
     */
    @Override
    public void setAutoCommit(boolean autoCommit) throws SQLException {
        checkClosed();
        if (!autoCommit) {
            throw new SQLFeatureNotSupportedException("Cannot disable auto-commit");
        }
        lock();
        try {
            this.autoCommit = true;
        } finally {
            unlock();
        }
    }

    /**
     * Gets the current setting for auto commit.
     *
     * @return true for on, false for off
     * @throws SQLException if the connection is closed
     */
    @Override
    public boolean getAutoCommit() throws SQLException {
        lock();
        try {
            return autoCommit;
        } catch (Exception e) {
            throw logAndConvert(e);
        } finally {
            unlock();
        }
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     *
     * @throws SQLException if the connection is closed
     */
    @Override
    public void commit() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("commit is not supported");
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     *
     * @throws SQLException if the connection is closed
     */
    @Override
    public void rollback() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("rollback is not supported");
    }

    /**
     * Returns true if this connection has been closed.
     *
     * @return true if close was called
     */
    @Override
    public boolean isClosed() {
        return client.isClosed();
    }

    /**
     * Translates a SQL statement into Elasticsearch SQL grammar, which has no
     * statement terminator: a semicolon at the end is removed.
     *
     * @param sql an SQL statement that may contain one or more '?'
     *            parameter placeholders
     * @return the statement to send to Elasticsearch
     * @throws SQLException if the connection is closed
     */
    @Override
    public String nativeSQL(String sql) throws SQLException {
        checkClosed();
        String trimmed = sql.stripTrailing();
        return trimmed.endsWith(";") ? trimmed.substring(0, trimmed.length() - 1) : sql;
    }

    /**
     * According to the JDBC specs, this setting is only a hint to the database
     * to enable optimizations - it does not cause writes to be prohibited.
     *
     * @param readOnly ignored
     * @throws SQLException if the connection is closed
     */
    @Override
    public void setReadOnly(boolean readOnly) throws SQLException {
        checkClosed();
    }

    /**
     * Returns true if the database is read-only.
     *
     * @return if the database is read-only
     * @throws SQLException if the connection is closed
     */
    @Override
    public boolean isReadOnly() throws SQLException {
        checkClosed();
        return true;
    }

    /**
     * Set the default catalog name. This call is ignored.
     *
     * @param catalog ignored
     * @throws SQLException if the connection is closed
     */
    @Override
    public void setCatalog(String catalog) throws SQLException {
        checkClosed();
        this.catalog = catalog;
    }

    /**
     * Gets the current catalog name.
     *
     * @return the catalog name
     * @throws SQLException if the connection is closed
     */
    @Override
    public String getCatalog() throws SQLException {
        checkClosed();
        return this.catalog;
    }

    /**
     * This driver reports no warnings.
     *
     * @return null
     * @throws SQLException if the connection is closed
     */
    @Override
    public SQLWarning getWarnings() throws SQLException {
        checkClosed();
        return null;
    }

    /**
     * Does nothing, because there are no warnings.
     */
    @Override
    public void clearWarnings() throws SQLException {
        checkClosed();
        // no-op
    }

    /**
     * Creates a prepared statement with the specified result set type and
     * concurrency.
     *
     * @param sql                  the SQL statement
     * @param resultSetType        the result set type (ResultSet.TYPE_*)
     * @param resultSetConcurrency the concurrency (ResultSet.CONCUR_*)
     * @return the prepared statement
     * @throws SQLException if the connection is closed or the result set type
     *                      or concurrency are not supported
     */
    @Override
    public PreparedStatement prepareStatement(String sql, int resultSetType,
                                              int resultSetConcurrency) throws SQLException {
        checkClosed();
        return new JdbcPreparedStatement(this, nativeSQL(sql), resultSetType, resultSetConcurrency, holdability);
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     *
     * @param level one of the following {@code Connection} constants:
     *              {@code Connection.TRANSACTION_READ_UNCOMMITTED},
     *              {@code Connection.TRANSACTION_READ_COMMITTED},
     *              {@code Connection.TRANSACTION_REPEATABLE_READ}, or
     *              {@code Connection.TRANSACTION_SERIALIZABLE}.
     *              (Note that {@code Connection.TRANSACTION_NONE} cannot be used
     *              because it specifies that transactions are not supported.)
     * @throws SQLException if the connection is closed
     */
    @Override
    public void setTransactionIsolation(int level) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setTransactionIsolation is not supported");
    }

    /**
     * Returns the current transaction isolation level.
     *
     * @return the isolation level
     * @throws SQLException if the connection is closed
     */
    @Override
    public int getTransactionIsolation() throws SQLException {
        checkClosed();
        return Connection.TRANSACTION_NONE;
    }

    /**
     * Changes the current result set holdability.
     *
     * @param holdability ResultSet.HOLD_CURSORS_OVER_COMMIT or
     *                    ResultSet.CLOSE_CURSORS_AT_COMMIT;
     * @throws SQLException if the connection is closed or the holdability is
     *                      not supported
     */
    @Override
    public void setHoldability(int holdability) throws SQLException {
        checkClosed();
        if (holdability != ResultSet.HOLD_CURSORS_OVER_COMMIT) {
            throw new SQLFeatureNotSupportedException("Only HOLD_CURSORS_OVER_COMMIT is supported");
        }
        this.holdability = holdability;
    }

    /**
     * Returns the current result set holdability.
     *
     * @return the holdability
     * @throws SQLException if the connection is closed
     */
    @Override
    public int getHoldability() throws SQLException {
        checkClosed();
        return holdability;
    }

    /**
     * Gets the type map.
     *
     * @return the type map
     * @throws SQLException if the connection is closed
     */
    @Override
    public Map<String, Class<?>> getTypeMap() throws SQLException {
        checkClosed();
        return typeMap;
    }

    /**
     * Sets the type map.
     *
     * @param map the {@code java.util.Map} object to install
     *            as the replacement for this {@code Connection}
     *            object's default type map
     * @throws SQLException if the connection is closed
     */
    @Override
    public void setTypeMap(Map<String, Class<?>> map) throws SQLException {
        checkClosed();
        this.typeMap = map;
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     * <p>
     * Creates a new callable statement.
     *
     * @param sql the SQL statement
     * @return the callable statement
     * @throws SQLException if the connection is closed or the statement is not
     *                      valid
     */
    @Override
    public CallableStatement prepareCall(String sql) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("prepareCall is not supported");
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     * <p>
     * Creates a callable statement with the specified result set type and
     * concurrency.
     *
     * @param sql                  the SQL statement
     * @param resultSetType        the result set type (ResultSet.TYPE_*)
     * @param resultSetConcurrency the concurrency (ResultSet.CONCUR_*)
     * @return the callable statement
     * @throws SQLException if the connection is closed or the result set type
     *                      or concurrency are not supported
     */
    @Override
    public CallableStatement prepareCall(String sql,
                                         int resultSetType,
                                         int resultSetConcurrency) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("prepareCall is not supported");
    }

    /**
     * Creates a callable statement with the specified result set type,
     * concurrency, and holdability.
     *
     * @param sql                  the SQL statement
     * @param resultSetType        the result set type (ResultSet.TYPE_*)
     * @param resultSetConcurrency the concurrency (ResultSet.CONCUR_*)
     * @param resultSetHoldability the holdability (ResultSet.HOLD* / CLOSE*)
     * @return the callable statement
     * @throws SQLException if the connection is closed or the result set type,
     *                      concurrency, or holdability are not supported
     */
    @Override
    public CallableStatement prepareCall(String sql,
                                         int resultSetType,
                                         int resultSetConcurrency,
                                         int resultSetHoldability) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("prepareCall is not supported");
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     *
     * @return the new savepoint
     * @throws SQLException if the connection is closed
     */
    @Override
    public Savepoint setSavepoint() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setSavepoint is not supported");
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     *
     * @param name the savepoint name
     * @return the new savepoint
     * @throws SQLException if the connection is closed
     */
    @Override
    public Savepoint setSavepoint(String name) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setSavepoint is not supported");
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     *
     * @param savepoint the savepoint
     * @throws SQLException if the connection is closed
     */
    @Override
    public void rollback(Savepoint savepoint) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("rollback is not supported");
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     *
     * @param savepoint the savepoint to release
     * @throws SQLException if the connection is closed
     */
    @Override
    public void releaseSavepoint(Savepoint savepoint) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("releaseSavepoint is not supported");
    }

    /**
     * Creates a prepared statement with the specified result set type,
     * concurrency, and holdability.
     *
     * @param sql                  the SQL statement
     * @param resultSetType        the result set type (ResultSet.TYPE_*)
     * @param resultSetConcurrency the concurrency (ResultSet.CONCUR_*)
     * @param resultSetHoldability the holdability (ResultSet.HOLD* / CLOSE*)
     * @return the prepared statement
     * @throws SQLException if the connection is closed or the result set type,
     *                      concurrency, or holdability are not supported
     */
    @Override
    public PreparedStatement prepareStatement(String sql,
                                              int resultSetType,
                                              int resultSetConcurrency,
                                              int resultSetHoldability) throws SQLException {
        checkClosed();
        return new JdbcPreparedStatement(this, nativeSQL(sql), resultSetType, resultSetConcurrency, resultSetHoldability);
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     * <p>
     * Creates a new prepared statement.
     *
     * @param sql               the SQL statement
     * @param autoGeneratedKeys {@link Statement#RETURN_GENERATED_KEYS} if generated keys should
     *                          be available for retrieval, {@link Statement#NO_GENERATED_KEYS} if
     *                          generated keys should not be available
     * @return the prepared statement
     * @throws SQLException if the connection is closed
     */
    @Override
    public PreparedStatement prepareStatement(String sql, int autoGeneratedKeys) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("prepareStatement is not supported");
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     * <p>
     * Creates a new prepared statement.
     *
     * @param sql           the SQL statement
     * @param columnIndexes an array of column indexes indicating the columns with generated
     *                      keys that should be returned from the inserted row
     * @return the prepared statement
     * @throws SQLException if the connection is closed
     */
    @Override
    public PreparedStatement prepareStatement(String sql, int[] columnIndexes) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("prepareStatement is not supported");
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     * <p>
     * Creates a new prepared statement.
     *
     * @param sql         the SQL statement
     * @param columnNames an array of column names indicating the columns with generated
     *                    keys that should be returned from the inserted row
     * @return the prepared statement
     * @throws SQLException if the connection is closed
     */
    @Override
    public PreparedStatement prepareStatement(String sql, String[] columnNames) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("prepareStatement is not supported");
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     *
     * @throws SQLException if the connection is closed
     */
    @Override
    public Clob createClob() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("createClob is not supported");
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     *
     * @throws SQLException if the connection is closed
     */
    @Override
    public Blob createBlob() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("createBlob is not supported");
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     *
     * @throws SQLException if the connection is closed
     */
    @Override
    public NClob createNClob() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("createNClob is not supported");
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     *
     * @throws SQLException if the connection is closed
     */
    @Override
    public SQLXML createSQLXML() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("createSQLXML is not supported");
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     *
     * @param typeName the SQL name of the type the elements of the array map to. The typeName is a
     *                 database-specific name which may be the name of a built-in type, a user-defined type or a standard  SQL type supported by this database. This
     *                 is the value returned by {@code Array.getBaseTypeName}
     * @param elements the elements that populate the returned object
     * @throws SQLException if the connection is closed
     */
    @Override
    public Array createArrayOf(String typeName, Object[] elements) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("createArrayOf is not supported");
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     *
     * @param typeName   the SQL type name of the SQL structured type that this {@code Struct}
     *                   object maps to. The typeName is the name of  a user-defined type that
     *                   has been defined for this database. It is the value returned by
     *                   {@code Struct.getSQLTypeName}.
     * @param attributes the attributes that populate the returned object
     * @throws SQLException if the connection is closed
     */
    @Override
    public Struct createStruct(String typeName, Object[] attributes) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("createStruct is not supported");
    }

    /**
     * Checks that Elasticsearch answers a trivial query with the credentials of
     * this connection.
     *
     * @param timeout the number of seconds to wait for the answer; 0 means no limit
     * @return true if the connection is valid, false if it is closed
     * @throws SQLException if the timeout is negative
     */
    @Override
    public boolean isValid(int timeout) throws SQLException {
        if (timeout < 0) {
            throw new SQLException("Timeout must be >= 0, got " + timeout);
        }
        return !isClosed() && client.isReachable(Deadline.inSeconds(timeout));
    }

    /**
     * Sets a client property. It is only stored, not sent to Elasticsearch.
     *
     * @param name  the name of the property
     * @param value the value, or null to remove the property
     * @throws SQLClientInfoException if the connection is closed or the name is null
     */
    @Override
    public void setClientInfo(String name, String value) throws SQLClientInfoException {
        checkClientInfoCanBeSet();
        if (name == null) {
            throw new SQLClientInfoException("The name of a client property can't be null", Collections.emptyMap());
        }
        if (value == null) {
            clientInfo.remove(name);
        } else {
            clientInfo.put(name, value);
        }
    }

    /**
     * Sets the client properties. This replaces all existing properties.
     *
     * @param properties the list of client info properties to set
     * @throws SQLClientInfoException if the connection is closed
     */
    @Override
    public void setClientInfo(Properties properties) throws SQLClientInfoException {
        checkClientInfoCanBeSet();
        clientInfo.clear();
        for (String name : properties.stringPropertyNames()) {
            clientInfo.put(name, properties.getProperty(name));
        }
    }

    private void checkClientInfoCanBeSet() throws SQLClientInfoException {
        if (isClosed()) {
            throw new SQLClientInfoException("Connection has been closed.", "08003", Collections.emptyMap());
        }
    }

    /**
     * Get the client properties.
     *
     * @return the property list
     */
    @Override
    public Properties getClientInfo() throws SQLException {
        checkClosed();
        try {
            List<String> serverList = client.getRestClient().getNodes().stream().map(n -> n.getHost().toURI()).collect(Collectors.toList());
            Properties p = new Properties();

            p.putAll(clientInfo);

            p.setProperty(NUM_SERVERS, Integer.toString(serverList.size()));
            for (int i = 0; i < serverList.size(); i++) {
                p.setProperty(PREFIX_SERVER + i, serverList.get(i));
            }

            return p;
        } catch (Exception e) {
            throw logAndConvert(e);
        }
    }

    /**
     * Get a client property.
     *
     * @param name the client info name
     * @return the property value or null if the property is not found or not
     * supported.
     */
    @Override
    public String getClientInfo(String name) throws SQLException {
        try {
            if (name == null) {
                throw new SQLException("name");
            }
            return getClientInfo().getProperty(name);
        } catch (Exception e) {
            throw logAndConvert(e);
        }
    }

    /**
     * Ignored: Elasticsearch has no schemas.
     *
     * @param schema the schema name
     */
    @Override
    public void setSchema(String schema) throws SQLException {
        checkClosed();
    }

    /**
     * @return null, because Elasticsearch has no schemas
     * @throws SQLException if the connection is closed
     */
    @Override
    public String getSchema() throws SQLException {
        checkClosed();
        return null;
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     *
     * @param executor The {@code Executor}  implementation which will
     *                 be used by {@code abort}.
     * @throws SQLException if the connection is closed
     */
    @Override
    public void abort(Executor executor) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("abort is not supported");
    }

    /**
     * <p><b>Unsupported Operation.</b></p>
     *
     * @param executor     The {@code Executor}  implementation which will
     *                     be used by {@code setNetworkTimeout}.
     * @param milliseconds The time in milliseconds to wait for the database
     *                     operation
     *                     to complete.  If the JDBC driver does not support milliseconds, the
     *                     JDBC driver will round the value up to the nearest second.  If the
     *                     timeout period expires before the operation
     *                     completes, a SQLException will be thrown.
     *                     A value of 0 indicates that there is not timeout for database operations.
     * @throws SQLException if the connection is closed
     */
    @Override
    public void setNetworkTimeout(Executor executor, int milliseconds) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setNetworkTimeout is not supported");
    }

    /**
     * <p>
     * Retrieves the number of milliseconds the driver will
     * wait for a database request to complete.
     * If the limit is exceeded, a
     * {@code SQLException} is thrown.
     *
     * @return the current timeout limit in milliseconds; zero means there is
     * no limit
     * @throws SQLException if the connection is closed
     */
    @Override
    public int getNetworkTimeout() throws SQLException {
        checkClosed();
        return 0;
    }

    /**
     * Log an exception and convert it to a SQL exception if required.
     *
     * @param ex the exception
     * @return the SQL exception object
     */
    protected SQLException logAndConvert(Throwable ex) {
        SQLException e = new SQLException(ex.toString(), ex);
        logger.severe(e.getMessage());
        return e;
    }
}
