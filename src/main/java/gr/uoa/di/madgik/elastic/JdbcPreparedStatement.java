package gr.uoa.di.madgik.elastic;

import gr.uoa.di.madgik.elastic.sql.BoundSql;
import gr.uoa.di.madgik.elastic.sql.ParameterValue;

import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.net.URL;
import java.sql.*;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class JdbcPreparedStatement extends JdbcStatement implements PreparedStatement {

    protected final String sql;
    private final Map<Integer, Object> parameters = new HashMap<>();

    public JdbcPreparedStatement(JdbcConnection con, String sql) {
        super(con);
        this.sql = sql;
    }

    public JdbcPreparedStatement(JdbcConnection con, String sql, int rsType, int rsConcurrency, int rsHoldability) throws SQLException {
        super(con, rsType, rsConcurrency, rsHoldability);
        this.sql = sql;
    }


    private void bind(int parameterIndex, Object value) throws SQLException {
        checkClosed();
        if (parameterIndex < 1) {
            throw new SQLException("Invalid parameter index: " + parameterIndex, "07009");
        }
        this.parameters.put(parameterIndex, value);
    }

    @Override
    public ResultSet executeQuery() throws SQLException {
        checkClosed();
        int count = parameters.isEmpty() ? 0 : Collections.max(parameters.keySet());
        List<Object> values = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            if (!parameters.containsKey(i)) {
                throw new SQLException("No value set for parameter " + i + "; SQL: " + sql, "07001");
            }
            values.add(parameters.get(i));
        }
        execute(BoundSql.of(sql, values));
        return resultSet;
    }

    @Override
    public int executeUpdate() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("executeUpdate is not supported");
    }

    @Override
    public void setNull(int parameterIndex, int sqlType) throws SQLException {
        bind(parameterIndex, null);
    }

    @Override
    public void setBoolean(int parameterIndex, boolean x) throws SQLException {
        bind(parameterIndex, ParameterValue.of(x));
    }

    @Override
    public void setByte(int parameterIndex, byte x) throws SQLException {
        bind(parameterIndex, ParameterValue.of(x));
    }

    @Override
    public void setShort(int parameterIndex, short x) throws SQLException {
        bind(parameterIndex, ParameterValue.of(x));
    }

    @Override
    public void setInt(int parameterIndex, int x) throws SQLException {
        bind(parameterIndex, ParameterValue.of(x));
    }

    @Override
    public void setLong(int parameterIndex, long x) throws SQLException {
        bind(parameterIndex, ParameterValue.of(x));
    }

    @Override
    public void setFloat(int parameterIndex, float x) throws SQLException {
        bind(parameterIndex, ParameterValue.of(x));
    }

    @Override
    public void setDouble(int parameterIndex, double x) throws SQLException {
        bind(parameterIndex, ParameterValue.of(x));
    }

    @Override
    public void setBigDecimal(int parameterIndex, BigDecimal x) throws SQLException {
        bind(parameterIndex, ParameterValue.of(x));
    }

    @Override
    public void setString(int parameterIndex, String x) throws SQLException {
        bind(parameterIndex, ParameterValue.of(x));
    }

    @Override
    public void setBytes(int parameterIndex, byte[] x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setBytes is not supported");
    }

    @Override
    public void setDate(int parameterIndex, Date x) throws SQLException {
        bind(parameterIndex, ParameterValue.of(x));
    }

    @Override
    public void setTime(int parameterIndex, Time x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setTime is not supported");
    }

    @Override
    public void setTimestamp(int parameterIndex, Timestamp x) throws SQLException {
        bind(parameterIndex, ParameterValue.of(x));
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x, int length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setAsciiStream is not supported");
    }

    @Override
    public void setUnicodeStream(int parameterIndex, InputStream x, int length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setUnicodeStream is not supported");
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x, int length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setBinaryStream is not supported");
    }

    @Override
    public void clearParameters() throws SQLException {
        checkClosed();
        this.parameters.clear();
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType) throws SQLException {
        bind(parameterIndex, ParameterValue.of(x, targetSqlType));
    }

    @Override
    public void setObject(int parameterIndex, Object x) throws SQLException {
        bind(parameterIndex, ParameterValue.of(x));
    }

    @Override
    public boolean execute() throws SQLException {
        executeQuery();
        return getResultSet() != null;
    }

    @Override
    public void addBatch() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("addBatch is not supported");
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader, int length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setCharacterStream is not supported");
    }

    @Override
    public void setRef(int parameterIndex, Ref x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setRef is not supported");
    }

    @Override
    public void setBlob(int parameterIndex, Blob x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setBlob is not supported");
    }

    @Override
    public void setClob(int parameterIndex, Clob x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setClob is not supported");
    }

    @Override
    public void setArray(int parameterIndex, Array x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setArray is not supported");
    }

    /** Returns null before the query has run. */
    @Override
    public ResultSetMetaData getMetaData() throws SQLException {
        checkClosed();
        return resultSet == null ? null : resultSet.getMetaData();
    }

    @Override
    public void setDate(int parameterIndex, Date x, Calendar cal) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setDate is not supported");
    }

    @Override
    public void setTime(int parameterIndex, Time x, Calendar cal) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setTime is not supported");
    }

    @Override
    public void setTimestamp(int parameterIndex, Timestamp x, Calendar cal) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setTimestamp is not supported");
    }

    @Override
    public void setNull(int parameterIndex, int sqlType, String typeName) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setNull is not supported");
    }

    @Override
    public void setURL(int parameterIndex, URL x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setURL is not supported");
    }

    @Override
    public ParameterMetaData getParameterMetaData() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getParameterMetaData is not supported");
    }

    @Override
    public void setRowId(int parameterIndex, RowId x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setRowId is not supported");
    }

    @Override
    public void setNString(int parameterIndex, String value) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setNString is not supported");
    }

    @Override
    public void setNCharacterStream(int parameterIndex, Reader value, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setNCharacterStream is not supported");
    }

    @Override
    public void setNClob(int parameterIndex, NClob value) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setNClob is not supported");
    }

    @Override
    public void setClob(int parameterIndex, Reader reader, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setClob is not supported");
    }

    @Override
    public void setBlob(int parameterIndex, InputStream inputStream, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setBlob is not supported");
    }

    @Override
    public void setNClob(int parameterIndex, Reader reader, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setNClob is not supported");
    }

    @Override
    public void setSQLXML(int parameterIndex, SQLXML xmlObject) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setSQLXML is not supported");
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType, int scaleOrLength) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setObject is not supported");
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setAsciiStream is not supported");
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setBinaryStream is not supported");
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setCharacterStream is not supported");
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setAsciiStream is not supported");
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setBinaryStream is not supported");
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setCharacterStream is not supported");
    }

    @Override
    public void setNCharacterStream(int parameterIndex, Reader value) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setNCharacterStream is not supported");
    }

    @Override
    public void setClob(int parameterIndex, Reader reader) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setClob is not supported");
    }

    @Override
    public void setBlob(int parameterIndex, InputStream inputStream) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setBlob is not supported");
    }

    @Override
    public void setNClob(int parameterIndex, Reader reader) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("setNClob is not supported");
    }

}
