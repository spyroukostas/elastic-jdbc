package gr.uoa.di.madgik.elastic;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import gr.uoa.di.madgik.elastic.sql.ColumnInfo;
import gr.uoa.di.madgik.elastic.sql.SqlResponseResults;

import java.io.*;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.net.MalformedURLException;
import java.net.URL;
import java.sql.Date;
import java.sql.*;
import java.time.DateTimeException;
import java.util.*;

public class JdbcResultSet extends JdbcWrapper implements ResultSet {

    private final ObjectMapper mapper = new ObjectMapper();

    private JdbcStatement statement;
    private final ResultSetMetaData rsMetadata;
    private final ResultSetColumns rsColumns;
    private final List<List<Object>> rsRows;
    private Iterator<List<Object>> rowsIterator;
    private List<Object> current;
    private int fetchSize;

    private boolean closed = false;
    private boolean wasNull = false;

    public JdbcResultSet() {
        this.rsMetadata = new JdbcResultSetMetaData();
        this.rsColumns = new ResultSetColumns();
        this.rsRows = new ArrayList<>();
        this.rowsIterator = rsRows.iterator();
    }

    JdbcResultSet(JdbcStatement statement, SqlResponseResults results) throws SQLException {
        this.mapper.configure(SerializationFeature.FAIL_ON_EMPTY_BEANS, false);
        this.statement = statement;
        this.fetchSize = statement.getFetchSize();
        if (results.getColumns() == null) {
            throw SqlClient.notAnSqlResult();
        }
        this.rsColumns = new ResultSetColumns(results.getColumns().toArray(new ColumnInfo[0]));
        this.rsRows = results.getRows();
        this.rowsIterator = this.rsRows.iterator();
        this.rsMetadata = new JdbcResultSetMetaData(rsColumns);
    }

    /**
     * Uses ObjectMapper to serialize an Object.
     *
     * @param obj the Object to serialize
     * @return the Object in byte[]
     */
    private byte [] serialize(Object obj) throws SQLException {
        if (obj == null) {
            return null;
        }
        try {
            return mapper.writeValueAsBytes(obj);
        } catch (JsonProcessingException e) {
            throw new SQLDataException("Failed to serialize object of type: " + obj.getClass(), e);
        }
    }

    /**
     *
     * @throws SQLException when the ResultSet is closed.
     */
    private void checkClosed() throws SQLException {
        if (rowsIterator == null) {
            throw new SQLException("The result set is closed", "24000");
        }
    }

    @Override
    public void close() throws SQLException {
        if (!closed) {
            closed = true;
            if (statement != null) {
                statement.resultSetClosed(this);
            }
            rowsIterator = null;
        }
    }

    @Override
    public boolean next() throws SQLException {
        checkClosed();
        boolean hasNext = this.rowsIterator.hasNext();
        this.current = hasNext ? this.rowsIterator.next() : null;
        return hasNext;
    }

    @Override
    public boolean wasNull() throws SQLException {
        checkClosed();
        return wasNull;
    }

    @Override
    public String getString(int columnIndex) throws SQLException {
        return getObject(columnIndex, String.class);
    }

    @Override
    public boolean getBoolean(int columnIndex) throws SQLException {
        Boolean value = getObject(columnIndex, Boolean.class);
        return value == null ? false : value;
    }

    @Override
    public byte getByte(int columnIndex) throws SQLException {
        Byte value = getObject(columnIndex, Byte.class);
        return value == null ? 0 : value;
    }

    @Override
    public short getShort(int columnIndex) throws SQLException {
        Short value = getObject(columnIndex, Short.class);
        return value == null ? 0 : value;
    }

    @Override
    public int getInt(int columnIndex) throws SQLException {
        Integer value = getObject(columnIndex, Integer.class);
        return value == null ? 0 : value;
    }

    @Override
    public long getLong(int columnIndex) throws SQLException {
        Long value = getObject(columnIndex, Long.class);
        return value == null ? 0 : value;
    }

    @Override
    public float getFloat(int columnIndex) throws SQLException {
        Float value = getObject(columnIndex, Float.class);
        return value == null ? 0 : value;
    }

    @Override
    public double getDouble(int columnIndex) throws SQLException {
        Double value = getObject(columnIndex, Double.class);
        return value == null ? 0 : value;
    }

    @Override
    public BigDecimal getBigDecimal(int columnIndex, int scale) throws SQLException {
        BigDecimal bigDecimal = getBigDecimal(columnIndex);
        return bigDecimal == null ? null : bigDecimal.setScale(scale, RoundingMode.HALF_UP);
    }

    @Override
    public byte[] getBytes(int columnIndex) throws SQLException {
        return serialize(getObject(columnIndex));
    }

    @Override
    public Date getDate(int columnIndex) throws SQLException {
        return getObject(columnIndex, Date.class);
    }

    @Override
    public Time getTime(int columnIndex) throws SQLException {
        return getObject(columnIndex, Time.class);
    }

    @Override
    public Timestamp getTimestamp(int columnIndex) throws SQLException {
        return getObject(columnIndex, Timestamp.class);
    }

    @Override
    public InputStream getAsciiStream(int columnIndex) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getAsciiStream is not supported");
    }

    @Override
    public InputStream getUnicodeStream(int columnIndex) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getUnicodeStream is not supported");
    }

    @Override
    public InputStream getBinaryStream(int columnIndex) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getBinaryStream is not supported");
    }

    @Override
    public String getString(String columnLabel) throws SQLException {
        return getObject(columnLabel, String.class);
    }

    @Override
    public boolean getBoolean(String columnLabel) throws SQLException {
        return getBoolean(findColumn(columnLabel));
    }

    @Override
    public byte getByte(String columnLabel) throws SQLException {
        return getByte(findColumn(columnLabel));
    }

    @Override
    public short getShort(String columnLabel) throws SQLException {
        return getShort(findColumn(columnLabel));
    }

    @Override
    public int getInt(String columnLabel) throws SQLException {
        return getInt(findColumn(columnLabel));
    }

    @Override
    public long getLong(String columnLabel) throws SQLException {
        return getLong(findColumn(columnLabel));
    }

    @Override
    public float getFloat(String columnLabel) throws SQLException {
        return getFloat(findColumn(columnLabel));
    }

    @Override
    public double getDouble(String columnLabel) throws SQLException {
        return getDouble(findColumn(columnLabel));
    }

    @Override
    public BigDecimal getBigDecimal(String columnLabel, int scale) throws SQLException {
        return getBigDecimal(findColumn(columnLabel), scale);
    }

    @Override
    public byte[] getBytes(String columnLabel) throws SQLException {
        Object obj = getObject(findColumn(columnLabel));
        return serialize(obj);
    }

    @Override
    public Date getDate(String columnLabel) throws SQLException {
        return getDate(findColumn(columnLabel));
    }

    @Override
    public Time getTime(String columnLabel) throws SQLException {
        return getTime(findColumn(columnLabel));
    }

    @Override
    public Timestamp getTimestamp(String columnLabel) throws SQLException {
        return getTimestamp(findColumn(columnLabel));
    }

    @Override
    public InputStream getAsciiStream(String columnLabel) throws SQLException {
        return getAsciiStream(findColumn(columnLabel));
    }

    @Override
    public InputStream getUnicodeStream(String columnLabel) throws SQLException {
        return getUnicodeStream(findColumn(columnLabel));
    }

    @Override
    public InputStream getBinaryStream(String columnLabel) throws SQLException {
        return getBinaryStream(findColumn(columnLabel));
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
    public String getCursorName() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getCursorName is not supported");
    }

    @Override
    public ResultSetMetaData getMetaData() throws SQLException {
        checkClosed();
        return rsMetadata;
    }

    @Override
    public Object getObject(int columnIndex) throws SQLException {
        checkClosed();
        rsColumns.get(columnIndex); // checks the range
        if (current == null) {
            throw new SQLException("There is no current row: next() was not called, or returned false", "24000");
        }
        Object data = this.current.get(columnIndex - 1);
        wasNull = data == null;
        return data;
    }

    @Override
    public Object getObject(String columnLabel) throws SQLException {
        return getObject(findColumn(columnLabel));
    }

    @Override
    public int findColumn(String columnLabel) throws SQLException {
        checkClosed();
        return rsColumns.indexOf(columnLabel);
    }

    @Override
    public Reader getCharacterStream(int columnIndex) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getCharacterStream is not supported");
    }

    @Override
    public Reader getCharacterStream(String columnLabel) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getCharacterStream is not supported");
    }

    @Override
    public BigDecimal getBigDecimal(int columnIndex) throws SQLException {
        return getObject(columnIndex, BigDecimal.class);
    }

    @Override
    public BigDecimal getBigDecimal(String columnLabel) throws SQLException {
        return getObject(columnLabel, BigDecimal.class);
    }

    @Override
    public boolean isBeforeFirst() throws SQLException {
        throw new SQLFeatureNotSupportedException("isBeforeFirst is not supported");
    }

    @Override
    public boolean isAfterLast() throws SQLException {
        throw new SQLFeatureNotSupportedException("isAfterLast is not supported");
    }

    @Override
    public boolean isFirst() throws SQLException {
        throw new SQLFeatureNotSupportedException("isFirst is not supported");
    }

    @Override
    public boolean isLast() throws SQLException {
        throw new SQLFeatureNotSupportedException("isLast is not supported");
    }

    @Override
    public void beforeFirst() throws SQLException {
        throw new SQLFeatureNotSupportedException("beforeFirst is not supported");
    }

    @Override
    public void afterLast() throws SQLException {
        throw new SQLFeatureNotSupportedException("afterLast is not supported");
    }

    @Override
    public boolean first() throws SQLException {
        throw new SQLFeatureNotSupportedException("first is not supported");
    }

    @Override
    public boolean last() throws SQLException {
        throw new SQLFeatureNotSupportedException("last is not supported");
    }

    @Override
    public int getRow() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getRow is not supported");
    }

    @Override
    public boolean absolute(int row) throws SQLException {
        checkClosed();
        if (statement.getResultSetType() != ResultSet.TYPE_FORWARD_ONLY) {
            throw new SQLException("absolute() not supported for ResultSet.TYPE_FORWARD_ONLY");
        }
        throw new SQLFeatureNotSupportedException("absolute is not supported");
    }

    @Override
    public boolean relative(int rows) throws SQLException {
        checkClosed();
        if (statement.getResultSetType() != ResultSet.TYPE_FORWARD_ONLY) {
            throw new SQLException("relative() not supported for ResultSet.TYPE_FORWARD_ONLY");
        }
        throw new SQLFeatureNotSupportedException("relative is not supported");
    }

    @Override
    public boolean previous() throws SQLException {
        checkClosed();
        if (statement.getResultSetType() != ResultSet.TYPE_FORWARD_ONLY) {
            throw new SQLException("previous() not supported for TYPE_FORWARD_ONLY");
        }
        throw new SQLFeatureNotSupportedException("previous is not supported");
    }

    @Override
    public void setFetchDirection(int direction) throws SQLException {
        checkClosed();
        if (getType() == ResultSet.TYPE_FORWARD_ONLY && direction != ResultSet.FETCH_FORWARD) {
            throw new SQLException("Only FETCH_FORWARD is supported for TYPE_FORWARD_ONLY");
        }
    }

    @Override
    public int getFetchDirection() throws SQLException {
        checkClosed();
        return ResultSet.FETCH_FORWARD;
    }

    /** Only stored: all rows are already in memory. */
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
    public int getType() throws SQLException {
        checkClosed();
        return ResultSet.TYPE_FORWARD_ONLY;
    }

    @Override
    public int getConcurrency() throws SQLException {
        checkClosed();
        return ResultSet.CONCUR_READ_ONLY;
    }

    @Override
    public boolean rowUpdated() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("rowUpdated is not supported");
    }

    @Override
    public boolean rowInserted() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("rowInserted is not supported");
    }

    @Override
    public boolean rowDeleted() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("rowDeleted is not supported");
    }

    @Override
    public void updateNull(int columnIndex) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateNull is not supported");
    }

    @Override
    public void updateBoolean(int columnIndex, boolean x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBoolean is not supported");
    }

    @Override
    public void updateByte(int columnIndex, byte x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateByte is not supported");
    }

    @Override
    public void updateShort(int columnIndex, short x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateShort is not supported");
    }

    @Override
    public void updateInt(int columnIndex, int x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateInt is not supported");
    }

    @Override
    public void updateLong(int columnIndex, long x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateLong is not supported");
    }

    @Override
    public void updateFloat(int columnIndex, float x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateFloat is not supported");
    }

    @Override
    public void updateDouble(int columnIndex, double x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateDouble is not supported");
    }

    @Override
    public void updateBigDecimal(int columnIndex, BigDecimal x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBigDecimal is not supported");
    }

    @Override
    public void updateString(int columnIndex, String x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateString is not supported");
    }

    @Override
    public void updateBytes(int columnIndex, byte[] x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBytes is not supported");
    }

    @Override
    public void updateDate(int columnIndex, Date x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateDate is not supported");
    }

    @Override
    public void updateTime(int columnIndex, Time x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateTime is not supported");
    }

    @Override
    public void updateTimestamp(int columnIndex, Timestamp x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateTimestamp is not supported");
    }

    @Override
    public void updateAsciiStream(int columnIndex, InputStream x, int length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateAsciiStream is not supported");
    }

    @Override
    public void updateBinaryStream(int columnIndex, InputStream x, int length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBinaryStream is not supported");
    }

    @Override
    public void updateCharacterStream(int columnIndex, Reader x, int length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateCharacterStream is not supported");
    }

    @Override
    public void updateObject(int columnIndex, Object x, int scaleOrLength) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateObject is not supported");
    }

    @Override
    public void updateObject(int columnIndex, Object x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateObject is not supported");
    }

    @Override
    public void updateNull(String columnLabel) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateNull is not supported");
    }

    @Override
    public void updateBoolean(String columnLabel, boolean x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBoolean is not supported");
    }

    @Override
    public void updateByte(String columnLabel, byte x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateByte is not supported");
    }

    @Override
    public void updateShort(String columnLabel, short x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateShort is not supported");
    }

    @Override
    public void updateInt(String columnLabel, int x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateInt is not supported");
    }

    @Override
    public void updateLong(String columnLabel, long x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateLong is not supported");
    }

    @Override
    public void updateFloat(String columnLabel, float x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateFloat is not supported");
    }

    @Override
    public void updateDouble(String columnLabel, double x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateDouble is not supported");
    }

    @Override
    public void updateBigDecimal(String columnLabel, BigDecimal x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBigDecimal is not supported");
    }

    @Override
    public void updateString(String columnLabel, String x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateString is not supported");
    }

    @Override
    public void updateBytes(String columnLabel, byte[] x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBytes is not supported");
    }

    @Override
    public void updateDate(String columnLabel, Date x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateDate is not supported");
    }

    @Override
    public void updateTime(String columnLabel, Time x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateTime is not supported");
    }

    @Override
    public void updateTimestamp(String columnLabel, Timestamp x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateTimestamp is not supported");
    }

    @Override
    public void updateAsciiStream(String columnLabel, InputStream x, int length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateAsciiStream is not supported");
    }

    @Override
    public void updateBinaryStream(String columnLabel, InputStream x, int length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBinaryStream is not supported");
    }

    @Override
    public void updateCharacterStream(String columnLabel, Reader reader, int length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateCharacterStream is not supported");
    }

    @Override
    public void updateObject(String columnLabel, Object x, int scaleOrLength) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateObject is not supported");
    }

    @Override
    public void updateObject(String columnLabel, Object x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateObject is not supported");
    }

    @Override
    public void insertRow() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("insertRow is not supported");
    }

    @Override
    public void updateRow() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateRow is not supported");
    }

    @Override
    public void deleteRow() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("deleteRow is not supported");
    }

    @Override
    public void refreshRow() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("refreshRow is not supported");
    }

    @Override
    public void cancelRowUpdates() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("cancelRowUpdates is not supported");
    }

    @Override
    public void moveToInsertRow() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("moveToInsertRow is not supported");
    }

    @Override
    public void moveToCurrentRow() throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("moveToCurrentRow is not supported");
    }

    @Override
    public Statement getStatement() throws SQLException {
        checkClosed();
        return statement;
    }

    @Override
    public Object getObject(int columnIndex, Map<String, Class<?>> map) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getObject is not supported");
    }

    @Override
    public Ref getRef(int columnIndex) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getRef is not supported");
    }

    @Override
    public Blob getBlob(int columnIndex) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getBlob is not supported");
    }

    @Override
    public Clob getClob(int columnIndex) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getClob is not supported");
    }

    @Override
    public Array getArray(int columnIndex) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getArray is not supported");
    }

    @Override
    public Object getObject(String columnLabel, Map<String, Class<?>> map) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getObject is not supported");
    }

    @Override
    public Ref getRef(String columnLabel) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getRef is not supported");
    }

    @Override
    public Blob getBlob(String columnLabel) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getBlob is not supported");
    }

    @Override
    public Clob getClob(String columnLabel) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getClob is not supported");
    }

    @Override
    public Array getArray(String columnLabel) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getArray is not supported");
    }

    @Override
    public Date getDate(int columnIndex, Calendar cal) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getDate is not supported");
    }

    @Override
    public Date getDate(String columnLabel, Calendar cal) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getDate is not supported");
    }

    @Override
    public Time getTime(int columnIndex, Calendar cal) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getTime is not supported");
    }

    @Override
    public Time getTime(String columnLabel, Calendar cal) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getTime is not supported");
    }

    @Override
    public Timestamp getTimestamp(int columnIndex, Calendar cal) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getTimestamp is not supported");
    }

    @Override
    public Timestamp getTimestamp(String columnLabel, Calendar cal) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getTimestamp is not supported");
    }

    @Override
    public URL getURL(int columnIndex) throws SQLException {
        String url = getString(columnIndex);
        try {
            return url == null ? null : new URL(url);
        } catch (MalformedURLException e) {
            throw new SQLDataException("Not a URL: " + url, "22018", e);
        }
    }

    @Override
    public URL getURL(String columnLabel) throws SQLException {
        return getURL(findColumn(columnLabel));
    }

    @Override
    public void updateRef(int columnIndex, Ref x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateRef is not supported");
    }

    @Override
    public void updateRef(String columnLabel, Ref x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateRef is not supported");
    }

    @Override
    public void updateBlob(int columnIndex, Blob x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBlob is not supported");
    }

    @Override
    public void updateBlob(String columnLabel, Blob x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBlob is not supported");
    }

    @Override
    public void updateClob(int columnIndex, Clob x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateClob is not supported");
    }

    @Override
    public void updateClob(String columnLabel, Clob x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateClob is not supported");
    }

    @Override
    public void updateArray(int columnIndex, Array x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateArray is not supported");
    }

    @Override
    public void updateArray(String columnLabel, Array x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateArray is not supported");
    }

    @Override
    public RowId getRowId(int columnIndex) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getRowId is not supported");
    }

    @Override
    public RowId getRowId(String columnLabel) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getRowId is not supported");
    }

    @Override
    public void updateRowId(int columnIndex, RowId x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateRowId is not supported");
    }

    @Override
    public void updateRowId(String columnLabel, RowId x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateRowId is not supported");
    }

    @Override
    public int getHoldability() throws SQLException {
        checkClosed();
        return HOLD_CURSORS_OVER_COMMIT;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void updateNString(int columnIndex, String nString) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateNString is not supported");
    }

    @Override
    public void updateNString(String columnLabel, String nString) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateNString is not supported");
    }

    @Override
    public void updateNClob(int columnIndex, NClob nClob) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateNClob is not supported");
    }

    @Override
    public void updateNClob(String columnLabel, NClob nClob) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateNClob is not supported");
    }

    @Override
    public NClob getNClob(int columnIndex) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getNClob is not supported");
    }

    @Override
    public NClob getNClob(String columnLabel) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getNClob is not supported");
    }

    @Override
    public SQLXML getSQLXML(int columnIndex) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getSQLXML is not supported");
    }

    @Override
    public SQLXML getSQLXML(String columnLabel) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getSQLXML is not supported");
    }

    @Override
    public void updateSQLXML(int columnIndex, SQLXML xmlObject) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateSQLXML is not supported");
    }

    @Override
    public void updateSQLXML(String columnLabel, SQLXML xmlObject) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateSQLXML is not supported");
    }

    @Override
    public String getNString(int columnIndex) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getNString is not supported");
    }

    @Override
    public String getNString(String columnLabel) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getNString is not supported");
    }

    @Override
    public Reader getNCharacterStream(int columnIndex) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getNCharacterStream is not supported");
    }

    @Override
    public Reader getNCharacterStream(String columnLabel) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("getNCharacterStream is not supported");
    }

    @Override
    public void updateNCharacterStream(int columnIndex, Reader x, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateNCharacterStream is not supported");
    }

    @Override
    public void updateNCharacterStream(String columnLabel, Reader reader, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateNCharacterStream is not supported");
    }

    @Override
    public void updateAsciiStream(int columnIndex, InputStream x, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateAsciiStream is not supported");
    }

    @Override
    public void updateBinaryStream(int columnIndex, InputStream x, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBinaryStream is not supported");
    }

    @Override
    public void updateCharacterStream(int columnIndex, Reader x, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateCharacterStream is not supported");
    }

    @Override
    public void updateAsciiStream(String columnLabel, InputStream x, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateAsciiStream is not supported");
    }

    @Override
    public void updateBinaryStream(String columnLabel, InputStream x, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBinaryStream is not supported");
    }

    @Override
    public void updateCharacterStream(String columnLabel, Reader reader, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateCharacterStream is not supported");
    }

    @Override
    public void updateBlob(int columnIndex, InputStream inputStream, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBlob is not supported");
    }

    @Override
    public void updateBlob(String columnLabel, InputStream inputStream, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBlob is not supported");
    }

    @Override
    public void updateClob(int columnIndex, Reader reader, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateClob is not supported");
    }

    @Override
    public void updateClob(String columnLabel, Reader reader, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateClob is not supported");
    }

    @Override
    public void updateNClob(int columnIndex, Reader reader, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateNClob is not supported");
    }

    @Override
    public void updateNClob(String columnLabel, Reader reader, long length) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateNClob is not supported");
    }

    @Override
    public void updateNCharacterStream(int columnIndex, Reader x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateNCharacterStream is not supported");
    }

    @Override
    public void updateNCharacterStream(String columnLabel, Reader reader) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateNCharacterStream is not supported");
    }

    @Override
    public void updateAsciiStream(int columnIndex, InputStream x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateAsciiStream is not supported");
    }

    @Override
    public void updateBinaryStream(int columnIndex, InputStream x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBinaryStream is not supported");
    }

    @Override
    public void updateCharacterStream(int columnIndex, Reader x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateCharacterStream is not supported");
    }

    @Override
    public void updateAsciiStream(String columnLabel, InputStream x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateAsciiStream is not supported");
    }

    @Override
    public void updateBinaryStream(String columnLabel, InputStream x) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBinaryStream is not supported");
    }

    @Override
    public void updateCharacterStream(String columnLabel, Reader reader) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateCharacterStream is not supported");
    }

    @Override
    public void updateBlob(int columnIndex, InputStream inputStream) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBlob is not supported");
    }

    @Override
    public void updateBlob(String columnLabel, InputStream inputStream) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateBlob is not supported");
    }

    @Override
    public void updateClob(int columnIndex, Reader reader) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateClob is not supported");
    }

    @Override
    public void updateClob(String columnLabel, Reader reader) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateClob is not supported");
    }

    @Override
    public void updateNClob(int columnIndex, Reader reader) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateNClob is not supported");
    }

    @Override
    public void updateNClob(String columnLabel, Reader reader) throws SQLException {
        checkClosed();
        throw new SQLFeatureNotSupportedException("updateNClob is not supported");
    }

    /**
     * Converts the value to the given type. Dates can be read as the types of {@code java.sql}, {@code LocalDate},
     * {@code LocalTime}, {@code LocalDateTime}, {@code OffsetDateTime} or {@code Instant}.
     */
    @Override
    public <T> T getObject(int columnIndex, Class<T> type) throws SQLException {
        if (type == null) {
            throw new SQLException("type is null");
        }
        Object obj = getObject(columnIndex);
        try {
            if (obj != null && DateValue.supports(type)) {
                return type.cast(DateValue.parse(obj.toString(), type));
            }
            return mapper.convertValue(obj, type);
        } catch (IllegalArgumentException | DateTimeException e) {
            throw new SQLDataException("Can't read column " + columnIndex + " (" + rsColumns.get(columnIndex).getName()
                + ") as " + type.getSimpleName() + ": " + obj, "22018", e);
        }
    }

    @Override
    public <T> T getObject(String columnLabel, Class<T> type) throws SQLException {
        return getObject(findColumn(columnLabel), type);
    }
}
