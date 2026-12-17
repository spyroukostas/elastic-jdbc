package gr.uoa.di.madgik.elastic;

import java.sql.ResultSetMetaData;
import java.sql.SQLException;

public class JdbcResultSetMetaData extends JdbcWrapper implements ResultSetMetaData {

    private ResultSetColumns rsColumns;

    public JdbcResultSetMetaData() {
    }

    public JdbcResultSetMetaData(ResultSetColumns columns) {
        this.rsColumns = columns;
    }

    private void checkRsColumns() throws SQLException {
        if (rsColumns == null || rsColumns.getRsColumns() == null) {
            throw new SQLException("Columns not initialized");
        }
    }

    private ColumnType type(int column) throws SQLException {
        return ColumnType.of(rsColumns.get(column).getType());
    }

    @Override
    public int getColumnCount() throws SQLException {
        checkRsColumns();
        return rsColumns.getSize();
    }

    @Override
    public boolean isAutoIncrement(int column) throws SQLException {
        checkRsColumns();
        return false;
    }

    @Override
    public boolean isCaseSensitive(int column) throws SQLException {
        checkRsColumns();
        return true;
    }

    @Override
    public boolean isSearchable(int column) throws SQLException {
        checkRsColumns();
        return true;
    }

    @Override
    public boolean isCurrency(int column) throws SQLException {
        checkRsColumns();
        return false;
    }

    @Override
    public int isNullable(int column) throws SQLException {
        checkRsColumns();
        return columnNullableUnknown;
    }

    @Override
    public boolean isSigned(int column) throws SQLException {
        checkRsColumns();
        return type(column).isSigned();
    }

    @Override
    public int getColumnDisplaySize(int column) throws SQLException {
        checkRsColumns();
        return 0;
    }

    @Override
    public String getColumnLabel(int column) throws SQLException {
        checkRsColumns();
        return this.rsColumns.get(column).getName();
    }

    @Override
    public String getColumnName(int column) throws SQLException {
        checkRsColumns();
        return this.rsColumns.get(column).getName();
    }

    @Override
    public String getSchemaName(int column) throws SQLException {
        checkRsColumns();
        return "";
    }

    @Override
    public int getPrecision(int column) throws SQLException {
        checkRsColumns();
        return 0;
    }

    @Override
    public int getScale(int column) throws SQLException {
        checkRsColumns();
        return 0;
    }

    @Override
    public String getTableName(int column) throws SQLException {
        checkRsColumns();
        return "";
    }

    @Override
    public String getCatalogName(int column) throws SQLException {
        checkRsColumns();
        return "";
    }

    @Override
    public int getColumnType(int column) throws SQLException {
        checkRsColumns();
        return type(column).sqlType;
    }

    @Override
    public String getColumnTypeName(int column) throws SQLException {
        checkRsColumns();
        return this.rsColumns.get(column).getType();
    }

    @Override
    public boolean isReadOnly(int column) throws SQLException {
        checkRsColumns();
        return true;
    }

    @Override
    public boolean isWritable(int column) throws SQLException {
        checkRsColumns();
        return false;
    }

    @Override
    public boolean isDefinitelyWritable(int column) throws SQLException {
        checkRsColumns();
        return false;
    }

    @Override
    public String getColumnClassName(int column) throws SQLException {
        checkRsColumns();
        return type(column).javaType.getName();
    }
}
