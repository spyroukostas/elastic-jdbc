package gr.uoa.di.madgik.elastic;

import gr.uoa.di.madgik.elastic.sql.ColumnInfo;

import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

public class ResultSetColumns {

    private final List<ColumnInfo> rsColumns;

    public ResultSetColumns() {
        this(List.of());
    }

    public ResultSetColumns(ColumnInfo[] rsColumns) {
        this(Arrays.asList(rsColumns));
    }

    public ResultSetColumns(List<ColumnInfo> rsColumns) {
        this.rsColumns = rsColumns;
    }

    public List<ColumnInfo> getRsColumns() {
        return rsColumns;
    }

    /** Returns a column by its 1-based index. */
    public ColumnInfo get(int index) throws SQLException {
        if (index < 1 || index > rsColumns.size()) {
            throw new SQLException("Column index out of range: " + index + ", number of columns: " + rsColumns.size(), "07009");
        }
        return rsColumns.get(index - 1);
    }

    /**
     * Returns the 1-based index of the first column with this name. If there is none, upper and lower case are ignored.
     *
     * @throws SQLException if there is no such column
     */
    int indexOf(String name) throws SQLException {
        List<String> names = getRsColumnNames();
        int index = names.indexOf(name);
        for (int i = 0; index < 0 && i < names.size(); i++) {
            if (names.get(i).equalsIgnoreCase(name)) {
                index = i;
            }
        }
        if (index < 0) {
            throw new SQLException("Unknown column: " + name + ", available: " + names, "42703");
        }
        return index + 1;
    }

    public List<String> getRsColumnNames() {
        return rsColumns.stream().map(ColumnInfo::getName).collect(Collectors.toList());
    }

    public int getSize() {
        return rsColumns.size();
    }
}
