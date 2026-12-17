package gr.uoa.di.madgik.elastic;

import java.sql.Types;

/** The JDBC description of an Elasticsearch SQL type. */
enum ColumnType {

    NULL(Types.NULL, Object.class),
    BOOLEAN(Types.BOOLEAN, Boolean.class),
    BYTE(Types.TINYINT, Long.class),
    SHORT(Types.SMALLINT, Long.class),
    INTEGER(Types.INTEGER, Long.class),
    LONG(Types.BIGINT, Long.class),
    UNSIGNED_LONG(Types.NUMERIC, Number.class),
    HALF_FLOAT(Types.REAL, Double.class),
    FLOAT(Types.REAL, Double.class),
    DOUBLE(Types.DOUBLE, Double.class),
    SCALED_FLOAT(Types.DOUBLE, Double.class),
    TEXT(Types.VARCHAR, String.class),
    BINARY(Types.VARBINARY, String.class),
    DATE(Types.DATE, String.class),
    TIME(Types.TIME, String.class),
    DATETIME(Types.TIMESTAMP, String.class),
    OTHER(Types.OTHER, Object.class);

    final int sqlType;
    /** What {@code ResultSet.getObject(int)} returns: the value as it is in the JSON response. */
    final Class<?> javaType;

    ColumnType(int sqlType, Class<?> javaType) {
        this.sqlType = sqlType;
        this.javaType = javaType;
    }

    static ColumnType of(String elasticType) {
        switch (elasticType == null ? "" : elasticType) {
            case "null": return NULL;
            case "boolean": return BOOLEAN;
            case "byte": return BYTE;
            case "short": return SHORT;
            case "integer": return INTEGER;
            case "long": return LONG;
            case "unsigned_long": return UNSIGNED_LONG;
            case "half_float": return HALF_FLOAT;
            case "float": return FLOAT;
            case "double": return DOUBLE;
            case "scaled_float": return SCALED_FLOAT;
            case "keyword":
            case "constant_keyword":
            case "wildcard":
            case "text":
            case "ip":
            case "version": return TEXT;
            case "binary": return BINARY;
            case "date": return DATE;
            case "time": return TIME;
            case "datetime": return DATETIME;
            default: return OTHER;
        }
    }

    boolean isSigned() {
        return javaType == Long.class || javaType == Double.class;
    }
}
