package gr.uoa.di.madgik.elastic.sql;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;

/**
 * Converts Java values to what the {@code params} array of an Elasticsearch SQL request accepts without type
 * information: null, text, booleans and numbers.
 */
public final class ParameterValue {

    private static final BigInteger MIN_LONG = BigInteger.valueOf(Long.MIN_VALUE);
    private static final BigInteger MAX_LONG = BigInteger.valueOf(Long.MAX_VALUE);

    private ParameterValue() {
    }

    /**
     * Converts by Java type: text is never turned into a number. Dates become ISO-8601 text; those without a time zone
     * are taken as UTC, except {@link Timestamp}, which is an instant.
     */
    public static Object of(Object x) throws SQLException {
        if (x == null || x instanceof String || x instanceof Boolean
            || x instanceof Byte || x instanceof Short || x instanceof Integer || x instanceof Long) {
            return x;
        }
        if (x instanceof Character) {
            return x.toString();
        }
        if (x instanceof Float || x instanceof Double) {
            if (!Double.isFinite(((Number) x).doubleValue())) {
                throw new SQLDataException("Not a finite number: " + x, "22003");
            }
            // A float widened to double would gain digits: 0.1f is 0.10000000149011612.
            return new BigDecimal(x.toString());
        }
        if (x instanceof BigInteger) {
            return toLong((BigInteger) x);
        }
        if (x instanceof BigDecimal) {
            BigDecimal decimal = (BigDecimal) x;
            return decimal.scale() == 0 ? toLong(decimal.unscaledValue()) : decimal;
        }
        if (x instanceof java.sql.Date) {
            return ((java.sql.Date) x).toLocalDate().toString();
        }
        if (x instanceof Time) {
            throw unsupported(x);
        }
        if (x instanceof java.util.Date) {
            return ((java.util.Date) x).toInstant().toString();
        }
        if (x instanceof LocalDate || x instanceof Instant) {
            return x.toString();
        }
        if (x instanceof LocalDateTime) {
            return ((LocalDateTime) x).toInstant(ZoneOffset.UTC).toString();
        }
        if (x instanceof OffsetDateTime) {
            return ((OffsetDateTime) x).toInstant().toString();
        }
        if (x instanceof ZonedDateTime) {
            return ((ZonedDateTime) x).toInstant().toString();
        }
        throw unsupported(x);
    }

    /** Like {@link #of(Object)}, but text is parsed as a number when {@code sqlType} is a numeric type. */
    public static Object of(Object x, int sqlType) throws SQLException {
        if (x instanceof String && isNumeric(sqlType)) {
            try {
                return of(new BigDecimal(((String) x).trim()));
            } catch (NumberFormatException e) {
                throw new SQLDataException("Not a number: " + x, "22018", e);
            }
        }
        return of(x);
    }

    private static boolean isNumeric(int sqlType) {
        switch (sqlType) {
            case Types.TINYINT:
            case Types.SMALLINT:
            case Types.INTEGER:
            case Types.BIGINT:
            case Types.REAL:
            case Types.FLOAT:
            case Types.DOUBLE:
            case Types.DECIMAL:
            case Types.NUMERIC:
                return true;
            default:
                return false;
        }
    }

    private static Long toLong(BigInteger x) throws SQLException {
        // Elasticsearch has no type for larger integers, and can't read them from the request.
        if (x.compareTo(MIN_LONG) < 0 || x.compareTo(MAX_LONG) > 0) {
            throw new SQLDataException("Integer out of range: " + x, "22003");
        }
        return x.longValue();
    }

    private static SQLException unsupported(Object x) {
        return new SQLFeatureNotSupportedException("Unsupported parameter type: " + x.getClass().getName());
    }
}
