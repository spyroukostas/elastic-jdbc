package gr.uoa.di.madgik.elastic;

import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.TemporalAccessor;

/**
 * Converts the ISO-8601 text Elasticsearch returns for dates.
 *
 * <p>Dates and times of day are read in UTC when the text has a zone. A timestamp with a zone is that instant; without
 * one, it is taken in the time zone of the JVM, as {@link Timestamp#valueOf(String)} does.
 */
final class DateValue {

    private DateValue() {
    }

    static boolean supports(Class<?> type) {
        return type == Date.class || type == Time.class || type == Timestamp.class || type == LocalDate.class
            || type == LocalTime.class || type == LocalDateTime.class || type == OffsetDateTime.class || type == Instant.class;
    }

    /**
     * @param type one of the types accepted by {@link #supports}
     * @throws DateTimeException if the text can't be read as that type
     */
    static Object parse(String text, Class<?> type) {
        // The JDBC format separates the date and the time with a space.
        String iso = text.length() > 10 && text.charAt(10) == ' ' ? text.substring(0, 10) + 'T' + text.substring(11) : text;
        if (type == Time.class) {
            return Time.valueOf(time(iso));
        }
        if (type == LocalTime.class) {
            return time(iso);
        }
        TemporalAccessor value = iso.indexOf('T') < 0
            ? LocalDate.parse(iso).atStartOfDay()
            : DateTimeFormatter.ISO_DATE_TIME.parseBest(iso, OffsetDateTime::from, LocalDateTime::from);
        OffsetDateTime zoned = value instanceof OffsetDateTime ? (OffsetDateTime) value : null;
        if (type == OffsetDateTime.class || type == Instant.class) {
            if (zoned == null) {
                throw new DateTimeException("No time zone in: " + text);
            }
            return type == Instant.class ? zoned.toInstant() : zoned;
        }
        if (type == Timestamp.class) {
            return zoned != null ? Timestamp.from(zoned.toInstant()) : Timestamp.valueOf((LocalDateTime) value);
        }
        LocalDateTime local = zoned != null ? utc(zoned) : (LocalDateTime) value;
        if (type == LocalDateTime.class) {
            return local;
        }
        return type == Date.class ? Date.valueOf(local.toLocalDate()) : local.toLocalDate();
    }

    private static LocalTime time(String iso) {
        if (iso.indexOf('T') >= 0) {
            TemporalAccessor value = DateTimeFormatter.ISO_DATE_TIME.parseBest(iso, OffsetDateTime::from, LocalDateTime::from);
            return value instanceof OffsetDateTime ? utc((OffsetDateTime) value).toLocalTime() : ((LocalDateTime) value).toLocalTime();
        }
        TemporalAccessor value = DateTimeFormatter.ISO_TIME.parseBest(iso, OffsetTime::from, LocalTime::from);
        return value instanceof OffsetTime
            ? ((OffsetTime) value).withOffsetSameInstant(ZoneOffset.UTC).toLocalTime() : (LocalTime) value;
    }

    private static LocalDateTime utc(OffsetDateTime value) {
        return value.withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime();
    }
}
