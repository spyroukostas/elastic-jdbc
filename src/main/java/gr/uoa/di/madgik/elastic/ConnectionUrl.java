package gr.uoa.di.madgik.elastic;

import org.apache.http.HttpHost;

import java.sql.SQLException;
import java.time.Duration;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Parses {@code jdbc:elastic://[http[s]://]host[:port][/][?queryTimeout=5m]}.
 */
final class ConnectionUrl {

    private static final Duration DEFAULT_QUERY_TIMEOUT = Duration.ofMinutes(5);
    private static final Duration MAX_QUERY_TIMEOUT = Duration.ofDays(1);

    private static final String QUERY_TIMEOUT = "queryTimeout";
    private static final Pattern DURATION = Pattern.compile("(\\d{1,9})(ms|s|m|h)");

    private final HttpHost host;
    private final Duration queryTimeout;

    private ConnectionUrl(HttpHost host, Duration queryTimeout) {
        this.host = host;
        this.queryTimeout = queryTimeout;
    }

    static ConnectionUrl parse(String url) throws SQLException {
        String[] prefixAndAddress = url.split("//", 2);
        if (prefixAndAddress.length < 2) {
            throw new SQLException("Invalid URL, expected jdbc:elastic://host:port", "08001");
        }
        // Not echoed: the part before the "@" usually holds a password.
        if (prefixAndAddress[1].contains("@")) {
            throw new SQLException("Credentials in the URL are not supported; use the user and password properties",
                "08001");
        }
        String[] addressAndOptions = prefixAndAddress[1].split("\\?", 2);

        String address = addressAndOptions[0];
        if (address.endsWith("/")) {
            address = address.substring(0, address.length() - 1);
        }
        if (address.contains(",")) {
            throw new SQLException("Only one host is supported: " + address, "08001");
        }
        HttpHost host;
        try {
            host = HttpHost.create(address.startsWith("http://") || address.startsWith("https://")
                ? address : "http://" + address);
        } catch (IllegalArgumentException e) {
            throw new SQLException("Invalid host in the URL: " + e.getMessage(), "08001", e);
        }

        Duration queryTimeout = null;
        if (addressAndOptions.length == 2 && !addressAndOptions[1].isEmpty()) {
            for (String option : addressAndOptions[1].split("&")) {
                String[] nameAndValue = option.split("=", 2);
                if (!nameAndValue[0].equals(QUERY_TIMEOUT)) {
                    // The value is left out: it could be a misplaced password.
                    throw new SQLException("Unknown URL option: " + nameAndValue[0], "08001");
                }
                if (queryTimeout != null) {
                    throw new SQLException("Repeated URL option: " + QUERY_TIMEOUT, "08001");
                }
                queryTimeout = duration(nameAndValue.length == 2 ? nameAndValue[1] : "");
            }
        }
        return new ConnectionUrl(host, queryTimeout == null ? DEFAULT_QUERY_TIMEOUT : queryTimeout);
    }

    private static Duration duration(String value) throws SQLException {
        Matcher m = DURATION.matcher(value);
        if (m.matches()) {
            long amount = Long.parseLong(m.group(1));
            Duration duration;
            switch (m.group(2)) {
                case "ms":
                    duration = Duration.ofMillis(amount);
                    break;
                case "s":
                    duration = Duration.ofSeconds(amount);
                    break;
                case "m":
                    duration = Duration.ofMinutes(amount);
                    break;
                default:
                    duration = Duration.ofHours(amount);
            }
            if (!duration.isZero() && duration.compareTo(MAX_QUERY_TIMEOUT) <= 0) {
                return duration;
            }
        }
        throw new SQLException("Invalid " + QUERY_TIMEOUT + ": \"" + value
            + "\". Use a number with a unit (ms, s, m, h), at most 24h, e.g. 5m", "08001");
    }

    HttpHost getHost() {
        return host;
    }

    /** How long to wait for Elasticsearch to answer a query. */
    Duration getQueryTimeout() {
        return queryTimeout;
    }
}
