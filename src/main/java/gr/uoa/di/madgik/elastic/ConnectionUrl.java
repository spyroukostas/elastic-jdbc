package gr.uoa.di.madgik.elastic;

import org.apache.http.HttpHost;

import java.sql.SQLException;

/**
 * Parses {@code jdbc:elastic://[http[s]://]host[:port][/][?verifyHostname=true|false]}.
 * {@code verifyHostname} is true by default and only matters for {@code https}.
 */
final class ConnectionUrl {

    static final String VERIFY_HOSTNAME = "verifyHostname";

    private final HttpHost host;
    private final boolean verifyHostname;

    private ConnectionUrl(HttpHost host, boolean verifyHostname) {
        this.host = host;
        this.verifyHostname = verifyHostname;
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

        String options = addressAndOptions.length == 2 ? addressAndOptions[1] : "";
        return new ConnectionUrl(host, parseVerifyHostname(options));
    }

    private static boolean parseVerifyHostname(String options) throws SQLException {
        Boolean verifyHostname = null;
        if (!options.isEmpty()) {
            for (String option : options.split("&", -1)) {
                String[] nameAndValue = option.split("=", 2);
                // Only the name is shown in errors: the value could be a misplaced password.
                if (!nameAndValue[0].equals(VERIFY_HOSTNAME)) {
                    throw new SQLException("Unknown URL option: " + nameAndValue[0], "08001");
                }
                if (verifyHostname != null) {
                    throw new SQLException("Repeated URL option: " + VERIFY_HOSTNAME, "08001");
                }
                String value = nameAndValue.length == 2 ? nameAndValue[1] : "";
                if (!value.equals("true") && !value.equals("false")) {
                    throw new SQLException("The URL option " + VERIFY_HOSTNAME + " must be true or false", "08001");
                }
                verifyHostname = Boolean.valueOf(value);
            }
        }
        return verifyHostname == null || verifyHostname;
    }

    HttpHost getHost() {
        return host;
    }

    boolean isVerifyHostname() {
        return verifyHostname;
    }
}
