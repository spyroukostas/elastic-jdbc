package gr.uoa.di.madgik.elastic;

import org.apache.http.HttpHost;

import java.net.URI;
import java.sql.SQLException;

/**
 * Parses {@code jdbc:elastic://[http[s]://]host[:port][/path][?verifyHostname=true|false]}.
 * The path is the one Elasticsearch is served under, for example behind a reverse proxy.
 * {@code verifyHostname} is true by default and only matters for {@code https}.
 */
final class ConnectionUrl {

    static final String VERIFY_HOSTNAME = "verifyHostname";

    private final HttpHost host;
    private final String path;
    private final boolean verifyHostname;

    private ConnectionUrl(HttpHost host, String path, boolean verifyHostname) {
        this.host = host;
        this.path = path;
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
        int schemeEnd = address.startsWith("http://") || address.startsWith("https://") ? address.indexOf("//") + 2 : 0;
        int pathStart = address.indexOf('/', schemeEnd);
        String path = "";
        if (pathStart >= 0) {
            path = parsePath(address.substring(pathStart));
            address = address.substring(0, pathStart);
        }
        if (address.contains(",")) {
            throw new SQLException("Only one host is supported: " + address, "08001");
        }
        HttpHost host;
        try {
            host = HttpHost.create(schemeEnd > 0 ? address : "http://" + address);
        } catch (IllegalArgumentException e) {
            throw new SQLException("Invalid host in the URL: " + e.getMessage(), "08001", e);
        }

        String options = addressAndOptions.length == 2 ? addressAndOptions[1] : "";
        return new ConnectionUrl(host, path, parseVerifyHostname(options));
    }

    /** Returns the path without trailing slashes; empty for the root. */
    private static String parsePath(String path) throws SQLException {
        if (path.contains("#")) {
            throw new SQLException("The path in the URL can't contain #: " + path, "08001");
        }
        String trimmed = path.replaceAll("/+$", "");
        try {
            URI.create("http://host" + trimmed);
        } catch (IllegalArgumentException e) {
            throw new SQLException("Invalid path in the URL: " + path, "08001", e);
        }
        return trimmed;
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

    /** The path Elasticsearch is served under, such as {@code /elastic}; empty for the root. */
    String getPath() {
        return path;
    }

    boolean isVerifyHostname() {
        return verifyHostname;
    }
}
