package gr.uoa.di.madgik.elastic;

import org.apache.http.HttpHost;

import java.sql.SQLException;

/**
 * Parses {@code jdbc:elastic://[http[s]://]host[:port][/]}.
 */
final class ConnectionUrl {

    private final HttpHost host;

    private ConnectionUrl(HttpHost host) {
        this.host = host;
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

        if (addressAndOptions.length == 2 && !addressAndOptions[1].isEmpty()) {
            // Only the name is shown: the value could be a misplaced password.
            throw new SQLException("Unknown URL option: " + addressAndOptions[1].split("[=&]", 2)[0], "08001");
        }
        return new ConnectionUrl(host);
    }

    HttpHost getHost() {
        return host;
    }
}
