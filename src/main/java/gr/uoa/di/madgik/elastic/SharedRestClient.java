package gr.uoa.di.madgik.elastic;

import org.apache.http.HttpRequest;
import org.apache.http.HttpResponse;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.conn.ssl.NoopHostnameVerifier;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.impl.client.DefaultRedirectStrategy;
import org.apache.http.impl.nio.reactor.IOReactorConfig;
import org.apache.http.protocol.HttpContext;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestClientBuilder;

import javax.net.ssl.SSLContext;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A REST client used by all open connections with the same URL and credentials. It is created for the first of them and
 * closed with the last one.
 */
final class SharedRestClient {

    private static final Map<List<Object>, SharedRestClient> CLIENTS = new HashMap<>();

    private final List<Object> key;
    private final RestClient client;
    private int users;

    private SharedRestClient(List<Object> key, RestClient client) {
        this.key = key;
        this.client = client;
    }

    /** Returns the client for these settings. Each call must be followed by one call of {@link #release()}. */
    static SharedRestClient acquire(ConnectionUrl url, String username, String password) throws GeneralSecurityException {
        List<Object> key = Arrays.asList(url.getHost(), url.getPath(), url.isVerifyHostname(), username, password);
        synchronized (CLIENTS) {
            SharedRestClient shared = CLIENTS.get(key);
            // A client stops by itself after a fatal error, such as running out of memory, and can't be restarted.
            if (shared == null || !shared.client.isRunning()) {
                shared = new SharedRestClient(key, build(url, username, password));
                CLIENTS.put(key, shared);
            }
            shared.users++;
            return shared;
        }
    }

    void release() throws IOException {
        synchronized (CLIENTS) {
            users--;
            if (users > 0) {
                return;
            }
            CLIENTS.remove(key, this);
        }
        client.close();
    }

    RestClient get() {
        return client;
    }

    private static RestClient build(ConnectionUrl url, String username, String password) throws GeneralSecurityException {
        CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        if (username != null && password != null) {
            credentialsProvider.setCredentials(new AuthScope(url.getHost()), new UsernamePasswordCredentials(username, password));
        }
        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(null, null, null);

        RestClientBuilder builder = RestClient.builder(url.getHost());
        if (!url.getPath().isEmpty()) {
            builder.setPathPrefix(url.getPath());
        }
        // No limit: some aggregations run for several minutes.
        builder.setRequestConfigCallback(config -> config.setSocketTimeout(0));
        builder.setHttpClientConfigCallback(http -> {
            if (!url.isVerifyHostname()) {
                http.setSSLHostnameVerifier(NoopHostnameVerifier.INSTANCE);
            }
            return http
                .setDefaultIOReactorConfig(IOReactorConfig.custom()
                    // It only moves bytes; the default is one thread per CPU.
                    .setIoThreadCount(1)
                    // Ends the wait for an answer when the network connection is dead.
                    .setSoKeepAlive(true)
                    .build())
                // Each JDBC connection sends one request at a time. With the default of 10, more of them would queue.
                .setMaxConnPerRoute(Integer.MAX_VALUE)
                .setMaxConnTotal(Integer.MAX_VALUE)
                // A redirect could lead to another host, and turns a POST into a GET.
                .setRedirectStrategy(new DefaultRedirectStrategy() {
                    @Override
                    public boolean isRedirected(HttpRequest request, HttpResponse response, HttpContext context) {
                        return false;
                    }
                })
                .setDefaultCredentialsProvider(credentialsProvider)
                .setSSLContext(sslContext);
        });
        return builder.build();
    }
}
