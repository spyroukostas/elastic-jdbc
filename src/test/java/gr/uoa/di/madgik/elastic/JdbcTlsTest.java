package gr.uoa.di.madgik.elastic;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** Connections over https to a local server with a generated certificate. */
class JdbcTlsTest {

    private static final String SQL = "SELECT x FROM t";
    private static final String PASSWORD = "changeit";
    private static final String TRUST_STORE = "javax.net.ssl.trustStore";
    private static final String TRUST_STORE_PASSWORD = "javax.net.ssl.trustStorePassword";

    @TempDir
    Path directory;

    private final AtomicInteger requests = new AtomicInteger();
    private final String previousTrustStore = System.getProperty(TRUST_STORE);
    private final String previousTrustStorePassword = System.getProperty(TRUST_STORE_PASSWORD);
    private HttpsServer server;

    /** Starts a server whose certificate is valid only for the given name, e.g. {@code dns:localhost}. */
    private void serve(String certificateName, boolean trusted) throws Exception {
        Path keyStoreFile = directory.resolve("server.p12");
        Process keytool = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
            "-genkeypair", "-alias", "server", "-keyalg", "RSA", "-dname", "CN=test", "-ext", "san=" + certificateName,
            "-storetype", "PKCS12", "-keystore", keyStoreFile.toString(), "-storepass", PASSWORD)
            .redirectErrorStream(true).start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);

        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(keyStoreFile)) {
            keyStore.load(in, PASSWORD.toCharArray());
        }
        KeyManagerFactory keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keys.init(keyStore, PASSWORD.toCharArray());
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(keys.getKeyManagers(), null, null);

        server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(context));
        server.createContext("/", exchange -> {
            requests.incrementAndGet();
            exchange.getRequestBody().readAllBytes();
            byte[] bytes = "{\"columns\":[{\"name\":\"x\",\"type\":\"long\"}],\"rows\":[[1]]}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();

        if (trusted) {
            System.setProperty(TRUST_STORE, keyStoreFile.toString());
            System.setProperty(TRUST_STORE_PASSWORD, PASSWORD);
        }
    }

    @AfterEach
    void tearDown() {
        restore(TRUST_STORE, previousTrustStore);
        restore(TRUST_STORE_PASSWORD, previousTrustStorePassword);
        if (server != null) {
            server.stop(0);
        }
    }

    private static void restore(String property, String value) {
        if (value == null) {
            System.clearProperty(property);
        } else {
            System.setProperty(property, value);
        }
    }

    private void query(String options) throws SQLException {
        Properties properties = new Properties();
        properties.setProperty("user", "user");
        properties.setProperty("password", "secret");
        String url = "jdbc:elastic://https://127.0.0.1:" + server.getAddress().getPort() + options;
        try (JdbcConnection connection = new JdbcConnection(url, properties)) {
            ResultSet rs = connection.createStatement().executeQuery(SQL);
            assertTrue(rs.next());
        }
    }

    @Test
    void aMatchingCertificateIsAccepted() throws Exception {
        serve("ip:127.0.0.1", true);

        query("");

        assertEquals(1, requests.get());
    }

    @Test
    void aCertificateForAnotherHostIsRejectedBeforeAnyRequest() throws Exception {
        serve("dns:other.example", true);

        SQLNonTransientConnectionException e = assertThrows(SQLNonTransientConnectionException.class, () -> query(""));

        assertEquals("08001", e.getSQLState());
        assertTrue(e.getMessage().contains("verifyHostname=false"), e.getMessage());
        assertEquals(0, requests.get());
    }

    @Test
    void theHostnameCheckCanBeSwitchedOff() throws Exception {
        serve("dns:other.example", true);

        query("?verifyHostname=false");

        assertEquals(1, requests.get());
    }

    @Test
    void anUntrustedCertificateIsRejectedEvenWithoutTheHostnameCheck() throws Exception {
        serve("ip:127.0.0.1", false);

        SQLNonTransientConnectionException e =
            assertThrows(SQLNonTransientConnectionException.class, () -> query("?verifyHostname=false"));

        assertFalse(e.getMessage().contains("verifyHostname"), e.getMessage());
        assertEquals(0, requests.get());
    }
}
