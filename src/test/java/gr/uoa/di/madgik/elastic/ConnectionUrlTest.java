package gr.uoa.di.madgik.elastic;

import org.junit.jupiter.api.Test;

import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.*;

class ConnectionUrlTest {

    private static ConnectionUrl parse(String suffix) throws SQLException {
        return ConnectionUrl.parse("jdbc:elastic://" + suffix);
    }

    @Test
    void theHostIsReadFromTheUrl() throws Exception {
        for (String address : new String[]{"es:9200", "es:9200/", "http://es:9200", "es:9200?", "es:9200/?"}) {
            assertEquals("http://es:9200", parse(address).getHost().toURI(), address);
        }
        assertEquals("https://es:9243", parse("https://es:9243").getHost().toURI());
        assertEquals("http://httpbox:9200", parse("httpbox:9200").getHost().toURI());
    }

    @Test
    void thePathIsReadFromTheUrl() throws Exception {
        for (String address : new String[]{"https://es/elastic", "https://es/elastic/", "https://es/elastic/?verifyHostname=false"}) {
            assertEquals("https://es", parse(address).getHost().toURI(), address);
            assertEquals("/elastic", parse(address).getPath(), address);
        }
        assertEquals("http://es:9200", parse("es:9200/a/b").getHost().toURI());
        assertEquals("/a/b", parse("es:9200/a/b").getPath());
        for (String address : new String[]{"es:9200", "es:9200/", "https://es", "https://es/?verifyHostname=true"}) {
            assertEquals("", parse(address).getPath(), address);
        }
        assertThrows(SQLException.class, () -> parse("es:9200/a b"));
        assertThrows(SQLException.class, () -> parse("es:9200/a#x"));
        assertThrows(SQLException.class, () -> parse("https:///elastic"));
    }

    @Test
    void invalidAddressesAndOptionsAreRejected() {
        assertThrows(SQLException.class, () -> parse("es:abc"));
        assertThrows(SQLException.class, () -> parse("es1:9200,es2:9200"));

        SQLException e = assertThrows(SQLException.class, () -> parse("es:9200?password=secret"));
        assertTrue(e.getMessage().contains("password"), e.getMessage());
        assertFalse(e.getMessage().contains("secret"), e.getMessage());
    }

    @Test
    void theHostnameIsVerifiedUnlessSwitchedOff() throws Exception {
        for (String address : new String[]{"https://es:9200", "https://es:9200/?", "https://es:9200?verifyHostname=true"}) {
            assertTrue(parse(address).isVerifyHostname(), address);
        }
        assertFalse(parse("https://es:9200/?verifyHostname=false").isVerifyHostname());
    }

    @Test
    void invalidValuesOfVerifyHostnameAreRejected() {
        for (String options : new String[]{"verifyHostname", "verifyHostname=", "verifyHostname=no", "verifyhostname=false",
            "verifyHostname=false&", "verifyHostname=false&verifyHostname=true", "verifyHostname=false&x=1"}) {
            assertThrows(SQLException.class, () -> parse("https://es:9200?" + options), options);
        }
    }

    @Test
    void credentialsInTheUrlAreRejectedWithoutShowingThem() {
        for (String address : new String[]{"user:secret@es:9200", "user:secret@es", "user:secret?secret@es", "https://user:secret@es:9200/"}) {
            SQLException e = assertThrows(SQLException.class, () -> parse(address), address);

            assertFalse(e.toString().contains("secret"), e.toString());
            assertNull(e.getCause());
        }
    }
}
