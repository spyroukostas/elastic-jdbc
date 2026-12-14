package gr.uoa.di.madgik.elastic;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** setFetchSize is a hint: it is stored and returned, never rejected for a valid value. */
class JdbcStatementFetchSizeTest {

    private JdbcConnection connection;
    private Statement statement;

    @BeforeEach
    void setUp() throws Exception {
        // Building the connection creates an HTTP client but does not contact Elasticsearch.
        connection = new JdbcConnection("jdbc:elastic://localhost:9200", new Properties());
        statement = new JdbcStatement(connection);
    }

    @AfterEach
    void tearDown() throws Exception {
        connection.close();
    }

    @Test
    void defaultsToZero() throws Exception {
        assertEquals(0, statement.getFetchSize());
    }

    @Test
    void storesTheHint() throws Exception {
        statement.setFetchSize(10000);
        assertEquals(10000, statement.getFetchSize());
        statement.setFetchSize(0);
        assertEquals(0, statement.getFetchSize());
    }

    @Test
    void preparedStatementInheritsIt() throws Exception {
        try (Statement ps = connection.prepareStatement("SELECT 1")) {
            ps.setFetchSize(500);
            assertEquals(500, ps.getFetchSize());
        }
    }

    @Test
    void rejectsNegativeValues() {
        assertThrows(SQLException.class, () -> statement.setFetchSize(-1));
    }

    @Test
    void rejectsUseAfterClose() throws Exception {
        statement.close();
        assertThrows(SQLException.class, () -> statement.setFetchSize(10));
    }
}
