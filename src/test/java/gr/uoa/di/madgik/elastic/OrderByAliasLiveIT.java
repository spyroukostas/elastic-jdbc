package gr.uoa.di.madgik.elastic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Properties;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/**
 * Exercises the real JDBC path (PreparedStatement -&gt; /_sql) against a live Elasticsearch, proving
 * that {@link gr.uoa.di.madgik.elastic.sql.OrderByAliasRewriter} makes an otherwise-rejected
 * {@code ORDER BY COUNT(DISTINCT ...)} query succeed.
 *
 * <p>Disabled unless {@code -Delastic.it.url=jdbc:elastic://host:port} is supplied (plus optional
 * {@code -Delastic.it.user} / {@code -Delastic.it.pass} / {@code -Delastic.it.table}).
 */
class OrderByAliasLiveIT {

    @Test
    void orderByCountDistinctSucceedsThroughDriver() throws Exception {
        String url = System.getProperty("elastic.it.url");
        Assumptions.assumeTrue(url != null && !url.isEmpty(), "set -Delastic.it.url to run");

        String table = System.getProperty("elastic.it.table", "publications");
        String dim = System.getProperty("elastic.it.dim", "idx_opix_technologies_id");

        Properties props = new Properties();
        if (System.getProperty("elastic.it.user") != null) {
            props.setProperty("user", System.getProperty("elastic.it.user"));
        }
        if (System.getProperty("elastic.it.pass") != null) {
            props.setProperty("password", System.getProperty("elastic.it.pass"));
        }

        String sql = "SELECT COUNT(DISTINCT p0.id), p0." + dim + " FROM " + table + " p0 "
                + " GROUP BY p0." + dim + " ORDER BY COUNT(DISTINCT p0.id) DESC LIMIT 5";

        try (Connection con = DriverManager.getConnection(url, props);
             PreparedStatement st = con.prepareStatement(sql);
             ResultSet rs = st.executeQuery()) {

            assertNotNull(rs);
            assertTrue(con.isValid(10));
            String dimName = rs.getMetaData().getColumnName(2);
            int rows = 0;
            long prev = Long.MAX_VALUE;
            while (rs.next()) {
                long count = rs.getLong(1);
                assertTrue(count <= prev, "rows must be in descending count order");
                prev = count;
                assertEquals(rs.getString(2), rs.getString(dimName));
                rows++;
            }
            assertTrue(rows > 0, "expected at least one row");
        }
    }
}
