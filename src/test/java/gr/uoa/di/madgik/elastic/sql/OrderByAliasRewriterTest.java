package gr.uoa.di.madgik.elastic.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class OrderByAliasRewriterTest {

    @Test
    void aliasesUnaliasedAggregateInOrderBy() {
        String in = "SELECT COUNT(DISTINCT p0.id), p0.idx_opix_technologies_id FROM publications p0 "
                + " GROUP BY p0.idx_opix_technologies_id ORDER BY COUNT(DISTINCT p0.id) DESC LIMIT 30";

        String out = OrderByAliasRewriter.rewrite(in);

        assertEquals("SELECT COUNT(DISTINCT p0.id) AS __ob0, p0.idx_opix_technologies_id FROM publications p0 "
                + " GROUP BY p0.idx_opix_technologies_id ORDER BY __ob0 DESC LIMIT 30", out);
    }

    @Test
    void leavesPlainColumnOrderByUntouched() {
        String in = "SELECT COUNT(DISTINCT r0.id), r0.year FROM result r0 GROUP BY r0.year ORDER BY r0.year";

        assertEquals(in, OrderByAliasRewriter.rewrite(in));
    }

    @Test
    void noOrderByIsUnchanged() {
        String in = "SELECT COUNT(DISTINCT p0.id), p0.x FROM publications p0 GROUP BY p0.x LIMIT 30";

        assertEquals(in, OrderByAliasRewriter.rewrite(in));
    }

    @Test
    void reusesExistingAlias() {
        String in = "SELECT COUNT(DISTINCT p0.id) AS c0, p0.x FROM publications p0 GROUP BY p0.x "
                + "ORDER BY COUNT(DISTINCT p0.id) DESC LIMIT 30";

        String out = OrderByAliasRewriter.rewrite(in);

        assertEquals("SELECT COUNT(DISTINCT p0.id) AS c0, p0.x FROM publications p0 GROUP BY p0.x "
                + "ORDER BY c0 DESC LIMIT 30", out);
    }

    @Test
    void rewritesOnlyTheAggregateTermInAMixedOrderBy() {
        String in = "SELECT COUNT(DISTINCT p0.id), p0.a, p0.b FROM t p0 GROUP BY p0.a, p0.b "
                + "ORDER BY p0.a ASC, COUNT(DISTINCT p0.id) DESC LIMIT 10";

        String out = OrderByAliasRewriter.rewrite(in);

        assertTrue(out.contains("COUNT(DISTINCT p0.id) AS __ob0"), out);
        assertTrue(out.contains("ORDER BY p0.a ASC, __ob0 DESC LIMIT 10"), out);
    }

    @Test
    void doesNotTouchMatchingSubstringInWhereClause() {
        String in = "SELECT COUNT(DISTINCT p0.id), p0.x FROM t p0 WHERE YEAR(p0.d) = 2020 "
                + "GROUP BY p0.x ORDER BY COUNT(DISTINCT p0.id) DESC";

        String out = OrderByAliasRewriter.rewrite(in);

        assertEquals("SELECT COUNT(DISTINCT p0.id) AS __ob0, p0.x FROM t p0 WHERE YEAR(p0.d) = 2020 "
                + "GROUP BY p0.x ORDER BY __ob0 DESC", out);
    }

    @Test
    void nullInputIsReturnedAsNull() {
        assertEquals(null, OrderByAliasRewriter.rewrite(null));
    }
}
