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

    @Test
    void doesNotAliasALargerItemThatContainsTheExpression() {
        for (String items : new String[]{"100-SUM(b)", "ROUND(SUM(b), 2)", "SUM(b)*2", "x, SUM(b) IS NULL"}) {
            String in = "SELECT " + items + " FROM t GROUP BY x ORDER BY SUM(b)";
            assertEquals(in, OrderByAliasRewriter.rewrite(in));
        }
        assertEquals("SELECT ROUND(SUM(b), 2), SUM(b) AS __ob0 FROM t GROUP BY x ORDER BY __ob0",
                OrderByAliasRewriter.rewrite("SELECT ROUND(SUM(b), 2), SUM(b) FROM t GROUP BY x ORDER BY SUM(b)"));
    }

    @Test
    void reusesQuotedAliasesAndAliasesWithoutAs() {
        for (String alias : new String[]{"\"Total, all\"", "total"}) {
            for (String as : new String[]{" AS ", " "}) {
                String select = "SELECT SUM(b)" + as + alias + ", x FROM t GROUP BY x ORDER BY ";
                assertEquals(select + alias + " DESC", OrderByAliasRewriter.rewrite(select + "SUM(b) DESC"));
            }
        }
    }

    @Test
    void ignoresKeywordsAndSymbolsInLiteralsQuotedNamesAndComments() {
        assertEquals("SELECT CONCAT(x, ') FROM ,') AS __ob0, \"a FROM b\" /* , FROM ( */ FROM t -- ORDER BY (\n ORDER BY __ob0",
                OrderByAliasRewriter.rewrite("SELECT CONCAT(x, ') FROM ,'), \"a FROM b\" /* , FROM ( */ FROM t -- ORDER BY (\n ORDER BY CONCAT(x, ') FROM ,')"));
    }

    @Test
    void keepsDistinctAndNullOrderOutOfTheExpression() {
        assertEquals("SELECT DISTINCT SUM(b) AS __ob0 FROM t ORDER BY __ob0 NULLS LAST LIMIT 5",
                OrderByAliasRewriter.rewrite("SELECT DISTINCT SUM(b) FROM t ORDER BY SUM(b) NULLS LAST LIMIT 5"));
    }

    @Test
    void createsDifferentAliases() {
        assertEquals("SELECT SUM(b) AS __ob1, MAX(c) AS __ob2, MIN(d) __ob0 FROM t ORDER BY __ob1, __ob2 DESC, __ob1, __ob0",
                OrderByAliasRewriter.rewrite("SELECT SUM(b), MAX(c), MIN(d) __ob0 FROM t ORDER BY SUM(b), MAX(c) DESC, SUM(b), MIN(d)"));
    }

    @Test
    void leavesASubqueryAndUnmatchedParenthesesUnchanged() {
        for (String in : new String[]{"SELECT x FROM (SELECT SUM(b) FROM t ORDER BY SUM(b)) s", "SELECT SUM(b) FROM t ORDER BY SUM(b", "SELECT SUM(b)) FROM t ORDER BY SUM(b)"}) {
            assertEquals(in, OrderByAliasRewriter.rewrite(in));
        }
    }
}
