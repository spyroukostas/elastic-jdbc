package gr.uoa.di.madgik.elastic.sql;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Elasticsearch SQL cannot resolve {@code ORDER BY <aggregate expression>} when the aggregate in the
 * SELECT list has no alias &mdash; it fails with
 * {@code sql_illegal_argument_exception: Cannot find backing column for ordering aggregation}.
 *
 * <p>The stats-tool query generator emits exactly that shape for {@code orderBy != xaxis}, e.g.
 * <pre>
 *   SELECT COUNT(DISTINCT p0.id), p0.x FROM t p0 GROUP BY p0.x ORDER BY COUNT(DISTINCT p0.id) DESC LIMIT 30
 * </pre>
 *
 * <p>This rewriter aliases any function/aggregate expression that appears in both the SELECT list and
 * the ORDER BY clause, and rewrites the ORDER BY term to reference the alias:
 * <pre>
 *   SELECT COUNT(DISTINCT p0.id) AS __ob0, p0.x FROM t p0 GROUP BY p0.x ORDER BY __ob0 DESC LIMIT 30
 * </pre>
 *
 * <p>It is intentionally string-level (no SQL parser). The generated SQL is a single, highly regular
 * {@code SELECT ... FROM ... [WHERE] [GROUP BY] ORDER BY ... [LIMIT]} statement. Anything it does not
 * recognise is returned unchanged.
 */
public final class OrderByAliasRewriter {

    private static final Logger logger = Logger.getLogger(OrderByAliasRewriter.class.getName());

    private static final Pattern LEADING_SELECT = Pattern.compile("(?is)^\\s*SELECT\\s+");
    private static final Pattern ORDER_BY = Pattern.compile("(?is)\\sORDER\\s+BY\\s");
    private static final Pattern LIMIT_OR_OFFSET = Pattern.compile("(?is)\\s(LIMIT|OFFSET)\\s");
    private static final Pattern DIRECTION_SUFFIX =
            Pattern.compile("(?is)\\s+(ASC|DESC)(\\s+NULLS\\s+(FIRST|LAST))?\\s*$");

    private OrderByAliasRewriter() {
    }

    public static String rewrite(String sql) {
        if (sql == null) {
            return null;
        }
        try {
            return doRewrite(sql);
        } catch (RuntimeException e) {
            // Fail safe: never let the rewriter break a query it could not understand.
            logger.warning("OrderByAliasRewriter skipped (" + e + ") for: " + sql);
            return sql;
        }
    }

    private static String doRewrite(String sql) {
        Matcher orderMatch = lastMatch(ORDER_BY, sql);
        if (orderMatch == null) {
            return sql;
        }
        String beforeOrder = sql.substring(0, orderMatch.start());
        String orderKeyword = orderMatch.group();
        String afterOrder = sql.substring(orderMatch.end());

        // Separate the ORDER BY terms from a trailing LIMIT/OFFSET.
        String orderClause = afterOrder;
        String tail = "";
        Matcher limitMatch = LIMIT_OR_OFFSET.matcher(afterOrder);
        if (limitMatch.find() && topLevel(afterOrder, limitMatch.start())) {
            orderClause = afterOrder.substring(0, limitMatch.start());
            tail = afterOrder.substring(limitMatch.start());
        }

        // Split the head into "SELECT ", the select list, and " FROM ...".
        Matcher selectMatch = LEADING_SELECT.matcher(beforeOrder);
        if (!selectMatch.find()) {
            return sql;
        }
        int selectListStart = selectMatch.end();
        int fromIdx = indexOfTopLevelKeyword(beforeOrder, "FROM", selectListStart);
        if (fromIdx < 0) {
            return sql;
        }
        String leading = beforeOrder.substring(0, selectListStart);
        String selectList = beforeOrder.substring(selectListStart, fromIdx);
        String fromOnwards = beforeOrder.substring(fromIdx);

        // Rewrite each ORDER BY term that is an expression also present in the select list.
        Map<String, String> aliases = new LinkedHashMap<>();
        List<String> terms = splitTopLevel(orderClause, ',');
        List<String> rewrittenTerms = new ArrayList<>(terms.size());
        boolean changed = false;

        for (String rawTerm : terms) {
            String term = rawTerm.trim();
            if (term.isEmpty()) {
                rewrittenTerms.add(rawTerm);
                continue;
            }
            int wsEnd = 0;
            while (wsEnd < rawTerm.length() && Character.isWhitespace(rawTerm.charAt(wsEnd))) {
                wsEnd++;
            }
            String leadingWs = rawTerm.substring(0, wsEnd);
            Matcher dir = DIRECTION_SUFFIX.matcher(term);
            String suffix = "";
            String expr = term;
            if (dir.find()) {
                suffix = term.substring(dir.start());
                expr = term.substring(0, dir.start());
            }
            expr = expr.trim();

            if (expr.indexOf('(') < 0) {
                // Plain column / alias / ordinal - Elasticsearch handles these fine.
                rewrittenTerms.add(rawTerm);
                continue;
            }

            String alias = aliases.get(expr);
            if (alias == null) {
                Aliased aliased = ensureAlias(selectList, expr, aliases.size());
                if (aliased == null) {
                    rewrittenTerms.add(rawTerm);
                    continue;
                }
                selectList = aliased.selectList;
                alias = aliased.alias;
                aliases.put(expr, alias);
            }
            rewrittenTerms.add(leadingWs + alias + suffix);
            changed = true;
        }

        if (!changed) {
            return sql;
        }

        StringBuilder newOrder = new StringBuilder();
        for (int i = 0; i < rewrittenTerms.size(); i++) {
            if (i > 0) {
                newOrder.append(',');
            }
            newOrder.append(rewrittenTerms.get(i));
        }

        return leading + selectList + fromOnwards + orderKeyword + newOrder + tail;
    }

    private static final class Aliased {
        final String selectList;
        final String alias;

        Aliased(String selectList, String alias) {
            this.selectList = selectList;
            this.alias = alias;
        }
    }

    /**
     * Finds {@code expr} in {@code selectList}; if it is not already aliased, inserts {@code AS __obN}
     * right after it. Returns {@code null} if the expression is not a standalone select item.
     */
    private static Aliased ensureAlias(String selectList, String expr, int aliasIndex) {
        int pos = selectList.indexOf(expr);
        while (pos >= 0) {
            int end = pos + expr.length();
            String rest = selectList.substring(end);
            String restTrimmed = rest.replaceFirst("^\\s+", "");

            // The expression must be a complete select item: end of list or a top-level comma follows.
            if (restTrimmed.isEmpty() || restTrimmed.startsWith(",")) {
                String alias = "__ob" + aliasIndex;
                String newList = selectList.substring(0, end) + " AS " + alias + rest;
                return new Aliased(newList, alias);
            }
            // Already aliased as "<expr> AS <name>" -> reuse the existing name.
            Matcher m = Pattern.compile("(?is)^AS\\s+([A-Za-z_][A-Za-z0-9_]*)").matcher(restTrimmed);
            if (m.find()) {
                return new Aliased(selectList, m.group(1));
            }
            pos = selectList.indexOf(expr, pos + 1);
        }
        return null;
    }

    private static Matcher lastMatch(Pattern pattern, String s) {
        Matcher scan = pattern.matcher(s);
        int start = -1;
        while (scan.find()) {
            start = scan.start();
        }
        if (start < 0) {
            return null;
        }
        Matcher result = pattern.matcher(s);
        result.find(start);
        return result;
    }

    /** Index of a keyword at paren-depth 0 and outside string literals, matched case-insensitively. */
    private static int indexOfTopLevelKeyword(String s, String keyword, int fromIdx) {
        int depth = 0;
        boolean inString = false;
        for (int i = fromIdx; i < s.length(); i++) {
            char c = s.charAt(i);
            if (inString) {
                if (c == '\'') {
                    inString = false;
                }
                continue;
            }
            if (c == '\'') {
                inString = true;
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (depth == 0 && (c == ' ' || c == '\t' || c == '\n' || c == '\r')) {
                int j = i + 1;
                if (j + keyword.length() <= s.length()
                        && s.regionMatches(true, j, keyword, 0, keyword.length())) {
                    int after = j + keyword.length();
                    if (after >= s.length() || Character.isWhitespace(s.charAt(after))) {
                        return j;
                    }
                }
            }
        }
        return -1;
    }

    private static boolean topLevel(String s, int idx) {
        int depth = 0;
        boolean inString = false;
        for (int i = 0; i < idx; i++) {
            char c = s.charAt(i);
            if (inString) {
                if (c == '\'') {
                    inString = false;
                }
            } else if (c == '\'') {
                inString = true;
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            }
        }
        return depth == 0 && !inString;
    }

    private static List<String> splitTopLevel(String s, char delim) {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        boolean inString = false;
        int start = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (inString) {
                if (c == '\'') {
                    inString = false;
                }
            } else if (c == '\'') {
                inString = true;
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (c == delim && depth == 0) {
                parts.add(s.substring(start, i));
                start = i + 1;
            }
        }
        parts.add(s.substring(start));
        return parts;
    }
}
