package gr.uoa.di.madgik.elastic.sql;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Elasticsearch SQL cannot resolve {@code ORDER BY <aggregate expression>} when the aggregate in the
 * SELECT list has no alias &mdash; it fails with
 * {@code sql_illegal_argument_exception: Cannot find backing column for ordering aggregation}.
 *
 * <p>For example:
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
 * <p>Only complete select items are matched, by their exact text. An alias they already have is reused, with or without
 * {@code AS}. Anything that is not recognised is returned unchanged.
 */
public final class OrderByAliasRewriter {

    private static final Logger logger = Logger.getLogger(OrderByAliasRewriter.class.getName());

    private static final Pattern SELECT = Pattern.compile("(?i)^\\s*SELECT\\s+(?:(?:DISTINCT|ALL|TOP\\s+\\d+)\\s+)*");
    private static final Pattern FROM = Pattern.compile("(?i)\\sFROM\\s");
    private static final Pattern ORDER_BY = Pattern.compile("(?i)\\sORDER\\s+BY\\s");
    private static final Pattern LIMIT_OR_OFFSET = Pattern.compile("(?i)\\s(?:LIMIT|OFFSET)\\s");
    private static final Pattern DIRECTION = Pattern.compile(
            "(?i)\\s+(?:(?:ASC|DESC)(?:\\s+NULLS\\s+(?:FIRST|LAST))?|NULLS\\s+(?:FIRST|LAST))$");
    private static final Pattern ALIAS = Pattern.compile("(?i)(?:AS\\s+)?([A-Z_]\\w*|\"(?:[^\"]|\"\")+\")");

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
        // Keywords, commas and parentheses found in this text belong to the outermost query.
        String outer = SqlText.maskNested(sql);
        if (outer == null) {
            return sql;
        }
        Matcher select = SELECT.matcher(outer);
        Matcher from = FROM.matcher(outer);
        Matcher orderBy = ORDER_BY.matcher(outer);
        if (!select.find() || !from.find(select.end()) || !orderBy.find(from.end() - 1)) {
            return sql;
        }
        Matcher limit = LIMIT_OR_OFFSET.matcher(outer);
        int orderEnd = limit.find(orderBy.end() - 1) ? limit.start() : sql.length();

        List<Span> items = split(outer, select.end(), from.start());
        Map<String, String> aliases = new HashMap<>();
        // Replacements by position, applied from the last to the first so the positions stay valid.
        TreeMap<Span, String> edits = new TreeMap<>(Comparator.comparingInt((Span span) -> span.start).reversed());
        int created = 0;

        for (Span term : split(outer, orderBy.end(), orderEnd)) {
            Matcher direction = DIRECTION.matcher(outer).region(term.start, term.end);
            Span expression = direction.find() ? new Span(term.start, direction.start()) : term;
            if (expression.of(outer).indexOf('(') < 0) {
                // Elasticsearch can sort by a plain column, an alias or an ordinal.
                continue;
            }
            String text = expression.of(sql);
            String alias = aliases.get(text);
            if (alias == null) {
                Span item = find(items, text, sql, outer);
                if (item == null) {
                    continue;
                }
                alias = existingAlias(item, text, sql, outer);
                if (alias == null) {
                    do {
                        alias = "__ob" + created++;
                    } while (sql.contains(alias));
                    int end = item.start + text.length();
                    edits.put(new Span(end, end), " AS " + alias);
                }
                aliases.put(text, alias);
            }
            edits.put(expression, alias);
        }

        StringBuilder result = new StringBuilder(sql);
        edits.forEach((span, replacement) -> result.replace(span.start, span.end, replacement));
        return result.toString();
    }

    /** The select item that consists of this expression and nothing else but an alias, or null. */
    private static Span find(List<Span> items, String expression, String sql, String outer) {
        Span aliased = null;
        for (Span item : items) {
            if (item.of(sql).equals(expression)) {
                return item;
            }
            if (aliased == null && existingAlias(item, expression, sql, outer) != null) {
                aliased = item;
            }
        }
        return aliased;
    }

    private static String existingAlias(Span item, String expression, String sql, String outer) {
        int end = item.start + expression.length();
        if (end >= item.end || !sql.startsWith(expression, item.start)) {
            return null;
        }
        Span rest = trim(outer, end, item.end);
        boolean separated = rest.start > end || expression.endsWith(")");
        Matcher alias = ALIAS.matcher(sql).region(rest.start, rest.end);
        return separated && alias.matches() ? alias.group(1) : null;
    }

    /** Splits a part of the text at its commas. */
    private static List<Span> split(String outer, int start, int end) {
        List<Span> parts = new ArrayList<>();
        int partStart = start;
        for (int i = start; i <= end; i++) {
            if (i == end || outer.charAt(i) == ',') {
                parts.add(trim(outer, partStart, i));
                partStart = i + 1;
            }
        }
        return parts;
    }

    private static Span trim(String text, int start, int end) {
        while (start < end && Character.isWhitespace(text.charAt(start))) {
            start++;
        }
        while (end > start && Character.isWhitespace(text.charAt(end - 1))) {
            end--;
        }
        return new Span(start, end);
    }

    private static final class Span {
        final int start;
        final int end;

        Span(int start, int end) {
            this.start = start;
            this.end = end;
        }

        String of(String text) {
            return text.substring(start, end);
        }
    }
}
