package gr.uoa.di.madgik.elastic.sql;

import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A query ready for Elasticsearch, with one value per {@code ?} placeholder, in order.
 */
public final class BoundSql {

    private static final char MARK = '\u0000';
    private static final Pattern MARKED_VALUE = Pattern.compile(MARK + "(\\d+)" + MARK);

    private final String sql;
    private final List<Object> params;

    private BoundSql(String sql, List<Object> params) {
        this.sql = sql;
        this.params = Collections.unmodifiableList(params);
    }

    public String getSql() {
        return sql;
    }

    public List<Object> getParams() {
        return params;
    }

    /** A query sent without values. */
    public static BoundSql of(String sql) {
        return new BoundSql(OrderByAliasRewriter.rewrite(sql), List.of());
    }

    /**
     * Pairs each {@code ?} in {@code sql} with its value. {@code = ?} and {@code != ?} become {@code IS NULL} and
     * {@code IS NOT NULL} when the value is null or the text {@code null}.
     *
     * @throws SQLException if the number of values differs from the number of placeholders
     */
    public static BoundSql of(String sql, List<Object> values) throws SQLException {
        if (sql.indexOf(MARK) >= 0) {
            throw new SQLSyntaxErrorException("The SQL contains a NUL character", "42000");
        }
        List<Integer> placeholders = placeholders(sql);
        if (placeholders.size() != values.size()) {
            throw new SQLException("The query has " + placeholders.size() + " parameters but " + values.size()
                + " values were set; SQL: " + sql, "07001");
        }

        // Each placeholder is marked with the index of its value while the SQL is rewritten, so every value stays with
        // its placeholder. Equal values share an index, which keeps equal expressions textually equal.
        StringBuilder marked = new StringBuilder();
        int copied = 0;
        for (int i = 0; i < values.size(); i++) {
            int position = placeholders.get(i);
            marked.append(sql, copied, position);
            copied = position + 1;
            if (!isNull(values.get(i)) || !replaceComparisonWithNull(marked)) {
                marked.append(MARK).append(values.indexOf(values.get(i))).append(MARK);
            }
        }
        marked.append(sql, copied, sql.length());

        List<Object> params = new ArrayList<>();
        StringBuilder result = new StringBuilder();
        Matcher m = MARKED_VALUE.matcher(OrderByAliasRewriter.rewrite(marked.toString()));
        while (m.find()) {
            params.add(values.get(Integer.parseInt(m.group(1))));
            m.appendReplacement(result, "?");
        }
        m.appendTail(result);
        return new BoundSql(result.toString(), params);
    }

    /** Clients send the text "null" to filter on missing values, so it must not be compared as ordinary text. */
    private static boolean isNull(Object value) {
        return value == null || "null".equals(value);
    }

    /** Replaces a trailing {@code =} or {@code !=}; returns false if {@code sql} ends with anything else. */
    private static boolean replaceComparisonWithNull(StringBuilder sql) {
        int end = sql.length();
        while (end > 0 && Character.isWhitespace(sql.charAt(end - 1))) {
            end--;
        }
        if (end == 0 || sql.charAt(end - 1) != '=') {
            return false;
        }
        char before = end > 1 ? sql.charAt(end - 2) : ' ';
        if (before == '<' || before == '>') {
            return false;
        }
        boolean negated = before == '!';
        sql.setLength(negated ? end - 2 : end - 1);
        sql.append(negated ? " IS NOT NULL " : " IS NULL ");
        return true;
    }

    /** Positions of the {@code ?} characters outside string literals, quoted identifiers and comments. */
    private static List<Integer> placeholders(String sql) {
        List<Integer> positions = new ArrayList<>();
        int i = 0;
        while (i < sql.length()) {
            char c = sql.charAt(i);
            if (c == '?') {
                positions.add(i++);
            } else if (c == '\'' || c == '"' || c == '`') {
                i = endOf(sql, String.valueOf(c), i + 1);
            } else if (sql.startsWith("--", i)) {
                i = endOf(sql, "\n", i + 2);
            } else if (sql.startsWith("/*", i)) {
                i = endOf(sql, "*/", i + 2);
            } else {
                i++;
            }
        }
        return positions;
    }

    private static int endOf(String sql, String terminator, int from) {
        int end = sql.indexOf(terminator, from);
        return end < 0 ? sql.length() : end + terminator.length();
    }
}
