package gr.uoa.di.madgik.elastic.sql;

/**
 * Hides the parts of an SQL text that a search for keywords or symbols must skip. The results have the length of the
 * original text, so positions found in them are valid in the original.
 */
final class SqlText {

    /** Replaces hidden characters. It is neither a space nor part of a word. */
    static final char HIDDEN = '\u0001';

    private SqlText() {
    }

    /** Hides the contents of string literals and quoted identifiers, but not their quotes. Comments become spaces. */
    static String maskQuoted(String sql) {
        StringBuilder masked = new StringBuilder(sql);
        int i = 0;
        while (i < sql.length()) {
            char c = sql.charAt(i);
            if (c == '\'' || c == '"' || c == '`') {
                // A doubled quote inside the text ends one quoted part and starts the next.
                int end = sql.indexOf(c, i + 1);
                fill(masked, i + 1, end < 0 ? sql.length() : end, HIDDEN);
                i = end < 0 ? sql.length() : end + 1;
            } else if (sql.startsWith("--", i)) {
                int end = endOf(sql, "\n", i + 2);
                fill(masked, i, end, ' ');
                i = end;
            } else if (sql.startsWith("/*", i)) {
                int end = endOf(sql, "*/", i + 2);
                fill(masked, i, end, ' ');
                i = end;
            } else {
                i++;
            }
        }
        return masked.toString();
    }

    /**
     * Also hides everything inside parentheses, but not the outermost parentheses themselves.
     *
     * @return null if the parentheses don't match
     */
    static String maskNested(String sql) {
        StringBuilder masked = new StringBuilder(maskQuoted(sql));
        int depth = 0;
        for (int i = 0; i < masked.length(); i++) {
            char c = masked.charAt(i);
            if (c == ')') {
                depth--;
            }
            if (depth < 0) {
                return null;
            }
            if (depth > 0) {
                masked.setCharAt(i, HIDDEN);
            }
            if (c == '(') {
                depth++;
            }
        }
        return depth == 0 ? masked.toString() : null;
    }

    private static int endOf(String sql, String terminator, int from) {
        int end = sql.indexOf(terminator, from);
        return end < 0 ? sql.length() : end + terminator.length();
    }

    private static void fill(StringBuilder text, int from, int to, char c) {
        for (int i = from; i < to; i++) {
            text.setCharAt(i, c);
        }
    }
}
