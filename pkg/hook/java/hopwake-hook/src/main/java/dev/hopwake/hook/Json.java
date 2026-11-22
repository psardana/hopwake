package dev.hopwake.hook;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Just enough JSON for the hook: writing strings, reading the alias and capture lists, and reading
 * and writing payload samples.
 */
final class Json {
    /** Deeper documents are refused, as Go's encoding/json refuses them. */
    static final int MAX_DEPTH = 10_000;

    private Json() {
    }

    /** A JSON number, kept as its text so it is written back exactly as it came. */
    record Num(String text) {
    }

    static void string(StringBuilder b, String s) {
        b.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"': b.append("\\\""); break;
                case '\\': b.append("\\\\"); break;
                case '\n': b.append("\\n"); break;
                case '\r': b.append("\\r"); break;
                case '\t': b.append("\\t"); break;
                default:
                    if (c < 0x20) {
                        b.append(String.format("\\u%04x", (int) c));
                    } else {
                        b.append(c);
                    }
            }
        }
        b.append('"');
    }

    /**
     * Parses one JSON document strictly (RFC 8259): objects become ordered maps (a repeated key
     * keeps its latest reading), arrays lists, numbers {@link Num}, null null.
     *
     * @throws IllegalArgumentException when the text is not JSON
     */
    static Object parse(String s) {
        Reader r = new Reader(s);
        r.ws();
        Object v = r.value(0);
        r.ws();
        if (r.pos != s.length()) {
            throw new IllegalArgumentException("data after the JSON value at " + r.pos);
        }
        return v;
    }

    /**
     * Writes a parsed value as compact JSON. Strings are escaped as Go's encoding/json escapes them
     * (including {@code <}, {@code >}, {@code &}, U+2028 and U+2029), so a payload has the same size
     * in every hook that follows the Go one.
     */
    static String compact(Object v) {
        StringBuilder b = new StringBuilder();
        write(b, v);
        return b.toString();
    }

    @SuppressWarnings("unchecked")
    private static void write(StringBuilder b, Object v) {
        if (v == null) {
            b.append("null");
        } else if (v instanceof Map) {
            b.append('{');
            boolean first = true;
            for (Map.Entry<String, Object> e : ((Map<String, Object>) v).entrySet()) {
                if (!first) {
                    b.append(',');
                }
                first = false;
                goString(b, e.getKey());
                b.append(':');
                write(b, e.getValue());
            }
            b.append('}');
        } else if (v instanceof List) {
            b.append('[');
            boolean first = true;
            for (Object e : (List<Object>) v) {
                if (!first) {
                    b.append(',');
                }
                first = false;
                write(b, e);
            }
            b.append(']');
        } else if (v instanceof String) {
            goString(b, (String) v);
        } else if (v instanceof Num) {
            b.append(((Num) v).text());
        } else if (v instanceof Boolean) {
            b.append(((Boolean) v) ? "true" : "false");
        } else {
            throw new IllegalArgumentException("not a JSON value: " + v.getClass());
        }
    }

    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private static void goString(StringBuilder b, String s) {
        b.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"': b.append("\\\""); break;
                case '\\': b.append("\\\\"); break;
                case '\n': b.append("\\n"); break;
                case '\r': b.append("\\r"); break;
                case '\t': b.append("\\t"); break;
                default:
                    if (c < 0x20 || c == '<' || c == '>' || c == '&' || c == ' ' || c == ' ') {
                        b.append("\\u").append(HEX[c >> 12 & 0xF]).append(HEX[c >> 8 & 0xF]).append(HEX[c >> 4 & 0xF]).append(HEX[c & 0xF]);
                    } else {
                        b.append(c);
                    }
            }
        }
        b.append('"');
    }

    /** Reads an array of objects whose values are strings; other values are skipped. */
    static List<Map<String, String>> objects(String s) {
        Reader r = new Reader(s);
        List<Map<String, String>> out = new ArrayList<>();
        r.skip();
        r.expect('[');
        r.skip();
        if (r.peek() == ']') {
            return out;
        }
        while (true) {
            r.skip();
            r.expect('{');
            Map<String, String> m = new HashMap<>();
            r.skip();
            if (r.peek() != '}') {
                while (true) {
                    r.skip();
                    String k = r.string();
                    r.skip();
                    r.expect(':');
                    r.skip();
                    if (r.peek() == '"') {
                        m.put(k, r.string());
                    } else {
                        r.scalar();
                    }
                    r.skip();
                    if (r.peek() == ',') {
                        r.pos++;
                        continue;
                    }
                    break;
                }
            }
            r.skip();
            r.expect('}');
            out.add(m);
            r.skip();
            if (r.peek() == ',') {
                r.pos++;
                continue;
            }
            r.expect(']');
            return out;
        }
    }

    private static final class Reader {
        final String s;
        int pos;

        Reader(String s) {
            this.s = s;
        }

        char peek() {
            if (pos >= s.length()) {
                throw new IllegalArgumentException("unexpected end of JSON");
            }
            return s.charAt(pos);
        }

        void skip() {
            while (pos < s.length() && Character.isWhitespace(s.charAt(pos))) {
                pos++;
            }
        }

        /** JSON's own whitespace, and nothing else. */
        void ws() {
            while (pos < s.length()) {
                char c = s.charAt(pos);
                if (c != ' ' && c != '\t' && c != '\n' && c != '\r') {
                    return;
                }
                pos++;
            }
        }

        void expect(char c) {
            if (peek() != c) {
                throw new IllegalArgumentException("expected '" + c + "' at " + pos);
            }
            pos++;
        }

        void scalar() {
            while (pos < s.length() && ",}] \n\r\t".indexOf(s.charAt(pos)) < 0) {
                pos++;
            }
        }

        Object value(int depth) {
            if (depth > MAX_DEPTH) {
                throw new IllegalArgumentException("JSON nested too deeply");
            }
            char c = peek();
            switch (c) {
                case '{': {
                    pos++;
                    Map<String, Object> m = new LinkedHashMap<>();
                    ws();
                    if (peek() == '}') {
                        pos++;
                        return m;
                    }
                    while (true) {
                        ws();
                        String k = strictString();
                        ws();
                        expect(':');
                        ws();
                        m.put(k, value(depth + 1));
                        ws();
                        char d = peek();
                        pos++;
                        if (d == '}') {
                            return m;
                        }
                        if (d != ',') {
                            throw new IllegalArgumentException("expected ',' or '}' at " + (pos - 1));
                        }
                    }
                }
                case '[': {
                    pos++;
                    List<Object> l = new ArrayList<>();
                    ws();
                    if (peek() == ']') {
                        pos++;
                        return l;
                    }
                    while (true) {
                        ws();
                        l.add(value(depth + 1));
                        ws();
                        char d = peek();
                        pos++;
                        if (d == ']') {
                            return l;
                        }
                        if (d != ',') {
                            throw new IllegalArgumentException("expected ',' or ']' at " + (pos - 1));
                        }
                    }
                }
                case '"':
                    return strictString();
                case 't':
                    literal("true");
                    return Boolean.TRUE;
                case 'f':
                    literal("false");
                    return Boolean.FALSE;
                case 'n':
                    literal("null");
                    return null;
                default:
                    return number();
            }
        }

        void literal(String word) {
            if (!s.startsWith(word, pos)) {
                throw new IllegalArgumentException("unexpected text at " + pos);
            }
            pos += word.length();
        }

        Num number() {
            int start = pos;
            if (pos < s.length() && s.charAt(pos) == '-') {
                pos++;
            }
            if (pos < s.length() && s.charAt(pos) == '0') {
                pos++;
            } else if (digits() == 0) {
                throw new IllegalArgumentException("unexpected text at " + start);
            }
            if (pos < s.length() && s.charAt(pos) == '.') {
                pos++;
                if (digits() == 0) {
                    throw new IllegalArgumentException("bad number at " + start);
                }
            }
            if (pos < s.length() && (s.charAt(pos) == 'e' || s.charAt(pos) == 'E')) {
                pos++;
                if (pos < s.length() && (s.charAt(pos) == '+' || s.charAt(pos) == '-')) {
                    pos++;
                }
                if (digits() == 0) {
                    throw new IllegalArgumentException("bad number at " + start);
                }
            }
            return new Num(s.substring(start, pos));
        }

        int digits() {
            int n = 0;
            while (pos < s.length() && s.charAt(pos) >= '0' && s.charAt(pos) <= '9') {
                pos++;
                n++;
            }
            return n;
        }

        /** A string as RFC 8259 has it; a lone surrogate becomes U+FFFD, as in Go. */
        String strictString() {
            expect('"');
            StringBuilder b = new StringBuilder();
            while (true) {
                char c = peek();
                pos++;
                if (c == '"') {
                    break;
                }
                if (c < 0x20) {
                    throw new IllegalArgumentException("control character in string at " + (pos - 1));
                }
                if (c != '\\') {
                    b.append(c);
                    continue;
                }
                char e = peek();
                pos++;
                switch (e) {
                    case '"': b.append('"'); break;
                    case '\\': b.append('\\'); break;
                    case '/': b.append('/'); break;
                    case 'b': b.append('\b'); break;
                    case 'f': b.append('\f'); break;
                    case 'n': b.append('\n'); break;
                    case 'r': b.append('\r'); break;
                    case 't': b.append('\t'); break;
                    case 'u': {
                        if (pos + 4 > s.length()) {
                            throw new IllegalArgumentException("unexpected end of JSON");
                        }
                        int u = 0;
                        for (int i = 0; i < 4; i++) {
                            int d = hex(s.charAt(pos + i));
                            if (d < 0) {
                                throw new IllegalArgumentException("bad \\u escape at " + pos);
                            }
                            u = u << 4 | d;
                        }
                        pos += 4;
                        b.append((char) u);
                        break;
                    }
                    default:
                        throw new IllegalArgumentException("bad escape at " + (pos - 1));
                }
            }
            return wellFormed(b);
        }

        private static int hex(char c) {
            if (c >= '0' && c <= '9') {
                return c - '0';
            }
            if (c >= 'a' && c <= 'f') {
                return c - 'a' + 10;
            }
            if (c >= 'A' && c <= 'F') {
                return c - 'A' + 10;
            }
            return -1;
        }

        private static String wellFormed(StringBuilder b) {
            for (int i = 0; i < b.length(); i++) {
                char c = b.charAt(i);
                if (Character.isHighSurrogate(c) && i + 1 < b.length() && Character.isLowSurrogate(b.charAt(i + 1))) {
                    i++;
                } else if (Character.isSurrogate(c)) {
                    b.setCharAt(i, '�');
                }
            }
            return b.toString();
        }

        String string() {
            expect('"');
            StringBuilder b = new StringBuilder();
            while (true) {
                char c = peek();
                pos++;
                if (c == '"') {
                    return b.toString();
                }
                if (c != '\\') {
                    b.append(c);
                    continue;
                }
                char e = peek();
                pos++;
                switch (e) {
                    case 'n': b.append('\n'); break;
                    case 'r': b.append('\r'); break;
                    case 't': b.append('\t'); break;
                    case 'b': b.append('\b'); break;
                    case 'f': b.append('\f'); break;
                    case 'u':
                        b.append((char) Integer.parseInt(s.substring(pos, pos + 4), 16));
                        pos += 4;
                        break;
                    default: b.append(e);
                }
            }
        }
    }
}
