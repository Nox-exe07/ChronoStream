package com.chronostream.dsl;

import org.antlr.v4.runtime.Token;

import java.util.Objects;

/**
 * Decodes double-quoted DSL string literals.
 */
final class StringLiterals {

    private StringLiterals() {
    }

    record Decoded(String value, String error) {
    }

    static Decoded decode(Token token) {
        Objects.requireNonNull(token, "token must not be null");
        return decode(token.getText());
    }

    static Decoded decode(String text) {
        if (text == null || text.length() < 2 || text.charAt(0) != '"'
                || text.charAt(text.length() - 1) != '"') {
            return new Decoded("", "string literal must be double quoted");
        }

        StringBuilder value = new StringBuilder(text.length() - 2);
        int last = text.length() - 1;
        for (int i = 1; i < last; i++) {
            char current = text.charAt(i);
            if (current != '\\') {
                value.append(current);
                continue;
            }
            if (i + 1 >= last) {
                return new Decoded(value.toString(), "unterminated escape sequence");
            }
            char escaped = text.charAt(++i);
            switch (escaped) {
                case '\\' -> value.append('\\');
                case '"' -> value.append('"');
                case '/' -> value.append('/');
                case 'b', 'B' -> value.append('\b');
                case 'f', 'F' -> value.append('\f');
                case 'n', 'N' -> value.append('\n');
                case 'r', 'R' -> value.append('\r');
                case 't', 'T' -> value.append('\t');
                case 'u', 'U' -> {
                    if (i + 4 > last - 1) {
                        return new Decoded(value.toString(), "unicode escape needs four hex digits");
                    }
                    int codePoint = 0;
                    for (int j = 1; j <= 4; j++) {
                        int digit = Character.digit(text.charAt(i + j), 16);
                        if (digit < 0) {
                            return new Decoded(value.toString(),
                                    "invalid unicode escape '\\" + text.substring(i, i + 5) + "'");
                        }
                        codePoint = (codePoint << 4) | digit;
                    }
                    value.append((char) codePoint);
                    i += 4;
                }
                default -> {
                    return new Decoded(value.toString(), "unsupported escape '\\" + escaped + "'");
                }
            }
        }
        return new Decoded(value.toString(), null);
    }
}
