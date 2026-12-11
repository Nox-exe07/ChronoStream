package com.chronostream.dsl;

import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.Token;

import java.util.Objects;

/**
 * Converts ANTLR tokens and rule contexts into half-open source spans.
 */
final class SourceSpans {

    private SourceSpans() {
    }

    static SourceSpan of(ParserRuleContext context) {
        Objects.requireNonNull(context, "context must not be null");
        Token start = context.getStart();
        Token stop = context.getStop();
        if (start == null) {
            return SourceSpan.point(1, 1, 0);
        }
        if (stop == null) {
            return of(start);
        }
        return of(start, stop);
    }

    static SourceSpan of(Token token) {
        return of(token, token);
    }

    static SourceSpan of(Token start, Token stop) {
        Objects.requireNonNull(start, "start must not be null");
        Objects.requireNonNull(stop, "stop must not be null");

        int startLine = Math.max(start.getLine(), 1);
        int startColumn = Math.max(start.getCharPositionInLine() + 1, 1);
        int startOffset = Math.max(start.getStartIndex(), 0);
        SourcePosition startPosition = new SourcePosition(startLine, startColumn, startOffset);

        if (stop.getType() == Token.EOF) {
            return new SourceSpan(startPosition, startPosition);
        }

        int stopIndex = stop.getStopIndex();
        int endOffset = stopIndex >= 0 ? stopIndex + 1 : startOffset;
        int endLine = Math.max(stop.getLine(), 1);
        int endColumn = Math.max(stop.getCharPositionInLine() + 1, 1);
        String text = stop.getText();
        if (text != null && stopIndex >= 0) {
            endColumn += text.length();
        }
        SourcePosition endPosition = new SourcePosition(endLine, endColumn, Math.max(endOffset, startOffset));
        return new SourceSpan(startPosition, endPosition);
    }
}
