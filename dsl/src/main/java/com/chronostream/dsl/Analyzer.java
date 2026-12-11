package com.chronostream.dsl;

import org.antlr.v4.runtime.BaseErrorListener;
import org.antlr.v4.runtime.CharStream;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.RecognitionException;
import org.antlr.v4.runtime.Recognizer;
import org.antlr.v4.runtime.Token;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Runs the lexer, parser and semantic analyser for one source document.
 */
final class Analyzer {

    private final String source;
    private final List<Diagnostic> diagnostics = new ArrayList<>();

    Analyzer(String source) {
        this.source = source;
    }

    DslAnalysis analyze() {
        CharStream input = CharStreams.fromString(source);
        ChronoStreamLexer lexer = new ChronoStreamLexer(input);
        SyntaxErrorListener listener = new SyntaxErrorListener();
        lexer.removeErrorListeners();
        lexer.addErrorListener(listener);

        CommonTokenStream tokens = new CommonTokenStream(lexer);
        ChronoStreamParser parser = new ChronoStreamParser(tokens);
        parser.removeErrorListeners();
        parser.addErrorListener(listener);

        ChronoStreamParser.DocumentContext document;
        try {
            document = parser.document();
        } catch (RuntimeException e) {
            diagnostics.add(new Diagnostic(
                    DiagnosticSeverity.ERROR,
                    DiagnosticCodes.SYNTAX,
                    "parser failed: " + e.getMessage(),
                    SourceSpan.point(1, 1, 0)));
            return new DslAnalysis(diagnostics, Optional.empty());
        }

        if (listener.hasErrors()) {
            diagnostics.addAll(listener.diagnostics());
            return new DslAnalysis(diagnostics, Optional.empty());
        }

        if (document.pipeline().isEmpty()) {
            diagnostics.add(new Diagnostic(
                    DiagnosticSeverity.ERROR,
                    DiagnosticCodes.EMPTY_PROGRAM,
                    "expected at least one pipeline",
                    SourceSpan.point(1, 1, 0)));
            return new DslAnalysis(diagnostics, Optional.empty());
        }

        Set<String> names = new HashSet<>();
        List<Pipeline> pipelines = new ArrayList<>();
        for (ChronoStreamParser.PipelineContext pipelineContext : document.pipeline()) {
            String name = pipelineContext.name.getText();
            boolean duplicate = !names.add(name);
            if (duplicate) {
                diagnostics.add(new Diagnostic(
                        DiagnosticSeverity.ERROR,
                        DiagnosticCodes.DUPLICATE_PIPELINE,
                        "duplicate pipeline '" + name + "'",
                        SourceSpans.of(pipelineContext.name)));
            }

            PipelineBuilder builder = new PipelineBuilder(pipelineContext);
            Pipeline pipeline = builder.build();
            diagnostics.addAll(builder.diagnostics());
            if (!duplicate) {
                pipelines.add(pipeline);
            }
        }

        if (diagnostics.stream().anyMatch(Diagnostic::isError)) {
            return new DslAnalysis(diagnostics, Optional.empty());
        }
        return new DslAnalysis(diagnostics, Optional.of(new ChronoProgram(pipelines, source)));
    }

    private static final class SyntaxErrorListener extends BaseErrorListener {

        private final List<Diagnostic> diagnostics = new ArrayList<>();

        @Override
        public void syntaxError(
                Recognizer<?, ?> recognizer,
                Object offendingSymbol,
                int line,
                int charPositionInLine,
                String msg,
                RecognitionException e) {
            Token token = offendingSymbol instanceof Token symbol ? symbol
                    : (e == null ? null : e.getOffendingToken());
            SourceSpan span;
            if (token != null && token.getStartIndex() >= 0) {
                span = SourceSpans.of(token);
            } else {
                span = SourceSpan.point(
                        Math.max(line, 1),
                        Math.max(charPositionInLine + 1, 1),
                        0);
            }
            diagnostics.add(new Diagnostic(
                    DiagnosticSeverity.ERROR,
                    DiagnosticCodes.SYNTAX,
                    msg,
                    span));
        }

        boolean hasErrors() {
            return !diagnostics.isEmpty();
        }

        List<Diagnostic> diagnostics() {
            return diagnostics;
        }
    }
}
