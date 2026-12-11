package com.chronostream.dsl;

import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.TerminalNode;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Builds and type-checks one pipeline from a parser context.
 */
final class PipelineBuilder {

    private static final Set<String> SUPPORTED_SOURCES = Set.of("sensor_events");
    private static final Set<String> RESERVED_OUTPUT_NAMES = Set.of("device_id", "timestamp");
    private static final int MAX_DESCRIPTION_LENGTH = 280;
    private static final int MAX_SINK_PATH_LENGTH = 4_096;

    private final ChronoStreamParser.PipelineContext context;
    private final List<Diagnostic> diagnostics = new ArrayList<>();
    private final Map<String, ValueType> outputTypes = new LinkedHashMap<>();
    private final Set<String> groupNames = new LinkedHashSet<>();
    private final Set<String> aliasNames = new LinkedHashSet<>();

    PipelineBuilder(ChronoStreamParser.PipelineContext context) {
        this.context = context;
    }

    List<Diagnostic> diagnostics() {
        return List.copyOf(diagnostics);
    }

    Pipeline build() {
        SourceSpan pipelineSpan = SourceSpans.of(context);
        String name = context.name.getText();
        SourceDecl source = buildSource();
        Optional<String> description = buildDescription();

        Expression filter = context.filterDecl() == null
                ? null
                : buildExpression(context.filterDecl().expression(), Scope.EVENT);
        if (filter != null && filter.type() != ValueType.BOOLEAN) {
            error(DiagnosticCodes.TYPE_MISMATCH,
                    "filter must evaluate to boolean, got " + filter.type(),
                    filter.span());
        }

        List<Expression.Field> groupBy = buildGroupBy();
        WindowSpec window = buildWindow();
        List<Aggregation> aggregations = buildAggregations();
        boolean aggregated = !aggregations.isEmpty();

        if (context.groupDecl() != null && !aggregated) {
            error(DiagnosticCodes.GROUP_WITHOUT_AGGREGATE,
                    "group by requires at least one aggregation",
                    SourceSpans.of(context.groupDecl()));
        }
        if (context.windowDecl() != null && !aggregated) {
            error(DiagnosticCodes.WINDOW_WITHOUT_AGGREGATE,
                    "window requires at least one aggregation",
                    SourceSpans.of(context.windowDecl()));
        }
        if (aggregated && context.windowDecl() == null) {
            error(DiagnosticCodes.AGGREGATE_WITHOUT_WINDOW,
                    "aggregation requires a window",
                    SourceSpans.of(context.aggregateDecl()));
        }

        Expression emitCondition = null;
        if (context.emitDecl() != null) {
            Scope emitScope = aggregated ? Scope.OUTPUT : Scope.EVENT;
            emitCondition = buildExpression(context.emitDecl().expression(), emitScope);
            if (emitCondition.type() != ValueType.BOOLEAN) {
                error(DiagnosticCodes.TYPE_MISMATCH,
                        "emit where must evaluate to boolean, got " + emitCondition.type(),
                        emitCondition.span());
            }
        }

        SinkSpec sink = buildSink();
        return new Pipeline(
                name,
                pipelineSpan,
                source,
                description,
                Optional.ofNullable(filter),
                groupBy,
                Optional.ofNullable(window),
                aggregations,
                Optional.ofNullable(emitCondition),
                sink);
    }

    private SourceDecl buildSource() {
        ChronoStreamParser.SourceDeclContext declaration = context.sourceDecl();
        Token token = declaration.sourceName;
        String name = token.getText();
        if (!SUPPORTED_SOURCES.contains(name)) {
            error(DiagnosticCodes.UNKNOWN_SOURCE,
                    "unknown source '" + name + "'; supported sources: " + SUPPORTED_SOURCES,
                    SourceSpans.of(token));
        }
        return new SourceDecl(name, SourceSpans.of(declaration));
    }

    private Optional<String> buildDescription() {
        ChronoStreamParser.DescriptionDeclContext declaration = context.descriptionDecl();
        if (declaration == null) {
            return Optional.empty();
        }
        Token token = declaration.description;
        StringLiterals.Decoded decoded = StringLiterals.decode(token);
        if (decoded.error() != null) {
            error(DiagnosticCodes.INVALID_ESCAPE, decoded.error(), SourceSpans.of(token));
        }
        String value = decoded.value();
        if (value.isBlank()) {
            warning(DiagnosticCodes.EMPTY_DESCRIPTION,
                    "description is blank",
                    SourceSpans.of(token));
        }
        if (value.length() > MAX_DESCRIPTION_LENGTH) {
            warning(DiagnosticCodes.DESCRIPTION_TOO_LONG,
                    "description is longer than " + MAX_DESCRIPTION_LENGTH + " characters",
                    SourceSpans.of(token));
        }
        return Optional.of(value);
    }

    private List<Expression.Field> buildGroupBy() {
        ChronoStreamParser.GroupDeclContext declaration = context.groupDecl();
        if (declaration == null) {
            return List.of();
        }
        List<Expression.Field> fields = new ArrayList<>();
        for (ChronoStreamParser.FieldContext fieldContext : declaration.field()) {
            String name = fieldContext.IDENT().getText();
            SourceSpan span = SourceSpans.of(fieldContext);
            ValueType type = fieldType(name);
            if (!groupNames.add(name)) {
                error(DiagnosticCodes.DUPLICATE_GROUP_FIELD,
                        "group field '" + name + "' is listed more than once",
                        span);
            } else {
                outputTypes.put(name, type);
            }
            fields.add(new Expression.Field(name, type, span));
        }
        return List.copyOf(fields);
    }

    private WindowSpec buildWindow() {
        ChronoStreamParser.WindowDeclContext declaration = context.windowDecl();
        if (declaration == null) {
            return null;
        }
        ChronoStreamParser.WindowSpecContext specification = declaration.windowSpec();
        SourceSpan span = SourceSpans.of(specification);
        if (specification.TUMBLING() != null) {
            DurationParser.Parsed parsed = parseDuration(specification.tumbling);
            return new WindowSpec.Tumbling(parsed.millis(), span);
        }

        DurationParser.Parsed size = parseDuration(specification.sliding);
        DurationParser.Parsed slide = parseDuration(specification.slide);
        if (size.ok() && slide.ok()) {
            if (slide.millis() > size.millis()) {
                error(DiagnosticCodes.SLIDE_EXCEEDS_WINDOW,
                        "slide " + slide.millis() + "ms must not exceed window size "
                                + size.millis() + "ms",
                        span);
            } else if (slide.millis() == size.millis()) {
                warning(DiagnosticCodes.SLIDE_EQUALS_WINDOW,
                        "sliding window with slide equal to size behaves like a tumbling window",
                        span);
            }
        }
        return new WindowSpec.Sliding(size.millis(), slide.millis(), span);
    }

    private DurationParser.Parsed parseDuration(ChronoStreamParser.SpanDurationContext context) {
        Token token = context.getStart();
        DurationParser.Parsed parsed = DurationParser.parse(token.getText());
        if (!parsed.ok()) {
            error(parsed.code(), parsed.error(), SourceSpans.of(context));
        }
        return parsed;
    }

    private List<Aggregation> buildAggregations() {
        ChronoStreamParser.AggregateDeclContext declaration = context.aggregateDecl();
        if (declaration == null) {
            return List.of();
        }
        List<Aggregation> aggregations = new ArrayList<>();
        for (ChronoStreamParser.AggregationContext aggregationContext : declaration.aggregation()) {
            String alias = aggregationContext.alias.getText();
            SourceSpan span = SourceSpans.of(aggregationContext);
            AggregateFunction function = AggregateFunction.fromKeyword(
                    aggregationContext.function.getText());
            Optional<Expression> argument = aggregationContext.argument == null
                    ? Optional.empty()
                    : Optional.of(buildExpression(aggregationContext.argument, Scope.EVENT));

            int arity = argument.isPresent() ? 1 : 0;
            if (!function.supportsArity(arity)) {
                String expected = function.minArity() == function.maxArity()
                        ? Integer.toString(function.minArity())
                        : function.minArity() + ".." + function.maxArity();
                error(DiagnosticCodes.INVALID_ARGUMENT_COUNT,
                        function.keyword() + " expects " + expected + " argument(s), got " + arity,
                        span);
            } else if (argument.isPresent()
                    && function.requiresNumericArgument()
                    && argument.get().type() != ValueType.NUMBER) {
                error(DiagnosticCodes.TYPE_MISMATCH,
                        function.keyword() + " requires a numeric argument, got "
                                + argument.get().type(),
                        argument.get().span());
            }

            if (RESERVED_OUTPUT_NAMES.contains(alias)) {
                error(DiagnosticCodes.RESERVED_ALIAS,
                        "aggregate alias '" + alias + "' is reserved",
                        SourceSpans.of(aggregationContext.alias));
            } else if (groupNames.contains(alias)) {
                error(DiagnosticCodes.ALIAS_CONFLICTS_WITH_GROUP,
                        "aggregate alias '" + alias + "' conflicts with a group field",
                        SourceSpans.of(aggregationContext.alias));
            } else if (!aliasNames.add(alias)) {
                error(DiagnosticCodes.DUPLICATE_ALIAS,
                        "aggregate alias '" + alias + "' is already used",
                        SourceSpans.of(aggregationContext.alias));
            } else {
                outputTypes.putIfAbsent(alias, ValueType.NUMBER);
            }

            aggregations.add(new Aggregation(
                    alias,
                    function,
                    argument,
                    ValueType.NUMBER,
                    span));
        }
        return List.copyOf(aggregations);
    }

    private SinkSpec buildSink() {
        ChronoStreamParser.SinkSpecContext specification = context.sinkDecl().sinkSpec();
        SourceSpan span = SourceSpans.of(specification);
        if (specification.LOG() != null) {
            return new SinkSpec.Log(span);
        }
        if (specification.STDOUT() != null) {
            return new SinkSpec.Stdout(span);
        }

        Token token = specification.path;
        StringLiterals.Decoded decoded = StringLiterals.decode(token);
        if (decoded.error() != null) {
            error(DiagnosticCodes.INVALID_ESCAPE, decoded.error(), SourceSpans.of(token));
        }
        String path = decoded.value();
        if (path.isBlank()) {
            error(DiagnosticCodes.EMPTY_SINK_PATH,
                    "file sink path must not be blank",
                    SourceSpans.of(token));
            path = "<invalid>";
        }
        if (path.length() > MAX_SINK_PATH_LENGTH) {
            error(DiagnosticCodes.SINK_PATH_TOO_LONG,
                    "file sink path exceeds " + MAX_SINK_PATH_LENGTH + " characters",
                    SourceSpans.of(token));
        }
        return new SinkSpec.File(path, span);
    }

    private Expression buildExpression(ChronoStreamParser.ExpressionContext context, Scope scope) {
        return buildOr(context.orExpression(), scope);
    }

    private Expression buildOr(ChronoStreamParser.OrExpressionContext context, Scope scope) {
        Expression left = buildAnd(context.andExpression(0), scope);
        for (int i = 1; i < context.andExpression().size(); i++) {
            Expression right = buildAnd(context.andExpression(i), scope);
            left = logical(BinaryOperator.OR, left, right);
        }
        return left;
    }

    private Expression buildAnd(ChronoStreamParser.AndExpressionContext context, Scope scope) {
        Expression left = buildNot(context.notExpression(0), scope);
        for (int i = 1; i < context.notExpression().size(); i++) {
            Expression right = buildNot(context.notExpression(i), scope);
            left = logical(BinaryOperator.AND, left, right);
        }
        return left;
    }

    private Expression buildNot(ChronoStreamParser.NotExpressionContext context, Scope scope) {
        if (context.NOT() != null) {
            Expression operand = buildNot(context.notExpression(), scope);
            if (operand.type() != ValueType.BOOLEAN) {
                error(DiagnosticCodes.TYPE_MISMATCH,
                        "not requires a boolean operand, got " + operand.type(),
                        operand.span());
            }
            return new Expression.Unary(
                    UnaryOperator.NOT,
                    operand,
                    ValueType.BOOLEAN,
                    combine(SourceSpans.of(context.NOT().getSymbol()), operand.span()));
        }
        return buildComparison(context.comparison(), scope);
    }

    private Expression buildComparison(ChronoStreamParser.ComparisonContext context, Scope scope) {
        Expression left = buildAdditive(context.additive(0), scope);
        if (context.additive().size() == 1) {
            return left;
        }
        Expression right = buildAdditive(context.additive(1), scope);
        BinaryOperator operator = comparisonOperator(context);
        if (operator == BinaryOperator.EQ || operator == BinaryOperator.NE) {
            if (left.type() != right.type()) {
                error(DiagnosticCodes.TYPE_MISMATCH,
                        operator.symbol() + " requires operands of the same type, got "
                                + left.type() + " and " + right.type(),
                        combine(left.span(), right.span()));
            }
        } else {
            requireNumeric(left, operator);
            requireNumeric(right, operator);
        }
        return new Expression.Binary(
                operator,
                left,
                right,
                ValueType.BOOLEAN,
                combine(left.span(), right.span()));
    }

    private Expression buildAdditive(ChronoStreamParser.AdditiveContext context, Scope scope) {
        List<ChronoStreamParser.MultiplicativeContext> operands = context.multiplicative();
        Expression left = buildMultiplicative(operands.get(0), scope);
        int operandIndex = 1;
        for (int i = 0; i < context.getChildCount(); i++) {
            ParseTree child = context.getChild(i);
            if (!(child instanceof TerminalNode terminal)) {
                continue;
            }
            int type = terminal.getSymbol().getType();
            if (type == ChronoStreamParser.PLUS || type == ChronoStreamParser.MINUS) {
                Expression right = buildMultiplicative(operands.get(operandIndex++), scope);
                BinaryOperator operator = type == ChronoStreamParser.PLUS
                        ? BinaryOperator.ADD
                        : BinaryOperator.SUBTRACT;
                left = arithmetic(operator, left, right);
            }
        }
        return left;
    }

    private Expression buildMultiplicative(
            ChronoStreamParser.MultiplicativeContext context,
            Scope scope) {
        List<ChronoStreamParser.UnaryContext> operands = context.unary();
        Expression left = buildUnary(operands.get(0), scope);
        int operandIndex = 1;
        for (int i = 0; i < context.getChildCount(); i++) {
            ParseTree child = context.getChild(i);
            if (!(child instanceof TerminalNode terminal)) {
                continue;
            }
            int type = terminal.getSymbol().getType();
            BinaryOperator operator = switch (type) {
                case ChronoStreamParser.STAR -> BinaryOperator.MULTIPLY;
                case ChronoStreamParser.SLASH -> BinaryOperator.DIVIDE;
                case ChronoStreamParser.PERCENT -> BinaryOperator.MODULO;
                default -> null;
            };
            if (operator != null) {
                Expression right = buildUnary(operands.get(operandIndex++), scope);
                left = arithmetic(operator, left, right);
            }
        }
        return left;
    }

    private Expression buildUnary(ChronoStreamParser.UnaryContext context, Scope scope) {
        if (context.MINUS() != null) {
            Expression operand = buildUnary(context.unary(), scope);
            if (operand.type() != ValueType.NUMBER) {
                error(DiagnosticCodes.TYPE_MISMATCH,
                        "unary - requires a numeric operand, got " + operand.type(),
                        operand.span());
            }
            return new Expression.Unary(
                    UnaryOperator.NEGATE,
                    operand,
                    ValueType.NUMBER,
                    combine(SourceSpans.of(context.MINUS().getSymbol()), operand.span()));
        }
        return buildPrimary(context.primary(), scope);
    }

    private Expression buildPrimary(ChronoStreamParser.PrimaryContext context, Scope scope) {
        if (context.LPAREN() != null) {
            return buildExpression(context.expression(), scope);
        }
        if (context.NUMBER() != null) {
            return numberLiteral(context.NUMBER().getSymbol());
        }
        if (context.STRING() != null) {
            return stringLiteral(context.STRING().getSymbol());
        }
        if (context.TRUE() != null) {
            return new Expression.BooleanLiteral(true, SourceSpans.of(context.TRUE().getSymbol()));
        }
        if (context.FALSE() != null) {
            return new Expression.BooleanLiteral(false, SourceSpans.of(context.FALSE().getSymbol()));
        }
        if (context.functionCall() != null) {
            return buildFunction(context.functionCall(), scope);
        }
        if (context.field() != null) {
            return buildField(context.field(), scope);
        }
        error(DiagnosticCodes.TYPE_MISMATCH, "unexpected expression", SourceSpans.of(context));
        return new Expression.NumberLiteral(0, SourceSpans.of(context));
    }

    private Expression buildFunction(ChronoStreamParser.FunctionCallContext context, Scope scope) {
        ScalarFunction function = ScalarFunction.fromKeyword(context.function.getText());
        SourceSpan span = SourceSpans.of(context);
        List<Expression> arguments = new ArrayList<>();
        for (ChronoStreamParser.ExpressionContext argumentContext : context.expression()) {
            arguments.add(buildExpression(argumentContext, scope));
        }
        if (!function.supportsArity(arguments.size())) {
            String expected = function.minArity() == function.maxArity()
                    ? Integer.toString(function.minArity())
                    : function.minArity() + ".." + function.maxArity();
            error(DiagnosticCodes.INVALID_ARGUMENT_COUNT,
                    function.keyword() + " expects " + expected + " argument(s), got "
                            + arguments.size(),
                    span);
        }
        for (Expression argument : arguments) {
            if (argument.type() != ValueType.NUMBER) {
                error(DiagnosticCodes.TYPE_MISMATCH,
                        function.keyword() + " requires numeric arguments, got "
                                + argument.type(),
                        argument.span());
            }
        }
        return new Expression.FunctionCall(function, arguments, ValueType.NUMBER, span);
    }

    private Expression buildField(ChronoStreamParser.FieldContext context, Scope scope) {
        String name = context.IDENT().getText();
        SourceSpan span = SourceSpans.of(context);
        if (scope == Scope.OUTPUT) {
            ValueType type = outputTypes.get(name);
            if (type == null) {
                String expected = outputTypes.isEmpty()
                        ? "no output fields are defined"
                        : "expected one of " + outputTypes.keySet();
                error(DiagnosticCodes.UNKNOWN_OUTPUT_FIELD,
                        "unknown output field '" + name + "'; " + expected,
                        span);
                type = ValueType.NUMBER;
            }
            return new Expression.Field(name, type, span);
        }
        return new Expression.Field(name, fieldType(name), span);
    }

    private Expression numberLiteral(Token token) {
        SourceSpan span = SourceSpans.of(token);
        try {
            double value = Double.parseDouble(token.getText());
            if (!Double.isFinite(value)) {
                throw new NumberFormatException("non-finite");
            }
            return new Expression.NumberLiteral(value, span);
        } catch (NumberFormatException e) {
            error(DiagnosticCodes.INVALID_NUMBER,
                    "numeric literal is not finite: " + token.getText(),
                    span);
            return new Expression.NumberLiteral(0, span);
        }
    }

    private Expression stringLiteral(Token token) {
        SourceSpan span = SourceSpans.of(token);
        StringLiterals.Decoded decoded = StringLiterals.decode(token);
        if (decoded.error() != null) {
            error(DiagnosticCodes.INVALID_ESCAPE, decoded.error(), span);
        }
        return new Expression.StringLiteral(decoded.value(), span);
    }

    private Expression logical(BinaryOperator operator, Expression left, Expression right) {
        requireBoolean(left, operator);
        requireBoolean(right, operator);
        return new Expression.Binary(
                operator,
                left,
                right,
                ValueType.BOOLEAN,
                combine(left.span(), right.span()));
    }

    private Expression arithmetic(BinaryOperator operator, Expression left, Expression right) {
        requireNumeric(left, operator);
        requireNumeric(right, operator);
        return new Expression.Binary(
                operator,
                left,
                right,
                ValueType.NUMBER,
                combine(left.span(), right.span()));
    }

    private void requireBoolean(Expression expression, BinaryOperator operator) {
        if (expression.type() != ValueType.BOOLEAN) {
            error(DiagnosticCodes.TYPE_MISMATCH,
                    operator.symbol() + " requires boolean operands, got " + expression.type(),
                    expression.span());
        }
    }

    private void requireNumeric(Expression expression, BinaryOperator operator) {
        if (expression.type() != ValueType.NUMBER) {
            error(DiagnosticCodes.TYPE_MISMATCH,
                    operator.symbol() + " requires numeric operands, got " + expression.type(),
                    expression.span());
        }
    }

    private BinaryOperator comparisonOperator(ChronoStreamParser.ComparisonContext context) {
        if (context.EQ() != null) {
            return BinaryOperator.EQ;
        }
        if (context.NE() != null) {
            return BinaryOperator.NE;
        }
        if (context.LT() != null) {
            return BinaryOperator.LT;
        }
        if (context.LE() != null) {
            return BinaryOperator.LE;
        }
        if (context.GT() != null) {
            return BinaryOperator.GT;
        }
        if (context.GE() != null) {
            return BinaryOperator.GE;
        }
        throw new IllegalStateException("comparison operator is missing");
    }

    private static SourceSpan combine(SourceSpan left, SourceSpan right) {
        return new SourceSpan(left.start(), right.end());
    }

    private static ValueType fieldType(String name) {
        return switch (name) {
            case "device_id" -> ValueType.STRING;
            case "timestamp" -> ValueType.NUMBER;
            default -> ValueType.NUMBER;
        };
    }

    private void error(String code, String message, SourceSpan span) {
        diagnostics.add(new Diagnostic(DiagnosticSeverity.ERROR, code, message, span));
    }

    private void warning(String code, String message, SourceSpan span) {
        diagnostics.add(new Diagnostic(DiagnosticSeverity.WARNING, code, message, span));
    }

    private enum Scope {
        EVENT,
        OUTPUT
    }
}
