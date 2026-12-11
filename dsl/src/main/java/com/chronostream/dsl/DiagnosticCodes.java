package com.chronostream.dsl;

/**
 * Stable diagnostic codes emitted by the ChronoStream compiler.
 */
public final class DiagnosticCodes {

    /** Lexer or parser failure. */
    public static final String SYNTAX = "SYNTAX";
    /** The document does not declare any pipeline. */
    public static final String EMPTY_PROGRAM = "EMPTY_PROGRAM";
    /** Two pipelines use the same name. */
    public static final String DUPLICATE_PIPELINE = "DUPLICATE_PIPELINE";
    /** The pipeline references a source that is not built in. */
    public static final String UNKNOWN_SOURCE = "UNKNOWN_SOURCE";
    /** The description is present but blank. */
    public static final String EMPTY_DESCRIPTION = "EMPTY_DESCRIPTION";
    /** The description is longer than the UI-friendly limit. */
    public static final String DESCRIPTION_TOO_LONG = "DESCRIPTION_TOO_LONG";
    /** A group clause is present without an aggregation. */
    public static final String GROUP_WITHOUT_AGGREGATE = "GROUP_WITHOUT_AGGREGATE";
    /** A window clause is present without an aggregation. */
    public static final String WINDOW_WITHOUT_AGGREGATE = "WINDOW_WITHOUT_AGGREGATE";
    /** An aggregation is present without a window. */
    public static final String AGGREGATE_WITHOUT_WINDOW = "AGGREGATE_WITHOUT_WINDOW";
    /** A duration is zero or negative. */
    public static final String NON_POSITIVE_DURATION = "NON_POSITIVE_DURATION";
    /** A duration overflows a 64-bit millisecond value. */
    public static final String DURATION_OVERFLOW = "DURATION_OVERFLOW";
    /** A sliding window advances farther than its size. */
    public static final String SLIDE_EXCEEDS_WINDOW = "SLIDE_EXCEEDS_WINDOW";
    /** A sliding window advances exactly its size. */
    public static final String SLIDE_EQUALS_WINDOW = "SLIDE_EQUALS_WINDOW";
    /** A group field is listed more than once. */
    public static final String DUPLICATE_GROUP_FIELD = "DUPLICATE_GROUP_FIELD";
    /** Two aggregations use the same output name. */
    public static final String DUPLICATE_ALIAS = "DUPLICATE_ALIAS";
    /** An output name collides with a reserved event field. */
    public static final String RESERVED_ALIAS = "RESERVED_ALIAS";
    /** An output name collides with a group field. */
    public static final String ALIAS_CONFLICTS_WITH_GROUP = "ALIAS_CONFLICTS_WITH_GROUP";
    /** An emit expression references a field that is not produced. */
    public static final String UNKNOWN_OUTPUT_FIELD = "UNKNOWN_OUTPUT_FIELD";
    /** An expression uses incompatible operand types. */
    public static final String TYPE_MISMATCH = "TYPE_MISMATCH";
    /** A scalar or aggregate function receives the wrong number of arguments. */
    public static final String INVALID_ARGUMENT_COUNT = "INVALID_ARGUMENT_COUNT";
    /** A file sink has a blank path. */
    public static final String EMPTY_SINK_PATH = "EMPTY_SINK_PATH";
    /** A file sink path exceeds the supported limit. */
    public static final String SINK_PATH_TOO_LONG = "SINK_PATH_TOO_LONG";
    /** A numeric literal is not finite or cannot be parsed. */
    public static final String INVALID_NUMBER = "INVALID_NUMBER";
    /** A string literal contains an unsupported escape sequence. */
    public static final String INVALID_ESCAPE = "INVALID_ESCAPE";

    private DiagnosticCodes() {
    }
}
