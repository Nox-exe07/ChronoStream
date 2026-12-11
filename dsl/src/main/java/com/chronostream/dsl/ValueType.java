package com.chronostream.dsl;

/**
 * Value types used by the typed pipeline AST.
 */
public enum ValueType {
    /** Text such as {@code device_id}. */
    STRING,
    /** Numeric event time or measurement value. */
    NUMBER,
    /** Result of a comparison or logical operator. */
    BOOLEAN
}
