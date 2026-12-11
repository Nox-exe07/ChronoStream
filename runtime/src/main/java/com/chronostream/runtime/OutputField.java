package com.chronostream.runtime;

import java.util.Objects;

/**
 * One named value in a pipeline result.
 *
 * @param name  non-blank field name
 * @param value runtime value
 */
public record OutputField(String name, RuntimeValue value) {

    /**
     * Validates the field.
     */
    public OutputField {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("name must not be blank");
        }
        Objects.requireNonNull(value, "value must not be null; use RuntimeValue.NULL");
    }

    /**
     * Returns the deterministic JSON object member.
     *
     * @return quoted name and JSON literal
     */
    public String toJsonMember() {
        return RuntimeValue.jsonString(name) + ":" + value.jsonLiteral();
    }
}
