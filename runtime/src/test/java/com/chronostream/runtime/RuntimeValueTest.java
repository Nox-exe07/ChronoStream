package com.chronostream.runtime;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RuntimeValueTest {

    @Test
    void normalizesNegativeZeroAndSerializesNumbers() {
        RuntimeValue value = new RuntimeValue.Number(-0.0);
        assertEquals("0.0", value.jsonLiteral());
        assertTrue(value instanceof RuntimeValue.Number);
    }

    @Test
    void rejectsNonFiniteNumbers() {
        assertThrows(IllegalArgumentException.class, () -> new RuntimeValue.Number(Double.NaN));
        assertThrows(IllegalArgumentException.class,
                () -> new RuntimeValue.Number(Double.POSITIVE_INFINITY));
        assertTrue(RuntimeValue.numberOrNull(Double.NaN).isNull());
    }

    @Test
    void escapesJsonStrings() {
        assertEquals("\"plain\"", RuntimeValue.jsonString("plain"));
        assertEquals("\"a\\\"b\\\\c\\n\\t\\r\\b\\f\"",
                RuntimeValue.jsonString("a\"b\\c\n\t\r\b\f"));
        assertEquals("\"\\u0001\"", RuntimeValue.jsonString("\u0001"));
    }

    @Test
    void comparesValuesInStableOrder() {
        assertTrue(RuntimeValue.NULL.compareTo(RuntimeTestSupport.bool(false)) < 0);
        assertTrue(RuntimeTestSupport.bool(false).compareTo(RuntimeTestSupport.number(0)) < 0);
        assertTrue(RuntimeTestSupport.number(2).compareTo(RuntimeTestSupport.text("a")) < 0);
        assertTrue(RuntimeTestSupport.text("a").compareTo(RuntimeTestSupport.text("b")) < 0);
        assertEquals(0, RuntimeTestSupport.number(1).compareTo(RuntimeTestSupport.number(1)));
    }

    @Test
    void outputRecordSerializesDeterministically() {
        OutputRecord record = new OutputRecord(
                "p",
                1000,
                5000,
                List.of(
                        new OutputField("device_id", RuntimeTestSupport.text("a\"b")),
                        new OutputField("count", RuntimeTestSupport.number(2)),
                        new OutputField("missing", RuntimeValue.NULL)));
        assertEquals(
                "{\"pipeline\":\"p\",\"windowStart\":1000,\"windowEnd\":5000,"
                        + "\"values\":{\"device_id\":\"a\\\"b\",\"count\":2.0,\"missing\":null}}",
                record.toJsonLine());
    }

    @Test
    void outputRecordRejectsDuplicateFieldsAndInvertedWindows() {
        OutputField field = new OutputField("x", RuntimeTestSupport.number(1));
        assertThrows(IllegalArgumentException.class,
                () -> new OutputRecord("p", 0, 1, List.of(field, field)));
        assertThrows(IllegalArgumentException.class,
                () -> new OutputRecord("p", 2, 1, List.of(field)));
    }

    @Test
    void reportValidatesDigest() {
        RuntimeStats stats = new RuntimeStats(0, 0, List.of());
        assertThrows(IllegalArgumentException.class, () -> new RuntimeReport(stats, "nope"));
        String digest = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        assertEquals(digest, new RuntimeReport(stats, digest).outputSha256());
    }
}
