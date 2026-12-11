package com.chronostream.runtime;

import com.chronostream.dsl.WindowSpec;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.chronostream.runtime.RuntimeTestSupport.SPAN;
import static com.chronostream.runtime.RuntimeTestSupport.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WindowAssignerTest {

    private static final List<RuntimeValue> GROUP = List.of(text("sensor-1"));

    @Test
    void alignsTumblingWindowsToEpoch() {
        WindowAssigner assigner = new WindowAssigner(
                new WindowSpec.Tumbling(10_000, SPAN),
                RuntimeConfig.defaults());

        List<WindowKey> beforeBoundary = assigner.assign(9_999, GROUP);
        assertEquals(1, beforeBoundary.size());
        assertEquals(0, beforeBoundary.get(0).startMillis());
        assertEquals(10_000, beforeBoundary.get(0).endMillis());
        assertEquals(GROUP, beforeBoundary.get(0).groupValues());

        WindowKey boundary = assigner.assign(10_000, GROUP).get(0);
        assertEquals(10_000, boundary.startMillis());
        assertEquals(20_000, boundary.endMillis());
    }

    @Test
    void assignsAllSlidingWindowsContainingTimestamp() {
        WindowAssigner assigner = new WindowAssigner(
                new WindowSpec.Sliding(30_000, 5_000, SPAN),
                RuntimeConfig.defaults());
        List<WindowKey> windows = assigner.assign(10_000, GROUP);
        assertEquals(6, windows.size());
        assertEquals(-15_000, windows.get(0).startMillis());
        assertEquals(10_000, windows.get(5).startMillis());
        for (WindowKey window : windows) {
            assertTrue(window.startMillis() <= 10_000);
            assertTrue(window.endMillis() > 10_000);
            assertEquals(30_000, window.endMillis() - window.startMillis());
        }
    }

    @Test
    void slideEqualSizeBehavesLikeTumbling() {
        WindowAssigner assigner = new WindowAssigner(
                new WindowSpec.Sliding(10_000, 10_000, SPAN),
                RuntimeConfig.defaults());
        List<WindowKey> windows = assigner.assign(12_345, GROUP);
        assertEquals(1, windows.size());
        assertEquals(10_000, windows.get(0).startMillis());
        assertEquals(20_000, windows.get(0).endMillis());
    }

    @Test
    void enforcesWindowsPerEventLimit() {
        WindowAssigner assigner = new WindowAssigner(
                new WindowSpec.Sliding(30_000, 5_000, SPAN),
                new RuntimeConfig(0, 5, 100));
        assertThrows(PipelineExecutionException.class,
                () -> assigner.assign(10_000, GROUP));
    }

    @Test
    void detectsWindowOverflow() {
        WindowAssigner assigner = new WindowAssigner(
                new WindowSpec.Tumbling(Long.MAX_VALUE, SPAN),
                RuntimeConfig.defaults());
        assertThrows(PipelineExecutionException.class,
                () -> assigner.assign(Long.MAX_VALUE, GROUP));
    }
}
