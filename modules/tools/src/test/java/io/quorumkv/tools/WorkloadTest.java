package io.quorumkv.tools;

import org.junit.jupiter.api.Test;
import java.util.SplittableRandom;
import static org.junit.jupiter.api.Assertions.*;

class WorkloadTest {
    @Test void defaultsToTheAcceptanceWorkloadShape() {
        var workload = Workload.parse(new String[0]);
        assertEquals(100, workload.clients());
        assertEquals(300, workload.duration());
        assertEquals(60, workload.warmup());
        assertEquals(0.8, workload.readRatio());
        assertEquals(128, workload.valueSize());
        assertEquals(100000, workload.keyCount());
    }

    @Test void generatesUniformHotAndZipfKeysWithinBounds() {
        for (var distribution : Workload.Distribution.values()) {
            var workload = Workload.parse(new String[]{"--distribution", distribution.name(),
                    "--key-count", "200", "--key-size", "9"});
            var sampler = workload.sampler();
            var random = new SplittableRandom(42);
            for (int i = 0; i < 1_000; i++) {
                int key = sampler.key(random);
                assertTrue(key >= 0 && key < 200);
                assertEquals(9, workload.key(key).length());
            }
        }
    }
}
