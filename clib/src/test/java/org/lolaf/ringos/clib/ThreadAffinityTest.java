/*
 * Copyright © 2024-2026 Lolaf.org
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.lolaf.ringos.clib;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.BitSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * JUnit hands the same thread to whatever runs next, so each test gives it back the CPUs it had.
 */
@EnabledOnOs(OS.LINUX)
class ThreadAffinityTest {

    private static final int NO_SUCH_CPU = 60_000;

    private CLibraryImpl cLibrary;
    private BitSet originalCpus;

    private static BitSet only(int cpu) {
        BitSet cpus = new BitSet();
        cpus.set(cpu);
        return cpus;
    }

    private static String allowedCpusOfCurrentThread() throws IOException {
        return Files.readAllLines(Paths.get("/proc/thread-self/status")).stream()
                .filter(line -> line.startsWith("Cpus_allowed_list:"))
                .map(line -> line.substring(line.indexOf(':') + 1).trim())
                .findFirst().orElseThrow();
    }

    @BeforeEach
    void setUp() {
        cLibrary = new CLibraryImpl();
        originalCpus = cLibrary.getThreadAffinity();
    }

    @AfterEach
    void restoreThreadAffinity() {
        cLibrary.setThreadAffinity(originalCpus);
    }

    @Test
    void readsTheCpusTheCallingThreadMayRunOn() {
        // the JVM counts fewer processors than that under a container's CPU quota
        assertThat(originalCpus.cardinality()).isGreaterThanOrEqualTo(Runtime.getRuntime().availableProcessors());
    }

    @Test
    void pinsTheCallingThreadToOneCpu() throws IOException {
        int lastAllowedCpu = originalCpus.length() - 1;

        assertThat(cLibrary.setThreadAffinity(lastAllowedCpu)).isZero();

        assertThat(cLibrary.getThreadAffinity()).isEqualTo(only(lastAllowedCpu));
        assertThat(allowedCpusOfCurrentThread()).isEqualTo(Integer.toString(lastAllowedCpu));
    }

    @Test
    void givesBackTheCpusFromBeforeThePinning() {
        cLibrary.setThreadAffinity(originalCpus.nextSetBit(0));

        assertThat(cLibrary.setThreadAffinity(originalCpus)).isZero();

        assertThat(cLibrary.getThreadAffinity()).isEqualTo(originalCpus);
    }

    @Test
    void leavesAnotherThreadOnItsOwnCpus() throws Exception {
        ExecutorService otherThread = Executors.newSingleThreadExecutor();
        try {
            CompletableFuture.runAsync(() -> { }, otherThread).get();

            cLibrary.setThreadAffinity(originalCpus.nextSetBit(0));

            assertThat(otherThread.submit(cLibrary::getThreadAffinity).get()).isEqualTo(originalCpus);
        } finally {
            otherThread.shutdownNow();
        }
    }

    @Test
    void reportsACpuThatDoesNotExist() {
        assertThat(cLibrary.setThreadAffinity(NO_SUCH_CPU)).isEqualTo(CLibrary.EINVAL);
        assertThat(cLibrary.setThreadAffinity(-1)).isEqualTo(CLibrary.EINVAL);
        assertThat(cLibrary.setThreadAffinity(new BitSet())).isEqualTo(CLibrary.EINVAL);

        assertThat(cLibrary.getThreadAffinity()).isEqualTo(originalCpus);
    }
}
