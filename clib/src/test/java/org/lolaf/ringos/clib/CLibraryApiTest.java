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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import java.time.Duration;
import java.util.BitSet;

import static org.assertj.core.api.Assertions.assertThat;

class CLibraryApiTest {

    @Test
    void resolvesOneImplementationForTheJvm() {
        assertThat(CLibraryApi.get()).isNotNull().isSameAs(CLibraryApi.get());
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    void reachesTheKernelOnLinux() {
        // only the Linux-backed implementation reports a slack: the fallback answers zero
        assertThat(CLibraryApi.get().getTimerSlack()).isGreaterThan(Duration.ZERO);
    }

    @Test
    void theFallbackDoesNothingAndReportsNeutralValues() {
        CLibrary fallback = new CLibrary() {
        };

        assertThat(fallback.getTimerSlack()).isEqualTo(Duration.ZERO);
        assertThat(fallback.setTimerSlack(Duration.ofNanos(5_000))).isZero();
        assertThat(fallback.getTimerSlack()).isEqualTo(Duration.ZERO);
        assertThat(fallback.setThreadScheduler(1, LinuxScheduler.SCHED_FIFO)).isZero();
        assertThat(fallback.setThreadAffinity(BitSet.valueOf(new long[]{1}))).isZero();
        assertThat(fallback.getThreadAffinity().isEmpty()).isTrue();
        assertThat(fallback.setEpollBusyPoll(0, Duration.ofMillis(1))).isZero();
        assertThat(fallback.getEpollBusyPoll(0)).isEqualTo(Duration.ZERO);
    }
}
