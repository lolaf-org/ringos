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
package org.lolaf.ringos.idling;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class BusySpinIdleStrategyTest {

    private static final int IDLES = 10_000;

    @Test
    void sharesOneInstance() {
        assertThat(BusySpinIdleStrategy.getInstance()).isSameAs(BusySpinIdleStrategy.getInstance());
    }

    @Test
    void idlingNeverParksWhateverTheWorkCount() {
        IdleStrategy idle = BusySpinIdleStrategy.getInstance();

        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
            for (int i = 0; i < IDLES; i++) {
                idle.idle();
                idle.idle(0);
                idle.idle(1);
            }
        });
    }

    @Test
    void aCallerMaySignalAndSetUpAStrategyThatNeedsNeither() {
        IdleStrategy idle = BusySpinIdleStrategy.getInstance();

        assertThatCode(() -> {
            idle.reset();
            idle.wakeup();
            idle.assignToThread(Thread.currentThread());
        }).doesNotThrowAnyException();
    }
}
