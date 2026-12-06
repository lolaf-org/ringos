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
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.lolaf.ringos.clib.CLibrary;
import org.lolaf.ringos.clib.CLibraryApi;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Timer slack is the calling thread's and outlives the call, so each case runs on a thread of its own, which starts
 * from a slack the test sets: nothing depends on what this machine is tuned to.
 */
@EnabledOnOs(OS.LINUX)
class TimerSlackAwareBackoffIdleStrategyTest {

    private static final Duration NARROW = Duration.ofNanos(5_000);
    private static final Duration WIDE = Duration.ofNanos(40_000);

    @Test
    void narrowsTheIdlingThreadsSlackToItsFirstParkPeriod() throws InterruptedException {
        IdleStrategy idle = new TimerSlackAwareBackoffIdleStrategy(0, 0, NARROW.toNanos(), NARROW.toNanos());

        assertThat(slackOnceAssigned(idle, WIDE)).isEqualTo(NARROW);
    }

    @Test
    void leavesASlackAlreadyNarrowerThanItsFirstParkPeriod() throws InterruptedException {
        assertThat(BackoffIdleStrategy.DEFAULT_MIN_PARK_PERIOD_NS).isGreaterThan(NARROW.toNanos());

        assertThat(slackOnceAssigned(new TimerSlackAwareBackoffIdleStrategy(), NARROW)).isEqualTo(NARROW);
    }

    private static Duration slackOnceAssigned(IdleStrategy idle, Duration slackBefore) throws InterruptedException {
        AtomicReference<Duration> slackAfter = new AtomicReference<>();
        Thread idler = new Thread(() -> {
            CLibrary clib = CLibraryApi.get();
            clib.setTimerSlack(slackBefore);
            idle.assignToThread(Thread.currentThread());
            slackAfter.set(clib.getTimerSlack());
        }, "idler");
        idler.start();
        idler.join();
        return slackAfter.get();
    }
}
