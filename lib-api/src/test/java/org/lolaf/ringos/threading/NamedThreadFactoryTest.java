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
package org.lolaf.ringos.threading;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class NamedThreadFactoryTest {

    private static final Runnable NOTHING = () -> {
    };

    @Test
    void namesItsThreadsFromThePrefixInCreationOrder() {
        NamedThreadFactory factory = new NamedThreadFactory("poller");

        assertThat(factory.newThread(NOTHING).getName()).isEqualTo("poller-1");
        assertThat(factory.newThread(NOTHING).getName()).isEqualTo("poller-2");
    }

    @Test
    void makesDaemonThreadsUnlessToldOtherwise() {
        assertThat(new NamedThreadFactory("poller").newThread(NOTHING).isDaemon()).isTrue();
        assertThat(new NamedThreadFactory("poller", true).newThread(NOTHING).isDaemon()).isTrue();
        assertThat(new NamedThreadFactory("poller", false).newThread(NOTHING).isDaemon()).isFalse();
    }

    @Test
    void handsBackAnUnstartedThreadThatRunsItsBody() throws InterruptedException {
        AtomicBoolean ran = new AtomicBoolean();

        Thread thread = new NamedThreadFactory("poller").newThread(() -> ran.set(true));

        assertThat(thread.getState()).isEqualTo(Thread.State.NEW);
        thread.start();
        thread.join();
        assertThat(ran).isTrue();
    }

    @Test
    void handlesAnUncaughtExceptionItselfInsteadOfLeavingItToTheThreadGroup() throws InterruptedException {
        Thread thread = new NamedThreadFactory("poller").newThread(() -> {
            throw new IllegalStateException("a polling loop that died");
        });

        assertThat(thread.getUncaughtExceptionHandler()).isNotSameAs(thread.getThreadGroup());
        thread.start();
        thread.join();
        assertThat(thread.isAlive()).isFalse();
    }
}
