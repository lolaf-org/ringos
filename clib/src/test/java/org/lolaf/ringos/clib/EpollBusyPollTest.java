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

import com.sun.jna.Library;
import com.sun.jna.Native;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

@EnabledOnOs(OS.LINUX)
class EpollBusyPollTest {

    private static final int CLOSED_DESCRIPTOR = -1;
    private static final int EBADF = 9;

    private CLibraryImpl cLibrary;
    private Epoll epoll;
    private int epollFd;

    @BeforeEach
    void setUp() {
        cLibrary = new CLibraryImpl();
        epoll = Native.load("c", Epoll.class);
        epollFd = epoll.epoll_create1(0);
    }

    @AfterEach
    void closeEpoll() {
        epoll.close(epollFd);
    }

    private void assumeKernelSupportsIt() {
        assumeTrue(cLibrary.setEpollBusyPoll(epollFd, Duration.ZERO) != CLibrary.ENOTTY, "needs Linux 6.9");
    }

    @Test
    void isOffUntilItIsSet() {
        assertThat(cLibrary.getEpollBusyPoll(epollFd)).isEqualTo(Duration.ZERO);
    }

    @Test
    void setsThenTurnsOffTheBusyPollTime() {
        assumeKernelSupportsIt();

        assertThat(cLibrary.setEpollBusyPoll(epollFd, Duration.ofMillis(50))).isZero();
        assertThat(cLibrary.getEpollBusyPoll(epollFd)).isEqualTo(Duration.ofMillis(50));

        assertThat(cLibrary.setEpollBusyPoll(epollFd, Duration.ZERO)).isZero();
        assertThat(cLibrary.getEpollBusyPoll(epollFd)).isEqualTo(Duration.ZERO);
    }

    @Test
    void acceptsTheLongestTimeTheKernelTakesAndRefusesMore() {
        assumeKernelSupportsIt();
        Duration longest = Duration.ofNanos(Integer.MAX_VALUE * 1_000L);

        assertThat(cLibrary.setEpollBusyPoll(epollFd, longest)).isZero();
        assertThat(cLibrary.getEpollBusyPoll(epollFd)).isEqualTo(longest);

        assertThat(cLibrary.setEpollBusyPoll(epollFd, longest.plusNanos(1_000))).isEqualTo(CLibrary.EINVAL);
        assertThat(cLibrary.setEpollBusyPoll(epollFd, Duration.ofMillis(-1))).isEqualTo(CLibrary.EINVAL);
        assertThat(cLibrary.getEpollBusyPoll(epollFd)).isEqualTo(longest);
    }

    @Test
    void reportsADescriptorThatIsNotAnEpoll() {
        assertThat(cLibrary.setEpollBusyPoll(CLOSED_DESCRIPTOR, Duration.ofMillis(1))).isEqualTo(EBADF);
        assertThat(cLibrary.getEpollBusyPoll(CLOSED_DESCRIPTOR)).isEqualTo(Duration.ZERO);
    }

    interface Epoll extends Library {
        int epoll_create1(int flags);

        int close(int fd);
    }
}
