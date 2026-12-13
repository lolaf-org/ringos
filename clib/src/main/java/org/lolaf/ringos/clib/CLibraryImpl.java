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

import com.sun.jna.Native;
import com.sun.jna.NativeLong;

import java.time.Duration;
import java.util.Arrays;
import java.util.BitSet;

/**
 * The Linux-backed {@link CLibrary}, binding the calls to the system C library through JNA.
 *
 * <p>Package-private and instantiated only by {@link CLibraryApi}, which catches the failure to load and falls
 * back to the no-op defaults — so nothing outside this package has to handle a platform without these calls.
 */
class CLibraryImpl implements CLibrary {

    private static final int SMALLEST_MASK_LONGS = 1024 / Long.SIZE;
    private static final int LARGEST_MASK_LONGS = 1 << 12;

    private final CLibraryJna clib;

    /**
     * Binds to the system C library.
     *
     * @throws UnsatisfiedLinkError if it cannot be loaded, which {@link CLibraryApi} treats as "this platform
     *                              does not offer these calls"
     */
    public CLibraryImpl() {
        clib = Native.load("c", CLibraryJna.class);
    }

    @Override
    public Duration getTimerSlack() {
        int slackNanos = clib.prctl(CLibraryJna.PR_GET_TIMERSLACK, 0, 0, 0, 0);
        // a failed read would otherwise become a negative Duration; zero is what the interface documents as
        // "could not be read", and is a value no real thread has
        return slackNanos == CLibraryJna.FAILED ? Duration.ZERO : Duration.ofNanos(slackNanos);
    }

    @Override
    public int setTimerSlack(Duration slack) {
        return errnoOf(clib.prctl(CLibraryJna.PR_SET_TIMERSLACK, slack.toNanos(), 0, 0, 0));
    }

    @Override
    public int setThreadScheduler(int priority, LinuxScheduler scheduler) {
        CLibraryJna.SchedParam param = new CLibraryJna.SchedParam();
        param.sched_priority = priority;
        return errnoOf(clib.sched_setscheduler(CLibraryJna.CALLING_THREAD, scheduler.getCode(), param));
    }

    @Override
    public int setThreadAffinity(BitSet cpus) {
        long[] cpuBits = cpus.toLongArray();
        long[] mask = Arrays.copyOf(cpuBits, Math.max(cpuBits.length, SMALLEST_MASK_LONGS));
        return errnoOf(clib.sched_setaffinity(CLibraryJna.CALLING_THREAD, sizeOf(mask), mask));
    }

    @Override
    public BitSet getThreadAffinity() {
        // the kernel refuses a mask smaller than the number of CPUs it was built for, without saying what that is
        for (int longs = SMALLEST_MASK_LONGS; longs <= LARGEST_MASK_LONGS; longs *= 2) {
            long[] mask = new long[longs];
            int errno = errnoOf(clib.sched_getaffinity(CLibraryJna.CALLING_THREAD, sizeOf(mask), mask));
            if (errno == 0) {
                return BitSet.valueOf(mask);
            }
            if (errno != EINVAL) {
                break;
            }
        }
        return new BitSet();
    }

    @Override
    public int setEpollBusyPoll(int epollFd, Duration busyPollTime) {
        long micros = busyPollTime.toNanos() / 1_000;
        if (micros < 0 || micros > Integer.MAX_VALUE) {
            return EINVAL;
        }
        CLibraryJna.EpollParams params = new CLibraryJna.EpollParams();
        params.busy_poll_usecs = (int) micros;
        return errnoOf(clib.ioctl(epollFd, new NativeLong(CLibraryJna.EPIOCSPARAMS), params));
    }

    @Override
    public Duration getEpollBusyPoll(int epollFd) {
        CLibraryJna.EpollParams params = new CLibraryJna.EpollParams();
        int errno = errnoOf(clib.ioctl(epollFd, new NativeLong(CLibraryJna.EPIOCGPARAMS, true), params));
        return errno == 0 ? Duration.ofNanos(params.busy_poll_usecs * 1_000L) : Duration.ZERO;
    }

    private static NativeLong sizeOf(long[] mask) {
        return new NativeLong((long) mask.length * Long.BYTES);
    }

    /**
     * Turns a C return code into the result the {@link CLibrary} methods promise: the reason for a failure
     * rather than the bare fact of one. JNA captures {@code errno} per call on the calling thread, so it is
     * still the failing call's when read here.
     */
    private int errnoOf(int returnCode) {
        return returnCode == CLibraryJna.FAILED ? Native.getLastError() : 0;
    }
}
