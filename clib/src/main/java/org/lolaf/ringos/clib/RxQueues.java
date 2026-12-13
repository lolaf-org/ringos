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

import com.sun.jna.Platform;
import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.OptionalInt;
import java.util.function.IntFunction;

/**
 * Finds the CPU that serves a network card's receive queue, which is where a thread reading that queue's connections
 * gains from running.
 */
@Slf4j
@UtilityClass
public class RxQueues {

    private static final Path INTERRUPTS = Paths.get("/proc/irq");
    private static final IntFunction<OptionalInt> INTERRUPT_OF_NAPI_ID = interruptLookup();

    /**
     * Finds the CPU taking the interrupts of a receive queue. Asks the kernel each time, since an interrupt can move.
     *
     * @param napiId the queue's NAPI ID, as {@code SO_INCOMING_NAPI_ID} reports it for a socket
     * @return the CPU's Linux number, empty when it cannot be told: not Linux, a kernel older than 6.8, a driver or a
     * container that does not expose the interrupt, or an interrupt delivered to several CPUs. Never throws
     */
    public static OptionalInt cpuOf(int napiId) {
        OptionalInt interrupt = INTERRUPT_OF_NAPI_ID.apply(napiId);
        return interrupt.isEmpty() ? interrupt : cpuOfInterrupt(INTERRUPTS, interrupt.getAsInt());
    }

    static OptionalInt cpuOfInterrupt(Path interrupts, int interrupt) {
        try {
            String cpus = Files.readString(interrupts.resolve(interrupt + "/effective_affinity_list")).trim();
            return OptionalInt.of(Integer.parseInt(cpus));
        } catch (IOException | NumberFormatException e) {
            log.debug("No single CPU found for interrupt {}", interrupt, e);
            return OptionalInt.empty();
        }
    }

    private static IntFunction<OptionalInt> interruptLookup() {
        if (Platform.isLinux()) {
            try {
                return NetdevNetlink.getInstance()::interruptOf;
            } catch (LinkageError e) {
                log.warn("Unable to load the C library, the CPU of a receive queue will not be found", e);
            }
        }
        return napiId -> OptionalInt.empty();
    }
}
