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
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class RxQueuesTest {

    private static final int INTERRUPT = 142;

    @TempDir
    private Path interrupts;

    private void interruptServedBy(String cpus) throws IOException {
        Path interrupt = Files.createDirectories(interrupts.resolve(Integer.toString(INTERRUPT)));
        Files.writeString(interrupt.resolve("effective_affinity_list"), cpus + "\n");
    }

    @Test
    void readsTheCpuTakingAnInterrupt() throws IOException {
        interruptServedBy("11");

        assertThat(RxQueues.cpuOfInterrupt(interrupts, INTERRUPT)).hasValue(11);
    }

    @Test
    void namesNoCpuWhenThereIsNotExactlyOne() throws IOException {
        assertThat(RxQueues.cpuOfInterrupt(interrupts, INTERRUPT)).isEmpty();

        interruptServedBy("0-3");
        assertThat(RxQueues.cpuOfInterrupt(interrupts, INTERRUPT)).isEmpty();

        interruptServedBy("");
        assertThat(RxQueues.cpuOfInterrupt(interrupts, INTERRUPT)).isEmpty();
    }

    @Test
    void namesNoCpuForAQueueTheKernelDoesNotKnow() {
        assertThat(RxQueues.cpuOf(Integer.MAX_VALUE)).isEmpty();
        assertThat(RxQueues.cpuOf(0)).isEmpty();
    }

    @Test
    void findsTheInterruptInANapiReply() {
        ByteBuffer reply = napiReply(napiAttributes());

        assertThat(NetdevNetlink.attributeOf(reply, NetdevNetlink.NETDEV_A_NAPI_IRQ))
                .hasValueSatisfying(value -> assertThat(value.getInt()).isEqualTo(INTERRUPT));
        assertThat(NetdevNetlink.attributeOf(reply, 9)).isEmpty();
    }

    @Test
    void findsNothingInAnErrorOrATruncatedReply() {
        ByteBuffer error = napiReply(napiAttributes());
        error.putShort(Integer.BYTES, (short) NetdevNetlink.NLMSG_ERROR);
        ByteBuffer truncated = napiReply(napiAttributes());
        truncated.limit(truncated.limit() - 2);

        assertThat(NetdevNetlink.attributeOf(error, NetdevNetlink.NETDEV_A_NAPI_IRQ)).isEmpty();
        assertThat(NetdevNetlink.attributeOf(truncated, NetdevNetlink.NETDEV_A_NAPI_IRQ)).isEmpty();
        assertThat(NetdevNetlink.attributeOf(ByteBuffer.allocate(3), NetdevNetlink.NETDEV_A_NAPI_IRQ)).isEmpty();
    }

    private static ByteBuffer napiAttributes() {
        ByteBuffer attributes = ByteBuffer.allocate(16).order(ByteOrder.nativeOrder());
        attributes.putShort((short) 8).putShort((short) NetdevNetlink.NETDEV_A_NAPI_ID).putInt(8193);
        attributes.putShort((short) 8).putShort((short) NetdevNetlink.NETDEV_A_NAPI_IRQ).putInt(INTERRUPT);
        return attributes.flip();
    }

    private static ByteBuffer napiReply(ByteBuffer attributes) {
        int length = NetdevNetlink.NLMSG_HEADER_BYTES + NetdevNetlink.GENERIC_HEADER_BYTES + attributes.remaining();
        return ByteBuffer.allocate(length).order(ByteOrder.nativeOrder())
                .putInt(length).putShort((short) 30).putShort((short) 0).putInt(0).putInt(0)
                .putInt(0).put(attributes).flip();
    }
}
