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

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * Asks the kernel's {@code netdev} generic netlink family about a NAPI instance. Linux 6.8 and later, no privilege.
 *
 * @see <a href="https://docs.kernel.org/networking/netlink_spec/netdev.html">the netdev netlink specification</a>
 */
class NetdevNetlink {

    static final int NLMSG_ERROR = 2;
    static final int NLMSG_HEADER_BYTES = 16;
    static final int GENERIC_HEADER_BYTES = 4;
    static final int ATTRIBUTE_HEADER_BYTES = 4;
    static final int NETDEV_A_NAPI_ID = 2;
    static final int NETDEV_A_NAPI_IRQ = 3;

    private static final int AF_NETLINK = 16;
    private static final int SOCK_RAW_CLOEXEC = 3 | 0x80000;
    private static final int NETLINK_GENERIC = 16;
    private static final int MSG_DONTWAIT = 0x40;
    private static final short NLM_F_REQUEST = 1;
    private static final int ATTRIBUTE_TYPE_MASK = 0x3fff;
    private static final int GENL_ID_CTRL = 16;
    private static final int CTRL_CMD_GETFAMILY = 3;
    private static final int CTRL_ATTR_FAMILY_ID = 1;
    private static final int CTRL_ATTR_FAMILY_NAME = 2;
    private static final int NETDEV_CMD_NAPI_GET = 11;
    private static final int REPLY_BUFFER_BYTES = 16 * 1024;
    private static final NetdevNetlink INSTANCE = new NetdevNetlink();

    private final CLibraryJna clib;

    private NetdevNetlink() {
        this.clib = Native.load("c", CLibraryJna.class);
    }

    /**
     * @throws LinkageError if the C library cannot be loaded
     */
    static NetdevNetlink getInstance() {
        return INSTANCE;
    }

    OptionalInt interruptOf(int napiId) {
        int socket = clib.socket(AF_NETLINK, SOCK_RAW_CLOEXEC, NETLINK_GENERIC);
        if (socket == CLibraryJna.FAILED) {
            return OptionalInt.empty();
        }
        try {
            Optional<ByteBuffer> family = ask(socket, GENL_ID_CTRL, CTRL_CMD_GETFAMILY, CTRL_ATTR_FAMILY_NAME,
                    "netdev\0".getBytes(StandardCharsets.US_ASCII), CTRL_ATTR_FAMILY_ID);
            if (family.isEmpty()) {
                return OptionalInt.empty();
            }
            byte[] requestedNapiId = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.nativeOrder()).putInt(napiId).array();
            Optional<ByteBuffer> interrupt = ask(socket, family.get().getShort() & 0xffff, NETDEV_CMD_NAPI_GET,
                    NETDEV_A_NAPI_ID, requestedNapiId, NETDEV_A_NAPI_IRQ);
            return interrupt.map(byteBuffer -> OptionalInt.of(byteBuffer.getInt())).orElseGet(OptionalInt::empty);
        } finally {
            clib.close(socket);
        }
    }

    private Optional<ByteBuffer> ask(int socket, int family, int command, int attributeType, byte[] attributeValue, int wantedAttribute) {
        byte[] request = request(family, command, attributeType, attributeValue);
        if (clib.send(socket, request, new NativeLong(request.length), 0).longValue() != request.length) {
            return Optional.empty();
        }
        byte[] reply = new byte[REPLY_BUFFER_BYTES];
        // the kernel queues its answer before send returns, so there is never anything to wait for
        int length = clib.recv(socket, reply, new NativeLong(reply.length), MSG_DONTWAIT).intValue();
        return length <= 0 ? Optional.empty()
                : attributeOf(ByteBuffer.wrap(reply, 0, length).slice().order(ByteOrder.nativeOrder()), wantedAttribute);
    }

    private static byte[] request(int family, int command, int attributeType, byte[] attributeValue) {
        int length = NLMSG_HEADER_BYTES + GENERIC_HEADER_BYTES + ATTRIBUTE_HEADER_BYTES + aligned(attributeValue.length);
        return ByteBuffer.allocate(length).order(ByteOrder.nativeOrder())
                .putInt(length).putShort((short) family).putShort(NLM_F_REQUEST).putInt(0).putInt(0)
                .put((byte) command).put((byte) 1).putShort((short) 0)
                .putShort((short) (ATTRIBUTE_HEADER_BYTES + attributeValue.length)).putShort((short) attributeType)
                .put(attributeValue).array();
    }

    /**
     * @param reply a netlink message, from its header to its end
     * @return the attribute's value, empty if the reply is an error, is malformed or does not have it
     */
    static Optional<ByteBuffer> attributeOf(ByteBuffer reply, int wantedAttribute) {
        if (reply.remaining() < NLMSG_HEADER_BYTES + GENERIC_HEADER_BYTES || reply.getShort(Integer.BYTES) == NLMSG_ERROR) {
            return Optional.empty();
        }
        int end = Math.min(reply.getInt(0), reply.limit());
        int position = NLMSG_HEADER_BYTES + GENERIC_HEADER_BYTES;
        while (position + ATTRIBUTE_HEADER_BYTES <= end) {
            int length = reply.getShort(position) & 0xffff;
            if (length < ATTRIBUTE_HEADER_BYTES || position + length > end) {
                return Optional.empty();
            }
            if ((reply.getShort(position + Short.BYTES) & ATTRIBUTE_TYPE_MASK) == wantedAttribute) {
                ByteBuffer value = reply.duplicate();
                value.position(position + ATTRIBUTE_HEADER_BYTES).limit(position + length);
                return Optional.of(value.slice().order(reply.order()));
            }
            position += aligned(length);
        }
        return Optional.empty();
    }

    private static int aligned(int length) {
        return (length + 3) & ~3;
    }
}
