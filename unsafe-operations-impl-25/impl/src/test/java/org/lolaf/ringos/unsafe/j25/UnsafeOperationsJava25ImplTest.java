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
package org.lolaf.ringos.unsafe.j25;

import org.junit.jupiter.api.Test;
import org.lolaf.ringos.unsafe.UnsafeOperations;

import java.nio.ByteBuffer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class UnsafeOperationsJava25ImplTest {

    private final UnsafeOperations unsafe = new UnsafeOperationsJava25Impl();

    @Test
    void freesADirectBufferOnceHoweverOftenAsked() {
        ByteBuffer direct = ByteBuffer.allocateDirect(128);

        assertThatCode(() -> {
            unsafe.invokeCleanerIfNeeded(direct);
            unsafe.invokeCleanerIfNeeded(direct);
            unsafe.invokeCleaner(ByteBuffer.allocateDirect(128));
        }).doesNotThrowAnyException();
    }

    @Test
    void leavesAHeapBufferAloneOnlyWhenAskedToCheck() {
        ByteBuffer heap = ByteBuffer.allocate(128);

        assertThatCode(() -> unsafe.invokeCleanerIfNeeded(heap)).doesNotThrowAnyException();
        assertThatThrownBy(() -> unsafe.invokeCleaner(heap)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void findsAFieldByNameOrByReflection() throws NoSuchFieldException {
        long byName = unsafe.objectFieldOffset(Holder.class, "count");

        assertThat(byName).isNotEqualTo(UnsafeOperations.UNKNOWN_FIELD_OFFSET);
        assertThat(unsafe.objectFieldOffset(Holder.class.getDeclaredField("count"))).isEqualTo(byName);
        assertThat(unsafe.objectFieldOffset(Holder.class, "missing")).isEqualTo(UnsafeOperations.UNKNOWN_FIELD_OFFSET);
    }

    @Test
    void writesAndSwapsFieldsAtTheirOffsets() {
        Holder holder = new Holder();

        unsafe.putInt(holder, unsafe.objectFieldOffset(Holder.class, "count"), 7);
        unsafe.putLong(holder, unsafe.objectFieldOffset(Holder.class, "total"), 1L << 40);
        long nameOffset = unsafe.objectFieldOffset(Holder.class, "name");
        unsafe.putReference(holder, nameOffset, "first");

        assertThat(holder.count).isEqualTo(7);
        assertThat(holder.total).isEqualTo(1L << 40);
        assertThat(unsafe.getAndSetInt(holder, unsafe.objectFieldOffset(Holder.class, "count"), 8)).isEqualTo(7);
        assertThat(holder.count).isEqualTo(8);
        assertThat(unsafe.<String>getReference(holder, nameOffset)).isEqualTo("first");
        assertThat(unsafe.getAndSetReference(holder, nameOffset, "second")).isEqualTo("first");
        assertThat(holder.name).isEqualTo("second");
    }

    @Test
    void addressesArrayElementsFromTheBaseOffsetAndScale() {
        String[] elements = new String[4];
        long third = unsafe.arrayBaseOffset(String[].class) + 2L * unsafe.arrayIndexScale(String[].class);

        unsafe.putReference(elements, third, "third");

        assertThat(elements).containsExactly(null, null, "third", null);
    }

    @Test
    void reportsACacheLineSizeThatIsAPowerOfTwoOrUnknown() {
        int cacheLine = unsafe.getL1CacheLineSize();

        assertThat(cacheLine).isNotNegative();
        assertThat(Integer.bitCount(cacheLine)).isLessThanOrEqualTo(1);
    }

    private static final class Holder {
        private int count;
        private long total;
        private String name;
    }
}
