// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.datasource.hive.source;

import org.apache.doris.common.UserException;
import org.apache.doris.datasource.hive.HivePartition;
import org.apache.doris.spi.Split;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

class HiveSplitBatchTest {
    @Test
    void firstSplitIsReadyBeforeLaterPartitionAndEveryPartitionIsConsumedOnce() throws Exception {
        HivePartition slow = Mockito.mock(HivePartition.class);
        HivePartition fast = Mockito.mock(HivePartition.class);
        Split first = Mockito.mock(Split.class);
        Split second = Mockito.mock(Split.class);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger loads = new AtomicInteger();
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try (HiveSplitBatch batch = new HiveSplitBatch(Arrays.asList(slow, fast), workers, 2, partition -> {
            loads.incrementAndGet();
            if (partition == slow) {
                try {
                    Assertions.assertTrue(release.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new UserException("Interrupted test scan", e);
                }
                return Collections.singletonList(second);
            }
            return Collections.singletonList(first);
        })) {
            batch.prepare(5000, () -> false);
            Assertions.assertEquals(Collections.singletonList(first), batch.firstBatch());
            release.countDown();
            Assertions.assertEquals(Collections.singletonList(second), batch.nextBatch());
            Assertions.assertNull(batch.nextBatch());
            Assertions.assertEquals(2, loads.get());
        } finally {
            release.countDown();
            workers.shutdownNow();
        }
    }

    @Test
    void closeDoesNotWaitForBlockedScheduler() throws Exception {
        CountDownLatch submitting = new CountDownLatch(1);
        CountDownLatch allowSubmit = new CountDownLatch(1);
        ExecutorService callers = Executors.newFixedThreadPool(2);
        try (HiveSplitBatch batch = new HiveSplitBatch(Collections.singletonList(Mockito.mock(HivePartition.class)),
                task -> {
                    submitting.countDown();
                    Uninterruptibles.awaitUninterruptibly(allowSubmit);
                    task.run();
                }, 1, partition -> {
                    throw new AssertionError("A closed batch must not open files");
                })) {
            Future<?> prepare = callers.submit(() -> {
                batch.prepare(5000, () -> false);
                return null;
            });
            Assertions.assertTrue(submitting.await(5, TimeUnit.SECONDS));
            try {
                callers.submit(batch::close).get(5, TimeUnit.SECONDS);
            } finally {
                allowSubmit.countDown();
            }
            prepare.get(5, TimeUnit.SECONDS);
            Assertions.assertNull(batch.firstBatch());
        } finally {
            allowSubmit.countDown();
            callers.shutdownNow();
        }
    }

    @Test
    void emptyAndCancelledPreparationHaveDifferentOutcomes() throws Exception {
        try (HiveSplitBatch batch = new HiveSplitBatch(Collections.emptyList(), Runnable::run, 1,
                partition -> Collections.emptyList())) {
            batch.prepare(5000, () -> false);
            Assertions.assertNull(batch.firstBatch());
            Assertions.assertThrows(UserException.class, () -> batch.prepare(5000, () -> true));
        }
    }
}
