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

package org.apache.doris.datasource;

import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.qe.PlanningDeadline;
import org.apache.doris.thrift.TStatusCode;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

class ExternalSplitPreparationTest {
    @Test
    void cancelReleasesPlannerEvenWhenConnectorIgnoresInterruption() throws Exception {
        PlanningDeadline deadline = PlanningDeadline.withTimeout(30, TimeUnit.SECONDS);
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        ExecutorService planner = Executors.newSingleThreadExecutor();
        try {
            Future<PlanningDeadline.TerminalException> result = planner.submit(() ->
                    Assertions.assertThrows(PlanningDeadline.TerminalException.class,
                            () -> ExternalSplitPreparation.run(deadline, () -> {
                                running.countDown();
                                Uninterruptibles.awaitUninterruptibly(release);
                                finished.countDown();
                                return "late connector result";
                            })));
            Assertions.assertTrue(running.await(5, TimeUnit.SECONDS));
            deadline.cancel(Status.CANCELLED);
            Assertions.assertEquals(TStatusCode.CANCELLED,
                    result.get(5, TimeUnit.SECONDS).getStatus().getErrorCode());
            Assertions.assertEquals(1, finished.getCount());
            release.countDown();
            Assertions.assertTrue(finished.await(5, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            planner.shutdownNow();
        }
    }

    @Test
    void busyPoolRejectsInsteadOfRunningConnectorOnPlanner() throws Exception {
        ThreadPoolExecutor pool = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.SECONDS, new SynchronousQueue<>());
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean called = new AtomicBoolean();
        try {
            pool.execute(() -> {
                running.countDown();
                Uninterruptibles.awaitUninterruptibly(release);
            });
            Assertions.assertTrue(running.await(5, TimeUnit.SECONDS));
            PlanningDeadline deadline = PlanningDeadline.withTimeout(5, TimeUnit.SECONDS);
            UserException failure = Assertions.assertThrows(UserException.class,
                    () -> ExternalSplitPreparation.run(deadline, () -> called.getAndSet(true), pool));
            Assertions.assertTrue(failure.getMessage().contains("busy"));
            Assertions.assertFalse(called.get());
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void blockedConnectorWaitUsesTheExistingStatementDeadline() {
        PlanningDeadline deadline = PlanningDeadline.withTimeout(100, TimeUnit.MILLISECONDS);
        CountDownLatch release = new CountDownLatch(1);
        try {
            PlanningDeadline.TerminalException failure = Assertions.assertThrows(
                    PlanningDeadline.TerminalException.class, () -> ExternalSplitPreparation.run(deadline, () -> {
                        release.await();
                        return null;
                    }));
            Assertions.assertEquals(TStatusCode.TIMEOUT, failure.getStatus().getErrorCode());
        } finally {
            release.countDown();
        }
    }
}
