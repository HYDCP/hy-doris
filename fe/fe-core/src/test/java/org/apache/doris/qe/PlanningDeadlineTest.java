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

package org.apache.doris.qe;

import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.Status;
import org.apache.doris.thrift.TStatusCode;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

class PlanningDeadlineTest {

    @Test
    void forwardingPreservesElapsedTimeAndDoesNotActivateUnrelatedPlans() {
        PlanningDeadline sender = new PlanningDeadline();
        long budget = sender.forwardingBudgetMillis(5);
        Assertions.assertTrue(budget > 0 && budget <= 5000);
        Assertions.assertTrue(sender.forwardingBudgetMillis(5) <= budget);
        Assertions.assertFalse(sender.isActive());
        PlanningDeadline receiver = new PlanningDeadline();
        receiver.initialize(TimeUnit.MINUTES.toNanos(2), System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(budget));
        Assertions.assertTrue(receiver.remainingNanos() <= TimeUnit.MILLISECONDS.toNanos(budget));
        sender.cancel(Status.CANCELLED);
        Assertions.assertThrows(PlanningDeadline.TerminalException.class, () -> sender.forwardingBudgetMillis(5));
    }

    @Test
    void initialTargetLockRespectsForwardedBudgetWithoutAdmittingStatement() {
        PlanningDeadline deadline = new PlanningDeadline();
        OlapTable table = new OlapTable();
        Assertions.assertTrue(deadline.tryReadLockPaimonTarget(table, TimeUnit.MINUTES.toNanos(1), null));
        table.readUnlock();
        Assertions.assertFalse(deadline.isActive());
        PlanningDeadline.TerminalException stopped = Assertions.assertThrows(
                PlanningDeadline.TerminalException.class, () -> deadline.tryReadLockPaimonTarget(
                        table, TimeUnit.MINUTES.toNanos(1), System.nanoTime()));
        Assertions.assertEquals(TStatusCode.TIMEOUT, stopped.getStatus().getErrorCode());
        Assertions.assertFalse(deadline.isActive());
        deadline.initialize(TimeUnit.MINUTES.toNanos(1), null);
        Assertions.assertSame(stopped, Assertions.assertThrows(PlanningDeadline.TerminalException.class,
                deadline::check));
    }

    @Test
    void cancellationIsStickyAndReachesLateRegistration() {
        PlanningDeadline deadline = new PlanningDeadline();
        deadline.cancel(new Status(TStatusCode.CANCELLED, "cancelled before planning began"));
        deadline.initialize(TimeUnit.MINUTES.toNanos(1), null);
        AtomicInteger cancelled = new AtomicInteger();
        try (PlanningDeadline.Registration ignored = deadline.onCancel(cancelled::incrementAndGet)) {
            PlanningDeadline.TerminalException cause =
                    Assertions.assertThrows(PlanningDeadline.TerminalException.class, deadline::check);
            Assertions.assertSame(cause, deadline.timeout());
            Assertions.assertEquals(TStatusCode.CANCELLED, cause.getStatus().getErrorCode());
            Assertions.assertEquals(1, cancelled.get());
        }
    }

    @Test
    void forwardedCapAndTimeoutArePreservedAcrossInitialization() {
        PlanningDeadline deadline = new PlanningDeadline();
        deadline.initialize(TimeUnit.MINUTES.toNanos(1), System.nanoTime());
        deadline.initialize(TimeUnit.MINUTES.toNanos(1), null);
        PlanningDeadline.TerminalException stopped =
                Assertions.assertThrows(PlanningDeadline.TerminalException.class, deadline::check);
        Assertions.assertEquals(TStatusCode.TIMEOUT, stopped.getStatus().getErrorCode());
        Assertions.assertSame(stopped, PlanningDeadline.terminalCause(new IllegalStateException(stopped)));
    }

    @Test
    void closedCancellationRegistrationIsRemoved() {
        PlanningDeadline deadline = PlanningDeadline.withTimeout(1, TimeUnit.MINUTES);
        AtomicInteger cancelled = new AtomicInteger();
        deadline.onCancel(cancelled::incrementAndGet).close();
        try (PlanningDeadline.Registration ignored = deadline.onCancel(cancelled::incrementAndGet)) {
            deadline.cancel(Status.CANCELLED);
            deadline.cancel(Status.TIMEOUT);
        }
        Assertions.assertEquals(1, cancelled.get());
    }

    @Test
    void cancelWhileWaitingForTableLock() throws Exception {
        CountDownLatch waiting = new CountDownLatch(1);
        OlapTable table = new OlapTable() {
            @Override
            public boolean tryReadLockInterruptibly(long timeout, TimeUnit unit) throws InterruptedException {
                waiting.countDown();
                return super.tryReadLockInterruptibly(timeout, unit);
            }
        };
        PlanningDeadline deadline = PlanningDeadline.withTimeout(1, TimeUnit.MINUTES);
        ExecutorService reader = Executors.newSingleThreadExecutor();
        table.writeLock();
        try {
            Future<TStatusCode> lockResult = reader.submit(() -> {
                PlanningDeadline.TerminalException stopped = Assertions.assertThrows(
                        PlanningDeadline.TerminalException.class,
                        () -> deadline.tryReadLock(table, 1, TimeUnit.MINUTES));
                return stopped.getStatus().getErrorCode();
            });
            Assertions.assertTrue(waiting.await(5, TimeUnit.SECONDS));
            deadline.cancel(Status.CANCELLED);
            Assertions.assertEquals(TStatusCode.CANCELLED, lockResult.get(5, TimeUnit.SECONDS));
        } finally {
            table.writeUnlock();
            reader.shutdownNow();
        }
    }
}
