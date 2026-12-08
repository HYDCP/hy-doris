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

package org.apache.doris.statistics;

import org.apache.doris.cloud.qe.ComputeGroupException;
import org.apache.doris.cloud.qe.ComputeGroupException.FailedTypeEnum;
import org.apache.doris.common.Config;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.statistics.SampleRepairRecord.State;
import org.apache.doris.statistics.util.StatisticsUtil;

import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

class SampleRepairQueueTest {
    private static final String INITIAL_SAMPLE = "2026-12-08 01:10:00";
    private static final String NEW_SAMPLE = "2026-12-08 01:10:01";
    private static final long EPOCH = 7L;

    @Test
    void testLiveAndRecoveredAdmissionShareDeduplication() {
        SampleRepairQueue queue = new SampleRepairQueue(() -> true, () -> EPOCH);
        SampleStatsRepair initial = sample("c", INITIAL_SAMPLE, 100L);
        SampleStatsRepair duplicate = sample("c", INITIAL_SAMPLE, 200L);
        List<SampleRepairRecord> staged = queue.stage(Collections.singletonList(initial));
        Assertions.assertTrue(queue.isTracked(initial.columnKey));
        Assertions.assertNull(queue.peekReady());
        Assertions.assertFalse(queue.offerRecovered(duplicate, EPOCH));
        queue.register(staged);

        SampleRepairRecord first = queue.peekReady();
        register(queue, duplicate);
        Assertions.assertSame(first, queue.peekReady());
        Assertions.assertEquals(100L, first.firstSeenMillis);
        Assertions.assertFalse(queue.offerRecovered(duplicate, EPOCH));
        SampleRepairRecord running = claimNext(queue);
        Assertions.assertFalse(queue.offerRecovered(duplicate, EPOCH));
        register(queue, duplicate);
        Assertions.assertTrue(queue.ownsClaim(running));
        Assertions.assertNull(queue.peekReady());

        queue.complete(running, State.SUCCEEDED);
        Assertions.assertTrue(queue.isTracked(initial.columnKey));
        Assertions.assertFalse(queue.offerRecovered(duplicate, EPOCH));
        register(queue, duplicate);
        Assertions.assertNull(queue.peekReady());
        SampleRepairRecord stopped = queue.nextStopped();
        Assertions.assertEquals(State.SUCCEEDED, stopped.state);
        queue.forget(stopped);
        Assertions.assertFalse(queue.isTracked(initial.columnKey));
        Assertions.assertTrue(queue.offerRecovered(sample("c", NEW_SAMPLE, 300L), EPOCH));
    }

    @Test
    void testDuplicateStagedBeforeCompletionDoesNotRestartTerminalRepair() {
        SampleRepairQueue queue = new SampleRepairQueue(() -> true, () -> EPOCH);
        SampleStatsRepair repair = sample("c", INITIAL_SAMPLE, 100L);
        register(queue, repair);
        SampleRepairRecord running = claimNext(queue);
        List<SampleRepairRecord> reservation = queue.stage(
                Collections.singletonList(sample("c", INITIAL_SAMPLE, 200L)));
        Assertions.assertEquals(1, reservation.size());

        queue.complete(running, State.CANCELLED);
        queue.register(reservation);

        Assertions.assertNull(queue.peekReady());
        Assertions.assertFalse(queue.offerRecovered(repair, EPOCH));
        Assertions.assertEquals(State.CANCELLED, queue.nextStopped().state);
    }

    @Test
    void testConcurrentClaimsCannotStartTheSameRepairTwice() throws Exception {
        SampleRepairQueue queue = new SampleRepairQueue(() -> true, () -> EPOCH);
        register(queue, sample("c", INITIAL_SAMPLE, 100L));
        SampleRepairRecord queued = queue.peekReady();
        CountDownLatch readyToClaim = new CountDownLatch(1);
        ExecutorService threads = Executors.newFixedThreadPool(2);
        try {
            Future<SampleRepairRecord> first = threads.submit(() -> {
                Assertions.assertTrue(readyToClaim.await(10, TimeUnit.SECONDS));
                return queue.claim(queued);
            });
            Future<SampleRepairRecord> second = threads.submit(() -> {
                Assertions.assertTrue(readyToClaim.await(10, TimeUnit.SECONDS));
                return queue.claim(queued);
            });
            readyToClaim.countDown();
            SampleRepairRecord firstClaim = first.get(10, TimeUnit.SECONDS);
            SampleRepairRecord secondClaim = second.get(10, TimeUnit.SECONDS);
            Assertions.assertTrue((firstClaim == null) != (secondClaim == null));
            Assertions.assertTrue(queue.ownsClaim(firstClaim == null ? secondClaim : firstClaim));
        } finally {
            readyToClaim.countDown();
            threads.shutdownNow();
        }
    }

    @Test
    void testRetryEnforcesBudgetAndIgnoresStaleCallbacks() {
        SampleRepairQueue queue = new SampleRepairQueue(() -> true, () -> EPOCH);
        SampleStatsRepair repair = sample("c", INITIAL_SAMPLE, 200L);
        register(queue, repair);
        SampleRepairRecord originalReady = queue.peekReady();
        SampleRepairRecord first = claimNext(queue);
        queue.complete(first, State.RETRY_WAIT);

        SampleRepairRecord retry = queue.peekReady();
        Assertions.assertNotNull(retry);
        Assertions.assertEquals(first.id, retry.id);
        Assertions.assertEquals(first.firstSeenMillis, retry.firstSeenMillis);
        Assertions.assertEquals(first.attempts, retry.attempts);
        Assertions.assertNull(queue.claim(originalReady));
        queue.failValidation(originalReady);
        Assertions.assertSame(retry, queue.peekReady());
        SampleRepairRecord second = claimNext(queue);
        Assertions.assertEquals(2, second.attempts);
        queue.complete(first, State.CANCELLED);
        Assertions.assertTrue(queue.ownsClaim(second));
        queue.complete(second, State.RETRY_WAIT);

        SampleRepairRecord third = claimNext(queue);
        Assertions.assertEquals(3, third.attempts);
        queue.complete(third, State.RETRY_WAIT);
        Assertions.assertEquals(State.EXHAUSTED, queue.nextStopped().state);
        register(queue, repair);
        Assertions.assertFalse(queue.offerRecovered(repair, EPOCH));
        Assertions.assertNull(queue.peekReady());
    }

    @Test
    void testAStagedSuccessorBlocksOlderRecoveryAndWaitsForTheRunningClaim() {
        SampleRepairQueue queue = new SampleRepairQueue(() -> true, () -> EPOCH);
        SampleStatsRepair first = sample("c", INITIAL_SAMPLE, 100L);
        SampleStatsRepair successor = sample("c", NEW_SAMPLE, 200L);
        register(queue, first);
        SampleRepairRecord running = claimNext(queue);

        List<SampleRepairRecord> staged = queue.stage(Collections.singletonList(successor));
        Assertions.assertFalse(queue.ownsClaim(running));
        Assertions.assertFalse(queue.offerRecovered(first, EPOCH));
        queue.register(staged);
        Assertions.assertNull(queue.peekReady());
        queue.complete(running, State.RETRY_WAIT);

        SampleRepairRecord newClaim = claimNext(queue);
        Assertions.assertSame(successor, newClaim.repair);
        Assertions.assertNotEquals(running.id, newClaim.id);
        Assertions.assertEquals(1, newClaim.attempts);
        queue.complete(running, State.CANCELLED);
        Assertions.assertTrue(queue.ownsClaim(newClaim));
    }

    @Test
    void testDelayedRegistrationDoesNotReplaceNewSource() {
        SampleRepairQueue queue = new SampleRepairQueue(() -> true, () -> EPOCH);
        SampleStatsRepair older = sample("c", INITIAL_SAMPLE, 100L);
        SampleStatsRepair newer = sample("c", NEW_SAMPLE, 200L);
        List<SampleRepairRecord> oldEvents = queue.stage(Collections.singletonList(older));
        List<SampleRepairRecord> newEvents = queue.stage(Collections.singletonList(newer));
        queue.register(newEvents);
        queue.register(oldEvents);
        Assertions.assertFalse(queue.offerRecovered(older, EPOCH));
        Assertions.assertSame(newer, claimNext(queue).repair);
    }

    @Test
    void testMasterTermChangeDiscardsOldHandlesAndAllowsRediscovery() {
        AtomicLong epoch = new AtomicLong(EPOCH);
        SampleRepairQueue queue = new SampleRepairQueue(() -> true, epoch::get);
        SampleStatsRepair oldRepair = sample("c", INITIAL_SAMPLE, 100L);
        register(queue, oldRepair);
        SampleRepairRecord oldClaim = claimNext(queue);
        List<SampleRepairRecord> oldEvents = queue.stage(Collections.singletonList(sample("other", NEW_SAMPLE, 200L)));
        queue.markInterrupted(oldClaim);

        long newEpoch = epoch.incrementAndGet();
        Assertions.assertFalse(queue.offerRecovered(oldRepair, EPOCH));
        queue.register(oldEvents);
        Assertions.assertNull(queue.peekReady());
        Assertions.assertNull(queue.nextInterrupted());
        Assertions.assertFalse(queue.ownsClaim(oldClaim));
        Assertions.assertTrue(queue.offerRecovered(oldRepair, newEpoch));
        SampleRepairRecord newClaim = claimNext(queue);
        Assertions.assertEquals(newEpoch, newClaim.ownerEpoch);
        Assertions.assertNotEquals(oldClaim.id, newClaim.id);
        Assertions.assertEquals(1, newClaim.attempts);
        queue.complete(oldClaim, State.CANCELLED);
        queue.resolveInterrupted(oldClaim, EPOCH);
        Assertions.assertTrue(queue.ownsClaim(newClaim));
    }

    @Test
    void testPublisherLosingMasterCannotRegisterStagedRepairs() {
        AtomicBoolean master = new AtomicBoolean(true);
        SampleRepairQueue queue = new SampleRepairQueue(master::get, () -> EPOCH, master::get);
        SampleStatsRepair repair = sample("c", INITIAL_SAMPLE, 100L);
        List<SampleRepairRecord> staged = queue.stage(Collections.singletonList(repair));
        master.set(false);
        queue.register(staged);
        Assertions.assertFalse(queue.offerRecovered(repair, EPOCH));
        master.set(true);
        queue.register(staged);
        Assertions.assertNull(queue.peekReady());
        Assertions.assertTrue(queue.offerRecovered(repair, EPOCH));
    }

    @Test
    void testDisablingRepairPausesClaimsWithoutLosingQueueOrder() {
        AtomicBoolean enabled = new AtomicBoolean(true);
        SampleRepairQueue queue = new SampleRepairQueue(enabled::get, () -> EPOCH);
        SampleStatsRepair repair = sample("c", INITIAL_SAMPLE, 100L);
        register(queue, repair);
        SampleRepairRecord queued = queue.peekReady();
        enabled.set(false);
        Assertions.assertNull(queue.peekReady());
        Assertions.assertNull(queue.claim(queued));
        Assertions.assertFalse(queue.offerRecovered(sample("other", INITIAL_SAMPLE, 200L), EPOCH));
        enabled.set(true);
        Assertions.assertSame(queued, queue.peekReady());
    }

    @Test
    void testRecoveredOldCandidateRetainsOrderAndDoesNotExpire() {
        SampleRepairQueue queue = new SampleRepairQueue(() -> true, () -> EPOCH);
        long now = System.currentTimeMillis();
        SampleStatsRepair first = sample("older", INITIAL_SAMPLE, now - TimeUnit.DAYS.toMillis(2));
        register(queue, sample("recent", INITIAL_SAMPLE, now));
        Assertions.assertTrue(queue.offerRecovered(first, EPOCH));
        Assertions.assertSame(first, claimNext(queue).repair);
    }

    @Test
    void testInterruptedAttemptCanOnlyBeReleasedAfterSourceReplacement() {
        SampleRepairQueue queue = new SampleRepairQueue(() -> true, () -> EPOCH);
        SampleStatsRepair initial = sample("c", INITIAL_SAMPLE, 100L);
        SampleStatsRepair next = sample("c", NEW_SAMPLE, 200L);
        register(queue, initial);
        SampleRepairRecord claim = claimNext(queue);
        queue.resolveInterrupted(claim, EPOCH);
        Assertions.assertTrue(queue.ownsClaim(claim));
        queue.markInterrupted(claim);
        Assertions.assertSame(claim, queue.nextInterrupted());
        register(queue, next);
        Assertions.assertFalse(queue.offerRecovered(initial, EPOCH));
        Assertions.assertNull(queue.peekReady());

        queue.resolveInterrupted(claim, EPOCH - 1);
        Assertions.assertNull(queue.peekReady());
        queue.resolveInterrupted(claim, EPOCH);
        Assertions.assertNull(queue.nextInterrupted());
        Assertions.assertSame(next, claimNext(queue).repair);
    }

    @Test
    void testCapacityCountsReservationsButAllowsReplacementForTheSameColumn() {
        SampleRepairQueue queue = new SampleRepairQueue(() -> true, () -> EPOCH);
        List<SampleStatsRepair> candidates = new ArrayList<>();
        for (int i = 0; i < SampleRepairQueue.MAX_LIVE_COLUMNS + 1; i++) {
            candidates.add(sample("c" + i, INITIAL_SAMPLE, i));
        }
        List<SampleRepairRecord> reserved = queue.stage(candidates);
        Assertions.assertEquals(SampleRepairQueue.MAX_LIVE_COLUMNS, reserved.size());
        Assertions.assertFalse(queue.hasCapacity());
        Assertions.assertTrue(queue.stage(Collections.singletonList(candidates.get(reserved.size()))).isEmpty());
        Assertions.assertFalse(queue.offerRecovered(candidates.get(reserved.size()), EPOCH));

        SampleStatsRepair replacement = sample("c0", NEW_SAMPLE, 200L);
        register(queue, replacement);
        SampleRepairRecord running = claimNext(queue);
        Assertions.assertSame(replacement, running.repair);
        Assertions.assertFalse(queue.hasCapacity());
        queue.discard(reserved);
        Assertions.assertTrue(queue.hasCapacity());
        Assertions.assertTrue(queue.isTracked(replacement.columnKey));
    }

    @Test
    void testBoundedTerminalCacheDoesNotConsumeLiveCapacity() {
        SampleRepairQueue queue = new SampleRepairQueue(() -> true, () -> EPOCH);
        SampleStatsRepair oldest = sample("oldest", INITIAL_SAMPLE, 10L);
        register(queue, oldest);
        queue.complete(claimNext(queue), State.CANCELLED);
        for (int i = 0; i < SampleRepairQueue.MAX_TERMINAL_COLUMNS; i++) {
            register(queue, sample("c" + i, INITIAL_SAMPLE, i + 100L));
            queue.complete(claimNext(queue), State.SUCCEEDED);
        }
        Assertions.assertTrue(queue.hasCapacity());
        Assertions.assertFalse(queue.isTracked(oldest.columnKey));
        Assertions.assertTrue(queue.offerRecovered(oldest, EPOCH));
        Assertions.assertEquals(1, claimNext(queue).attempts);
        Assertions.assertTrue(queue.isTracked(sample("c0", INITIAL_SAMPLE, 100L).columnKey));
    }

    @Test
    void testSourceReadFailuresDoNotBlockOtherCandidatesIndefinitely() {
        SampleRepairQueue queue = new SampleRepairQueue(() -> true, () -> EPOCH);
        register(queue, sample("unreadable", INITIAL_SAMPLE, 100L), sample("healthy", INITIAL_SAMPLE, 200L));
        for (int attempt = 0; attempt < 3; attempt++) {
            SampleRepairRecord candidate = queue.peekReady();
            Assertions.assertEquals("unreadable", candidate.repair.key.colName);
            queue.failValidation(candidate);
        }
        Assertions.assertEquals("healthy", queue.peekReady().repair.key.colName);
    }

    @Test
    void testInvalidCandidateCanBeRediscovered() {
        SampleRepairQueue queue = new SampleRepairQueue(() -> true, () -> EPOCH);
        SampleStatsRepair repair = sample("c", INITIAL_SAMPLE, 100L);
        register(queue, repair);
        queue.invalidate(queue.peekReady());
        Assertions.assertFalse(queue.isTracked(repair.columnKey));
        Assertions.assertTrue(queue.offerRecovered(repair, EPOCH));
    }

    @Test
    void testUnavailableCloudComputeGroupIsReportedAsSourceReadFailure() throws ComputeGroupException {
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Mockito.when(context.getSessionVariable()).thenReturn(new SessionVariable());
        ComputeGroupException unavailable = new ComputeGroupException("No active compute group",
                FailedTypeEnum.COMPUTE_GROUPS_NO_ALIVE_BE);
        Mockito.when(context.getCloudCluster()).thenThrow(unavailable);
        new MockUp<Config>() {
            @Mock
            boolean isCloudMode() {
                return true;
            }
        };
        new MockUp<StatisticsUtil>() {
            @Mock
            AutoCloseConnectContext buildConnectContext(boolean useFileCache) {
                return new AutoCloseConnectContext(context);
            }
        };
        IllegalStateException thrown = Assertions.assertThrows(IllegalStateException.class,
                () -> StatisticsRepository.loadColStatsForRepair(0, 1, 17, -1, "c", 2));
        Assertions.assertSame(unavailable, thrown.getCause());
    }

    private static void register(SampleRepairQueue queue, SampleStatsRepair... repairs) {
        queue.register(queue.stage(Arrays.asList(repairs)));
    }

    private static SampleRepairRecord claimNext(SampleRepairQueue queue) {
        SampleRepairRecord ready = queue.peekReady();
        Assertions.assertNotNull(ready);
        SampleRepairRecord claim = queue.claim(ready);
        Assertions.assertNotNull(claim);
        return claim;
    }

    private static SampleStatsRepair sample(String column, String updateTime, long firstSeenMillis) {
        ColStatsData stats = new ColStatsData(new ResultRow(Arrays.asList(
                "71--1-" + column, "0", "1", "71", "-1", column, null,
                "200", "0", "200", "42", "100", "1600", updateTime)));
        return new SampleStatsRepair(stats, 17, 1, column.hashCode(), firstSeenMillis);
    }
}
