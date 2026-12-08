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
import org.apache.doris.statistics.SampleStatsRepair.SourceStatus;
import org.apache.doris.statistics.util.StatisticsUtil;

import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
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

class SampleRepairLedgerTest {
    private static final String INITIAL_SAMPLE = "2026-12-08 01:10:00";
    private static final String NEW_SAMPLE = "2026-12-08 01:10:01";

    @Test
    void testFailedJournalRegistrationCannotBeDispatched() throws IOException {
        AtomicBoolean failWrite = new AtomicBoolean(true);
        List<SampleRepairJournal> edits = new ArrayList<>();
        SampleRepairLedger ledger = new SampleRepairLedger(edit -> {
            if (failWrite.get()) {
                throw new IllegalStateException("journal unavailable");
            }
            edits.add(edit);
        }, () -> true, () -> 7L);
        SampleStatsRepair repair = sample("c", INITIAL_SAMPLE);

        Assertions.assertThrows(IllegalStateException.class, () -> register(ledger, repair));
        ledger.refill(10);
        Assertions.assertNull(ledger.peekReady());
        Assertions.assertTrue(ledger.snapshot().isEmpty());

        failWrite.set(false);
        register(ledger, repair);
        Assertions.assertEquals(1, edits.size());
        SampleRepairLedger recovered = new SampleRepairLedger(edit -> { }, () -> true, () -> 8L);
        recovered.replay(roundTrip(edits.get(0)));
        recovered.refill(10);
        Assertions.assertNotNull(recovered.peekReady());
        Assertions.assertEquals(repair.key, recovered.peekReady().repair.key);
    }

    @Test
    void testRepeatedRegistrationAndRefillDoNotReplaceQueuedOrRunningCandidate() {
        List<SampleRepairJournal> edits = new ArrayList<>();
        SampleRepairLedger ledger = new SampleRepairLedger(edits::add, () -> true, () -> 7L);
        register(ledger, sample("c", INITIAL_SAMPLE));
        ledger.refill(1);
        SampleRepairRecord queued = ledger.peekReady();
        Assertions.assertNotNull(queued);
        register(ledger, sample("c", INITIAL_SAMPLE));
        ledger.refill(1);
        Assertions.assertEquals(queued.id, ledger.peekReady().id);
        Assertions.assertEquals(queued.firstSeenMillis, ledger.peekReady().firstSeenMillis);
        Assertions.assertEquals(1, edits.size());

        SampleRepairRecord claim = ledger.claim(queued);
        Assertions.assertNotNull(claim);
        register(ledger, sample("c", INITIAL_SAMPLE));
        ledger.refill(1);
        Assertions.assertNull(ledger.peekReady());
        Assertions.assertNull(ledger.claim(queued));
        Assertions.assertTrue(ledger.ownsClaim(claim));
        Assertions.assertEquals(2, edits.size());
        Assertions.assertEquals(1, claim.attempts);
    }

    @Test
    void testConcurrentClaimsCannotStartTheSameRepairTwice() throws Exception {
        AtomicBoolean blockWriter = new AtomicBoolean(false);
        CountDownLatch claimWriting = new CountDownLatch(1);
        CountDownLatch finishWrite = new CountDownLatch(1);
        SampleRepairLedger ledger = new SampleRepairLedger(edit -> {
            if (blockWriter.get()) {
                claimWriting.countDown();
                await(finishWrite);
            }
        }, () -> true, () -> 7L);
        register(ledger, sample("c", INITIAL_SAMPLE));
        ledger.refill(1);
        SampleRepairRecord queued = ledger.peekReady();
        Assertions.assertNotNull(queued);

        ExecutorService threads = Executors.newFixedThreadPool(2);
        try {
            blockWriter.set(true);
            Future<SampleRepairRecord> first = threads.submit(() -> ledger.claim(queued));
            Assertions.assertTrue(claimWriting.await(10, TimeUnit.SECONDS));
            // An I/O wait in the journal writer must not pin the lock used to inspect the ready index.
            threads.submit(ledger::peekReady).get(10, TimeUnit.SECONDS);
            CountDownLatch secondStarted = new CountDownLatch(1);
            Future<SampleRepairRecord> competing = threads.submit(() -> {
                secondStarted.countDown();
                ledger.refill(1);
                return ledger.claim(queued);
            });
            Assertions.assertTrue(secondStarted.await(10, TimeUnit.SECONDS));
            finishWrite.countDown();
            Assertions.assertTrue(ledger.ownsClaim(first.get(10, TimeUnit.SECONDS)));
            Assertions.assertNull(competing.get(10, TimeUnit.SECONDS));
            Assertions.assertNull(ledger.peekReady());
        } finally {
            finishWrite.countDown();
            threads.shutdownNow();
        }
    }

    @Test
    void testReplayPreservesRetryBudgetAndCancellation() throws IOException {
        List<SampleRepairJournal> edits = new ArrayList<>();
        SampleRepairLedger oldMaster = new SampleRepairLedger(edits::add, () -> true, () -> 7L);
        register(oldMaster, sample("exhausted", INITIAL_SAMPLE));
        SampleRepairRecord original = claimNext(oldMaster);
        oldMaster.complete(original, State.RETRY_WAIT);
        SampleRepairJournal image = roundTrip(oldMaster.snapshot());
        edits.clear();

        SampleRepairRecord second = claimNext(oldMaster);
        Assertions.assertEquals(2, second.attempts);
        oldMaster.complete(second, State.RETRY_WAIT);
        SampleRepairRecord third = claimNext(oldMaster);
        Assertions.assertEquals(3, third.attempts);
        oldMaster.complete(third, State.RETRY_WAIT);
        register(oldMaster, sample("cancelled", INITIAL_SAMPLE));
        oldMaster.complete(claimNext(oldMaster), State.CANCELLED);

        SampleRepairLedger recovered = new SampleRepairLedger(edit -> { }, () -> true, () -> 8L);
        recovered.replay(image);
        for (SampleRepairJournal edit : edits) {
            recovered.replay(roundTrip(edit));
        }
        register(recovered, sample("exhausted", INITIAL_SAMPLE), sample("cancelled", INITIAL_SAMPLE));
        recovered.refill(10);
        Assertions.assertNull(recovered.peekReady());

        SampleRepairLedger imageOnly = new SampleRepairLedger(edit -> { }, () -> true, () -> 8L);
        imageOnly.replay(image);
        SampleRepairRecord recoveredRetry = claimNext(imageOnly);
        Assertions.assertEquals(original.id, recoveredRetry.id);
        Assertions.assertEquals(original.firstSeenMillis, recoveredRetry.firstSeenMillis);
        Assertions.assertEquals(2, recoveredRetry.attempts);
    }

    @Test
    void testLateCompletionCannotReplaceSuccessor() {
        SampleRepairLedger ledger = new SampleRepairLedger(edit -> { }, () -> true, () -> 7L);
        register(ledger, sample("c", INITIAL_SAMPLE));
        SampleRepairRecord original = claimNext(ledger);
        register(ledger, sample("c", NEW_SAMPLE));
        ledger.refill(10);
        Assertions.assertNull(ledger.peekReady());

        ledger.complete(original, State.SUCCEEDED);
        SampleRepairRecord successor = claimNext(ledger);
        Assertions.assertNotEquals(original.id, successor.id);
        Assertions.assertTrue(successor.repair.matches(sourceStats("c", NEW_SAMPLE)));
        Assertions.assertEquals(1, successor.attempts);
        ledger.complete(original, State.CANCELLED);
        Assertions.assertTrue(ledger.ownsClaim(successor));
    }

    @Test
    void testDelayedRegistrationCannotReplaceNewerStagedSample() {
        SampleRepairLedger ledger = new SampleRepairLedger(edit -> { }, () -> true, () -> 7L);
        SampleRepairJournal older = ledger.stage(Collections.singletonList(sample("c", INITIAL_SAMPLE)));
        SampleRepairJournal newer = ledger.stage(Collections.singletonList(sample("c", NEW_SAMPLE)));

        ledger.register(newer);
        ledger.register(older);
        SampleRepairRecord claim = claimNext(ledger);
        Assertions.assertTrue(claim.repair.matches(sourceStats("c", NEW_SAMPLE)));
    }

    @Test
    void testDisablingRepairPausesClaimsWithoutLosingQueueOrder() {
        AtomicBoolean enabled = new AtomicBoolean(true);
        List<SampleRepairJournal> edits = new ArrayList<>();
        SampleRepairLedger ledger = new SampleRepairLedger(edits::add, enabled::get, () -> 7L);
        register(ledger, sample("c", INITIAL_SAMPLE));
        ledger.refill(1);
        SampleRepairRecord queued = ledger.peekReady();
        Assertions.assertNotNull(queued);

        enabled.set(false);
        Assertions.assertNull(ledger.claim(queued));
        ledger.refill(1);
        Assertions.assertEquals(1, edits.size());

        enabled.set(true);
        SampleRepairRecord claim = claimNext(ledger);
        Assertions.assertEquals(queued.id, claim.id);
        Assertions.assertEquals(queued.firstSeenMillis, claim.firstSeenMillis);
        Assertions.assertEquals(1, claim.attempts);
    }

    @Test
    void testRecoveryKeepsARegisteredCandidateBeyondItsFormerExpiry() throws IOException {
        SampleStatsRepair repair = sample("c", INITIAL_SAMPLE);
        long firstSeen = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(2);
        SampleRepairRecord pending = new SampleRepairRecord(repair, 9L, firstSeen, 0, 0L, State.PENDING);
        SampleRepairLedger recovered = new SampleRepairLedger(edit -> { }, () -> true, () -> 8L);
        recovered.replay(roundTrip(new SampleRepairJournal(Collections.singletonList(pending))));

        SampleRepairRecord claim = claimNext(recovered);
        Assertions.assertEquals(pending.id, claim.id);
        Assertions.assertEquals(firstSeen, claim.firstSeenMillis);
    }

    @Test
    void testRecoveredCurrentSourceRetriesAfterGraceWithoutSpendingAnAttempt() throws IOException {
        SampleRepairLedger oldMaster = new SampleRepairLedger(edit -> { }, () -> true, () -> 7L);
        register(oldMaster, sample("c", INITIAL_SAMPLE));
        SampleRepairRecord oldClaim = claimNext(oldMaster);
        List<SampleRepairJournal> edits = new ArrayList<>();
        SampleRepairLedger recovered = new SampleRepairLedger(edits::add, () -> true, () -> 8L);
        recovered.replay(roundTrip(oldMaster.snapshot()));

        register(recovered, sample("c", INITIAL_SAMPLE));
        SampleRepairRecord interrupted = recovered.nextInterrupted();
        Assertions.assertTrue(oldClaim.sameAttempt(interrupted));
        long interval = SampleRepairLedger.RECONCILIATION_INTERVAL_NANOS;
        recovered.reconcileInterrupted(interrupted, SourceStatus.REPLACED, 7L, 5L);
        Assertions.assertTrue(oldClaim.sameAttempt(recovered.nextInterrupted()));
        recovered.reconcileInterrupted(interrupted, SourceStatus.UNKNOWN, 8L, 10L);
        long firstMatch = 10L + interval;
        recovered.reconcileInterrupted(interrupted, SourceStatus.CURRENT, 8L, firstMatch);
        recovered.reconcileInterrupted(interrupted, SourceStatus.CURRENT, 8L, firstMatch + interval - 1);
        recovered.reconcileInterrupted(interrupted, SourceStatus.UNKNOWN, 8L, firstMatch + interval);
        recovered.refill(10);
        Assertions.assertNull(recovered.peekReady());
        Assertions.assertFalse(recovered.ownsClaim(oldClaim));
        Assertions.assertTrue(edits.isEmpty());

        recovered.reconcileInterrupted(interrupted, SourceStatus.CURRENT, 8L, firstMatch + interval);
        recovered.refill(10);
        SampleRepairRecord retry = recovered.peekReady();
        Assertions.assertNotNull(retry);
        Assertions.assertEquals(State.RETRY_WAIT, retry.state);
        Assertions.assertEquals(oldClaim.id, retry.id);
        Assertions.assertEquals(oldClaim.firstSeenMillis, retry.firstSeenMillis);
        Assertions.assertEquals(oldClaim.attempts, retry.attempts);
        Assertions.assertEquals(1, edits.size());

        SampleRepairRecord newClaim = claimNext(recovered);
        Assertions.assertEquals(2, newClaim.attempts);
        Assertions.assertEquals(8L, newClaim.ownerEpoch);
        recovered.complete(oldClaim, State.CANCELLED);
        recovered.reconcileInterrupted(interrupted, SourceStatus.REPLACED, 8L, firstMatch + 2 * interval);
        Assertions.assertTrue(recovered.ownsClaim(newClaim));
        Assertions.assertEquals(2, edits.size());
    }

    @Test
    void testSameMasterInterruptDoesNotRetryWhileTheOriginalWorkerMayStillBeRunning() {
        List<SampleRepairJournal> edits = new ArrayList<>();
        SampleRepairLedger ledger = new SampleRepairLedger(edits::add, () -> true, () -> 7L);
        register(ledger, sample("c", INITIAL_SAMPLE));
        SampleRepairRecord claim = claimNext(ledger);
        ledger.markInterrupted(claim);
        Assertions.assertTrue(claim.sameAttempt(ledger.nextInterrupted()));

        long interval = SampleRepairLedger.RECONCILIATION_INTERVAL_NANOS;
        ledger.reconcileInterrupted(claim, SourceStatus.CURRENT, 7L, 10L);
        ledger.reconcileInterrupted(claim, SourceStatus.CURRENT, 7L, 10L + 2 * interval);
        ledger.refill(10);
        Assertions.assertNull(ledger.peekReady());
        Assertions.assertTrue(ledger.ownsClaim(claim));
        Assertions.assertEquals(2, edits.size());
    }

    @Test
    void testLocalJournalRestartCanRecoverAReplayedClaimAtTheSameEpoch() throws IOException {
        SampleRepairLedger original = new SampleRepairLedger(edit -> { }, () -> true, () -> 0L);
        register(original, sample("c", INITIAL_SAMPLE));
        SampleRepairRecord oldClaim = claimNext(original);
        SampleRepairLedger restarted = new SampleRepairLedger(edit -> { }, () -> true, () -> 0L);
        restarted.replay(roundTrip(original.snapshot()));
        SampleRepairRecord interrupted = restarted.nextInterrupted();
        Assertions.assertTrue(oldClaim.sameAttempt(interrupted));
        Assertions.assertFalse(restarted.ownsClaim(interrupted));

        restarted.reconcileInterrupted(interrupted, SourceStatus.CURRENT, 0L, 10L);
        restarted.refill(1);
        Assertions.assertNull(restarted.peekReady());
        restarted.reconcileInterrupted(interrupted, SourceStatus.CURRENT, 0L,
                10L + SampleRepairLedger.RECONCILIATION_INTERVAL_NANOS);

        SampleRepairRecord newClaim = claimNext(restarted);
        Assertions.assertEquals(oldClaim.id, newClaim.id);
        Assertions.assertEquals(2, newClaim.attempts);
        Assertions.assertTrue(restarted.ownsClaim(newClaim));
    }

    @Test
    void testThirdInterruptedAttemptExhaustsRetryBudgetAfterGrace() throws IOException {
        SampleRepairLedger oldMaster = new SampleRepairLedger(edit -> { }, () -> true, () -> 7L);
        register(oldMaster, sample("c", INITIAL_SAMPLE));
        oldMaster.complete(claimNext(oldMaster), State.RETRY_WAIT);
        oldMaster.complete(claimNext(oldMaster), State.RETRY_WAIT);
        SampleRepairRecord lastClaim = claimNext(oldMaster);
        Assertions.assertEquals(3, lastClaim.attempts);
        SampleRepairLedger recovered = new SampleRepairLedger(edit -> { }, () -> true, () -> 8L);
        recovered.replay(roundTrip(oldMaster.snapshot()));
        SampleRepairRecord interrupted = recovered.nextInterrupted();
        Assertions.assertTrue(lastClaim.sameAttempt(interrupted));

        long interval = SampleRepairLedger.RECONCILIATION_INTERVAL_NANOS;
        recovered.reconcileInterrupted(interrupted, SourceStatus.CURRENT, 8L, 10L);
        recovered.reconcileInterrupted(interrupted, SourceStatus.CURRENT, 8L, 10L + interval);
        Assertions.assertNull(recovered.nextInterrupted());
        SampleRepairRecord exhausted = recovered.nextStopped();
        Assertions.assertNotNull(exhausted);
        Assertions.assertEquals(State.EXHAUSTED, exhausted.state);
        Assertions.assertEquals(lastClaim.attempts, exhausted.attempts);

        SampleRepairLedger laterMaster = new SampleRepairLedger(edit -> { }, () -> true, () -> 9L);
        laterMaster.replay(roundTrip(recovered.snapshot()));
        register(laterMaster, sample("c", INITIAL_SAMPLE));
        laterMaster.refill(10);
        Assertions.assertNull(laterMaster.peekReady());
    }

    @Test
    void testSourceReadFailuresDoNotBlockOtherCandidatesIndefinitely() {
        SampleRepairLedger ledger = new SampleRepairLedger(edit -> { }, () -> true, () -> 7L);
        register(ledger, sample("unreadable", INITIAL_SAMPLE), sample("healthy", INITIAL_SAMPLE));
        for (int attempt = 0; attempt < 3; attempt++) {
            ledger.refill(2);
            SampleRepairRecord candidate = ledger.peekReady();
            Assertions.assertEquals("unreadable", candidate.repair.key.colName);
            ledger.failValidation(candidate);
        }
        ledger.refill(2);
        Assertions.assertEquals("healthy", ledger.peekReady().repair.key.colName);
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

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testRecoveredSuccessorWaitsUntilTheOldAttemptIsResolved(boolean replacedBeforeGrace) throws IOException {
        SampleRepairLedger oldMaster = new SampleRepairLedger(edit -> { }, () -> true, () -> 7L);
        register(oldMaster, sample("c", INITIAL_SAMPLE));
        SampleRepairRecord oldClaim = claimNext(oldMaster);
        register(oldMaster, sample("c", NEW_SAMPLE));
        SampleRepairLedger recovered = new SampleRepairLedger(edit -> { }, () -> true, () -> 8L);
        recovered.replay(roundTrip(oldMaster.snapshot()));

        SampleRepairRecord interrupted = recovered.nextInterrupted();
        Assertions.assertTrue(oldClaim.sameAttempt(interrupted));
        recovered.reconcileInterrupted(interrupted, SourceStatus.CURRENT, 8L, 10L);
        recovered.refill(10);
        Assertions.assertNull(recovered.peekReady());
        recovered.reconcileInterrupted(interrupted, replacedBeforeGrace ? SourceStatus.REPLACED : SourceStatus.CURRENT,
                8L, replacedBeforeGrace ? 11L : 10L + SampleRepairLedger.RECONCILIATION_INTERVAL_NANOS);

        SampleRepairRecord successor = claimNext(recovered);
        Assertions.assertNotEquals(oldClaim.id, successor.id);
        Assertions.assertEquals(8L, successor.ownerEpoch);
        Assertions.assertTrue(successor.repair.matches(sourceStats("c", NEW_SAMPLE)));
    }

    private static void register(SampleRepairLedger ledger, SampleStatsRepair... repairs) {
        ledger.register(ledger.stage(Arrays.asList(repairs)));
    }

    private static SampleRepairRecord claimNext(SampleRepairLedger ledger) {
        ledger.refill(10);
        SampleRepairRecord ready = ledger.peekReady();
        Assertions.assertNotNull(ready);
        SampleRepairRecord claim = ledger.claim(ready);
        Assertions.assertNotNull(claim);
        return claim;
    }

    private static void await(CountDownLatch latch) {
        try {
            Assertions.assertTrue(latch.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError(exception);
        }
    }

    private static SampleRepairJournal roundTrip(SampleRepairJournal journal) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(buffer)) {
            journal.write(out);
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(buffer.toByteArray()))) {
            return SampleRepairJournal.read(in);
        }
    }

    private static SampleStatsRepair sample(String column, String updateTime) {
        return new SampleStatsRepair(sourceStats(column, updateTime), 17, 1, column.hashCode());
    }

    private static ColStatsData sourceStats(String column, String updateTime) {
        return new ColStatsData(new ResultRow(Arrays.asList(
                "71--1-" + column, "0", "1", "71", "-1", column, null,
                "200", "0", "200", "42", "100", "1600", updateTime)));
    }
}
