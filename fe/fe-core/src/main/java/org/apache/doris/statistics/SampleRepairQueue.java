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

import org.apache.doris.statistics.SampleRepairRecord.State;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.TreeSet;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/** In-memory automatic sample repairs scoped to one Master term. */
final class SampleRepairQueue {
    static final int MAX_LIVE_COLUMNS = 1024;
    static final int MAX_TERMINAL_COLUMNS = 4096;
    private static final int MAX_ATTEMPTS = 3;
    private static final Comparator<SampleRepairRecord> BY_AGE = Comparator
            .comparingLong((SampleRepairRecord record) -> record.firstSeenMillis)
            .thenComparingLong(record -> record.id);
    private static final Comparator<SampleRepairRecord> BY_ID = Comparator.comparingLong(record -> record.id);

    // The queue monitor protects each column's admission, execution and terminal state.
    private final Map<StatisticsCacheKey, ColumnRepairs> live = new HashMap<>();
    private final Map<StatisticsCacheKey, SampleRepairRecord> terminal = new LinkedHashMap<>();
    private final NavigableSet<SampleRepairRecord> ready = new TreeSet<>(BY_AGE);
    private final NavigableSet<SampleRepairRecord> interrupted = new TreeSet<>(BY_ID);
    private final NavigableSet<SampleRepairRecord> stopped = new TreeSet<>(BY_ID);
    private final BooleanSupplier enabledMaster;
    private final LongSupplier epoch;
    private final BooleanSupplier master;
    private long lastId;
    private boolean observedMaster;
    private long currentEpoch;
    private SampleRepairRecord interruptedCursor;
    private SampleRepairRecord stoppedCursor;

    private static final class ColumnRepairs {
        private SampleRepairRecord staged;
        private SampleRepairRecord latest;
        private SampleRepairRecord running;
    }

    SampleRepairQueue(BooleanSupplier enabledMaster, LongSupplier epoch) {
        this(enabledMaster, epoch, () -> true);
    }

    SampleRepairQueue(BooleanSupplier enabledMaster, LongSupplier epoch, BooleanSupplier master) {
        this.enabledMaster = enabledMaster;
        this.epoch = epoch;
        this.master = master;
    }

    synchronized boolean hasCapacity() {
        return isEnabledMaster() && live.size() < MAX_LIVE_COLUMNS;
    }

    synchronized boolean isTracked(StatisticsCacheKey columnKey) {
        return refreshMaster() && (live.containsKey(columnKey) || terminal.containsKey(columnKey));
    }

    // The publisher reserves the latest source in table publication order, before releasing its lock.
    synchronized List<SampleRepairRecord> stage(List<SampleStatsRepair> repairs) {
        if (repairs.isEmpty() || !isEnabledMaster()) {
            return Collections.emptyList();
        }
        Map<StatisticsCacheKey, SampleRepairRecord> batch = new LinkedHashMap<>();
        for (SampleStatsRepair repair : repairs) {
            StatisticsCacheKey key = repair.columnKey;
            ColumnRepairs column = live.get(key);
            if (column == null) {
                SampleRepairRecord previous = terminal.get(key);
                if (live.size() >= MAX_LIVE_COLUMNS || (previous != null && previous.repair.sameSource(repair))) {
                    continue;
                }
                column = new ColumnRepairs();
                live.put(key, column);
            }
            removeReady(column.latest);
            column.staged = newPending(repair);
            batch.put(key, column.staged);
        }
        return new ArrayList<>(batch.values());
    }

    synchronized void register(List<SampleRepairRecord> staged) {
        finishStaging(staged, isEnabledMaster());
    }

    synchronized void discard(List<SampleRepairRecord> staged) {
        refreshMaster();
        finishStaging(staged, false);
    }

    private void finishStaging(List<SampleRepairRecord> staged, boolean register) {
        for (SampleRepairRecord record : staged) {
            StatisticsCacheKey key = record.repair.columnKey;
            ColumnRepairs column = live.get(key);
            if (column == null || column.staged != record) {
                continue;
            }
            column.staged = null;
            SampleRepairRecord known = column.latest != null ? column.latest : terminal.get(key);
            if (register && (known == null || !known.repair.sameSource(record.repair))) {
                removeStopped(key);
                column.latest = record;
            }
            enqueueOrRelease(key, column);
        }
    }

    synchronized boolean offerRecovered(SampleStatsRepair repair, long observedEpoch) {
        StatisticsCacheKey key = repair.columnKey;
        if (!isEnabledMaster() || observedEpoch != currentEpoch || live.size() >= MAX_LIVE_COLUMNS
                || live.containsKey(key) || terminal.containsKey(key)) {
            return false;
        }
        ColumnRepairs column = new ColumnRepairs();
        column.latest = newPending(repair);
        live.put(key, column);
        ready.add(column.latest);
        return true;
    }

    synchronized SampleRepairRecord peekReady() {
        return isEnabledMaster() && !ready.isEmpty() ? ready.first() : null;
    }

    synchronized SampleRepairRecord claim(SampleRepairRecord expected) {
        ColumnRepairs column = takeReady(expected);
        if (column == null) {
            return null;
        }
        column.running = expected.start(currentEpoch);
        column.latest = column.running;
        return column.running;
    }

    synchronized boolean ownsClaim(SampleRepairRecord claim) {
        if (!refreshMaster()) {
            return false;
        }
        ColumnRepairs column = live.get(claim.repair.columnKey);
        return claim.ownerEpoch == currentEpoch && column != null && column.running == claim && column.latest == claim
                && (column.staged == null || column.staged.repair.sameSource(claim.repair));
    }

    synchronized void complete(SampleRepairRecord claim, State result) {
        if (!refreshMaster()) {
            return;
        }
        StatisticsCacheKey key = claim.repair.columnKey;
        ColumnRepairs column = live.get(key);
        if (column != null && column.running == claim) {
            finishAttempt(key, column, claim, result);
        }
    }

    private void finishAttempt(StatisticsCacheKey key, ColumnRepairs column, SampleRepairRecord claim, State result) {
        column.running = null;
        interrupted.remove(claim);
        if (column.latest == claim) {
            setOutcome(key, column, result == State.RETRY_WAIT ? retryOrExhaust(claim) : claim.withState(result));
        }
        enqueueOrRelease(key, column);
    }

    synchronized void invalidate(SampleRepairRecord expected) {
        updatePending(expected, false);
    }

    synchronized void failValidation(SampleRepairRecord expected) {
        updatePending(expected, true);
    }

    private void updatePending(SampleRepairRecord expected, boolean retry) {
        ColumnRepairs column = takeReady(expected);
        if (column == null) {
            return;
        }
        StatisticsCacheKey key = expected.repair.columnKey;
        SampleRepairRecord outcome = retry ? retryOrExhaust(expected.start(currentEpoch))
                : expected.withState(State.INVALID);
        setOutcome(key, column, outcome);
        enqueueOrRelease(key, column);
    }

    private ColumnRepairs takeReady(SampleRepairRecord expected) {
        if (!isEnabledMaster()) {
            return null;
        }
        ColumnRepairs column = live.get(expected.repair.columnKey);
        return column != null && column.latest == expected && ready.remove(expected) ? column : null;
    }

    synchronized void markInterrupted(SampleRepairRecord claim) {
        if (!refreshMaster()) {
            return;
        }
        ColumnRepairs column = live.get(claim.repair.columnKey);
        if (column != null && column.running == claim) {
            interrupted.add(claim);
        }
    }

    synchronized SampleRepairRecord nextInterrupted() {
        if (!isEnabledMaster()) {
            return null;
        }
        interruptedCursor = nextRecord(interrupted, interruptedCursor);
        return interruptedCursor;
    }

    // The caller verified that the original statistics have been replaced.
    synchronized void resolveInterrupted(SampleRepairRecord expected, long observedEpoch) {
        if (!isEnabledMaster() || observedEpoch != currentEpoch || !interrupted.contains(expected)) {
            return;
        }
        StatisticsCacheKey key = expected.repair.columnKey;
        ColumnRepairs column = live.get(key);
        if (column != null && column.running == expected) {
            finishAttempt(key, column, expected, State.INVALID);
        }
    }

    synchronized SampleRepairRecord nextStopped() {
        if (!isEnabledMaster()) {
            return null;
        }
        stoppedCursor = nextRecord(stopped, stoppedCursor);
        return stoppedCursor;
    }

    synchronized void forget(SampleRepairRecord expected) {
        StatisticsCacheKey key = expected.repair.columnKey;
        if (isEnabledMaster() && terminal.get(key) == expected) {
            removeStopped(key);
        }
    }

    private static SampleRepairRecord nextRecord(NavigableSet<SampleRepairRecord> records,
            SampleRepairRecord cursor) {
        if (records.isEmpty()) {
            return null;
        }
        SampleRepairRecord next = cursor == null ? null : records.higher(cursor);
        return next == null ? records.first() : next;
    }

    private SampleRepairRecord newPending(SampleStatsRepair repair) {
        return new SampleRepairRecord(repair, ++lastId, repair.firstSeenMillis, 0, currentEpoch, State.PENDING);
    }

    private static SampleRepairRecord retryOrExhaust(SampleRepairRecord record) {
        return record.withState(record.attempts >= MAX_ATTEMPTS ? State.EXHAUSTED : State.RETRY_WAIT);
    }

    private void setOutcome(StatisticsCacheKey key, ColumnRepairs column, SampleRepairRecord outcome) {
        column.latest = outcome.isPending() ? outcome : null;
        if (outcome.state == State.CANCELLED || outcome.state == State.EXHAUSTED || outcome.state == State.SUCCEEDED) {
            removeStopped(key);
            terminal.put(key, outcome);
            stopped.add(outcome);
            if (terminal.size() > MAX_TERMINAL_COLUMNS) {
                removeStopped(terminal.keySet().iterator().next());
            }
        }
    }

    private void enqueueOrRelease(StatisticsCacheKey key, ColumnRepairs column) {
        if (column.staged != null || column.running != null) {
            return;
        }
        if (column.latest == null) {
            live.remove(key);
        } else {
            ready.add(column.latest);
        }
    }

    private void removeReady(SampleRepairRecord record) {
        if (record != null) {
            ready.remove(record);
        }
    }

    private void removeStopped(StatisticsCacheKey key) {
        SampleRepairRecord previous = terminal.remove(key);
        if (previous != null) {
            stopped.remove(previous);
        }
    }

    private boolean isEnabledMaster() {
        return refreshMaster() && enabledMaster.getAsBoolean();
    }

    private boolean refreshMaster() {
        if (!master.getAsBoolean()) {
            if (observedMaster) {
                clear();
                observedMaster = false;
            }
            return false;
        }
        long actualEpoch = epoch.getAsLong();
        if (observedMaster && currentEpoch != actualEpoch) {
            clear();
        }
        observedMaster = true;
        currentEpoch = actualEpoch;
        return true;
    }

    private void clear() {
        live.clear();
        terminal.clear();
        ready.clear();
        interrupted.clear();
        stopped.clear();
        interruptedCursor = null;
        stoppedCursor = null;
        // Preserve the sequence across terms to distinguish delayed callbacks from current attempts.
    }
}
