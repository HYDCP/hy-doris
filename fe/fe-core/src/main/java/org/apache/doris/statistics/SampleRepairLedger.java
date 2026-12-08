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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/** Durable state and the bounded dispatch queue for automatic sample repairs. */
final class SampleRepairLedger {
    private static final int MAX_ATTEMPTS = 3;
    private static final int MAX_READY = 1024;
    private static final Comparator<SampleRepairRecord> ORDER = Comparator
            .comparingLong((SampleRepairRecord record) -> record.firstSeenMillis)
            .thenComparingLong(record -> record.id);
    private static final Comparator<SampleRepairRecord> BY_ID = Comparator.comparingLong(record -> record.id);

    // Serialize durable transitions separately from the state used by the scheduler and by publication checks.
    private final Object journalLock = new Object();
    private final Object stateLock = new Object();
    private final Map<StatisticsCacheKey, Long> stagedIds = new HashMap<>();
    private final Map<StatisticsCacheKey, SampleRepairRecord> latest = new HashMap<>();
    private final Map<StatisticsCacheKey, SampleRepairRecord> running = new HashMap<>();
    private final NavigableSet<SampleRepairRecord> pending = new TreeSet<>(ORDER);
    private final NavigableSet<SampleRepairRecord> ready = new TreeSet<>(ORDER);
    private final NavigableSet<SampleRepairRecord> activeAttempts = new TreeSet<>(BY_ID);
    private final NavigableSet<SampleRepairRecord> stopped = new TreeSet<>(BY_ID);
    private final Set<Long> interruptedAttempts = new HashSet<>();
    private final Consumer<SampleRepairJournal> writer;
    private final BooleanSupplier enabledMaster;
    private final LongSupplier epoch;
    private final BooleanSupplier master;
    private long lastId;
    private SampleRepairRecord recoveryCursor;
    private SampleRepairRecord cleanupCursor;

    SampleRepairLedger(Consumer<SampleRepairJournal> writer, BooleanSupplier enabledMaster, LongSupplier epoch) {
        this(writer, enabledMaster, epoch, () -> true);
    }

    SampleRepairLedger(Consumer<SampleRepairJournal> writer, BooleanSupplier enabledMaster, LongSupplier epoch,
            BooleanSupplier master) {
        this.writer = writer;
        this.enabledMaster = enabledMaster;
        this.epoch = epoch;
        this.master = master;
    }

    // Called in table publication order, before releasing the publication lock. No journal I/O here.
    SampleRepairJournal stage(List<SampleStatsRepair> repairs) {
        List<SampleRepairRecord> batch = new ArrayList<>(repairs.size());
        synchronized (stateLock) {
            for (SampleStatsRepair repair : repairs) {
                long id = ++lastId;
                stagedIds.put(repair.columnKey, id);
                batch.add(new SampleRepairRecord(repair, id, repair.firstSeenMillis, 0, 0, State.PENDING));
            }
        }
        return new SampleRepairJournal(batch);
    }

    void register(SampleRepairJournal staged) {
        synchronized (journalLock) {
            List<SampleRepairRecord> accepted = new ArrayList<>();
            if (enabledMaster.getAsBoolean()) {
                synchronized (stateLock) {
                    for (SampleRepairRecord record : staged.records) {
                        if (!Long.valueOf(record.id).equals(stagedIds.get(record.repair.columnKey))) {
                            continue;
                        }
                        SampleRepairRecord current = latest.get(record.repair.columnKey);
                        if (current == null || !current.repair.sameSource(record.repair)) {
                            accepted.add(record);
                        }
                    }
                }
                if (!accepted.isEmpty()) {
                    persist(new SampleRepairJournal(accepted));
                }
            }
            discard(staged);
        }
    }

    void discard(SampleRepairJournal staged) {
        synchronized (stateLock) {
            for (SampleRepairRecord record : staged.records) {
                stagedIds.remove(record.repair.columnKey, record.id);
            }
        }
    }

    void refill(int maxToRestore) {
        synchronized (stateLock) {
            for (int i = 0; i < maxToRestore && !pending.isEmpty(); i++) {
                if (ready.size() == MAX_READY) {
                    if (ORDER.compare(pending.first(), ready.last()) >= 0) {
                        break;
                    }
                    pending.add(ready.pollLast());
                }
                ready.add(pending.pollFirst());
            }
        }
    }

    SampleRepairRecord peekReady() {
        synchronized (stateLock) {
            return ready.isEmpty() ? null : ready.first();
        }
    }

    SampleRepairRecord claim(SampleRepairRecord expected) {
        synchronized (journalLock) {
            if (!enabledMaster.getAsBoolean()) {
                return null;
            }
            SampleRepairRecord claim;
            synchronized (stateLock) {
                if (latest.get(expected.repair.columnKey) != expected || !ready.contains(expected)
                        || running.containsKey(expected.repair.columnKey)
                        || stagedIds.containsKey(expected.repair.columnKey)) {
                    return null;
                }
                claim = expected.start(epoch.getAsLong());
            }
            persist(claim);
            return claim;
        }
    }

    boolean ownsClaim(SampleRepairRecord claim) {
        synchronized (stateLock) {
            return master.getAsBoolean() && claim.ownerEpoch == epoch.getAsLong()
                    && claim.sameAttempt(running.get(claim.repair.columnKey))
                    && latest.get(claim.repair.columnKey) == running.get(claim.repair.columnKey);
        }
    }

    void complete(SampleRepairRecord claim, State result) {
        synchronized (journalLock) {
            if (!master.getAsBoolean()) {
                return;
            }
            synchronized (stateLock) {
                if (claim.ownerEpoch != epoch.getAsLong() || !claim.sameAttempt(running.get(claim.repair.columnKey))) {
                    return;
                }
            }
            persist(result == State.RETRY_WAIT ? retryOrExhaust(claim) : claim.withState(result));
        }
    }

    void invalidate(SampleRepairRecord expected) {
        updateQueued(expected, expected.withState(State.INVALID));
    }

    void failValidation(SampleRepairRecord expected) {
        updateQueued(expected, retryOrExhaust(expected.start(epoch.getAsLong())));
    }

    private SampleRepairRecord retryOrExhaust(SampleRepairRecord record) {
        return record.withState(record.attempts >= MAX_ATTEMPTS ? State.EXHAUSTED : State.RETRY_WAIT);
    }

    private void updateQueued(SampleRepairRecord expected, SampleRepairRecord change) {
        synchronized (journalLock) {
            if (!enabledMaster.getAsBoolean()) {
                return;
            }
            synchronized (stateLock) {
                if (latest.get(expected.repair.columnKey) != expected || !expected.isPending()) {
                    return;
                }
            }
            persist(change);
        }
    }

    SampleRepairRecord nextInterrupted() {
        synchronized (stateLock) {
            if (activeAttempts.isEmpty()) {
                return null;
            }
            SampleRepairRecord next = recoveryCursor == null ? null : activeAttempts.higher(recoveryCursor);
            recoveryCursor = next == null ? activeAttempts.first() : next;
            return isInterrupted(recoveryCursor) ? recoveryCursor : null;
        }
    }

    void markInterrupted(SampleRepairRecord claim) {
        synchronized (stateLock) {
            if (claim.sameAttempt(running.get(claim.repair.columnKey))) {
                interruptedAttempts.add(claim.id);
            }
        }
    }

    private boolean isInterrupted(SampleRepairRecord claim) {
        return claim.ownerEpoch != epoch.getAsLong() || interruptedAttempts.contains(claim.id);
    }

    void resolveInterrupted(SampleRepairRecord claim) {
        synchronized (journalLock) {
            if (!enabledMaster.getAsBoolean()) {
                return;
            }
            synchronized (stateLock) {
                if (!isInterrupted(claim) || !claim.sameAttempt(running.get(claim.repair.columnKey))) {
                    return;
                }
            }
            persist(claim.withState(State.INVALID));
        }
    }

    SampleRepairRecord nextStopped() {
        synchronized (stateLock) {
            if (stopped.isEmpty()) {
                return null;
            }
            SampleRepairRecord next = cleanupCursor == null ? null : stopped.higher(cleanupCursor);
            cleanupCursor = next == null ? stopped.first() : next;
            return cleanupCursor;
        }
    }

    void forget(SampleRepairRecord expected) {
        synchronized (journalLock) {
            if (!enabledMaster.getAsBoolean()) {
                return;
            }
            synchronized (stateLock) {
                if (latest.get(expected.repair.columnKey) != expected || !stopped.contains(expected)) {
                    return;
                }
            }
            persist(expected.withState(State.REMOVED));
        }
    }

    private void persist(SampleRepairRecord change) {
        persist(new SampleRepairJournal(Collections.singletonList(change)));
    }

    private void persist(SampleRepairJournal journal) {
        writer.accept(journal);
        replay(journal);
    }

    void replay(SampleRepairJournal journal) {
        synchronized (stateLock) {
            for (SampleRepairRecord change : journal.records) {
                apply(change);
            }
        }
    }

    private void apply(SampleRepairRecord change) {
        lastId = Math.max(lastId, change.id);
        StatisticsCacheKey key = change.repair.columnKey;
        SampleRepairRecord active = running.get(key);
        if (change.state == State.RUNNING) {
            if (active != null) {
                activeAttempts.remove(active);
            }
            running.put(key, change);
            activeAttempts.add(change);
        } else if (change.sameAttempt(active)) {
            running.remove(key);
            activeAttempts.remove(active);
            interruptedAttempts.remove(active.id);
        }

        SampleRepairRecord previous = latest.get(key);
        if (previous != null) {
            pending.remove(previous);
            ready.remove(previous);
            stopped.remove(previous);
        }
        if (previous == null || previous.id <= change.id) {
            // Only a source that may still have been left unchanged needs a terminal marker.
            if (change.state == State.REMOVED || change.state == State.SUCCEEDED || change.state == State.INVALID) {
                latest.remove(key);
            } else {
                latest.put(key, change);
            }
        }

        SampleRepairRecord current = latest.get(key);
        if (current != null) {
            if (current.isPending() && !running.containsKey(key)) {
                pending.add(current);
            } else if (current.state == State.CANCELLED || current.state == State.EXHAUSTED) {
                stopped.add(current);
            }
        }
    }

    SampleRepairJournal snapshot() {
        synchronized (stateLock) {
            // An older claim can still be running while the latest source waits for it to finish.
            List<SampleRepairRecord> records = new ArrayList<>(latest.size() + running.size());
            for (SampleRepairRecord active : running.values()) {
                if (latest.get(active.repair.columnKey) != active) {
                    records.add(active);
                }
            }
            records.addAll(latest.values());
            return new SampleRepairJournal(records);
        }
    }
}
