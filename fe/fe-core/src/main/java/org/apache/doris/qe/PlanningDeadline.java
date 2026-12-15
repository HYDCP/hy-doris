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

import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Status;
import org.apache.doris.thrift.TStatusCode;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** One monotonic deadline and cancellation reason for a statement's external planning attempts. */
public final class PlanningDeadline {
    private static final Logger LOG = LogManager.getLogger(PlanningDeadline.class);
    private static final long LOCK_POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

    private static final PlanningDeadline INACTIVE = new PlanningDeadline();
    private final long startedNanos = System.nanoTime();
    private final List<Runnable> cancelActions = new ArrayList<>();
    private volatile Long deadlineNanos;
    private volatile TerminalException terminal;

    PlanningDeadline() {
    }

    public static PlanningDeadline forContext(ConnectContext context) {
        StmtExecutor executor = context == null ? null : context.getExecutor();
        return executor == null ? INACTIVE : executor.getPlanningDeadline();
    }

    public static PlanningDeadline withTimeout(long timeout, TimeUnit unit) {
        PlanningDeadline deadline = new PlanningDeadline();
        deadline.initialize(unit.toNanos(timeout), null);
        return deadline;
    }

    synchronized void initialize(long budgetNanos, Long forwardedDeadlineNanos) {
        if (deadlineNanos == null) {
            deadlineNanos = computeDeadline(budgetNanos, forwardedDeadlineNanos);
        }
    }

    private long computeDeadline(long budgetNanos, Long forwardedDeadlineNanos) {
        long now = System.nanoTime();
        long remaining = budgetNanos - (now - startedNanos);
        if (forwardedDeadlineNanos != null) {
            remaining = Math.min(remaining, forwardedDeadlineNanos - now);
        }
        return now + remaining;
    }

    Long forwardingBudgetMillis(int timeoutSeconds) {
        TerminalException stopped = terminal;
        if (stopped != null) {
            throw stopped;
        }
        if (timeoutSeconds <= 0) {
            return null;
        }
        long remaining = TimeUnit.SECONDS.toNanos(timeoutSeconds) - (System.nanoTime() - startedNanos);
        return Math.max(0L, TimeUnit.NANOSECONDS.toMillis(remaining));
    }

    public boolean isActive() {
        return deadlineNanos != null;
    }

    // queryRetry resets the connection timer and restores session variables between attempts.
    // Only disregard a shorter session timeout while both clocks are within the admitted budget.
    boolean withinOriginalBudget(long elapsedMillis) {
        Long deadline = deadlineNanos;
        return deadline != null && deadline - System.nanoTime() > 0
                && TimeUnit.MILLISECONDS.toNanos(elapsedMillis) < deadline - startedNanos;
    }

    TerminalException getTerminal() {
        return terminal;
    }

    public void check() {
        remainingNanos();
    }

    public long remainingNanos() {
        Long deadline = deadlineNanos;
        return deadline == null ? Long.MAX_VALUE : remainingNanos(deadline);
    }

    private long remainingNanos(long deadline) {
        TerminalException stopped = terminal;
        if (stopped != null) {
            throw stopped;
        }
        if (Thread.currentThread().isInterrupted()) {
            throw cancel(new Status(TStatusCode.CANCELLED, "Interrupted during external split planning"));
        }
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
            throw timeout();
        }
        return remaining;
    }

    public TerminalException timeout() {
        return cancel(new Status(TStatusCode.TIMEOUT, "Query timed out during external split planning"));
    }

    public TerminalException cancel(Status reason) {
        if (this == INACTIVE) {
            return new TerminalException(reason);
        }
        List<Runnable> actions;
        TerminalException stopped;
        synchronized (this) {
            if (terminal != null) {
                return terminal;
            }
            stopped = new TerminalException(reason);
            terminal = stopped;
            actions = new ArrayList<>(cancelActions);
            cancelActions.clear();
        }
        actions.forEach(PlanningDeadline::runCancellation);
        return stopped;
    }

    public Registration onCancel(Runnable action) {
        if (!isActive()) {
            return () -> {};
        }
        synchronized (this) {
            if (terminal == null) {
                cancelActions.add(action);
                return () -> unregister(action);
            }
        }
        runCancellation(action);
        return () -> {};
    }

    private synchronized void unregister(Runnable action) {
        cancelActions.remove(action);
    }

    private static void runCancellation(Runnable action) {
        try {
            action.run();
        } catch (RuntimeException e) {
            LOG.warn("Failed to cancel external split planning task", e);
        }
    }

    public boolean tryReadLock(TableIf table, long timeout, TimeUnit unit) {
        Long deadline = deadlineNanos;
        return deadline == null ? table.tryReadLock(timeout, unit)
                : tryReadLockUntil(table, unit.toNanos(timeout), deadline);
    }

    // Before admission, bound only the normalization lock. Do not activate planning for an ineligible plan.
    boolean tryReadLockPaimonTarget(TableIf table, long budgetNanos, Long forwardedDeadlineNanos) {
        Long deadline = deadlineNanos;
        return tryReadLockUntil(table, TimeUnit.MINUTES.toNanos(1),
                deadline == null ? computeDeadline(budgetNanos, forwardedDeadlineNanos) : deadline);
    }

    private boolean tryReadLockUntil(TableIf table, long timeoutNanos, long deadline) {
        long lockDeadline = System.nanoTime() + timeoutNanos;
        try {
            while (true) {
                long remaining = Math.min(remainingNanos(deadline), lockDeadline - System.nanoTime());
                if (remaining <= 0) {
                    return false;
                }
                if (table.tryReadLockInterruptibly(Math.min(remaining, LOCK_POLL_NANOS), TimeUnit.NANOSECONDS)) {
                    try {
                        remainingNanos(deadline);
                        return true;
                    } catch (TerminalException e) {
                        table.readUnlock();
                        throw e;
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw cancel(new Status(TStatusCode.CANCELLED, "Interrupted waiting for a planning table lock"));
        }
    }

    public static TerminalException terminalCause(Throwable error) {
        while (error != null) {
            if (error instanceof TerminalException) {
                return (TerminalException) error;
            }
            error = error.getCause();
        }
        return null;
    }

    public interface Registration extends AutoCloseable {
        @Override
        void close();
    }

    /** Carries the first terminal state through optimizer and DML exception handling. */
    public static final class TerminalException extends RuntimeException {
        private final Status status;

        private TerminalException(Status status) {
            super(status.getErrorMsg());
            this.status = new Status(status);
        }

        public TerminalException withMessageSuffix(String suffix) {
            return suffix.isEmpty() ? this
                    : new TerminalException(new Status(status.getErrorCode(), status.getErrorMsg() + suffix));
        }

        public Status getStatus() {
            return new Status(status);
        }
    }
}
