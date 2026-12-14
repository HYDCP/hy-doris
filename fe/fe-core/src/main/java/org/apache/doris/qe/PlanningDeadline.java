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

    static PlanningDeadline inactive() {
        return INACTIVE;
    }

    public static PlanningDeadline withTimeout(long timeout, TimeUnit unit) {
        PlanningDeadline deadline = new PlanningDeadline();
        deadline.initialize(unit.toNanos(timeout), null);
        return deadline;
    }

    synchronized void initialize(long budgetNanos, Long forwardedDeadlineNanos) {
        if (deadlineNanos == null) {
            long now = System.nanoTime();
            long remaining = budgetNanos - (now - startedNanos);
            if (forwardedDeadlineNanos != null) {
                remaining = Math.min(remaining, forwardedDeadlineNanos - now);
            }
            deadlineNanos = now + remaining;
        }
    }

    public boolean isActive() {
        return deadlineNanos != null;
    }

    TerminalException getTerminal() {
        return terminal;
    }

    public void check() {
        remainingNanos();
    }

    public long remainingNanos() {
        Long deadline = deadlineNanos;
        if (deadline == null) {
            return Long.MAX_VALUE;
        }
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
        if (!isActive()) {
            return table.tryReadLock(timeout, unit);
        }
        long lockDeadline = System.nanoTime() + unit.toNanos(timeout);
        try {
            while (true) {
                long remaining = Math.min(remainingNanos(), lockDeadline - System.nanoTime());
                if (remaining <= 0) {
                    return false;
                }
                if (table.tryReadLockInterruptibly(Math.min(remaining, LOCK_POLL_NANOS), TimeUnit.NANOSECONDS)) {
                    try {
                        check();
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

        public Status getStatus() {
            return new Status(status);
        }
    }
}
