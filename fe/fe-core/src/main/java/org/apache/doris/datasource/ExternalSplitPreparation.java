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

import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.UserException;
import org.apache.doris.metric.LongCounterMetric;
import org.apache.doris.metric.Metric.MetricUnit;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.qe.PlanningDeadline;

import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Run blocking connector work with a bounded queue and a statement-owned wait. */
public final class ExternalSplitPreparation {
    private static final ThreadPoolExecutor WORKERS = ThreadPoolManager.newDaemonFixedThreadPool(
            8, 64, "ExternalSplitPreparation", false, new ThreadPoolExecutor.AbortPolicy());

    public static final LongCounterMetric PREPARE = counter("prepare", "Paimon split preparation attempts");
    public static final LongCounterMetric REUSE = counter("reuse", "Paimon scan requests reusing prepared splits");
    public static final LongCounterMetric RETRY = counter("retry", "Paimon planning retries");
    public static final LongCounterMetric TIMEOUT = counter("timeout", "Paimon planning timeouts");
    public static final LongCounterMetric CANCEL = counter("cancel", "Paimon planning cancellations");
    private static final LongCounterMetric REJECTED = counter("rejected", "Rejected Paimon metadata tasks");

    static {
        // This pool is first used after FE startup, after registerAllThreadPoolMetric has run.
        ThreadPoolManager.registerThreadPoolMetric("ExternalSplitPreparation", WORKERS);
    }

    private static LongCounterMetric counter(String operation, String description) {
        LongCounterMetric counter = new LongCounterMetric("paimon_split_" + operation + "_total",
                MetricUnit.REQUESTS, description);
        MetricRepo.DORIS_METRIC_REGISTER.addMetrics(counter);
        return counter;
    }

    private ExternalSplitPreparation() {
    }

    public static <T> T run(PlanningDeadline deadline, Callable<T> action) throws UserException {
        return run(deadline, action, WORKERS, true);
    }

    // A connector interrupted during an existence check can report a missing table. The shared schema
    // cache would then retain that negative result for unrelated queries. Cancel the wait only.
    public static <T> T loadSharedMetadata(PlanningDeadline deadline, Callable<T> action) throws UserException {
        return run(deadline, action, WORKERS, false);
    }

    static <T> T run(PlanningDeadline deadline, Callable<T> action, ThreadPoolExecutor workers,
            boolean interruptOnCancel) throws UserException {
        deadline.check();
        FutureTask<T> task = new FutureTask<>(() -> {
            // The budget may have expired while this task waited for a worker.
            deadline.check();
            return action.call();
        });
        // A cancellation while the task is queued should also free the queue slot.
        Runnable cancel = () -> {
            task.cancel(interruptOnCancel);
            workers.remove(task);
        };
        try (PlanningDeadline.Registration ignored = deadline.onCancel(cancel)) {
            deadline.check();
            workers.execute(task);
            T result = task.get(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
            deadline.check();
            return result;
        } catch (TimeoutException e) {
            throw deadline.timeout();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            deadline.check();
            throw new UserException("Interrupted while preparing external splits", e);
        } catch (CancellationException | RejectedExecutionException e) {
            if (e instanceof RejectedExecutionException) {
                REJECTED.increase(1L);
            }
            deadline.check();
            throw new UserException("External split preparation is busy, please retry", e);
        } catch (ExecutionException e) {
            deadline.check();
            Throwable cause = e.getCause();
            if (cause instanceof UserException) {
                throw (UserException) cause;
            }
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw new UserException("Failed to prepare external splits", cause);
        } finally {
            cancel.run();
        }
    }
}
