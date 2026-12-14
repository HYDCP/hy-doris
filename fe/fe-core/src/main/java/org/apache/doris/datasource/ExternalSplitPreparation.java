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
            8, 64, "ExternalSplitPreparation", true, new ThreadPoolExecutor.AbortPolicy());

    private ExternalSplitPreparation() {
    }

    public static <T> T run(PlanningDeadline deadline, Callable<T> action) throws UserException {
        deadline.check();
        FutureTask<T> task = new FutureTask<>(action);
        // A cancellation while the task is queued should also free the queue slot.
        try (PlanningDeadline.Registration ignored = deadline.onCancel(() -> {
            task.cancel(true);
            WORKERS.remove(task);
        })) {
            deadline.check();
            WORKERS.execute(task);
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
            task.cancel(true);
            WORKERS.remove(task);
        }
    }
}
