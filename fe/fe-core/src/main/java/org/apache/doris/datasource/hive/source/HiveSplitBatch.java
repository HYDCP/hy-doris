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

package org.apache.doris.datasource.hive.source;

import org.apache.doris.common.UserException;
import org.apache.doris.datasource.hive.HivePartition;
import org.apache.doris.spi.Split;

import java.io.Closeable;
import java.io.IOException;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** Prefetch only a bounded number of partitions; transfer the same in-flight work to the final scan. */
final class HiveSplitBatch implements Closeable {
    @FunctionalInterface
    interface PartitionLoader {
        List<Split> load(HivePartition partition) throws IOException, UserException;
    }

    private final Iterator<HivePartition> remaining;
    private final ExecutorCompletionService<List<Split>> completion;
    private final PartitionLoader loader;
    private final Set<Future<List<Split>>> inFlight = new HashSet<>();
    private final int parallelism;
    private volatile boolean closed;
    private List<Split> firstBatch;

    HiveSplitBatch(List<HivePartition> partitions, Executor executor, int parallelism, PartitionLoader loader) {
        this.remaining = partitions.iterator();
        this.completion = new ExecutorCompletionService<>(executor);
        this.loader = loader;
        this.parallelism = parallelism;
    }

    void prepare(long timeoutMillis, BooleanSupplier cancelled) throws UserException {
        firstBatch = nextBatch(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis), cancelled);
    }

    List<Split> firstBatch() {
        return firstBatch;
    }

    List<Split> nextBatch() throws UserException {
        return nextBatch(Long.MAX_VALUE, () -> false);
    }

    private boolean fill() {
        while (true) {
            HivePartition partition;
            synchronized (this) {
                if (closed || !remaining.hasNext() || inFlight.size() >= parallelism) {
                    return !closed && !inFlight.isEmpty();
                }
                partition = remaining.next();
            }
            // The scheduling executor may block on a full queue. Let close() cancel while it waits.
            Future<List<Split>> task = completion.submit(
                    () -> closed ? Collections.emptyList() : loader.load(partition));
            synchronized (this) {
                if (closed) {
                    task.cancel(true);
                    return false;
                }
                inFlight.add(task);
            }
        }
    }

    private List<Split> nextBatch(long deadlineNanos, BooleanSupplier cancelled) throws UserException {
        try {
            while (!cancelled.getAsBoolean() && fill()) {
                long remainingNanos = deadlineNanos == Long.MAX_VALUE ? Long.MAX_VALUE
                        : deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0) {
                    throw new UserException("Timed out waiting for the first Hive split");
                }
                Future<List<Split>> next = completion.poll(
                        Math.min(remainingNanos, TimeUnit.MILLISECONDS.toNanos(100)), TimeUnit.NANOSECONDS);
                if (next == null) {
                    continue;
                }
                synchronized (this) {
                    inFlight.remove(next);
                    if (closed) {
                        return null;
                    }
                }
                List<Split> splits = next.get();
                if (!splits.isEmpty()) {
                    return splits;
                }
            }
            if (cancelled.getAsBoolean()) {
                throw new UserException("Query cancelled while waiting for Hive splits");
            }
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new UserException("Interrupted while waiting for Hive splits", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            throw new UserException("Failed to generate Hive splits: " + cause.getMessage(), cause);
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        inFlight.forEach(task -> task.cancel(true));
        inFlight.clear();
    }
}
