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

import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Config;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.ExternalRowCountCache.CachedRowCount;

import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.google.common.util.concurrent.MoreExecutors;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class ExternalRowCountCacheTest {
    @Test
    public void testPeekDoesNotLoadOrRefreshRowCount() {
        AtomicLong clock = new AtomicLong();
        AtomicInteger loads = new AtomicInteger();
        ExecutorService executor = MoreExecutors.newDirectExecutorService();
        try {
            ExternalRowCountCache cache = new ExternalRowCountCache(executor, clock::get);
            new MockUp<ExternalRowCountCache.RowCountCacheLoader>() {
                @Mock
                protected Optional<Long> doLoad(ExternalRowCountCache.RowCountKey key) {
                    loads.incrementAndGet();
                    return Optional.of(99L);
                }
            };
            AsyncLoadingCache<ExternalRowCountCache.RowCountKey, CachedRowCount> rows =
                    Deencapsulation.getField(cache, "rowCountCache");
            ExternalRowCountCache.RowCountKey key = new ExternalRowCountCache.RowCountKey(1, 2, 3);
            Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, cache.getCachedRowCountIfPresent(1, 2, 3, true));
            CompletableFuture<CachedRowCount> pending = new CompletableFuture<>();
            rows.put(key, pending);
            Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, cache.getCachedRowCountIfPresent(1, 2, 3, true));
            pending.complete(new CachedRowCount(42L, clock.get()));

            clock.set(TimeUnit.MINUTES.toNanos(Config.external_cache_refresh_time_minutes) - 1);
            Assertions.assertEquals(42L, cache.getCachedRowCountIfPresent(1, 2, 3, true));
            clock.incrementAndGet();
            Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, cache.getCachedRowCountIfPresent(1, 2, 3, true));
            Assertions.assertEquals(42L, cache.getCachedRowCountIfPresent(1, 2, 3, false));
            clock.incrementAndGet();
            Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, cache.getCachedRowCountIfPresent(1, 2, 3, true));
            Assertions.assertEquals(42L, cache.getCachedRowCountIfPresent(1, 2, 3));
            Assertions.assertEquals(0, loads.get());

            // Ordinary lookups can still refresh the entry. The refreshed count starts its own interval.
            cache.getCachedRowCount(1, 2, 3);
            Assertions.assertEquals(1, loads.get());
            Assertions.assertEquals(99L, cache.getCachedRowCountIfPresent(1, 2, 3, true));
            clock.addAndGet(TimeUnit.SECONDS.toNanos(Config.external_cache_expire_time_seconds_after_access) + 1);
            Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, cache.getCachedRowCountIfPresent(1, 2, 3));
            Assertions.assertEquals(1, loads.get());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testLoadWithException() throws Exception {
        ThreadPoolExecutor executor = ThreadPoolManager.newDaemonFixedThreadPool(
                1, Integer.MAX_VALUE, "TEST", true);
        AtomicInteger counter = new AtomicInteger(0);

        new MockUp<ExternalRowCountCache.RowCountCacheLoader>() {
            @Mock
            protected Optional<Long> doLoad(ExternalRowCountCache.RowCountKey rowCountKey) {
                counter.incrementAndGet();
                return null;
            }
        };
        ExternalRowCountCache cache = new ExternalRowCountCache(executor);
        long cachedRowCount = cache.getCachedRowCount(1, 1, 1);
        Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, cachedRowCount);
        for (int i = 0; i < 60; i++) {
            if (counter.get() == 1) {
                break;
            }
            Thread.sleep(1000);
        }
        Assertions.assertEquals(1, counter.get());

        new MockUp<ExternalRowCountCache.RowCountCacheLoader>() {
            @Mock
            protected Optional<Long> doLoad(ExternalRowCountCache.RowCountKey rowCountKey) {
                counter.incrementAndGet();
                return Optional.of(100L);
            }
        };
        cache.getCachedRowCount(1, 1, 1);
        for (int i = 0; i < 60; i++) {
            cachedRowCount = cache.getCachedRowCount(1, 1, 1);
            if (cachedRowCount != TableIf.UNKNOWN_ROW_COUNT) {
                Assertions.assertEquals(100, cachedRowCount);
                break;
            }
            Thread.sleep(1000);
        }
        cachedRowCount = cache.getCachedRowCount(1, 1, 1);
        Assertions.assertEquals(100, cachedRowCount);
        Assertions.assertEquals(2, counter.get());

        new MockUp<ExternalRowCountCache.RowCountCacheLoader>() {
            @Mock
            protected Optional<Long> doLoad(ExternalRowCountCache.RowCountKey rowCountKey) {
                counter.incrementAndGet();
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
                return Optional.of(100L);
            }
        };
        cachedRowCount = cache.getCachedRowCount(2, 2, 2);
        Assertions.assertEquals(100, cachedRowCount);
        Thread.sleep(1000);
        cachedRowCount = cache.getCachedRowCount(2, 2, 2);
        Assertions.assertEquals(100, cachedRowCount);
        for (int i = 0; i < 60; i++) {
            if (counter.get() == 3) {
                break;
            }
            Thread.sleep(1000);
        }
        Assertions.assertEquals(3, counter.get());
    }
}
