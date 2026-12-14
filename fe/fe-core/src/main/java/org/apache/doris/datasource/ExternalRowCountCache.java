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
import org.apache.doris.common.CacheFactory;
import org.apache.doris.common.Config;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.statistics.BasicAsyncCacheLoader;
import org.apache.doris.statistics.util.StatisticsUtil;

import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Ticker;
import com.google.common.annotations.VisibleForTesting;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

public class ExternalRowCountCache {

    private static final Logger LOG = LogManager.getLogger(ExternalRowCountCache.class);
    private final AsyncLoadingCache<RowCountKey, CachedRowCount> rowCountCache;
    private final Ticker ticker;
    private final long refreshAfterWriteNanos;

    public ExternalRowCountCache(ExecutorService executor) {
        this(executor, Ticker.systemTicker());
    }

    @VisibleForTesting
    public ExternalRowCountCache(ExecutorService executor, Ticker ticker) {
        this.ticker = ticker;
        long refreshSeconds = TimeUnit.MINUTES.toSeconds(Config.external_cache_refresh_time_minutes);
        refreshAfterWriteNanos = TimeUnit.SECONDS.toNanos(refreshSeconds);
        CacheFactory rowCountCacheFactory = new CacheFactory(
                OptionalLong.of(Config.external_cache_expire_time_seconds_after_access),
                OptionalLong.of(refreshSeconds),
                Config.max_external_table_row_count_cache_num,
                false,
                ticker);
        RowCountCacheLoader loader = new RowCountCacheLoader();
        rowCountCache = rowCountCacheFactory.buildAsyncCache((key, pool) -> loader.asyncLoad(key, pool)
                .thenApply(value -> value == null ? null
                        : new CachedRowCount(value.orElse(TableIf.UNKNOWN_ROW_COUNT), ticker.read())), executor);
    }

    // Keep age and count together. Quiet reads must not trigger the cache's asynchronous refresh.
    @RequiredArgsConstructor
    static final class CachedRowCount {
        private final long count;
        private final long loadedNanos;
    }

    @Getter
    public static class RowCountKey {
        private final long catalogId;
        private final long dbId;
        private final long tableId;

        public RowCountKey(long catalogId, long dbId, long tableId) {
            this.catalogId = catalogId;
            this.dbId = dbId;
            this.tableId = tableId;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof RowCountKey)) {
                return false;
            }
            return ((RowCountKey) obj).tableId == this.tableId;
        }

        @Override
        public int hashCode() {
            return (int) tableId;
        }
    }

    public static class RowCountCacheLoader extends BasicAsyncCacheLoader<RowCountKey, Optional<Long>> {
        @Override
        protected Optional<Long> doLoad(RowCountKey rowCountKey) {
            try {
                TableIf table = StatisticsUtil.findTable(rowCountKey.catalogId, rowCountKey.dbId, rowCountKey.tableId);
                return Optional.of(table.fetchRowCount());
            } catch (Exception e) {
                String message = String.format("Failed to get table row count with catalogId %s, dbId %s, tableId %s. "
                                + "Reason %s",
                        rowCountKey.catalogId, rowCountKey.dbId, rowCountKey.tableId, e.getMessage());
                if (LOG.isDebugEnabled()) {
                    LOG.debug(message, e);
                } else {
                    LOG.warn(message);
                }

                // Caffeine removes null results so the next regular lookup can retry the load.
                return null;
            }
        }
    }

    /**
     * Get cached row count for the given table. Return -1 if cached not loaded or table not exists.
     * Cached will be loaded async.
     * @return Cached row count or -1 if not exist
     */
    public long getCachedRowCount(long catalogId, long dbId, long tableId) {
        RowCountKey key = new RowCountKey(catalogId, dbId, tableId);
        try {
            CompletableFuture<CachedRowCount> f = rowCountCache.get(key);
            // Get row count synchronously by default.
            if (ConnectContext.get() == null
                    || ConnectContext.get().getSessionVariable().fetchHiveRowCountSync || f.isDone()) {
                CachedRowCount cached = f.get();
                return cached == null ? TableIf.UNKNOWN_ROW_COUNT : cached.count;
            }
            LOG.info("Row count for table {}.{}.{} is still processing.", catalogId, dbId, tableId);
        } catch (Exception e) {
            LOG.warn("Unexpected exception while returning row count", e);
        }
        return TableIf.UNKNOWN_ROW_COUNT;
    }

    /** Read only a completed estimate. Even getIfPresent can trigger a refresh and a remote scan. */
    public long getCachedRowCountIfPresent(long catalogId, long dbId, long tableId) {
        return getCachedRowCountIfPresent(catalogId, dbId, tableId, false);
    }

    /** Callers with a local estimate can skip values due for refresh without starting a remote scan. */
    public long getCachedRowCountIfPresent(long catalogId, long dbId, long tableId, boolean requireFresh) {
        RowCountKey key = new RowCountKey(catalogId, dbId, tableId);
        CachedRowCount cached = rowCountCache.synchronous().policy().getIfPresentQuietly(key);
        if (cached == null || (requireFresh && ticker.read() - cached.loadedNanos >= refreshAfterWriteNanos)) {
            return TableIf.UNKNOWN_ROW_COUNT;
        }
        return cached.count;
    }

}
