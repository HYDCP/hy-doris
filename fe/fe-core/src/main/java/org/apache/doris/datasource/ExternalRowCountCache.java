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
import com.google.common.annotations.VisibleForTesting;
import lombok.Getter;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;

public class ExternalRowCountCache {

    private static final Logger LOG = LogManager.getLogger(ExternalRowCountCache.class);
    private final AsyncLoadingCache<RowCountKey, Optional<Long>> rowCountCache;

    public ExternalRowCountCache(ExecutorService executor) {
        this(executor, new RowCountCacheLoader());
    }

    @VisibleForTesting
    public ExternalRowCountCache(ExecutorService executor, RowCountCacheLoader loader) {
        // 1. set expireAfterWrite to 1 day, avoid too many entries
        // 2. set refreshAfterWrite to 10min(default), so that the cache will be refreshed after 10min
        CacheFactory rowCountCacheFactory = new CacheFactory(
                OptionalLong.of(Config.external_cache_expire_time_seconds_after_access),
                OptionalLong.of(Config.external_cache_refresh_time_minutes * 60),
                Config.max_external_table_row_count_cache_num,
                false,
                null);
        rowCountCache = rowCountCacheFactory.buildAsyncCache(loader, executor);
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
        protected TableIf findTable(RowCountKey rowCountKey) {
            return StatisticsUtil.findTable(rowCountKey.catalogId, rowCountKey.dbId, rowCountKey.tableId);
        }

        @Override
        protected Optional<Long> doLoad(RowCountKey rowCountKey) {
            try {
                TableIf table = findTable(rowCountKey);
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

                // Caffeine discards a null load so the next statement can retry.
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
        boolean sync = ConnectContext.get() == null
                || ConnectContext.get().getSessionVariable().fetchHiveRowCountSync;
        return getOrLoadRowCount(catalogId, dbId, tableId, sync).orElse(TableIf.UNKNOWN_ROW_COUNT);
    }

    /** Only an in-flight asynchronous load returns empty. Pin failures as unknown until the next statement. */
    public OptionalLong getOrLoadRowCount(long catalogId, long dbId, long tableId, boolean sync) {
        RowCountKey key = new RowCountKey(catalogId, dbId, tableId);
        try {
            CompletableFuture<Optional<Long>> f = rowCountCache.get(key);
            if (!sync && !f.isDone()) {
                LOG.info("Row count for table {}.{}.{} is still processing.", catalogId, dbId, tableId);
                return OptionalLong.empty();
            }
            Optional<Long> value = f.get();
            if (value != null) {
                return OptionalLong.of(value.orElse(TableIf.UNKNOWN_ROW_COUNT));
            }
        } catch (Exception e) {
            LOG.warn("Unexpected exception while returning row count", e);
        }
        return OptionalLong.of(TableIf.UNKNOWN_ROW_COUNT);
    }

    /** Read a completed value without starting a load or refreshing an expired entry under plan locks. */
    public long getCachedRowCountIfPresent(long catalogId, long dbId, long tableId) {
        RowCountKey key = new RowCountKey(catalogId, dbId, tableId);
        Optional<Long> value = rowCountCache.synchronous().policy().getIfPresentQuietly(key);
        return value == null ? TableIf.UNKNOWN_ROW_COUNT : value.orElse(TableIf.UNKNOWN_ROW_COUNT);
    }
}
