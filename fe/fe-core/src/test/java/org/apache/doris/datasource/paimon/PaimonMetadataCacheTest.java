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

package org.apache.doris.datasource.paimon;

import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.NameMapping;

import com.github.benmanes.caffeine.cache.LoadingCache;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.MoreExecutors;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.concurrent.ExecutorService;

public class PaimonMetadataCacheTest {
    @Test
    public void testInvalidateDbCacheMatchesCatalogAndLocalDatabase() {
        ExecutorService executor = MoreExecutors.newDirectExecutorService();
        try {
            PaimonMetadataCache cache = new PaimonMetadataCache(executor);
            LoadingCache<PaimonSnapshotCacheKey, PaimonSnapshotCacheValue> snapshots =
                    Deencapsulation.getField(cache, "snapshotCache");
            PaimonSnapshotCacheValue value = new PaimonSnapshotCacheValue(
                    PaimonPartitionInfo.EMPTY, new PaimonSnapshot(1L, 1L, null));
            Set<PaimonSnapshotCacheKey> target = ImmutableSet.of(
                    key(1L, "ods", "orders"),
                    key(1L, "ods", "items"),
                    new PaimonSnapshotCacheKey(new NameMapping(1L, "ods", "events", "raw_ods", "events")));
            Set<PaimonSnapshotCacheKey> retained = ImmutableSet.of(
                    key(1L, "dwd", "ods"),
                    key(1L, "dwd", "orders"),
                    key(2L, "ods", "orders"),
                    new PaimonSnapshotCacheKey(new NameMapping(1L, "dwd", "events", "ods", "events")));
            target.forEach(key -> snapshots.put(key, value));
            retained.forEach(key -> snapshots.put(key, value));

            cache.invalidateDbCache(1L, "ods");

            Assertions.assertEquals(retained, snapshots.asMap().keySet());
        } finally {
            executor.shutdownNow();
        }
    }

    private static PaimonSnapshotCacheKey key(long catalogId, String database, String table) {
        return new PaimonSnapshotCacheKey(new NameMapping(catalogId, database, table, database, table));
    }
}
