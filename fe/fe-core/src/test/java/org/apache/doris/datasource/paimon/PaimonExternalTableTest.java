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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Status;
import org.apache.doris.datasource.ExternalMetaCacheMgr;
import org.apache.doris.datasource.ExternalRowCountCache;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.qe.PlanningDeadline;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.Table;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

class PaimonExternalTableTest {
    private final Env env = Mockito.mock(Env.class);
    private final ExternalMetaCacheMgr caches = Mockito.mock(ExternalMetaCacheMgr.class);
    private final PaimonMetadataCache metadata = Mockito.mock(PaimonMetadataCache.class);
    private final ExternalRowCountCache rows = Mockito.mock(ExternalRowCountCache.class);

    private PaimonExternalTable newTable(Table connectorTable) {
        PaimonExternalCatalog catalog = Mockito.mock(PaimonExternalCatalog.class);
        PaimonExternalDatabase database = Mockito.mock(PaimonExternalDatabase.class);
        Mockito.when(catalog.getId()).thenReturn(1L);
        Mockito.when(catalog.getName()).thenReturn("pa");
        Mockito.when(catalog.getPaimonTable(Mockito.any())).thenReturn(connectorTable);
        Mockito.when(database.getId()).thenReturn(2L);
        Mockito.when(database.getFullName()).thenReturn("db");
        Mockito.when(database.getCatalog()).thenReturn(catalog);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(caches);
        Mockito.when(caches.getPaimonMetadataCache()).thenReturn(metadata);
        Mockito.when(caches.getRowCountCache()).thenReturn(rows);
        return new PaimonExternalTable(3L, "t", "t", catalog, database);
    }

    private PaimonSnapshotCacheValue snapshotValue(Table table, long id) {
        return new PaimonSnapshotCacheValue(PaimonPartitionInfo.EMPTY, new PaimonSnapshot(id, 0L, table));
    }

    @Test
    void activeFallbackReaderIsRejectedWithoutFetchingMetadata() {
        Table fallback = Mockito.mock(FallbackReadFileStoreTable.class);
        Assertions.assertTrue(newTable(fallback).hasFallbackBranch());
        Mockito.verifyNoInteractions(fallback, metadata);
    }

    @Test
    void fallbackBranchDiscoveredOnNegativeSnapshotRecheckCannotBePinnedAsEmpty() {
        Table original = Mockito.mock(Table.class);
        Table fallback = Mockito.mock(Table.class);
        Mockito.when(fallback.options()).thenReturn(
                Collections.singletonMap(CoreOptions.SCAN_FALLBACK_BRANCH.key(), "backup"));
        PaimonExternalTable table = newTable(original);
        Assertions.assertFalse(table.hasFallbackBranch());
        Mockito.when(metadata.loadSnapshot(Mockito.any(), Mockito.any()))
                .thenReturn(snapshotValue(fallback, PaimonSnapshot.INVALID_SNAPSHOT_ID));
        PaimonMvccSnapshot negative = new PaimonMvccSnapshot(
                snapshotValue(original, PaimonSnapshot.INVALID_SNAPSHOT_ID));
        try (MockedStatic<Env> currentEnv = Mockito.mockStatic(Env.class)) {
            currentEnv.when(Env::getCurrentEnv).thenReturn(env);
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> table.preloadSnapshotMetadata(negative, PlanningDeadline.withTimeout(30, TimeUnit.SECONDS)));
            Assertions.assertTrue(error.getMessage().contains("scan.fallback-branch"));
            Mockito.verifyNoInteractions(rows);
        }
    }

    @Test
    void lockedPassesKeepTheCompletedRowEstimateOrUnknown() throws Exception {
        Table connector = Mockito.mock(Table.class);
        PaimonExternalTable table = newTable(connector);
        PaimonMvccSnapshot loaded = new PaimonMvccSnapshot(snapshotValue(connector, 1));
        PaimonSchemaCacheValue schema = Mockito.mock(PaimonSchemaCacheValue.class);
        Mockito.when(metadata.getPaimonSchemaCacheValue(table.getOrBuildNameMapping(), 0L)).thenReturn(schema);
        Mockito.when(rows.getCachedRowCountIfPresent(1L, 2L, 3L)).thenReturn(TableIf.UNKNOWN_ROW_COUNT, 42L);
        try (MockedStatic<Env> currentEnv = Mockito.mockStatic(Env.class);
                MockedStatic<MvccUtil> currentSnapshot = Mockito.mockStatic(MvccUtil.class)) {
            currentEnv.when(Env::getCurrentEnv).thenReturn(env);
            for (long estimate : new long[] {TableIf.UNKNOWN_ROW_COUNT, 42L}) {
                PaimonMvccSnapshot pinned = table.preloadSnapshotMetadata(loaded,
                        PlanningDeadline.withTimeout(30, TimeUnit.SECONDS));
                currentSnapshot.when(() -> MvccUtil.getSnapshotFromContext(table)).thenReturn(Optional.of(pinned));
                Assertions.assertEquals(estimate, table.getRowCount());
                Assertions.assertEquals(estimate, table.getRowCount());
            }
            Mockito.verify(rows, Mockito.times(2)).getCachedRowCountIfPresent(1L, 2L, 3L);
            Mockito.verifyNoMoreInteractions(rows);
        }
    }

    @Test
    void cancelledSchemaLookupCannotStartPartitionWarmup() {
        Table connector = Mockito.mock(Table.class);
        PaimonExternalTable table = Mockito.spy(newTable(connector));
        PaimonMvccSnapshot loaded = new PaimonMvccSnapshot(snapshotValue(connector, 1));
        PlanningDeadline deadline = PlanningDeadline.withTimeout(30, TimeUnit.SECONDS);
        Mockito.when(metadata.getPaimonSchemaCacheValue(table.getOrBuildNameMapping(), 0L)).thenAnswer(invocation -> {
            deadline.cancel(Status.CANCELLED);
            return Mockito.mock(PaimonSchemaCacheValue.class);
        });
        try (MockedStatic<Env> currentEnv = Mockito.mockStatic(Env.class)) {
            currentEnv.when(Env::getCurrentEnv).thenReturn(env);
            Assertions.assertThrows(PlanningDeadline.TerminalException.class,
                    () -> table.preloadSnapshotMetadata(loaded, deadline));
            Mockito.verifyNoInteractions(rows);
            Mockito.verify(table, Mockito.never()).initSelectedPartitions(Mockito.any());
        }
    }
}
