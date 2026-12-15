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
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Status;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalMetaCacheMgr;
import org.apache.doris.datasource.ExternalRowCountCache;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.qe.PlanningDeadline;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.Table;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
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

    @ParameterizedTest
    @CsvSource({"42, 123, 42", "42, , 42", "42, 0, 42", "-1, 123, 123", "-1, , -1", "-1, 0, -1", "-1, -5, -1"})
    void pinRowCountWithoutAnotherSnapshotReadOrScan(long cached, Long totalRecords, long expected) throws Exception {
        DataTable connector = Mockito.mock(DataTable.class);
        PaimonExternalTable table = newTable(connector);
        CatalogMgr catalogs = Mockito.mock(CatalogMgr.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogs);
        Mockito.doReturn(table.getCatalog()).when(catalogs).getCatalogOrException(Mockito.eq(1L), Mockito.any());
        Snapshot snapshot = Mockito.mock(Snapshot.class);
        Mockito.when(snapshot.id()).thenReturn(1L);
        Mockito.when(snapshot.totalRecordCount()).thenReturn(totalRecords);
        Mockito.when(connector.latestSnapshot()).thenReturn(Optional.of(snapshot));
        Mockito.when(connector.copy(Mockito.anyMap())).thenReturn(connector);
        Mockito.when(connector.schemaManager()).thenReturn(Mockito.mock(SchemaManager.class));
        Mockito.when(metadata.loadSnapshot(Mockito.any(), Mockito.any())).thenCallRealMethod();
        PaimonSchemaCacheValue schema = Mockito.mock(PaimonSchemaCacheValue.class);
        Mockito.when(metadata.getPaimonSchemaCacheValue(table.getOrBuildNameMapping(), 0L)).thenReturn(schema);
        boolean requireFresh = totalRecords != null && totalRecords > 0;
        Mockito.when(rows.getCachedRowCountIfPresent(1L, 2L, 3L, requireFresh)).thenReturn(cached);
        try (MockedStatic<Env> currentEnv = Mockito.mockStatic(Env.class);
                MockedStatic<MvccUtil> currentSnapshot = Mockito.mockStatic(MvccUtil.class)) {
            currentEnv.when(Env::getCurrentEnv).thenReturn(env);
            PlanningDeadline deadline = PlanningDeadline.withTimeout(30, TimeUnit.SECONDS);
            PaimonSnapshotCacheValue loaded = metadata.loadSnapshot(
                    new PaimonSnapshotCacheKey(table.getOrBuildNameMapping()), deadline::check);
            PaimonMvccSnapshot pinned = table.preloadSnapshotMetadata(new PaimonMvccSnapshot(loaded), deadline);
            currentSnapshot.when(() -> MvccUtil.getSnapshotFromContext(table)).thenReturn(Optional.of(pinned));
            Assertions.assertEquals(expected, table.getRowCount());
            Assertions.assertEquals(expected, table.getRowCount());
            Mockito.verify(connector).latestSnapshot();
            Mockito.verify(connector, Mockito.never()).newReadBuilder();
            Mockito.verify(connector, Mockito.never()).newScan();
            Mockito.verify(rows).getCachedRowCountIfPresent(1L, 2L, 3L, requireFresh);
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
