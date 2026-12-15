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

package org.apache.doris.nereids;

import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.datasource.hive.HMSExternalTable.DLAType;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTable;
import org.apache.doris.datasource.paimon.PaimonExternalTable;
import org.apache.doris.datasource.paimon.PaimonMvccSnapshot;
import org.apache.doris.nereids.rules.analysis.PreloadExternalMetadata;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.PlanningDeadline;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

public class ExternalMetadataPreloadTest {

    @Test
    public void testDisabledSessionDoesNotRegisterCandidate() {
        StatementContext statementContext = createStatementContext(false);
        ExternalTable externalTable = Mockito.mock(ExternalTable.class);

        statementContext.registerExternalTableForPreload(externalTable, Optional.empty(), Optional.empty());
        ExternalMetadataPreloadResult result = new PreloadExternalMetadata().executePreload(statementContext);

        Assertions.assertFalse(result.isExecuted());
        Assertions.assertEquals(0, result.getCandidateTableCount());
        Assertions.assertEquals("session variable enable_preload_external_metadata is disabled",
                result.getSkipReason());
        Mockito.verifyNoInteractions(externalTable);
    }

    @Test
    public void testPreloadSchemaForNonSnapshotExternalTable() {
        StatementContext statementContext = createStatementContext(true);
        addInternalTable(statementContext, true);
        ExternalTable externalTable = mockExternalTable(1L, false);

        statementContext.registerExternalTableForPreload(externalTable, Optional.empty(), Optional.empty());
        ExternalMetadataPreloadResult result = new PreloadExternalMetadata().executePreload(statementContext);

        Assertions.assertTrue(result.isExecuted());
        Assertions.assertEquals(1, result.getCandidateTableCount());
        Assertions.assertEquals(1, result.getPreloadedTableCount());
        Mockito.verify(externalTable).getBaseSchema();
        Mockito.verify(externalTable, Mockito.never()).initSelectedPartitions(Mockito.any());
    }

    @Test
    public void testPreloadLatestSnapshotForLatestOnlyRelation() {
        StatementContext statementContext = createStatementContext(true);
        addInternalTable(statementContext, true);
        ExternalTable externalTable = mockMvccExternalTable(2L, true);
        MvccTable mvccTable = (MvccTable) externalTable;

        statementContext.registerExternalTableForPreload(externalTable, Optional.empty(), Optional.empty());
        ExternalMetadataPreloadResult result = new PreloadExternalMetadata().executePreload(statementContext);

        Assertions.assertTrue(result.isExecuted());
        Assertions.assertEquals(1, result.getPreloadedTableCount());
        Mockito.verify(mvccTable).loadSnapshot(Optional.empty(), Optional.empty());
        Mockito.verify(externalTable).getBaseSchema();
    }

    @Test
    public void testPaimonSnapshotPinnedOnceAcrossCtasPreviewAndRetry() throws Exception {
        StatementContext statement = createStatementContext(true);
        PaimonExternalTable table = Mockito.mock(PaimonExternalTable.class);
        mockExternalTableBase(table, 6L, true);
        mockDatabase(table);
        Mockito.when(table.supportsLatestSnapshotPreload()).thenReturn(true);
        PaimonMvccSnapshot cached = Mockito.mock(PaimonMvccSnapshot.class);
        PaimonMvccSnapshot pinned = Mockito.mock(PaimonMvccSnapshot.class);
        Mockito.when(table.loadSnapshot(Optional.empty(), Optional.empty())).thenReturn(cached);
        Mockito.when(table.preloadSnapshotMetadata(Mockito.same(cached), Mockito.any())).thenReturn(pinned);
        Mockito.when(pinned.isPinnedForSplitPlanning()).thenReturn(true);

        PreloadExternalMetadata preload = new PreloadExternalMetadata();
        statement.registerExternalTableForPreload(table, Optional.empty(), Optional.empty());
        Assertions.assertTrue(preload.executePreload(statement, true, true).isExecuted());
        Assertions.assertSame(pinned, statement.newExternalSplitPreview().getSnapshot(table).get());
        statement.resetForPlanRetry();
        addInternalTable(statement, true);
        statement.registerExternalTableForPreload(table, Optional.empty(), Optional.empty());
        Assertions.assertTrue(preload.executePreload(statement, false, true).isExecuted());
        Assertions.assertSame(pinned, statement.getSnapshot(table).get());
        Mockito.verify(table).loadSnapshot(Optional.empty(), Optional.empty());
        Mockito.verify(table).preloadSnapshotMetadata(Mockito.any(), Mockito.any());

        StatementContext regular = createStatementContext(true);
        addInternalTable(regular, true);
        regular.registerExternalTableForPreload(table, Optional.empty(), Optional.empty());
        Assertions.assertTrue(preload.executePreload(regular).isExecuted());
        Assertions.assertSame(cached, regular.getSnapshot(table).get());
        Mockito.verify(table).preloadSnapshotMetadata(Mockito.any(), Mockito.any());
    }

    @Test
    public void testCancelledSnapshotLoadDoesNotStartMetadataPinning() throws Exception {
        StatementContext statement = createStatementContext(true);
        PlanningDeadline deadline = PlanningDeadline.withTimeout(30, TimeUnit.SECONDS);
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        Mockito.when(executor.getPlanningDeadline()).thenReturn(deadline);
        statement.getConnectContext().setExecutor(executor);
        PaimonExternalTable table = Mockito.mock(PaimonExternalTable.class);
        mockExternalTableBase(table, 6L, true);
        mockDatabase(table);
        Mockito.when(table.supportsLatestSnapshotPreload()).thenReturn(true);
        PaimonMvccSnapshot loaded = Mockito.mock(PaimonMvccSnapshot.class);
        Mockito.when(table.loadSnapshot(Optional.empty(), Optional.empty())).thenAnswer(invocation -> {
            // Let the worker notice the interruption itself. Cancelling the Future here
            // would let the caller verify the mock before the worker leaves loadSnapshot.
            Thread.currentThread().interrupt();
            return loaded;
        });
        statement.registerExternalTableForPreload(table, Optional.empty(), Optional.empty());
        Assertions.assertThrows(PlanningDeadline.TerminalException.class,
                () -> new PreloadExternalMetadata().executePreload(statement, true, true));
        Assertions.assertFalse(statement.getSnapshot(table).isPresent());
        Mockito.verify(table, Mockito.never()).preloadSnapshotMetadata(Mockito.any(), Mockito.any());
    }

    @Test
    public void testSkipLatestSnapshotPreloadForNonLatestRelation() {
        StatementContext statementContext = createStatementContext(true);
        addInternalTable(statementContext, true);
        ExternalTable externalTable = mockMvccExternalTable(3L, true);
        MvccTable mvccTable = (MvccTable) externalTable;

        statementContext.registerExternalTableForPreload(
                externalTable, Optional.of(Mockito.mock(TableSnapshot.class)), Optional.empty());
        ExternalMetadataPreloadResult result = new PreloadExternalMetadata().executePreload(statementContext);

        Assertions.assertTrue(result.isExecuted());
        Assertions.assertEquals(0, result.getPreloadedTableCount());
        Mockito.verify(mvccTable, Mockito.never()).loadSnapshot(Mockito.any(), Mockito.any());
        Mockito.verify(externalTable, Mockito.never()).getBaseSchema();
        Mockito.verify(externalTable, Mockito.never()).initSelectedPartitions(Mockito.any());
    }

    @Test
    public void testPreloadLatestSnapshotForHmsIcebergLatestRelation() {
        StatementContext statementContext = createStatementContext(true);
        addInternalTable(statementContext, true);
        HMSExternalTable externalTable = mockHmsIcebergExternalTable(4L);

        Assertions.assertTrue(externalTable.supportsExternalMetadataPreload());
        Assertions.assertTrue(externalTable.supportsLatestSnapshotPreload());

        statementContext.registerExternalTableForPreload(externalTable, Optional.empty(), Optional.empty());
        ExternalMetadataPreloadResult result = new PreloadExternalMetadata().executePreload(statementContext);

        Assertions.assertTrue(result.isExecuted());
        Assertions.assertEquals(1, result.getPreloadedTableCount());
        Mockito.verify(externalTable).loadSnapshot(Optional.empty(), Optional.empty());
        Mockito.verify(externalTable).getBaseSchema();
    }

    @Test
    public void testSkipPreloadWhenNoTableNeedsPlanReadLock() {
        StatementContext statementContext = createStatementContext(true);
        addInternalTable(statementContext, false);
        ExternalTable externalTable = mockExternalTable(5L, false);

        statementContext.registerExternalTableForPreload(externalTable, Optional.empty(), Optional.empty());
        ExternalMetadataPreloadResult result = new PreloadExternalMetadata().executePreload(statementContext);

        Assertions.assertFalse(result.isExecuted());
        Assertions.assertEquals("no internal tables require plan-time read lock", result.getSkipReason());
        Mockito.verify(externalTable, Mockito.never()).getBaseSchema();
    }

    private StatementContext createStatementContext(boolean enablePreload) {
        ConnectContext connectContext = new ConnectContext();
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.setEnablePreloadExternalMetadata(enablePreload);
        connectContext.setSessionVariable(sessionVariable);
        return new StatementContext(connectContext, null);
    }

    private void addInternalTable(StatementContext statementContext, boolean needReadLock) {
        TableIf internalTable = Mockito.mock(TableIf.class);
        Mockito.when(internalTable.needReadLockWhenPlan()).thenReturn(needReadLock);
        statementContext.getTables().put(Arrays.asList("internal", "db", "tbl"), internalTable);
    }

    private ExternalTable mockExternalTable(long id, boolean supportPartitionPreload) {
        ExternalTable externalTable = Mockito.mock(ExternalTable.class);
        mockExternalTableBase(externalTable, id, supportPartitionPreload);
        return externalTable;
    }

    private ExternalTable mockMvccExternalTable(long id, boolean supportLatestSnapshotPreload) {
        ExternalTable externalTable = Mockito.mock(ExternalTable.class,
                Mockito.withSettings().extraInterfaces(MvccTable.class));
        mockExternalTableBase(externalTable, id, false);
        Mockito.when(externalTable.supportsLatestSnapshotPreload()).thenReturn(supportLatestSnapshotPreload);
        mockDatabase(externalTable);
        Mockito.when(((MvccTable) externalTable).loadSnapshot(Optional.empty(), Optional.empty()))
                .thenReturn(Mockito.mock(MvccSnapshot.class));
        return externalTable;
    }

    private HMSExternalTable mockHmsIcebergExternalTable(long id) {
        HMSExternalTable externalTable = Mockito.mock(HMSExternalTable.class);
        Mockito.when(externalTable.getDlaType()).thenReturn(DLAType.ICEBERG);
        Mockito.when(externalTable.supportsExternalMetadataPreload()).thenCallRealMethod();
        Mockito.when(externalTable.supportsLatestSnapshotPreload()).thenCallRealMethod();
        Mockito.when(externalTable.getId()).thenReturn(id);
        Mockito.when(externalTable.supportInternalPartitionPruned()).thenReturn(false);
        Mockito.when(externalTable.getBaseSchema()).thenReturn(Collections.emptyList());
        mockDatabase(externalTable);
        Mockito.when(externalTable.loadSnapshot(Optional.empty(), Optional.empty()))
                .thenReturn(Mockito.mock(MvccSnapshot.class));
        return externalTable;
    }

    private void mockExternalTableBase(ExternalTable externalTable, long id, boolean supportPartitionPreload) {
        Mockito.when(externalTable.getId()).thenReturn(id);
        Mockito.when(externalTable.supportsExternalMetadataPreload()).thenReturn(true);
        Mockito.when(externalTable.supportsLatestSnapshotPreload()).thenReturn(false);
        Mockito.when(externalTable.supportInternalPartitionPruned()).thenReturn(supportPartitionPreload);
        Mockito.when(externalTable.getBaseSchema()).thenReturn(Collections.emptyList());
    }

    private void mockDatabase(ExternalTable externalTable) {
        DatabaseIf database = Mockito.mock(DatabaseIf.class);
        CatalogIf catalog = Mockito.mock(CatalogIf.class);
        Mockito.when(externalTable.getDatabase()).thenReturn(database);
        Mockito.when(externalTable.getName()).thenReturn("tbl");
        Mockito.when(database.getFullName()).thenReturn("db");
        Mockito.when(database.getCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getName()).thenReturn("ctl");
    }
}
