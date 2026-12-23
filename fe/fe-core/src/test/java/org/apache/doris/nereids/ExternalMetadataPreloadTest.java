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
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.View;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.datasource.hive.HMSExternalTable.DLAType;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTable;
import org.apache.doris.datasource.paimon.PaimonExternalTable;
import org.apache.doris.datasource.paimon.PaimonMvccSnapshot;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.analysis.PreloadExternalMetadata;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;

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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testViewShadowedByLocalCte(boolean enablePreload) {
        String sql = "SELECT id FROM internal.db.v";
        ConnectContext previous = ConnectContext.get();
        try (StatementContext stmt = MemoTestUtils.createStatementContext(sql)) {
            stmt.getConnectContext().setDatabase("db");
            stmt.getConnectContext().getSessionVariable().setEnablePreloadExternalMetadata(enablePreload);
            addView(stmt, "v", "WITH v AS (SELECT 1 AS id) SELECT id FROM v");
            Plan plan = new NereidsPlanner(stmt).planWithLock(
                    MemoTestUtils.parse(sql), PhysicalProperties.ANY, ExplainLevel.NONE);
            Assertions.assertEquals("id", plan.getOutput().get(0).getName());
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testNestedViewHintWithShadowingCte(boolean viewSync) {
        String sql = "SELECT p.id "
                + "FROM catalog.db.t p JOIN internal.db.wrapper w ON p.id = w.id";
        ConnectContext previous = ConnectContext.get();
        try (StatementContext stmt = MemoTestUtils.createStatementContext(sql)) {
            stmt.getConnectContext().setDatabase("db");
            SessionVariable session = stmt.getConnectContext().getSessionVariable();
            session.setEnablePreloadExternalMetadata(true);
            session.fetchHiveRowCountSync = !viewSync;
            addInternalTable(stmt, true);
            PaimonExternalTable table = mockPaimonTable(stmt);
            addView(stmt, "wrapper", "SELECT id FROM internal.db.v");
            addView(stmt, "v", "WITH v AS (SELECT /*+ SET_VAR(fetch_hive_row_count_sync="
                    + viewSync + ") */ 1 AS id) SELECT id FROM v");

            CascadesContext context = CascadesContext.initContext(
                    stmt, MemoTestUtils.parse(sql), PhysicalProperties.ANY);
            context.newTableCollector().collect();
            new PreloadExternalMetadata().executePreload(stmt, context.getRewritePlan());
            Assertions.assertTrue(stmt.hasSetVarHint());
            Mockito.verify(table, Mockito.never()).preloadRowCount(Mockito.any(), Mockito.anyBoolean());
            Mockito.verify(table).getBaseSchema();
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testReleasePlannerResourcesResetsPreloadHintFlags() {
        StatementContext stmt = createStatementContext(true);
        stmt.collectPreloadHint(SessionVariable.ENABLE_PRELOAD_EXTERNAL_METADATA, Optional.of("false"));
        stmt.collectPreloadHint(SessionVariable.ENABLE_PAIMON_SNAPSHOT_PRELOAD, Optional.of("false"));
        stmt.collectPreloadHint(SessionVariable.ENABLE_NEREIDS_DISTRIBUTE_PLANNER, Optional.of("true"));
        Assertions.assertTrue(stmt.isPaimonSnapshotPreloadDisabledByHint());
        Assertions.assertTrue(stmt.hasDistributePlannerHint());

        stmt.releasePlannerResources();

        Assertions.assertFalse(stmt.isPaimonSnapshotPreloadDisabledByHint());
        Assertions.assertFalse(stmt.hasDistributePlannerHint());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testLimitZeroWithDisabledElimination(boolean byHint) {
        String hint = byHint ? "/*+ SET_VAR(disable_nereids_rules='ELIMINATE_LIMIT') */ " : "";
        String sql = "SELECT " + hint + "p.id FROM catalog.db.t p JOIN internal.db.tbl k ON p.id = k.id LIMIT 0";
        ConnectContext previous = ConnectContext.get();
        try (StatementContext stmt = MemoTestUtils.createStatementContext(sql)) {
            SessionVariable session = stmt.getConnectContext().getSessionVariable();
            session.setEnablePreloadExternalMetadata(true);
            if (!byHint) {
                session.setDisableNereidsRules("ELIMINATE_LIMIT");
            }
            addInternalTable(stmt, true);
            PaimonExternalTable table = mockPaimonTable(stmt);
            CascadesContext context = CascadesContext.initContext(
                    stmt, MemoTestUtils.parse(sql), PhysicalProperties.ANY);
            context.newTableCollector().collect();
            new PreloadExternalMetadata().executePreload(stmt, context.getRewritePlan());
            Mockito.verify(table, Mockito.times(byHint ? 0 : 1)).preloadRowCount(stmt, true);
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"SELECT /*+ SET_VAR(insert_timeout=60) */ p.id FROM ",
            "SELECT /*+ SET_VAR(enable_preload_external_metadata=true) */ p.id FROM ",
            "SELECT /*+ SET_VAR(fetch_hive_row_count_sync=false) */ p.id FROM ",
            "SELECT /*+ ORDERED */ p.id FROM ", "SELECT /*+ LEADING(p k) */ p.id FROM ",
            "SELECT 'SET_VAR(insert_timeout=60)', p.id FROM "})
    public void testOnlySetVarSkipsRowCountPreload(String prefix) {
        checkHintPreload(prefix + "catalog.db.t p JOIN internal.db.tbl k ON p.id = k.id",
                prefix.startsWith("SELECT /*+ SET_VAR"));
    }

    @Test
    public void testGroupingKeyHintWithoutCollectingAdditionalTables() {
        checkHintPreload("SELECT count(*) FROM catalog.db.t p JOIN internal.db.tbl k ON p.id = k.id "
                + "GROUP BY (SELECT /*+ SET_VAR(query_timeout=60) */ 1)", true);
    }

    private void checkHintPreload(String sql, boolean hasSetVar) {
        ConnectContext previous = ConnectContext.get();
        try (StatementContext stmt = MemoTestUtils.createStatementContext(sql)) {
            stmt.getConnectContext().getSessionVariable().setEnablePreloadExternalMetadata(true);
            addInternalTable(stmt, true);
            PaimonExternalTable table = mockPaimonTable(stmt);
            Mockito.when(table.supportInternalPartitionPruned()).thenReturn(true);
            Mockito.when(table.supportsLatestSnapshotPreload()).thenReturn(true);
            Mockito.when(table.loadSnapshot(Optional.empty(), Optional.empty()))
                    .thenReturn(Mockito.mock(PaimonMvccSnapshot.class));
            stmt.getConnectContext().getSessionVariable().setEnablePaimonSnapshotPreload(false);
            CascadesContext context = CascadesContext.initContext(
                    stmt, MemoTestUtils.parse(sql), PhysicalProperties.ANY);
            context.newTableCollector().collect();
            new PreloadExternalMetadata().executePreload(stmt, context.getRewritePlan());
            Assertions.assertEquals(hasSetVar, stmt.hasSetVarHint());
            Mockito.verify(table, Mockito.times(hasSetVar ? 0 : 1))
                    .preloadRowCount(Mockito.eq(stmt), Mockito.anyBoolean());
            Mockito.verify(table).getBaseSchema();
            Mockito.verify(table).loadSnapshot(Optional.empty(), Optional.empty());
            Optional<MvccSnapshot> snapshot = stmt.getSnapshot(table);
            Mockito.verify(table).initSelectedPartitions(snapshot);
            stmt.releasePlannerResources();
            Assertions.assertEquals(hasSetVar, stmt.hasSetVarHint());
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testNestedLimitZeroDoesNotSkipRowCountPreload() {
        StatementContext stmt = createStatementContext(true);
        addInternalTable(stmt, true);
        PaimonExternalTable table = mockPaimonTable(stmt);
        stmt.registerExternalTableForPreload(table, Optional.empty(), Optional.empty());
        PreloadExternalMetadata preload = new PreloadExternalMetadata();
        Plan nested = MemoTestUtils.parse("SELECT id FROM catalog.db.t UNION ALL (SELECT 1 LIMIT 0)");
        preload.executePreload(stmt, nested);
        Mockito.verify(table).preloadRowCount(stmt, true);
    }

    @Test
    public void testSkipPlanTraversalWithoutRowCountHint() {
        StatementContext stmt = createStatementContext(true);
        addInternalTable(stmt, true);
        PaimonExternalTable table = mockPaimonTable(stmt);
        stmt.registerExternalTableForPreload(table, Optional.empty(), Optional.empty());
        stmt.getConnectContext().getSessionVariable().fetchHiveRowCountSync = false;
        Plan plan = Mockito.mock(Plan.class);
        new PreloadExternalMetadata().executePreload(stmt, plan);
        Mockito.verify(table).preloadRowCount(stmt, false);
        Mockito.verifyNoInteractions(plan);
    }

    @Test
    public void testSkipHintTraversalWithoutPaimonRowCountPreload() {
        StatementContext stmt = createStatementContext(true);
        addInternalTable(stmt, true);
        stmt.markSetVarHint();
        ExternalTable external = mockExternalTable(7L, false);
        stmt.registerExternalTableForPreload(external, Optional.empty(), Optional.empty());
        Plan plan = Mockito.mock(Plan.class);
        PreloadExternalMetadata preload = new PreloadExternalMetadata();
        preload.executePreload(stmt, plan);
        Mockito.verify(external).getBaseSchema();

        PaimonExternalTable table = mockPaimonTable(stmt);
        stmt.registerExternalTableForPreload(table, Optional.empty(), Optional.empty());
        stmt.withoutRowCountPreload(() -> preload.executePreload(stmt, plan));
        stmt.getConnectContext().getSessionVariable().setEnablePreloadExternalMetadata(false);
        preload.executePreload(stmt, plan);
        Mockito.verifyNoInteractions(plan);
    }

    private PaimonExternalTable mockPaimonTable(StatementContext stmt) {
        PaimonExternalTable table = Mockito.mock(PaimonExternalTable.class);
        mockExternalTableBase(table, 8L, false);
        mockDatabase(table);
        stmt.getTables().put(Arrays.asList("catalog", "db", "t"), table);
        return table;
    }

    private void addView(StatementContext stmt, String name, String definition) {
        View view = Mockito.spy(new View(stmt.getTables().size() + 10L, name,
                Collections.singletonList(new Column("id", Type.INT))));
        view.setQualifiedDbName("db");
        view.setInlineViewDefWithSqlMode(definition, 0L);
        DatabaseIf database = Mockito.mock(DatabaseIf.class);
        Mockito.doReturn(stmt.getConnectContext().getCurrentCatalog()).when(database).getCatalog();
        Mockito.doReturn("db").when(database).getFullName();
        Mockito.doReturn(database).when(view).getDatabase();
        stmt.getTables().put(Arrays.asList("internal", "db", name), view);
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
