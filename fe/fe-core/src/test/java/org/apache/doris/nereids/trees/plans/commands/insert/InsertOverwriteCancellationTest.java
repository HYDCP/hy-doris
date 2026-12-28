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

package org.apache.doris.nereids.trees.plans.commands.insert;

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Config;
import org.apache.doris.common.Status;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.datasource.paimon.PaimonExternalTable;
import org.apache.doris.datasource.paimon.PaimonMvccSnapshot;
import org.apache.doris.insertoverwrite.InsertOverwriteUtil;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.MysqlErrPacket;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.ExecuteCommand;
import org.apache.doris.nereids.trees.plans.commands.PrepareCommand;
import org.apache.doris.nereids.util.RelationUtil;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

public class InsertOverwriteCancellationTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        createDatabaseAndUse("overwrite_cancel");
        createTarget("dst");
        createTarget("dst_inner");
        createTarget("dst_prepared");
    }

    private void createTarget(String name) throws Exception {
        createTable("CREATE TABLE " + name + " (id INT) DUPLICATE KEY(id) "
                + "PARTITION BY RANGE(id) (PARTITION p1 VALUES LESS THAN (10)) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
    }

    @ParameterizedTest
    @CsvSource({"'', registerTask", "PARTITION(p1), registerTask", "PARTITION(*), registerTaskGroup"})
    public void testTimeoutBeforeRegistration(String partition, String stage) throws Exception {
        StmtExecutor executor = createExecutor(partition);
        // A timeout during planning can cancel the command before it has a coordinator or task id.
        executor.cancel(Status.TIMEOUT);
        executor.execute();
        assertCancelled(stage);
    }

    @ParameterizedTest
    @CsvSource({"'', registerTask", "PARTITION(p1), registerTask", "PARTITION(*), registerTaskGroup"})
    public void testPreparedOverwriteRetryAfterCancellation(String partition, String stage) throws Exception {
        String sql = "INSERT OVERWRITE TABLE dst_prepared " + partition + " SELECT 1 WHERE 1 = 0";
        StmtExecutor prepareExecutor = createExecutorForSql(sql);
        LogicalPlanAdapter parsed = (LogicalPlanAdapter) prepareExecutor.getParsedStmt();
        PrepareCommand prepare = new PrepareCommand("42", parsed.getLogicalPlan(), Collections.emptyList(),
                parsed.getOrigStmt());
        MysqlCommand previous = connectContext.getCommand();
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable("overwrite_cancel")
                .getTableNullable("dst_prepared");
        try {
            prepare.run(connectContext, prepareExecutor);
            connectContext.setCommand(MysqlCommand.COM_STMT_EXECUTE);
            long original = table.getPartition("p1").getId();
            executePrepared(prepare, true);
            assertCancelled(stage);
            Assertions.assertEquals(original, table.getPartition("p1").getId());
            for (int i = 0; i < 2; i++) {
                long before = table.getPartition("p1").getId();
                executePrepared(prepare, false);
                Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType(),
                        connectContext.getState().getErrorMessage());
                // An empty auto-detect insert has no affected partitions.
                if (!partition.equals("PARTITION(*)")) {
                    Assertions.assertNotEquals(before, table.getPartition("p1").getId());
                }
                Assertions.assertTrue(table.getAllTempPartitions().isEmpty());
            }
        } finally {
            connectContext.removePrepareStmt(prepare.getName());
            connectContext.setCommand(previous);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testPreparedOverwriteBindsSnapshotOnRetry(boolean historical) throws Exception {
        // Only analysis sees the source, so no BE is needed. The group key is bound after the OLAP table.
        String query = historical
                ? "SELECT count(*) FROM dst_inner k WHERE 1 = 0 GROUP BY k.id % "
                        + "((SELECT id FROM catalog.db.src FOR VERSION AS OF 1 ORDER BY id DESC LIMIT 1) + 1)"
                : "SELECT id FROM catalog.db.src WHERE 1 = 0";
        StmtExecutor executor = createExecutorForSql("INSERT OVERWRITE TABLE dst_prepared " + query);
        LogicalPlanAdapter parsed = (LogicalPlanAdapter) executor.getParsedStmt();
        PrepareCommand prepare = new PrepareCommand("43", parsed.getLogicalPlan(), Collections.emptyList(),
                parsed.getOrigStmt());
        PaimonExternalTable source = Mockito.mock(PaimonExternalTable.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(source.getName()).thenReturn("src");
        Mockito.when(source.getType()).thenReturn(TableType.PAIMON_EXTERNAL_TABLE);
        Mockito.when(source.getDatabase().getFullName()).thenReturn("db");
        Mockito.when(source.getDatabase().getCatalog().getName()).thenReturn("catalog");
        List<Column> schema = Collections.singletonList(new Column("id", Type.INT));
        Mockito.when(source.getBaseSchema()).thenReturn(schema);
        Mockito.when(source.getFullSchema()).thenReturn(schema);
        PaimonMvccSnapshot first = Mockito.mock(PaimonMvccSnapshot.class);
        PaimonMvccSnapshot latest = Mockito.mock(PaimonMvccSnapshot.class);
        if (historical) {
            Mockito.when(source.loadSnapshot(Mockito.argThat(s -> s.isPresent() && "1".equals(s.get().getValue())),
                    Mockito.eq(Optional.empty()))).thenReturn(first);
            Mockito.when(source.loadSnapshot(Optional.empty(), Optional.empty())).thenReturn(latest);
        } else {
            Mockito.when(source.loadSnapshot(Optional.empty(), Optional.empty())).thenReturn(first, latest);
        }
        MysqlCommand previous = connectContext.getCommand();
        try (MockedStatic<RelationUtil> relations =
                Mockito.mockStatic(RelationUtil.class, Mockito.CALLS_REAL_METHODS)) {
            relations.when(() -> RelationUtil.getTable(Arrays.asList("catalog", "db", "src"), connectContext.getEnv()))
                    .thenReturn(source);
            prepare.run(connectContext, executor);
            connectContext.setCommand(MysqlCommand.COM_STMT_EXECUTE);
            executePrepared(prepare, true);
            assertCancelled("registerTask");
            Assertions.assertSame(first, parsed.getStatementContext().getSnapshot(source).get());

            executePrepared(prepare, false);
            Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType(),
                    connectContext.getState().getErrorMessage());
            Assertions.assertSame(historical ? first : latest, parsed.getStatementContext().getSnapshot(source).get());
            // The outer overwrite and the inner INSERT must share the retry's snapshot.
            Mockito.verify(source, Mockito.times(2)).loadSnapshot(Mockito.any(), Mockito.any());
        } finally {
            connectContext.removePrepareStmt(prepare.getName());
            connectContext.setCommand(previous);
        }
    }

    private void executePrepared(PrepareCommand prepare, boolean timeout) throws Exception {
        connectContext.getState().reset();
        ExecuteCommand execute = new ExecuteCommand(prepare.getName(), prepare, connectContext.getStatementContext());
        LogicalPlanAdapter adapter = new LogicalPlanAdapter(execute, connectContext.getStatementContext());
        adapter.setOrigStmt(prepare.getOriginalStmt());
        StmtExecutor executor = new StmtExecutor(connectContext, adapter, true) {
            @Override
            public void execute() throws Exception {
                // ExecuteCommand has published the overwrite, but its run() has not started yet.
                if (timeout) {
                    cancel(Status.TIMEOUT, false);
                }
                super.execute();
            }
        };
        connectContext.setExecutor(executor);
        execute.run(connectContext, executor);
    }

    @Test
    public void testCancelBeforeAddPreservesExistingTempPartition() throws Exception {
        String name = InsertOverwriteUtil.generateTempPartitionNames(Collections.singletonList("p1")).get(0);
        alterTableSync("ALTER TABLE dst ADD TEMPORARY PARTITION " + name + " VALUES LESS THAN (10)");
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable("overwrite_cancel")
                .getTableNullable("dst");
        Partition existing = table.getPartition(name, true);
        Assertions.assertNotNull(existing);

        String point = "InsertOverwriteTableCommand.cancelBefore.addTempPartitions";
        boolean oldEnableDebugPoints = Config.enable_debug_points;
        try {
            Config.enable_debug_points = true;
            DebugPointUtil.addDebugPointWithParams(point, Collections.singletonMap("table_name", "dst"));
            createExecutor("PARTITION(p1)").execute();
        } finally {
            DebugPointUtil.removeDebugPoint(point);
            Config.enable_debug_points = oldEnableDebugPoints;
        }
        assertCancelled("addTempPartitions");
        Assertions.assertSame(existing, table.getPartition(name, true));
        // A leaked registration would drop the same partition during leader failover.
        Env.getCurrentEnv().getInsertOverwriteManager().allTaskFail();
        Assertions.assertSame(existing, table.getPartition(name, true));
    }

    private StmtExecutor createExecutor(String partition) throws Exception {
        return createExecutorForSql("INSERT OVERWRITE TABLE dst " + partition + " SELECT 1");
    }

    @ParameterizedTest
    @CsvSource({"'', beginTransaction, false", "PARTITION(p1), beginTransaction, false",
            "PARTITION(*), beginTransaction, false", "PARTITION(p1), beginTransaction, true",
            "'', publishEmpty, true", "PARTITION(p1), publishEmpty, true", "PARTITION(*), publishEmpty, true"})
    public void testCancelDuringInnerInsert(String partition, String stage, boolean empty) throws Exception {
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable("overwrite_cancel")
                .getTableNullable("dst_inner");
        Partition original = table.getPartition("p1");
        StmtExecutor executor = createExecutorForSql("INSERT OVERWRITE TABLE dst_inner " + partition
                + " SELECT 1" + (empty ? " WHERE 1 = 0" : ""));
        String point = "InsertOverwriteTableCommand.cancelBefore." + stage;
        boolean oldEnableDebugPoints = Config.enable_debug_points;
        try {
            Config.enable_debug_points = true;
            DebugPointUtil.addDebugPointWithParams(point, Collections.singletonMap("table_name", "dst_inner"));
            executor.execute();
        } finally {
            DebugPointUtil.removeDebugPoint(point);
            Config.enable_debug_points = oldEnableDebugPoints;
        }
        assertCancelled(stage);
        Assertions.assertSame(original, table.getPartition("p1"));
        Assertions.assertTrue(table.getAllTempPartitions().isEmpty());
        if (stage.equals("beginTransaction")) {
            Assertions.assertNull(executor.getCoord());
        } else {
            Assertions.assertEquals(-1, executor.getCoord().getTxnId());
        }
    }

    @Test
    public void testEmptyInsertStillReplacesPartition() throws Exception {
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable("overwrite_cancel")
                .getTableNullable("dst_inner");
        long oldId = table.getPartition("p1").getId();
        createExecutorForSql("INSERT OVERWRITE TABLE dst_inner PARTITION(p1) SELECT 1 WHERE 1 = 0").execute();
        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
        Assertions.assertNotEquals(oldId, table.getPartition("p1").getId());
        Assertions.assertTrue(table.getAllTempPartitions().isEmpty());
    }

    private StmtExecutor createExecutorForSql(String sql) throws Exception {
        StatementBase stmt = new NereidsParser().parseSQL(sql).get(0);
        stmt.setOrigStmt(new OriginStatement(sql, 0));
        StmtExecutor executor = new StmtExecutor(connectContext, stmt);
        connectContext.setExecutor(executor);
        connectContext.getState().reset();
        return executor;
    }

    private void assertCancelled(String stage) {
        QueryState state = connectContext.getState();
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, state.getStateType());
        Assertions.assertTrue(state.getErrorMessage().contains("insert overwrite is cancelled before " + stage + ","),
                state.getErrorMessage());
        Assertions.assertTrue(state.toResponsePacket() instanceof MysqlErrPacket);
        Assertions.assertFalse(connectContext.isSkipAuth());
    }
}
