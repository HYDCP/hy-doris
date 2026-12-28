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

package org.apache.doris.datasource.paimon.source;

import org.apache.doris.analysis.ExplainOptions;
import org.apache.doris.analysis.TableRef;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.DorisHttpException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.profile.PlanningDiagnostics;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.paimon.PaimonExternalCatalog;
import org.apache.doris.datasource.paimon.PaimonExternalTable;
import org.apache.doris.datasource.paimon.PaimonMvccSnapshot;
import org.apache.doris.datasource.paimon.PaimonPartitionInfo;
import org.apache.doris.datasource.paimon.PaimonSnapshot;
import org.apache.doris.datasource.paimon.PaimonSnapshotCacheValue;
import org.apache.doris.httpv2.rest.StmtExecutionAction;
import org.apache.doris.httpv2.rest.TableQueryPlanAction;
import org.apache.doris.mtmv.MTMVCache;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.authenticate.TestLogAppender;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.analysis.PreloadExternalMetadata;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.commands.info.CreateMTMVInfo;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.nereids.util.RelationUtil;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;

import org.apache.logging.log4j.Level;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedByInterruptException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;

public class PaimonSnapshotPreloadTest {
    private static final String MIXED_QUERY =
            "select k.id from internal.db.keys_tbl k join catalog.db.t p on k.id = p.id";

    @TempDir
    java.nio.file.Path directory;

    private final CountingFileIO io = new CountingFileIO();

    private static class CountingFileIO extends LocalFileIO {
        private final List<String> opened = new CopyOnWriteArrayList<>();
        private final List<String> checked = new CopyOnWriteArrayList<>();
        private RuntimeException snapshotFailure;
        private boolean interruptOnFailure;
        private transient CountDownLatch readersReady;
        private transient CountDownLatch commitFinished;

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            opened.add(path.getName());
            if (readersReady != null && path.getName().startsWith("manifest-")) {
                readersReady.countDown();
                try {
                    if (!commitFinished.await(30, TimeUnit.SECONDS)) {
                        throw new IOException("Timed out waiting for the concurrent Paimon commit");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            }
            if (snapshotFailure != null && path.getName().equals("snapshot-1")) {
                if (interruptOnFailure) {
                    Thread.currentThread().interrupt();
                }
                throw snapshotFailure;
            }
            return super.newInputStream(path);
        }

        @Override
        public boolean exists(Path path) throws IOException {
            checked.add(path.getName());
            return super.exists(path);
        }

        private void reset() {
            opened.clear();
            checked.clear();
        }
    }

    private void write(FileStoreTable table, GenericRow row) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite writer = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
            writer.write(row);
            commit.commit(writer.prepareCommit());
        }
    }

    private FileStoreTable createTable(boolean primaryKey) throws Exception {
        Path path = new Path(directory.toString());
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT()).option("file.format", "avro");
        if (primaryKey) {
            schema.primaryKey("id").option("bucket", "1");
        }
        new SchemaManager(io, path).createTable(schema.build());
        FileStoreTable table = FileStoreTableFactory.create(io, path);
        write(table, GenericRow.of(1));
        table.snapshotManager().commitEarliestHint(1L);
        return table;
    }

    private PaimonMvccSnapshot pinFirstSnapshot(FileStoreTable table) {
        Table pinned = table.copy(Collections.singletonMap("scan.snapshot-id", "1"));
        return new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY, new PaimonSnapshot(1, 0, pinned)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testRepeatedScansAndConcurrentCommit(boolean primaryKey) throws Exception {
        FileStoreTable table = createTable(primaryKey);
        PaimonMvccSnapshot original = pinFirstSnapshot(table);
        Table pinned = original.getSnapshotCacheValue().getSnapshot().getTable();
        List<Split> expected = pinned.newReadBuilder().newScan().plan().splits();
        Assertions.assertFalse(expected.isEmpty());
        PaimonExternalTable external = mockTable(original);
        SessionVariable variables = new SessionVariable();
        Assertions.assertFalse(variables.isEnablePaimonSnapshotPreload());
        variables.setEnablePreloadExternalMetadata(true);
        io.reset();
        StatementContext disabled = preload(variables, external);
        Assertions.assertSame(original, disabled.getSnapshot(external).get());
        Assertions.assertTrue(io.opened.isEmpty());

        variables.setEnablePaimonSnapshotPreload(true);
        SessionVariable forwarded = new SessionVariable();
        forwarded.setForwardedSessionVariables(variables.getForwardVariables());
        Assertions.assertTrue(forwarded.isEnablePaimonSnapshotPreload());
        // A pre-existing snapshot must not be revalidated or overwritten.
        new PreloadExternalMetadata().executePreload(disabled);
        Assertions.assertSame(original, disabled.getSnapshot(external).get());
        Assertions.assertTrue(io.opened.isEmpty());
        StatementContext statement = preload(variables, external);
        new PreloadExternalMetadata().executePreload(statement);
        Assertions.assertEquals(1, Collections.frequency(io.opened, "EARLIEST"));
        Assertions.assertEquals(1, Collections.frequency(io.opened, "LATEST"));
        PaimonMvccSnapshot validated = (PaimonMvccSnapshot) statement.getSnapshot(external).get();
        Assertions.assertEquals(1L, validated.getValidatedSnapshot(external).id());
        Assertions.assertNull(original.getValidatedSnapshot(external));

        io.reset();
        assertScansOverlapCommit(statement, external, expected);
        // A new scan started after the commit must still use the same pinned snapshot.
        Assertions.assertEquals(expected, scanNode(statement, external, 2).getPaimonSplitFromAPI());
        Assertions.assertFalse(io.opened.contains("EARLIEST"));
        Assertions.assertFalse(io.opened.contains("LATEST"));
        Assertions.assertFalse(io.opened.contains("snapshot-1"));
        Assertions.assertFalse(io.checked.stream().anyMatch(name -> name.startsWith("snapshot-")));

        // The next statement may never generate splits (e.g. EXPLAIN or an eliminated scan).
        table.snapshotManager().commitEarliestHint(2L);
        StatementContext expired = preload(variables, external);
        io.reset();
        for (int i = 0; i < 2; i++) {
            PaimonScanNode node = scanNode(expired, external, i);
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, node::getPaimonSplitFromAPI);
            Assertions.assertTrue(error.getMessage().contains("outside the available range [2, 2]"));
        }
        Assertions.assertTrue(io.opened.isEmpty(), io.opened.toString());
        Assertions.assertTrue(io.checked.isEmpty(), io.checked.toString());
    }

    private void assertScansOverlapCommit(StatementContext statement, PaimonExternalTable external,
            List<Split> expected) throws Exception {
        // The writer must not use the readers' barrier or contribute to their file counters.
        FileStoreTable writer = FileStoreTableFactory.create(new LocalFileIO(), new Path(directory.toString()));
        PaimonScanNode first = scanNode(statement, external, 0);
        PaimonScanNode second = scanNode(statement, external, 1);
        io.readersReady = new CountDownLatch(2);
        io.commitFinished = new CountDownLatch(1);
        ExecutorService readers = Executors.newFixedThreadPool(2);
        try {
            Future<List<Split>> firstSplits = readers.submit(first::getPaimonSplitFromAPI);
            Future<List<Split>> secondSplits = readers.submit(second::getPaimonSplitFromAPI);
            Assertions.assertTrue(io.readersReady.await(15, TimeUnit.SECONDS), "Both scans must reach the manifest");
            write(writer, GenericRow.of(2));
            Assertions.assertEquals(2L, writer.snapshotManager().latestSnapshotId());
            io.commitFinished.countDown();
            Assertions.assertEquals(expected, firstSplits.get(15, TimeUnit.SECONDS));
            Assertions.assertEquals(expected, secondSplits.get(15, TimeUnit.SECONDS));
        } finally {
            io.commitFinished.countDown();
            readers.shutdownNow();
            Assertions.assertTrue(readers.awaitTermination(15, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testRebuiltTableWithSameMapping(boolean useMetaCache) throws Exception {
        PaimonMvccSnapshot pinned = pinFirstSnapshot(createTable(false));
        PaimonExternalTable first = mockTable(pinned);
        PaimonExternalTable rebuilt = mockTable(pinned);
        Mockito.when(first.getCatalog().getUseMetaCache()).thenReturn(Optional.of(useMetaCache));
        Mockito.when(rebuilt.getCatalog().getUseMetaCache()).thenReturn(Optional.of(useMetaCache));
        io.reset();
        StatementContext statement = preload(enabledVariables(), first);
        Assertions.assertEquals(1, Collections.frequency(io.opened, "snapshot-1"));
        io.reset();
        Assertions.assertFalse(scanNode(statement, rebuilt, 0).getPaimonSplitFromAPI().isEmpty());
        Assertions.assertFalse(io.opened.contains("EARLIEST"));
        Assertions.assertFalse(io.opened.contains("LATEST"));
        Assertions.assertFalse(io.opened.contains("snapshot-1"));

        // The MVCC key still matches, but the remote mapping or the table incarnation has changed.
        Mockito.when(rebuilt.getOrBuildNameMapping()).thenReturn(new NameMapping(0, "db", "t", "db", "other"));
        Assertions.assertThrows(AnalysisException.class,
                () -> scanNode(statement, rebuilt, 1).getPaimonSplitFromAPI());
        Mockito.when(rebuilt.getOrBuildNameMapping()).thenReturn(NameMapping.createForTest("db", "t"));
        Mockito.when(rebuilt.getId()).thenReturn(2L);
        Assertions.assertThrows(AnalysisException.class,
                () -> scanNode(statement, rebuilt, 2).getPaimonSplitFromAPI());
    }

    @Test
    public void testProxyScanSkipsValidationInOtherStatementContext() throws Exception {
        PaimonMvccSnapshot original = pinFirstSnapshot(createTable(false));
        PaimonExternalTable external = mockTableForPlanner(original);
        String sql = "select p.id from catalog.db.t p left join internal.db.keys_tbl k on k.id = p.id";
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class)) {
            ConnectContext ctx = MemoTestUtils.createConnectContext();
            mockMixedTables(relations, ctx, external);
            ctx.getState().setPlanWithUnKnownColumnStats(true);
            StmtExecutor proxy = new StmtExecutor(ctx, new OriginStatement(sql, 0), true);
            try (StatementContext plannerContext = ctx.getStatementContext()) {
                Deencapsulation.invoke(proxy, "parseByNereids");
                LogicalPlanAdapter query = (LogicalPlanAdapter) proxy.getParsedStmt();
                Assertions.assertNotSame(plannerContext, ctx.getStatementContext());
                // A candidate MV contributes its base table to the proxy planner's lock set.
                plannerContext.getAndCacheTable(Arrays.asList("internal", "db", "keys_tbl"),
                        StatementContext.TableFrom.MTMV);
                io.reset();
                io.snapshotFailure = new UncheckedIOException(new SocketTimeoutException("unexpected snapshot read"));
                Plan plan = new NereidsPlanner(plannerContext).planWithLock(
                        query.getLogicalPlan(), PhysicalProperties.ANY, ExplainLevel.NONE);
                Assertions.assertTrue(plan.anyMatch(PhysicalFileScan.class::isInstance));
                assertPinnedWithoutValidation(plannerContext, external, original);
                Assertions.assertSame(query.getStatementContext(), ctx.getStatementContext());
                io.snapshotFailure = null;
                assertSingleNativeScan(plannerContext, external);
            }
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = MysqlCommand.class, names = {"COM_STMT_PREPARE", "COM_STMT_EXECUTE"})
    public void testPreparedStatementAlwaysUsesNativeValidation(MysqlCommand firstCommand) throws Exception {
        FileStoreTable table = createTable(false);
        PaimonMvccSnapshot pinned = pinFirstSnapshot(table);
        PaimonExternalTable external = mockTable(pinned);
        StatementContext statement = newStatement(enabledVariables(), external);
        ConnectContext context = statement.getConnectContext();
        context.setCommand(firstCommand);
        io.reset();
        io.snapshotFailure = new UncheckedIOException(new IOException("transient read failure"));
        new PreloadExternalMetadata().executePreload(statement);
        Assertions.assertSame(pinned, statement.getSnapshot(external).get());
        Assertions.assertTrue(io.opened.isEmpty());
        statement.close();

        // Each execution must read the pinned snapshot again, even after a transient failure.
        context.setCommand(MysqlCommand.COM_STMT_EXECUTE);
        new PreloadExternalMetadata().executePreload(statement);
        Assertions.assertThrows(UncheckedIOException.class,
                () -> scanNode(statement, external, 0).getPaimonSplitFromAPI());
        Assertions.assertTrue(io.opened.contains("snapshot-1"));
        statement.close();

        io.reset();
        io.snapshotFailure = null;
        new PreloadExternalMetadata().executePreload(statement);
        Assertions.assertFalse(scanNode(statement, external, 0).getPaimonSplitFromAPI().isEmpty());
        Assertions.assertTrue(io.opened.contains("snapshot-1"));
        statement.close();

        write(table, GenericRow.of(2));
        table.snapshotManager().commitEarliestHint(2L);
        io.reset();
        new PreloadExternalMetadata().executePreload(statement);
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> scanNode(statement, external, 1).getPaimonSplitFromAPI());
        Assertions.assertTrue(io.opened.contains("EARLIEST"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testDisabledPreloadIgnoresSavedValidation(boolean disableGeneralPreload) throws Exception {
        PaimonMvccSnapshot pinned = pinFirstSnapshot(createTable(true));
        PaimonExternalTable external = mockTable(pinned);
        SessionVariable variables = enabledVariables();
        io.snapshotFailure = new UncheckedIOException(new IOException("transient read failure"));
        StatementContext statement = preload(variables, external);
        io.snapshotFailure = null;
        io.reset();
        variables.setEnablePreloadExternalMetadata(!disableGeneralPreload);
        variables.setEnablePaimonSnapshotPreload(disableGeneralPreload);
        Assertions.assertFalse(scanNode(statement, external, 0).getPaimonSplitFromAPI().isEmpty());
        Assertions.assertTrue(io.opened.contains("snapshot-1"));
    }

    @Test
    public void testExecuteDoesNotConsumeSavedValidation() throws Exception {
        FileStoreTable table = createTable(false);
        PaimonExternalTable external = mockTable(pinFirstSnapshot(table));
        StatementContext statement = preload(enabledVariables(), external);
        write(table, GenericRow.of(2));
        table.snapshotManager().commitEarliestHint(2L);
        statement.getConnectContext().setCommand(MysqlCommand.COM_STMT_EXECUTE);
        io.reset();
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> scanNode(statement, external, 0).getPaimonSplitFromAPI());
        Assertions.assertTrue(io.opened.contains("EARLIEST"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testMvCacheKeepsPinnedSnapshotWithoutScanValidation(boolean needLock) throws Exception {
        PaimonMvccSnapshot original = pinFirstSnapshot(createTable(false));
        PaimonExternalTable external = mockTableForPlanner(original);
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class)) {
            ConnectContext child = MTMVPlanUtil.createBasicMvContext(null);
            mockMixedTables(relations, child, external);
            io.reset();
            // A query holds the outer locks on a cache miss. After refresh, the cache planner locks tables itself.
            Assertions.assertNotNull(MTMVCache.from(MIXED_QUERY, child, true, needLock, previous));
            StatementContext statement = child.getStatementContext();
            assertPinnedWithoutValidation(statement, external, original);
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testMvRefreshAnalysisSkipsScanValidation(boolean checkColumnTypes) throws Exception {
        PaimonMvccSnapshot original = pinFirstSnapshot(createTable(false));
        PaimonExternalTable external = mockTableForPlanner(original);
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class)) {
            ConnectContext ctx = MTMVPlanUtil.createBasicMvContext(null);
            OlapTable internal = mockMixedTables(relations, ctx, external);
            io.reset();
            io.snapshotFailure = new UncheckedIOException(new SocketTimeoutException("unexpected snapshot read"));
            if (checkColumnTypes) {
                // In SCHEMA_CHANGE, MTMVTask holds the base table lock outside the temporary planner.
                Mockito.when(external.loadSnapshot(Optional.empty(), Optional.empty())).thenAnswer(invocation -> {
                    Assertions.assertFalse(canWriteFromAnotherThread(internal));
                    return original;
                }).thenReturn(original);
                internal.readLock();
                try {
                    Assertions.assertEquals("id", MTMVPlanUtil.generateColumnsBySql(MIXED_QUERY, ctx, null,
                            Collections.emptySet(), null, Collections.emptyMap()).get(0).getName());
                } finally {
                    internal.readUnlock();
                }
                Assertions.assertTrue(canWriteFromAnotherThread(internal));
            } else {
                Assertions.assertTrue(MTMVPlanUtil.getBaseTableFromQuery(MIXED_QUERY, ctx)
                        .containsAll(Arrays.asList(internal, external)));
            }
            Assertions.assertTrue(io.opened.isEmpty(), io.opened.toString());
            Assertions.assertTrue(io.checked.isEmpty(), io.checked.toString());
            Mockito.verify(external).loadSnapshot(Optional.empty(), Optional.empty());
            Mockito.verify(external, Mockito.atLeastOnce()).getBaseSchema();
            Mockito.verify(external, Mockito.atLeastOnce()).initSelectedPartitions(Optional.of(original));

            // The same session settings must still enable validation and propagate timeouts for normal queries.
            Assertions.assertSame(io.snapshotFailure, Assertions.assertThrows(UncheckedIOException.class,
                    () -> preload(ctx.getSessionVariable(), external)));
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHttpQueryPlanRejectsSubqueryWithoutSnapshotValidation(boolean enabled) throws Exception {
        PaimonMvccSnapshot original = pinFirstSnapshot(createTable(false));
        PaimonExternalTable external = mockTableForPlanner(original);
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class)) {
            ConnectContext ctx = MemoTestUtils.createConnectContext();
            OlapTable internal = mockMixedTables(relations, ctx, external);
            ctx.getSessionVariable().setEnablePaimonSnapshotPreload(enabled);
            // Keep the OLAP scan in the rewritten plan so the endpoint rejects the subquery.
            Deencapsulation.setField(internal, "partitionInfo", new SinglePartitionInfo());
            MaterializedIndex index = new MaterializedIndex(internal.getBaseIndexId(),
                    MaterializedIndex.IndexState.NORMAL);
            Partition partition = new Partition(7L, internal.getName(), index, internal.getDefaultDistributionInfo());
            partition.updateVisibleVersion(2);
            internal.addPartition(partition);
            String sql = "select id from internal.db.keys_tbl where id > 0 and id in (select id from catalog.db.t)";
            io.reset();
            io.snapshotFailure = new UncheckedIOException(new SocketTimeoutException("unexpected snapshot read"));
            // query_plan holds this lock independently of the StatementContext created by parseSQL.
            internal.readLock();
            try {
                DorisHttpException error = Assertions.assertThrows(DorisHttpException.class,
                        () -> Deencapsulation.invoke(new TableQueryPlanAction(), "handleQuery",
                                ctx, "db", "keys_tbl", sql, new HashMap<>()));
                Assertions.assertEquals(400, error.getCode().code());
                Assertions.assertTrue(error.getMessage().contains("only support single table filter-prune-scan"));
                Assertions.assertFalse(canWriteFromAnotherThread(internal));
            } finally {
                internal.readUnlock();
            }
            Assertions.assertTrue(canWriteFromAnotherThread(internal));
            Assertions.assertFalse(ctx.getStatementContext().shouldSkipPaimonSnapshotValidation());
            assertPinnedWithoutValidation(ctx.getStatementContext(), external, original);
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDeferredMvCreationSkipsScanValidation(boolean alreadySkipping) throws Exception {
        PaimonMvccSnapshot original = pinFirstSnapshot(createTable(false));
        PaimonExternalTable external = mockTableForPlanner(original);
        ConnectContext previous = ConnectContext.get();
        String ddl = "create materialized view internal.db.mv_test build deferred refresh complete on manual "
                + "distributed by random buckets 1 properties ('replication_num' = '1') as " + MIXED_QUERY;
        try (StatementContext statement = MemoTestUtils.createStatementContext(ddl)) {
            ConnectContext ctx = statement.getConnectContext();
            ctx.getSessionVariable().setEnablePreloadExternalMetadata(true);
            ctx.getSessionVariable().setEnablePaimonSnapshotPreload(true);
            OlapTable internal = Mockito.spy(PlanConstructor.newOlapTable(1L, "keys_tbl", 0));
            internal.setQualifiedDbName("db");
            Mockito.doReturn(new Database(21L, "db")).when(internal).getDatabase();
            Mockito.when(external.supportInternalPartitionPruned()).thenReturn(true);
            statement.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), internal);
            statement.getTables().put(Arrays.asList("catalog", "db", "t"), external);
            CreateMTMVInfo info = Deencapsulation.getField(MemoTestUtils.parse(ddl), "createMTMVInfo");
            io.reset();
            io.snapshotFailure = new UncheckedIOException(new SocketTimeoutException("unexpected snapshot read"));
            if (alreadySkipping) {
                statement.withoutPaimonSnapshotValidation(() -> {
                    Assertions.assertDoesNotThrow(() -> info.analyze(ctx));
                    Assertions.assertTrue(statement.shouldSkipPaimonSnapshotValidation());
                    return null;
                });
            } else {
                info.analyze(ctx);
            }
            Assertions.assertEquals(2, info.translateToLegacyStmt().getRelation().getBaseTables().size());
            Assertions.assertFalse(statement.shouldSkipPaimonSnapshotValidation());
            assertPinnedWithoutValidation(statement, external, original);
            Assertions.assertSame(io.snapshotFailure, Assertions.assertThrows(UncheckedIOException.class,
                    () -> preload(ctx.getSessionVariable(), external)));
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    private void assertPinnedWithoutValidation(StatementContext statement, PaimonExternalTable external,
            PaimonMvccSnapshot original) {
        Assertions.assertTrue(io.opened.isEmpty(), io.opened.toString());
        Assertions.assertTrue(io.checked.isEmpty(), io.checked.toString());
        Assertions.assertEquals(1, statement.getExternalMetadataPreloadResult().get().getPreloadedTableCount());
        Assertions.assertSame(original, statement.getSnapshot(external).get());
        Mockito.verify(external, Mockito.atLeastOnce()).getBaseSchema();
        Mockito.verify(external, Mockito.atLeastOnce()).initSelectedPartitions(Optional.of(original));
    }

    private void assertSingleNativeScan(StatementContext statement, PaimonExternalTable external) throws Exception {
        Assertions.assertFalse(scanNode(statement, external, 0).getPaimonSplitFromAPI().isEmpty());
        for (String file : Arrays.asList("EARLIEST", "LATEST", "snapshot-1")) {
            Assertions.assertEquals(1, Collections.frequency(io.opened, file), file);
        }
    }

    private boolean canWriteFromAnotherThread(OlapTable table) throws Exception {
        return CompletableFuture.supplyAsync(() -> {
            if (!table.tryWriteLock(0, TimeUnit.MILLISECONDS)) {
                return false;
            }
            table.writeUnlock();
            return true;
        }).get(10, TimeUnit.SECONDS);
    }

    private OlapTable mockMixedTables(MockedStatic<RelationUtil> relations, ConnectContext ctx,
            PaimonExternalTable external) {
        Mockito.when(external.supportInternalPartitionPruned()).thenReturn(true);
        OlapTable internal = PlanConstructor.newOlapTable(1L, "keys_tbl", 0);
        internal.setQualifiedDbName("db");
        ctx.getSessionVariable().setEnablePreloadExternalMetadata(true);
        ctx.getSessionVariable().setEnablePaimonSnapshotPreload(true);
        relations.when(() -> RelationUtil.getQualifierName(Mockito.any(), Mockito.anyList()))
                .thenCallRealMethod();
        relations.when(() -> RelationUtil.getTable(Arrays.asList("internal", "db", "keys_tbl"), ctx.getEnv()))
                .thenReturn(internal);
        relations.when(() -> RelationUtil.getTable(Arrays.asList("catalog", "db", "t"), ctx.getEnv()))
                .thenReturn(external);
        return internal;
    }

    @ParameterizedTest
    @CsvSource({
            "PARSED_PLAN, true, false",
            "ANALYZED_PLAN, true, false",
            "REWRITTEN_PLAN, true, false",
            "OPTIMIZED_PLAN, true, false",
            "SHAPE_PLAN, true, false",
            "MEMO_PLAN, true, false",
            "ALL_PLAN, false, false",
            "DISTRIBUTED_PLAN, false, false",
            "ALL_PLAN, true, true",
            "DISTRIBUTED_PLAN, true, true",
            "NORMAL, false, true",
            "VERBOSE, false, true",
            "TREE, false, true",
            "GRAPH, false, true"
    })
    public void testExplainSnapshotValidation(ExplainLevel level, boolean distribute, boolean expectValidation)
            throws Exception {
        PaimonMvccSnapshot original = pinFirstSnapshot(createTable(false));
        PaimonExternalTable external = mockTableForPlanner(original);
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class);
                StatementContext statement = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
            ConnectContext ctx = statement.getConnectContext();
            mockMixedTables(relations, ctx, external);
            SessionVariable variables = ctx.getSessionVariable();
            variables.setEnableNereidsDistributePlanner(distribute);
            LogicalPlanAdapter query = new LogicalPlanAdapter(MemoTestUtils.parse(MIXED_QUERY), statement);
            query.setIsExplain(new ExplainOptions(level, false));
            statement.setParsedStatement(query);
            NereidsPlanner planner = new NereidsPlanner(statement);
            io.reset();
            io.snapshotFailure = new UncheckedIOException(new SocketTimeoutException("snapshot read timeout"));
            if (expectValidation) {
                Assertions.assertSame(io.snapshotFailure, Assertions.assertThrows(UncheckedIOException.class,
                        () -> planner.plan(query, variables.toThrift())));
            } else {
                planner.plan(query, variables.toThrift());
                if (level == ExplainLevel.PARSED_PLAN) {
                    Assertions.assertFalse(statement.getExternalMetadataPreloadResult().isPresent());
                    Assertions.assertTrue(io.opened.isEmpty());
                } else {
                    assertPinnedWithoutValidation(statement, external, original);
                }
                Assertions.assertTrue(planner.getScanNodes().isEmpty());
            }
            Assertions.assertFalse(statement.shouldSkipPaimonSnapshotValidation());
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    private static String mixedQuery(String setting) {
        return setting.isEmpty() ? MIXED_QUERY
                : MIXED_QUERY.replace("select ", "select /*+ SET_VAR(" + setting + ") */ ");
    }

    private static Stream<String> mixedQueriesWithHint(String setting) {
        String hint = "/*+ SET_VAR(" + setting + ") */ ";
        return Stream.of(
                mixedQuery(setting),
                "select id from internal.db.keys_tbl where id in (select " + hint + "id from catalog.db.t)",
                "select id from internal.db.keys_tbl where id > (select " + hint + "max(id) from catalog.db.t)",
                "with tmp as (select " + hint + "id from catalog.db.t) "
                        + "select k.id from internal.db.keys_tbl k join tmp p on k.id = p.id");
    }

    private static Stream<Arguments> queriesDisablingDistribution() {
        return Stream.of("enable_nereids_distribute_planner=false", "experimental_enable_nereids_distribute_planner=0")
                .flatMap(setting -> mixedQueriesWithHint(setting).flatMap(sql -> Stream.of(
                        Arguments.of(sql, ExplainLevel.ALL_PLAN), Arguments.of(sql, ExplainLevel.DISTRIBUTED_PLAN))));
    }

    @ParameterizedTest
    @MethodSource("queriesDisablingDistribution")
    public void testExplainDisablesDistributionDuringAnalysis(String sql, ExplainLevel level) throws Exception {
        PaimonMvccSnapshot original = pinFirstSnapshot(createTable(false));
        PaimonExternalTable external = mockTableForPlanner(original);
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class);
                StatementContext statement = MemoTestUtils.createStatementContext(sql)) {
            ConnectContext ctx = statement.getConnectContext();
            mockMixedTables(relations, ctx, external);
            ctx.getSessionVariable().setEnableNereidsDistributePlanner(true);
            LogicalPlanAdapter query = new LogicalPlanAdapter(MemoTestUtils.parse(sql), statement);
            query.setIsExplain(new ExplainOptions(level, false));
            statement.setParsedStatement(query);
            Assertions.assertTrue(SessionVariable.canUseNereidsDistributePlanner());
            io.reset();
            io.snapshotFailure = new UncheckedIOException(new SocketTimeoutException("unexpected snapshot read"));
            new NereidsPlanner(statement).plan(query, ctx.getSessionVariable().toThrift());
            Assertions.assertFalse(SessionVariable.canUseNereidsDistributePlanner());
            assertPinnedWithoutValidation(statement, external, original);
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    private static Stream<Arguments> queriesDisablingPreload() {
        return Stream.of("enable_paimon_snapshot_preload=false", "experimental_enable_paimon_snapshot_preload=0",
                        "ENABLE_PRELOAD_EXTERNAL_METADATA='OFF'", "experimental_enable_preload_external_metadata=false")
                .flatMap(setting -> Stream.concat(
                        mixedQueriesWithHint(setting).map(sql -> Arguments.of(sql, false)),
                        Stream.of(Arguments.of(mixedQuery(setting) + " where false", true))));
    }

    @ParameterizedTest
    @MethodSource("queriesDisablingPreload")
    public void testPreloadOptOutBeforeAnalysis(String sql, boolean eliminateScan) throws Exception {
        PaimonMvccSnapshot original = pinFirstSnapshot(createTable(false));
        PaimonExternalTable external = mockTableForPlanner(original);
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class);
                StatementContext statement = MemoTestUtils.createStatementContext(sql)) {
            ConnectContext ctx = statement.getConnectContext();
            mockMixedTables(relations, ctx, external);
            SessionVariable variables = ctx.getSessionVariable();
            variables.setEnableNereidsDistributePlanner(false);
            LogicalPlanAdapter query = new LogicalPlanAdapter(MemoTestUtils.parse(sql), statement);
            statement.setParsedStatement(query);
            NereidsPlanner planner = new NereidsPlanner(statement);
            io.reset();
            io.snapshotFailure = new UncheckedIOException(new SocketTimeoutException("unexpected snapshot read"));
            if (eliminateScan) {
                planner.plan(query, variables.toThrift());
                Assertions.assertTrue(planner.getScanNodes().isEmpty());
            } else {
                planner.planWithLock(query.getLogicalPlan(), PhysicalProperties.ANY, ExplainLevel.NONE);
            }
            assertPinnedWithoutValidation(statement, external, original);
            Assertions.assertFalse(variables.isEnablePreloadExternalMetadata()
                    && variables.isEnablePaimonSnapshotPreload());
            if (!eliminateScan) {
                io.snapshotFailure = null;
                assertSingleNativeScan(statement, external);
            }
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"ALL_PLAN, ''", "NONE, ''", "NONE, experimental_enable_paimon_snapshot_preload=true",
            "NONE, enable_preload_external_metadata=1", "NONE, query_timeout=80"})
    public void testPlanWithoutFragmentCallback(ExplainLevel level, String setting) throws Exception {
        PaimonMvccSnapshot original = pinFirstSnapshot(createTable(false));
        PaimonExternalTable external = mockTableForPlanner(original);
        String sql = mixedQuery(setting);
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class);
                StatementContext statement = MemoTestUtils.createStatementContext(sql)) {
            ConnectContext ctx = statement.getConnectContext();
            mockMixedTables(relations, ctx, external);
            ctx.getSessionVariable().setEnableNereidsDistributePlanner(true);
            LogicalPlanAdapter query = new LogicalPlanAdapter(MemoTestUtils.parse(sql), statement);
            statement.setParsedStatement(query);
            Assertions.assertTrue(SessionVariable.canUseNereidsDistributePlanner());
            io.reset();
            new NereidsPlanner(statement).planWithLock(query.getLogicalPlan(), PhysicalProperties.ANY, level);
            if (level == ExplainLevel.ALL_PLAN) {
                assertPinnedWithoutValidation(statement, external, original);
            } else {
                // A mixed CTAS plans the SELECT first and reuses the result for its INSERT scan.
                Assertions.assertEquals(1, Collections.frequency(io.opened, "snapshot-1"));
                io.reset();
                Assertions.assertFalse(scanNode(statement, external, 0).getPaimonSplitFromAPI().isEmpty());
                Assertions.assertFalse(io.opened.contains("EARLIEST"));
                Assertions.assertFalse(io.opened.contains("LATEST"));
                Assertions.assertFalse(io.opened.contains("snapshot-1"));
            }
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHttpQuerySchemaSkipsScanValidation(boolean enabled) throws Exception {
        PaimonExternalTable external = mockTableForPlanner(pinFirstSnapshot(createTable(false)));
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class);
                StatementContext statement = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
            ConnectContext ctx = statement.getConnectContext();
            mockMixedTables(relations, ctx, external);
            ctx.getSessionVariable().setEnablePaimonSnapshotPreload(enabled);
            io.reset();
            io.snapshotFailure = new UncheckedIOException(new SocketTimeoutException("unexpected snapshot read"));
            String ddl = Deencapsulation.invoke(new StmtExecutionAction(), "getSchema", MIXED_QUERY);
            Assertions.assertTrue(ddl.contains("CREATE TABLE `keys_tbl`"));
            Assertions.assertTrue(ddl.contains("CREATE TABLE `t`"));
            Assertions.assertTrue(io.opened.isEmpty(), io.opened.toString());
            Assertions.assertTrue(io.checked.isEmpty(), io.checked.toString());
            Assertions.assertSame(statement, ctx.getStatementContext());
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = ExplainLevel.class, names = {"ANALYZED_PLAN", "NONE"})
    public void testExpiredSnapshotWithoutSplits(ExplainLevel level) throws Exception {
        FileStoreTable table = createTable(false);
        PaimonMvccSnapshot original = pinFirstSnapshot(table);
        write(table, GenericRow.of(2));
        table.snapshotManager().commitEarliestHint(2L);
        PaimonExternalTable external = mockTableForPlanner(original);
        OlapTable internal = PlanConstructor.newOlapTable(1L, "keys_tbl", 0);
        internal.setQualifiedDbName("db");
        String sql = MIXED_QUERY + (level == ExplainLevel.NONE ? " where false" : "");
        ConnectContext previous = ConnectContext.get();
        try {
            StatementContext statement = MemoTestUtils.createStatementContext(sql);
            SessionVariable variables = statement.getConnectContext().getSessionVariable();
            variables.setEnablePreloadExternalMetadata(true);
            variables.setEnablePaimonSnapshotPreload(true);
            statement.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), internal);
            statement.getTables().put(Arrays.asList("catalog", "db", "t"), external);
            io.reset();
            Plan plan = new NereidsPlanner(statement).planWithLock(
                    MemoTestUtils.parse(sql), PhysicalProperties.ANY, level);
            if (level == ExplainLevel.ANALYZED_PLAN) {
                Assertions.assertTrue(io.opened.isEmpty(), io.opened.toString());
                Assertions.assertTrue(plan.anyMatch(LogicalFileScan.class::isInstance));
            } else {
                // An ordinary query can eliminate the scan only after preloading.
                Assertions.assertTrue(io.opened.contains("EARLIEST"));
                Assertions.assertTrue(plan.anyMatch(PhysicalEmptyRelation.class::isInstance));
                Assertions.assertFalse(plan.anyMatch(PhysicalFileScan.class::isInstance));
            }
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testSnapshotReadFailureIsStatementLocal() throws Exception {
        FileStoreTable table = createTable(false);
        PaimonMvccSnapshot original = pinFirstSnapshot(table);
        PaimonExternalTable external = mockTable(original);
        SessionVariable variables = enabledVariables();

        io.snapshotFailure = new UncheckedIOException(new IOException("snapshot read failed"));
        StatementContext failed = newStatement(variables, external);
        try (TestLogAppender appender = TestLogAppender.attach(PlanningDiagnostics.class, Level.WARN)) {
            PlanningDiagnostics.plan(failed.getConnectContext(),
                    () -> new PreloadExternalMetadata().executePreload(failed));
            Assertions.assertTrue(appender.contains(Level.WARN, "validate_paimon_snapshot"));
            Assertions.assertTrue(appender.contains(Level.WARN, "catalog.db.t"));
            Assertions.assertTrue(appender.contains(Level.WARN, "\"status\":\"failed\""));
        }
        RuntimeException failure = io.snapshotFailure;
        io.snapshotFailure = null;
        io.reset();
        PaimonScanNode node = scanNode(failed, external, 0);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, node::getPaimonSplitFromAPI);
        Assertions.assertSame(failure, error.getCause());
        Assertions.assertTrue(io.opened.isEmpty());
        // Explicit versions must not consume the ordinary latest-snapshot validation result.
        node.setQueryTableSnapshot(TableSnapshot.versionOf("1"));
        Assertions.assertFalse(node.getPaimonSplitFromAPI().isEmpty());
        StatementContext next = preload(variables, external);
        Assertions.assertFalse(scanNode(next, external, 1).getPaimonSplitFromAPI().isEmpty());
    }

    private static Stream<RuntimeException> immediateFailures() {
        CancellationException cancelled = new CancellationException("cancelled");
        cancelled.initCause(new IOException("transport closed"));
        return Stream.of(
                new CancellationException(),
                new RuntimeException(new TimeoutException()),
                new RuntimeException(new InterruptedException()),
                cancelled,
                new RuntimeException(cancelled),
                new UncheckedIOException(new IOException("read cancelled", cancelled)),
                new RuntimeException(new TimeoutException().initCause(new IOException())),
                new RuntimeException(new InterruptedException().initCause(new IOException())),
                new UncheckedIOException(new InterruptedIOException()),
                new UncheckedIOException(new SocketTimeoutException()),
                new UncheckedIOException(new ClosedByInterruptException()),
                new IllegalStateException("unexpected snapshot manager error"));
    }

    @ParameterizedTest
    @MethodSource("immediateFailures")
    public void testPreloadPropagatesImmediateFailures(RuntimeException failure) throws Exception {
        PaimonMvccSnapshot original = pinFirstSnapshot(createTable(false));
        PaimonExternalTable external = mockTable(original);
        SessionVariable variables = enabledVariables();
        io.snapshotFailure = failure;
        Assertions.assertSame(failure, Assertions.assertThrows(RuntimeException.class,
                () -> preload(variables, external)));
    }

    @Test
    public void testInterruptedReadPreservesInterruptStatus() throws Exception {
        PaimonMvccSnapshot original = pinFirstSnapshot(createTable(false));
        PaimonExternalTable external = mockTable(original);
        io.snapshotFailure = new UncheckedIOException(new IOException("snapshot read failed"));
        io.interruptOnFailure = true;
        try {
            Assertions.assertSame(io.snapshotFailure, Assertions.assertThrows(UncheckedIOException.class,
                    () -> original.validateForScan(external, null)));
            Assertions.assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    private PaimonScanNode scanNode(StatementContext statement, PaimonExternalTable external, int id) {
        TupleDescriptor desc = new TupleDescriptor(new TupleId(id));
        desc.setTable(external);
        desc.setRef(Mockito.mock(TableRef.class));
        PaimonScanNode node = new PaimonScanNode(new PlanNodeId(id), desc, false,
                statement.getConnectContext().getSessionVariable());
        ConnectContext previous = ConnectContext.get();
        try {
            statement.getConnectContext().setThreadLocalInfo();
            node.setSource(new PaimonSource(desc));
            node.convertPredicate();
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
        return node;
    }

    private SessionVariable enabledVariables() {
        SessionVariable variables = new SessionVariable();
        variables.setEnablePreloadExternalMetadata(true);
        variables.setEnablePaimonSnapshotPreload(true);
        return variables;
    }

    private StatementContext preload(SessionVariable variables, PaimonExternalTable external) {
        StatementContext statement = newStatement(variables, external);
        new PreloadExternalMetadata().executePreload(statement);
        return statement;
    }

    private StatementContext newStatement(SessionVariable variables, PaimonExternalTable external) {
        ConnectContext context = new ConnectContext();
        context.setSessionVariable(variables);
        StatementContext statement = new StatementContext(context, null);
        context.setStatementContext(statement);
        TableIf internal = Mockito.mock(TableIf.class);
        Mockito.when(internal.needReadLockWhenPlan()).thenReturn(true);
        statement.getTables().put(Arrays.asList("internal", "db", "t"), internal);
        statement.registerExternalTableForPreload(external, Optional.empty(), Optional.empty());
        return statement;
    }

    private PaimonExternalTable mockTableForPlanner(PaimonMvccSnapshot original) {
        PaimonExternalTable external = mockTable(original);
        Mockito.when(external.getType()).thenReturn(TableIf.TableType.PAIMON_EXTERNAL_TABLE);
        Mockito.when(external.getBaseSchema()).thenReturn(Collections.singletonList(new Column("id", Type.INT)));
        Mockito.when(external.initSelectedPartitions(Mockito.any()))
                .thenReturn(LogicalFileScan.SelectedPartitions.NOT_PRUNED);
        return external;
    }

    private PaimonExternalTable mockTable(PaimonMvccSnapshot original) {
        Table pinned = original.getSnapshotCacheValue().getSnapshot().getTable();
        PaimonExternalTable external = Mockito.mock(PaimonExternalTable.class);
        PaimonExternalCatalog catalog = Mockito.mock(PaimonExternalCatalog.class);
        DatabaseIf db = Mockito.mock(DatabaseIf.class);
        Mockito.doReturn(catalog).when(db).getCatalog();
        Mockito.when(db.getFullName()).thenReturn("db");
        Mockito.when(catalog.getName()).thenReturn("catalog");
        Mockito.when(catalog.getUseMetaCache()).thenReturn(Optional.of(true));
        Mockito.doReturn(db).when(external).getDatabase();
        Mockito.when(external.getCatalog()).thenReturn(catalog);
        Mockito.when(external.getName()).thenReturn("t");
        Mockito.when(external.getNameWithFullQualifiers()).thenReturn("catalog.db.t");
        Mockito.when(external.getOrBuildNameMapping()).thenReturn(NameMapping.createForTest("db", "t"));
        Mockito.when(external.supportsExternalMetadataPreload()).thenReturn(true);
        Mockito.when(external.supportsLatestSnapshotPreload()).thenReturn(true);
        Mockito.when(external.loadSnapshot(Optional.empty(), Optional.empty())).thenReturn(original);
        Mockito.when(external.getPaimonTable(Mockito.any())).thenReturn(pinned);
        return external;
    }
}
