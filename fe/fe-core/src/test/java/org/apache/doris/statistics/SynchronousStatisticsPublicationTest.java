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

package org.apache.doris.statistics;

import org.apache.doris.analysis.AnalyzeDBStmt;
import org.apache.doris.analysis.AnalyzeProperties;
import org.apache.doris.analysis.AnalyzeTblStmt;
import org.apache.doris.analysis.DropStatsStmt;
import org.apache.doris.analysis.SqlParser;
import org.apache.doris.analysis.SqlScanner;
import org.apache.doris.analysis.TableName;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.Status;
import org.apache.doris.common.util.SqlParserUtils;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.TableStatsDeletionLog;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.statistics.util.StatisticsUtil;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.ImmutableList;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.io.StringReader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;

class SynchronousStatisticsPublicationTest {
    private static final long TABLE_ID = 101;
    private static final long DB_ID = 7;
    private static final long INDEX_ID = 42;
    private static final Set<String> COLUMNS = Collections.singleton("c1");
    private static final int TIMEOUT_SECONDS = 10;

    @AfterEach
    void clearContext() {
        ConnectContext.remove();
    }

    @Test
    void databaseSyncStatementIsAccepted() throws Exception {
        AnalyzeDBStmt stmt = (AnalyzeDBStmt) SqlParserUtils.getFirstStmt(new SqlParser(new SqlScanner(
                new StringReader("ANALYZE DATABASE internal.db WITH SYNC"))));
        stmt.getAnalyzeProperties().check();
        Assertions.assertTrue(stmt.isSync());
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void singleTableConflictIsCheckedAndRetryCanPublish(boolean external, boolean duringBatch) throws Exception {
        Fixture fixture = new Fixture(external);
        fixture.dropBeforePublication(duringBatch);

        DdlException failure = Assertions.assertThrows(DdlException.class,
                () -> fixture.manager.buildAndAssignJob(fixture.statement(fixture.tables.get(0))));

        Assertions.assertInstanceOf(AnalysisManager.StatisticsPublicationConflictException.class, failure.getCause());
        Assertions.assertTrue(failure.getMessage().contains("Statistics were dropped"));
        Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
        Assertions.assertEquals(2, fixture.deletes.size());

        fixture.beforeFinal = () -> { };
        fixture.taskAction = task -> task.job.taskDoneWithoutData(task);
        fixture.manager.buildAndAssignJob(fixture.statement(fixture.tables.get(0)));
        Assertions.assertEquals(Collections.singleton(Pair.of("t1", "c1")),
                fixture.manager.findTableStatsStatus(TABLE_ID).analyzeColumns());
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void databaseAnalyzeContinuesAfterTablePublicationConflict(boolean external, boolean duringBatch) throws Exception {
        Fixture fixture = new Fixture(external);
        fixture.dropBeforePublication(duringBatch);

        fixture.manager.buildAnalysisInfosForDB(fixture.database, fixture.properties);

        Assertions.assertEquals(ImmutableList.of(TABLE_ID, TABLE_ID + 1), fixture.visited);
        Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
        Assertions.assertEquals(Collections.singleton(Pair.of("t2", "c1")),
                fixture.manager.findTableStatsStatus(TABLE_ID + 1).analyzeColumns());
        Assertions.assertEquals(2, fixture.deletes.size());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void unrelatedTaskFailureStillAbortsDatabaseAnalyze(boolean alsoPublicationConflict) throws Exception {
        Fixture fixture = new Fixture(false);
        fixture.tasksPerTable = 2;
        fixture.taskAction = task -> {
            if (alsoPublicationConflict && task.info.taskId == 1) {
                fixture.manager.dropStats(fixture.drop);
                try (AnalysisJob.BatchPublication publication = new AnalysisJob.BatchPublication()) {
                    task.job.flushBuffer(publication);
                }
            }
            throw new IllegalStateException("injected task failure");
        };

        RuntimeException failure = Assertions.assertThrows(RuntimeException.class,
                () -> fixture.manager.buildAnalysisInfosForDB(fixture.database, fixture.properties));

        Assertions.assertTrue(failure.getMessage().contains("injected task failure"));
        Assertions.assertFalse(failure instanceof AnalysisManager.StatisticsPublicationConflictException);
        Assertions.assertEquals(Collections.singletonList(TABLE_ID), fixture.visited);
        Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
    }

    enum AbortReason {
        CANCEL, TIMEOUT, INTERRUPT
    }

    @ParameterizedTest
    @EnumSource(AbortReason.class)
    void cancellationAndTimeoutWinOverPublicationConflict(AbortReason reason) throws Exception {
        Fixture fixture = new Fixture(false);
        fixture.tasksPerTable = 2;
        CountDownLatch dropFinished = new CountDownLatch(1);
        CountDownLatch releaseTask = new CountDownLatch(1);
        CountDownLatch taskFinished = new CountDownLatch(1);
        AtomicInteger executions = new AtomicInteger();
        fixture.taskAction = task -> {
            executions.incrementAndGet();
            fixture.manager.dropStats(fixture.drop);
            dropFinished.countDown();
            try {
                Assertions.assertTrue(releaseTask.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                // Report a real conflict even if cancellation has already stopped batch writes.
                task.job.statisticsPublication.checkCurrent();
            } finally {
                taskFinished.countDown();
            }
        };
        StmtExecutor stmtExecutor = new StmtExecutor(fixture.context,
                new AnalyzeDBStmt("internal", "db", fixture.properties));
        FutureTask<Void> execution = fixture.abortedAnalyze(reason);
        Thread requester = new Thread(execution, "sync-statistics-publication-test");
        requester.setDaemon(true);
        requester.start();
        try {
            Assertions.assertTrue(dropFinished.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            if (reason == AbortReason.INTERRUPT) {
                requester.interrupt();
                execution.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } else {
                stmtExecutor.cancel(reason == AbortReason.TIMEOUT ? Status.TIMEOUT : Status.CANCELLED);
            }
            releaseTask.countDown();
            execution.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Assertions.assertTrue(taskFinished.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            Assertions.assertEquals(Collections.singletonList(TABLE_ID), fixture.visited);
            Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
            Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID + 1));
            Assertions.assertTrue(fixture.tasks.stream().allMatch(task -> task.killed));
            Assertions.assertEquals(1, executions.get());
        } finally {
            releaseTask.countDown();
            execution.cancel(true);
        }
    }

    @ParameterizedTest
    @EnumSource(value = AbortReason.class, names = {"CANCEL", "TIMEOUT"})
    void abortDuringBatchLockWaitDoesNotWaitForUnlock(AbortReason reason) throws Exception {
        Fixture fixture = new Fixture(false);
        fixture.context.setExecutor(new StmtExecutor(fixture.context,
                new AnalyzeDBStmt("internal", "db", fixture.properties)));
        ReentrantLock lock = (ReentrantLock) fixture.manager.getStatisticsPublishLock(TABLE_ID);
        FutureTask<Void> execution = fixture.abortedAnalyze(reason);
        Thread requester = new Thread(execution, "sync-analyze-waiting-for-batch");
        requester.setDaemon(true);
        lock.lock();
        try {
            requester.start();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
            while (!lock.hasQueuedThreads() && System.nanoTime() < deadline) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
            }
            Assertions.assertTrue(lock.hasQueuedThreads());
            Assertions.assertFalse(lock.hasQueuedThread(requester));
            fixture.context.cancelQuery(reason == AbortReason.TIMEOUT ? Status.TIMEOUT : Status.CANCELLED);
            execution.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Assertions.assertFalse(lock.hasQueuedThreads());
            Assertions.assertEquals(Collections.singletonList(TABLE_ID), fixture.visited);
            Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
        } finally {
            lock.unlock();
            execution.cancel(true);
        }
    }

    @ParameterizedTest
    @CsvSource({"CANCEL, false", "TIMEOUT, false", "INTERRUPT, false",
            "CANCEL, true", "TIMEOUT, true", "INTERRUPT, true"})
    void abortDuringFinalPublishLockWaitStopsDatabaseAnalyze(AbortReason reason, boolean drop) throws Exception {
        Fixture fixture = new Fixture(false);
        fixture.context.setExecutor(new StmtExecutor(fixture.context,
                new AnalyzeDBStmt("internal", "db", fixture.properties)));
        ReentrantLock lock = (ReentrantLock) fixture.manager.getStatisticsPublishLock(TABLE_ID);
        CountDownLatch batchDone = new CountDownLatch(1);
        CountDownLatch finishWorker = new CountDownLatch(1);
        fixture.taskAction = task -> {
            task.job.taskDoneWithoutData(task);
            if (task.info.tblId == TABLE_ID) {
                batchDone.countDown();
                Assertions.assertTrue(finishWorker.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            }
        };
        FutureTask<Void> execution = fixture.abortedAnalyze(reason);
        Thread requester = new Thread(execution, "sync-analyze-waiting-for-publication");
        requester.setDaemon(true);
        requester.start();
        Runnable abortWhileQueued = () -> {
            Assertions.assertTrue(lock.isHeldByCurrentThread());
            finishWorker.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
            while (!lock.hasQueuedThread(requester) && System.nanoTime() < deadline) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
            }
            Assertions.assertTrue(lock.hasQueuedThread(requester));
            if (reason == AbortReason.INTERRUPT) {
                requester.interrupt();
            } else {
                fixture.context.cancelQuery(reason == AbortReason.TIMEOUT ? Status.TIMEOUT : Status.CANCELLED);
            }
        };
        try {
            Assertions.assertTrue(batchDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            if (drop) {
                fixture.firstDelete = abortWhileQueued;
                fixture.manager.dropStats(fixture.drop);
                Assertions.assertEquals(2, fixture.deletes.size());
            } else {
                lock.lock();
                try {
                    abortWhileQueued.run();
                    // Cancellation must not wait for the other publisher to release the lock.
                    execution.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                } finally {
                    lock.unlock();
                }
            }
            execution.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Assertions.assertEquals(Collections.singletonList(TABLE_ID), fixture.visited);
            Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
            Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID + 1));
        } finally {
            finishWorker.countDown();
            execution.cancel(true);
        }
    }

    @Test
    void cancelAfterFirstPublicationStopsNextTableAndAllowsRetryOnSameConnection() throws Exception {
        Fixture fixture = new Fixture(false);
        fixture.context.setExecutor(new StmtExecutor(fixture.context,
                new AnalyzeDBStmt("internal", "db", fixture.properties)));
        fixture.afterPublication = () -> fixture.context.cancelQuery(Status.CANCELLED);

        RuntimeException failure = Assertions.assertThrows(RuntimeException.class,
                () -> fixture.manager.buildAnalysisInfosForDB(fixture.database, fixture.properties));
        Assertions.assertEquals("User Cancelled or Timeout.", failure.getMessage());
        Assertions.assertEquals(Collections.singletonList(TABLE_ID), fixture.visited);
        Assertions.assertNotNull(fixture.manager.findTableStatsStatus(TABLE_ID));
        Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID + 1));

        fixture.afterPublication = () -> { };
        fixture.manager.buildAndAssignJob(fixture.statement(fixture.tables.get(1)));
        Assertions.assertNotNull(fixture.manager.findTableStatsStatus(TABLE_ID + 1));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void hmsUsesPartitionSettingCapturedAtJobCreation(boolean enabled) throws Exception {
        Fixture fixture = new Fixture(true);
        fixture.enablePartition = enabled;
        HMSExternalTable table = (HMSExternalTable) fixture.tables.get(0);
        Mockito.when(table.isPartitionedTable()).thenReturn(true);
        Mockito.when(table.getPartitionColumns()).thenReturn(Collections.singletonList(new Column("c1", Type.INT)));
        Mockito.when(table.getPartitionNames()).thenReturn(Collections.singleton("c1=10"));
        List<String> paths = new ArrayList<>();
        fixture.hmsTask = new HMSAnalysisTask() {
            @Override
            public void doExecute() throws Exception {
                fixture.enablePartition = !enabled;
                super.doExecute();
            }

            @Override
            protected void doPartitionTable() {
                paths.add("partition");
                job.taskDoneWithoutData(this);
            }

            @Override
            protected void runQuery(String sql) {
                paths.add(sql.contains(" FROM ") ? "table" : "metadata");
                job.taskDoneWithoutData(this);
            }
        };

        fixture.manager.buildAndAssignJob(fixture.statement(table));
        Assertions.assertEquals(Collections.singletonList(enabled ? "partition" : "metadata"), paths);
    }

    @Test
    void committedDropStillLogsDeletionWhenHmsCannotListPartitions() throws Exception {
        Fixture fixture = new Fixture(true);
        HMSExternalTable table = (HMSExternalTable) fixture.tables.get(0);
        Mockito.when(table.isPartitionedTable()).thenReturn(true);
        fixture.manager.buildAndAssignJob(fixture.statement(table));
        TableStatsMeta previous = fixture.manager.findTableStatsStatus(TABLE_ID);
        Assertions.assertFalse(previous.analyzeColumns().isEmpty());
        AnalysisManager.StatisticsPublication baseline = fixture.manager.captureStatisticsPublication(TABLE_ID);
        Mockito.when(table.getPartitionNames()).thenThrow(new IllegalStateException("HMS unavailable"));

        fixture.manager.dropStats(fixture.drop);

        Assertions.assertEquals(2, fixture.deletes.size());
        Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
        Assertions.assertTrue(previous.analyzeColumns().isEmpty());
        Mockito.verify(Env.getCurrentEnv().getEditLog()).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));
        Assertions.assertThrows(AnalysisManager.StatisticsPublicationConflictException.class, baseline::checkCurrent);
    }

    @ParameterizedTest
    @ValueSource(longs = {0, -1})
    void invalidHmsStatisticsFallBackToOneTableScan(long rowCount) throws Exception {
        HMSAnalysisTask task = hmsPartitionTask(rowCount);
        List<String> queries = new ArrayList<>();
        try (MockedConstruction<StmtExecutor> ignored = mockHmsQueries(queries, rowCount, null)) {
            task.doExecute();
        }
        Assertions.assertEquals(2, queries.size());
        Assertions.assertFalse(queries.get(0).contains(" FROM "));
        Assertions.assertTrue(queries.get(1).contains(" FROM `hive`.`db`.`t1`"));
        Mockito.verify(task.job).appendColumnStats(Mockito.same(task),
                Mockito.argThat(data -> data.count == 10 && data.ndv == 1), Mockito.eq(false));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void hmsQueryOrPublicationFailureDoesNotStartAnotherScan(boolean queryFailure) throws Exception {
        HMSAnalysisTask task = hmsPartitionTask(10);
        RuntimeException error = new IllegalStateException("injected failure");
        if (!queryFailure) {
            Mockito.doThrow(error).when(task.job)
                    .appendColumnStats(Mockito.same(task), Mockito.any(), Mockito.eq(false));
        }
        List<String> queries = new ArrayList<>();
        try (MockedConstruction<StmtExecutor> ignored = mockHmsQueries(queries, 10, queryFailure ? error : null)) {
            Assertions.assertSame(error, Assertions.assertThrows(IllegalStateException.class, task::doExecute));
        }
        Assertions.assertEquals(1, queries.size());
        Assertions.assertFalse(queries.get(0).contains(" FROM "));
    }

    private HMSAnalysisTask hmsPartitionTask(long rowCount) throws Exception {
        Fixture fixture = new Fixture(true);
        HMSExternalTable table = (HMSExternalTable) fixture.tables.get(0);
        Column column = new Column("c1", Type.INT);
        Mockito.when(table.getPartitionColumns()).thenReturn(Collections.singletonList(column));
        Mockito.when(table.getPartitionNames()).thenReturn(Collections.singleton("c1=10"));
        Mockito.when(table.getRowCount()).thenReturn(rowCount);
        Mockito.when(table.fetchRowCount()).thenReturn(rowCount);
        HMSAnalysisTask task = new HMSAnalysisTask();
        task.setTable(table);
        task.tbl = table;
        task.col = column;
        task.db = fixture.database;
        task.catalog = fixture.catalog;
        task.job = Mockito.mock(AnalysisJob.class);
        task.info = new AnalysisInfoBuilder().setColName("c1").setUsingSqlForExternalTable(false).build();
        return task;
    }

    private MockedConstruction<StmtExecutor> mockHmsQueries(List<String> queries, long rowCount,
            RuntimeException error) {
        return Mockito.mockConstruction(StmtExecutor.class, (executor, context) -> {
            String sql = (String) context.arguments().get(1);
            queries.add(sql);
            if (error != null) {
                Mockito.when(executor.executeInternalQuery()).thenThrow(error);
                return;
            }
            long count = sql.contains(" FROM ") ? 10 : rowCount;
            ResultRow row = new ResultRow(Arrays.asList("101--1-c1", "9", "7", "101", "-1", "c1", null,
                    Long.toString(count), "1", "0", "10", "10", Long.toString(4 * count), "2026-12-14 00:00:00"));
            Mockito.when(executor.executeInternalQuery()).thenReturn(Collections.singletonList(row));
            Mockito.when(executor.getContext()).thenReturn((ConnectContext) context.arguments().get(0));
        });
    }

    @Test
    void hmsPublicationConflictDoesNotFallBackToScanningTheTable() throws Exception {
        Fixture fixture = new Fixture(true);
        HMSExternalTable table = (HMSExternalTable) fixture.tables.get(0);
        Mockito.when(table.getPartitionColumns()).thenReturn(Collections.singletonList(new Column("c1", Type.INT)));
        Mockito.when(table.getPartitionNames()).thenReturn(Collections.singleton("c1=10"));
        List<String> queries = new ArrayList<>();
        fixture.hmsTask = new HMSAnalysisTask() {
            @Override
            protected void runQuery(String sql) {
                queries.add(sql);
                Assertions.assertDoesNotThrow(() -> fixture.manager.dropStats(fixture.drop));
                job.appendColumnStats(this, new ColStatsData(), false);
            }
        };
        fixture.manager.buildAnalysisInfosForDB(fixture.database, fixture.properties);

        Assertions.assertEquals(1, queries.size());
        Assertions.assertFalse(queries.get(0).contains(" FROM "));
        Assertions.assertEquals(2, fixture.deletes.size());
        Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
        Assertions.assertNotNull(fixture.manager.findTableStatsStatus(TABLE_ID + 1));
    }

    @Test
    void hmsMissingMetadataStillFallsBackToSql() throws Exception {
        Fixture fixture = new Fixture(true);
        HMSExternalTable table = (HMSExternalTable) fixture.tables.get(0);
        List<String> queries = new ArrayList<>();
        fixture.hmsTask = new HMSAnalysisTask() {
            @Override
            protected void runQuery(String sql) {
                queries.add(sql);
                job.taskDoneWithoutData(this);
            }
        };
        fixture.manager.buildAndAssignJob(fixture.statement(table));
        Assertions.assertEquals(1, queries.size());
        Assertions.assertTrue(queries.get(0).contains(" FROM `hive`.`db`.`t1`"));
        Assertions.assertNotNull(fixture.manager.findTableStatsStatus(TABLE_ID));
    }

    private interface TaskAction {
        void run(BaseAnalysisTask task) throws Exception;
    }

    @SuppressWarnings("unchecked")
    private static class Fixture {
        private final DatabaseIf<TableIf> database = Mockito.mock(DatabaseIf.class);
        private final CatalogIf<DatabaseIf<TableIf>> catalog = Mockito.mock(CatalogIf.class);
        private final DropStatsStmt drop = Mockito.mock(DropStatsStmt.class);
        private final List<TableIf> tables = new ArrayList<>();
        private final List<BaseAnalysisTask> tasks = new ArrayList<>();
        private final List<Long> visited = new ArrayList<>();
        private final List<String> deletes = new ArrayList<>();
        private final AnalyzeProperties properties = new AnalyzeProperties(new HashMap<>(Collections.singletonMap(
                AnalyzeProperties.PROPERTY_SYNC, "true")));
        private final ConnectContext context = new ConnectContext();
        private Runnable beforeFinal = () -> { };
        private Runnable afterPublication = () -> { };
        private TaskAction taskAction = task -> task.job.taskDoneWithoutData(task);
        private int tasksPerTable = 1;
        private Runnable firstDelete = () -> { };
        private HMSAnalysisTask hmsTask;
        private boolean enablePartition;
        private final AnalysisManager manager = new AnalysisManager() {
            @Override
            public AnalysisInfo buildAnalysisJobInfo(AnalyzeTblStmt stmt) {
                visited.add(stmt.getTable().getId());
                return super.buildAnalysisJobInfo(stmt);
            }

            @Override
            public void updateTableStats(AnalysisInfo jobInfo) {
                super.updateTableStats(jobInfo);
                afterPublication.run();
            }

            @Override
            public void createTaskForEachColumns(AnalysisInfo info, Map<Long, BaseAnalysisTask> analysisTasks,
                    boolean isSync) {
                for (int i = 1; i <= tasksPerTable; i++) {
                    BaseAnalysisTask task = new BaseAnalysisTask() {
                        @Override
                        public void doExecute() throws Exception {
                            taskAction.run(this);
                            beforeFinal.run();
                        }

                        @Override
                        protected void doSample() {
                        }

                        @Override
                        protected void deleteNotExistPartitionStats(AnalysisInfo jobInfo) {
                        }
                    };
                    if (hmsTask != null && info.tblId == TABLE_ID) {
                        hmsTask.setTable((HMSExternalTable) tables.get(0));
                        hmsTask.col = new Column("c1", Type.INT);
                        task = hmsTask;
                    }
                    task.info = new AnalysisInfoBuilder(info).setColName("c" + i).setTaskId(i).build();
                    task.tbl = tables.get((int) (info.tblId - TABLE_ID));
                    task.catalog = catalog;
                    task.db = database;
                    tasks.add(task);
                    analysisTasks.put((long) i, task);
                }
            }
        };

        Fixture(boolean external) throws Exception {
            properties.getProperties().put(AnalyzeProperties.PROPERTY_ANALYSIS_TYPE, "FUNDAMENTALS");
            Mockito.when(database.getCatalog()).thenReturn(catalog);
            Mockito.when(database.getId()).thenReturn(DB_ID);
            Mockito.when(database.getFullName()).thenReturn("db");
            Mockito.when(catalog.getName()).thenReturn(external ? "hive" : "internal");
            Mockito.when(catalog.getId()).thenReturn(external ? 9L : 0L);
            Column column = new Column("c1", Type.INT);
            for (int i = 0; i < 2; i++) {
                TableIf table = external ? Mockito.mock(HMSExternalTable.class) : Mockito.mock(OlapTable.class);
                String name = "t" + (i + 1);
                Mockito.when(table.getId()).thenReturn(TABLE_ID + i);
                Mockito.when(table.getName()).thenReturn(name);
                Mockito.when(table.getDatabase()).thenReturn(database);
                Mockito.when(table.getRowCount()).thenReturn(10L);
                Mockito.when(table.getSchemaAllIndexes(false)).thenReturn(Collections.singleton(column));
                Mockito.when(table.getColumnIndexPairs(COLUMNS)).thenReturn(Collections.singleton(Pair.of(name, "c1")));
                if (table instanceof OlapTable) {
                    OlapTable olap = (OlapTable) table;
                    MaterializedIndexMeta index = Mockito.mock(MaterializedIndexMeta.class);
                    Mockito.when(olap.getBaseIndexId()).thenReturn(INDEX_ID);
                    Mockito.when(olap.getIndexIdByName(name)).thenReturn(INDEX_ID);
                    Mockito.when(olap.getIndexNameById(INDEX_ID)).thenReturn(name);
                    Mockito.when(olap.getIndexMetaByIndexId(INDEX_ID)).thenReturn(index);
                    Mockito.when(index.getColumnByName("c1")).thenReturn(column);
                }
                tables.add(table);
            }
            Mockito.when(database.getTables()).thenReturn(tables);
            Mockito.when(drop.getCatalogIdId()).thenReturn(external ? 9L : 0L);
            Mockito.when(drop.getDbId()).thenReturn(DB_ID);
            Mockito.when(drop.getTblId()).thenReturn(TABLE_ID);
            Mockito.when(drop.getColumnNames()).thenReturn(null);
            Env env = Mockito.mock(Env.class);
            CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
            AtomicLong jobIds = new AtomicLong();
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(catalogMgr.getCatalogOrAnalysisException(Mockito.anyString())).thenReturn(catalog);
            Mockito.when(env.getAnalysisManager()).thenReturn(manager);
            EditLog editLog = Mockito.mock(EditLog.class);
            Mockito.when(env.getEditLog()).thenReturn(editLog);
            Mockito.when(env.getNextId()).thenAnswer(invocation -> jobIds.incrementAndGet());
            StatisticsCache cache = new StatisticsCache() {
                @Override
                boolean invalidateFollowerStats(InvalidateStatsTarget target) {
                    return false;
                }
            };
            Mockito.when(env.getStatisticsCache()).thenReturn(cache);
            new MockUp<Env>() {
                @Mock
                public Env getCurrentEnv() {
                    return env;
                }
            };
            new MockUp<StatisticsUtil>() {
                @Mock
                public AutoCloseConnectContext buildConnectContext(boolean useFileCache) {
                    ConnectContext ctx = new ConnectContext();
                    ctx.setQueryId(new TUniqueId(1, 2));
                    return new AutoCloseConnectContext(ctx);
                }

                @Mock
                public TableIf findTable(long catalogId, long dbId, long tableId) {
                    return tables.get((int) (tableId - TABLE_ID));
                }

                @Mock
                protected SessionVariable findConfigFromGlobalSessionVar(String name) {
                    SessionVariable variables = new SessionVariable();
                    variables.enablePartitionAnalyze = enablePartition;
                    return variables;
                }

                @Mock
                public QueryState execUpdate(String sql) {
                    deletes.add(sql);
                    if (deletes.size() == 1) {
                        firstDelete.run();
                    }
                    return new QueryState();
                }
            };
            new MockUp<AnalyzeTblStmt>() {
                @Mock
                public void check() {
                    // Catalog metadata and privileges are fixture inputs; run the real job and database loop.
                }

                @Mock
                public Set<String> getColumnNames() {
                    return COLUMNS;
                }
            };
            context.getSessionVariable().parallelSyncAnalyzeTaskNum = 1;
            context.setThreadLocalInfo();
        }

        private FutureTask<Void> abortedAnalyze(AbortReason reason) {
            return new FutureTask<>(() -> {
                context.setThreadLocalInfo();
                try {
                    RuntimeException failure = Assertions.assertThrows(RuntimeException.class,
                            () -> manager.buildAnalysisInfosForDB(database, properties));
                    if (reason == AbortReason.INTERRUPT) {
                        Assertions.assertInstanceOf(InterruptedException.class, failure.getCause());
                        Assertions.assertTrue(Thread.currentThread().isInterrupted());
                    } else {
                        Assertions.assertEquals("User Cancelled or Timeout.", failure.getMessage());
                    }
                } finally {
                    Thread.interrupted();
                    ConnectContext.remove();
                }
                return null;
            });
        }

        private AnalyzeTblStmt statement(TableIf table) throws Exception {
            return new AnalyzeTblStmt(properties, new TableName(catalog.getName(), "db", table.getName()),
                    null, DB_ID, table);
        }

        private void dropBeforePublication(boolean duringBatch) {
            if (duringBatch) {
                taskAction = task -> {
                    if (task.info.tblId == TABLE_ID) {
                        manager.dropStats(drop);
                    }
                    try (AnalysisJob.BatchPublication publication = new AnalysisJob.BatchPublication()) {
                        task.job.flushBuffer(publication);
                    }
                };
            } else {
                beforeFinal = () -> {
                    if (visited.get(visited.size() - 1) == TABLE_ID) {
                        Assertions.assertDoesNotThrow(() -> manager.dropStats(drop));
                    }
                };
            }
        }
    }
}
