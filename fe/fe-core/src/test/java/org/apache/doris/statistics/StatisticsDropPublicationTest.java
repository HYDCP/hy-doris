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

import org.apache.doris.analysis.AnalyzeTblStmt;
import org.apache.doris.analysis.DropStatsStmt;
import org.apache.doris.analysis.PartitionNames;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.Status;
import org.apache.doris.common.util.PropertyAnalyzer.AutoAnalyzeMode;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.TableStatsDeletionLog;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.statistics.AnalysisInfo.AnalysisMethod;
import org.apache.doris.statistics.AnalysisInfo.AnalysisType;
import org.apache.doris.statistics.util.StatisticsUtil;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import mockit.Mock;
import mockit.MockUp;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;

class StatisticsDropPublicationTest {
    private static final long TABLE_ID = 27;
    private static final long INDEX_ID = 28;
    private static final String INDEX_NAME = "index";
    private static final Set<String> DROP_COLUMNS = Collections.singleton("c1");
    private static final Set<String> ANALYZE_COLUMN_NAMES = ImmutableSet.of("c1", "c2");
    private static final Set<Pair<String, String>> ANALYZE_COLUMNS = ImmutableSet.of(
            Pair.of(INDEX_NAME, "c1"), Pair.of(INDEX_NAME, "c2"));
    private static final Set<Pair<String, String>> RETAINED_COLUMNS = Collections.singleton(Pair.of(INDEX_NAME, "c2"));
    private static final int CONCURRENCY_TIMEOUT_SECONDS = 10;

    @Test
    void partialDropInvalidatesAcrossFrontendsAndRetryWorksWithoutMetadata() throws Exception {
        Fixture fixture = new Fixture(false);
        fixture.failOnDelete = 2;
        DdlException failure = Assertions.assertThrows(DdlException.class,
                () -> fixture.manager.dropStats(fixture.drop));
        Assertions.assertSame(fixture.deleteError, failure.getCause());
        Assertions.assertEquals(2, fixture.deletes);
        Assertions.assertEquals(1, fixture.localInvalidations);
        Assertions.assertEquals(1, fixture.followerInvalidations);
        fixture.assertWholeTableDeleteSql(0);

        fixture.manager.dropStats(fixture.drop);
        Assertions.assertEquals(4, fixture.deletes);
        Assertions.assertEquals(2, fixture.localInvalidations);
        Assertions.assertEquals(2, fixture.followerInvalidations);
        fixture.assertWholeTableDeleteSql(2);
    }

    @Test
    void wholeTableDropRemovesExistingMetadata() throws Exception {
        Fixture fixture = new Fixture(true);
        TableStatsMeta metadata = fixture.populateStatistics();

        fixture.manager.dropStats(fixture.drop);

        Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
        Assertions.assertTrue(metadata.analyzeColumns().isEmpty());
        Assertions.assertEquals(1, fixture.localInvalidations);
        Assertions.assertEquals(1, fixture.followerInvalidations);
        fixture.assertWholeTableDeleteSql(0);
        Mockito.verify(fixture.editLog).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));
        Assertions.assertEquals(Collections.singletonList(ANALYZE_COLUMNS), fixture.journaledColumns);
    }

    @Test
    void partialWholeTableDropClearsExistingColumnsAndRetryRemovesMetadata() throws Exception {
        Fixture fixture = new Fixture(true);
        TableStatsMeta metadata = fixture.populateStatistics();
        fixture.failOnDelete = 2;
        AnalysisManager.StatisticsPublication publication = fixture.manager.captureStatisticsPublication(TABLE_ID);

        DdlException failure = Assertions.assertThrows(DdlException.class,
                () -> fixture.manager.dropStats(fixture.drop));

        Assertions.assertSame(fixture.deleteError, failure.getCause());
        Assertions.assertSame(metadata, fixture.manager.findTableStatsStatus(TABLE_ID));
        Assertions.assertTrue(metadata.analyzeColumns().isEmpty());
        Assertions.assertEquals(17, metadata.updatedRows.get());
        Assertions.assertEquals(1, fixture.localInvalidations);
        Assertions.assertEquals(1, fixture.followerInvalidations);
        Assertions.assertThrows(IllegalStateException.class, publication::checkCurrent);
        fixture.assertWholeTableDeleteSql(0);
        Mockito.verify(fixture.editLog, Mockito.never()).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));

        fixture.manager.dropStats(fixture.drop);

        Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
        Assertions.assertEquals(2, fixture.localInvalidations);
        Assertions.assertEquals(2, fixture.followerInvalidations);
        fixture.assertWholeTableDeleteSql(2);
        Mockito.verify(fixture.editLog).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void backgroundCleanupKeepsUpdateCounters(boolean failPartitionDelete) throws Exception {
        Fixture fixture = new Fixture(true);
        TableStatsMeta metadata = fixture.populateStatistics();
        fixture.failOnDelete = failPartitionDelete ? 2 : 0;
        AnalysisManager.StatisticsPublication publication = fixture.manager.captureStatisticsPublication(TABLE_ID);

        fixture.manager.new DropStatsTask(0, 0, TABLE_ID, metadata, null, true).run();
        await(fixture.followerInvalidated);

        Assertions.assertSame(metadata, fixture.manager.findTableStatsStatus(TABLE_ID));
        Assertions.assertTrue(metadata.analyzeColumns().isEmpty());
        Assertions.assertEquals(17, metadata.updatedRows.get());
        Assertions.assertEquals(1, fixture.localInvalidations);
        Assertions.assertEquals(1, fixture.followerInvalidations);
        Assertions.assertThrows(IllegalStateException.class, publication::checkCurrent);
        fixture.assertWholeTableDeleteSql(0);
        Mockito.verify(fixture.editLog, Mockito.never()).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));
        Assertions.assertEquals(ImmutableList.of(ANALYZE_COLUMNS, Collections.emptySet()), fixture.journaledColumns);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void partitionOnlyDropReportsWhetherItsDeleteSucceeded(boolean failDelete) {
        Fixture fixture = new Fixture(true);
        fixture.failOnDelete = failDelete ? 1 : 0;

        StatisticsRepository.DropStatisticsResult result = StatisticsRepository.dropStatistics(
                0, 0, TABLE_ID, null, Collections.singleton("p1"));

        Assertions.assertEquals(!failDelete, result.anyDeleteSucceeded());
        if (failDelete) {
            Assertions.assertSame(fixture.deleteError, result.failure().getCause());
        } else {
            Assertions.assertNull(result.failure());
        }
        Assertions.assertEquals(Collections.singletonList(fixture.partitionDeleteSql() + " AND part_name IN ('p1')"),
                fixture.deleteSqls);
    }

    @Test
    void catalogFailureAfterPartialDeleteKeepsOriginalErrorAndJournalsRemainingColumns() throws Exception {
        Fixture fixture = new Fixture(true);
        TableStatsMeta metadata = fixture.populateStatistics();
        Mockito.when(fixture.drop.getColumnNames()).thenReturn(DROP_COLUMNS);
        Mockito.when(fixture.table.getPartitionNames()).thenThrow(new IllegalStateException("catalog unavailable"));
        fixture.failOnDelete = 2;

        DdlException error = Assertions.assertThrows(DdlException.class, () -> fixture.manager.dropStats(fixture.drop));

        Assertions.assertSame(fixture.deleteError, error.getCause());
        Assertions.assertEquals(1, fixture.cacheScans);
        Assertions.assertEquals(17, metadata.updatedRows.get());
        fixture.assertColumnDropKeptOtherMetadata();
    }

    @Test
    void partitionDropWithoutCatalogPreservesTableAndUnrelatedColumnBaselines() throws Exception {
        Fixture fixture = new Fixture(true);
        TableStatsMeta metadata = fixture.populateStatistics();
        ColStatsMeta first = metadata.findColumnStatsMeta(INDEX_NAME, "c1");
        ColStatsMeta second = metadata.findColumnStatsMeta(INDEX_NAME, "c2");
        first.partitionUpdateRows.put(1L, 11L);
        second.partitionUpdateRows.put(1L, 12L);
        Mockito.when(fixture.drop.getColumnNames()).thenReturn(DROP_COLUMNS);
        Mockito.when(fixture.drop.getPartitionNames())
                .thenReturn(new PartitionNames(false, Collections.singletonList("p1")));
        Mockito.when(fixture.table.isPartitionedTable()).thenThrow(new IllegalStateException("catalog unavailable"));

        fixture.manager.dropStats(fixture.drop);

        Assertions.assertEquals(1, fixture.deletes);
        Assertions.assertTrue(first.partitionUpdateRows.isEmpty());
        Assertions.assertEquals(Collections.singletonMap(1L, 12L), second.partitionUpdateRows);
        Assertions.assertEquals(ImmutableList.of(ANALYZE_COLUMNS, ANALYZE_COLUMNS), fixture.journaledColumns);
        Assertions.assertEquals(17, metadata.updatedRows.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void autoAnalyzeRefreshesPartitionInvalidatedDuringCounterRead(boolean catalogFailure) throws Exception {
        Fixture fixture = new Fixture(true);
        TableStatsMeta metadata = fixture.populateStatistics();
        ColStatsMeta column = metadata.findColumnStatsMeta(INDEX_NAME, "c1");
        column.fullPartitionSnapshot = true;
        column.rowCount = 10;
        column.updatedRows = metadata.updatedRows.get();
        Mockito.when(fixture.table.autoAnalyzeEnabled()).thenReturn(true);
        Mockito.when(fixture.table.getRowCount()).thenReturn(10L);
        Partition part = Mockito.mock(Partition.class);
        Mockito.when(part.getId()).thenReturn(1L);
        Mockito.when(fixture.table.getPartition("p1")).thenReturn(part);
        Mockito.when(fixture.table.getPartitions()).thenReturn(Collections.singletonList(part));
        Mockito.when(fixture.drop.getColumnNames()).thenReturn(DROP_COLUMNS);
        Mockito.when(fixture.drop.getPartitionNames())
                .thenReturn(new PartitionNames(false, Collections.singletonList("p1")));
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        column.partitionUpdateRows = new ConcurrentHashMap<Long, Long>() {
            @Override
            public boolean containsKey(Object key) {
                return super.get(key) != null;
            }

            @Override
            public Long get(Object key) {
                reading.countDown();
                await(resume);
                return super.get(key);
            }
        };
        column.partitionUpdateRows.put(1L, 0L);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Boolean> refresh = executor.submit(() -> StatisticsUtil.needAnalyzeColumn(
                    fixture.table, Pair.of(INDEX_NAME, "c1"), AutoAnalyzeMode.FULL, true));
            await(reading);
            if (catalogFailure) {
                Mockito.when(fixture.table.isPartitionedTable()).thenThrow(new IllegalStateException("catalog down"));
            }
            fixture.manager.dropStats(fixture.drop);
            resume.countDown();
            Assertions.assertTrue(refresh.get(CONCURRENCY_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        } finally {
            resume.countDown();
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cacheFailureIsReportedWithoutScanningTheCacheOrLosingTheDelete(boolean partial) throws Exception {
        Fixture fixture = new Fixture(true);
        TableStatsMeta stats = fixture.populateStatistics();
        AnalysisManager.StatisticsPublication baseline = fixture.manager.captureStatisticsPublication(TABLE_ID);
        IllegalStateException error = new IllegalStateException("cache failure");
        fixture.cacheError = error;
        fixture.failOnDelete = partial ? 2 : 0;

        DdlException failure = Assertions.assertThrows(DdlException.class,
                () -> fixture.manager.dropStats(fixture.drop));

        Assertions.assertEquals(0, fixture.cacheScans);
        Assertions.assertEquals(1, fixture.followerInvalidations);
        Assertions.assertThrows(AnalysisManager.StatisticsPublicationConflictException.class, baseline::checkCurrent);
        if (partial) {
            Assertions.assertSame(fixture.deleteError, failure.getCause());
            Assertions.assertArrayEquals(new Throwable[] {error}, failure.getSuppressed());
            Assertions.assertSame(stats, fixture.manager.findTableStatsStatus(TABLE_ID));
            Assertions.assertEquals(17, stats.updatedRows.get());
            Assertions.assertEquals(ImmutableList.of(ANALYZE_COLUMNS, Collections.emptySet()),
                    fixture.journaledColumns);
        } else {
            Assertions.assertSame(error, failure.getCause());
            Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
            Mockito.verify(fixture.editLog).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));
        }
    }

    @Test
    void firstDeleteFailureKeepsCurrentPublicationAndCaches() {
        Fixture fixture = new Fixture(true);
        fixture.failOnDelete = 1;
        AnalysisManager.StatisticsPublication publication = fixture.manager.captureStatisticsPublication(TABLE_ID);
        Assertions.assertThrows(DdlException.class, () -> fixture.manager.dropStats(fixture.drop));
        Assertions.assertEquals(1, fixture.deletes);
        Assertions.assertEquals(0, fixture.localInvalidations);
        Assertions.assertEquals(0, fixture.followerInvalidations);
        publication.checkCurrent();
    }

    @ParameterizedTest
    @CsvSource({"false, 1", "true, 1", "false, 200", "true, 200"})
    void dropDuringAsyncAnalysisFailsAllUnpublishedTasks(boolean sample, int mergeCount) throws Exception {
        AsyncAnalysis analysis = new AsyncAnalysis(sample, mergeCount);
        Fixture fixture = analysis.fixture;
        Map<Long, BaseAnalysisTask> tasks = analysis.tasks;
        AnalysisInfo info = analysis.info;
        List<String> inserts = analysis.inserts;
        boolean firstPublished = mergeCount == 1;
        List<String> expected = firstPublished ? Collections.singletonList("c1") : Collections.emptyList();
        Assertions.assertEquals(expected.size(), inserts.size());
        if (firstPublished) {
            Assertions.assertTrue(inserts.get(0).contains("'c1'"));
        }
        Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));

        fixture.manager.dropStats(fixture.drop);
        Assertions.assertEquals(2, fixture.deletes);
        CountDownLatch monitorDone = new CountDownLatch(1);
        AnalysisTaskExecutor executor = monitorOnce(new CountDownLatch(0), monitorDone);
        AnalysisTaskWrapper last = new AnalysisTaskWrapper(executor, tasks.get(2L)) {
            @Override
            protected void done() {
                // The timeout monitor observes the failed Future before the worker reports the batch failure.
                await(monitorDone);
            }
        };
        last.run();
        ExecutionException failure = Assertions.assertThrows(ExecutionException.class, last::get);
        Assertions.assertInstanceOf(AnalysisManager.StatisticsPublicationConflictException.class, failure.getCause());
        Assertions.assertFalse(last.timeout());
        Assertions.assertFalse(tasks.get(2L).killed);
        Assertions.assertEquals(firstPublished ? AnalysisState.FINISHED : AnalysisState.FAILED,
                tasks.get(1L).info.state);
        Assertions.assertEquals(AnalysisState.FAILED, tasks.get(2L).info.state);
        Assertions.assertEquals(AnalysisState.FAILED, info.state);
        Assertions.assertFalse(fixture.manager.analysisJobIdToTaskMap.containsKey(info.jobId));
        Assertions.assertEquals(expected.size(), inserts.size());
        Assertions.assertEquals(expected, fixture.localColumnUpdates);
        Assertions.assertEquals(expected, fixture.columnsSentToFollowers);
        Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
        Assertions.assertTrue(fixture.journaledColumns.isEmpty());
    }

    private enum TimeoutPoint {
        SCAN, WAIT_FOR_LOCK, WAIT_FOR_DROP, INSERT
    }

    @ParameterizedTest
    @EnumSource(TimeoutPoint.class)
    void asyncTimeoutFailsBufferedTasksWithoutInterruptingAnInsert(TimeoutPoint point) throws Exception {
        AsyncAnalysis analysis = new AsyncAnalysis(false, 200);
        Fixture fixture = analysis.fixture;
        Assertions.assertEquals(1, analysis.job.buf.size());
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Runnable pause = () -> {
            entered.countDown();
            await(resume);
        };
        if (point == TimeoutPoint.SCAN) {
            analysis.beforeLastScan = () -> {
                pause.run();
                throw new IllegalStateException("scan cancelled");
            };
        } else if (point == TimeoutPoint.INSERT) {
            analysis.beforeInsert = pause;
        }
        // Let the real timeout monitor consume the expired task only at the selected execution point.
        fixture.timeoutSeconds = 0;
        CountDownLatch check = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        AnalysisTaskWrapper last = new AnalysisTaskWrapper(monitorOnce(check, done), analysis.tasks.get(2L));
        Thread worker = new Thread(last, "async-analysis-timeout");
        worker.setDaemon(true);
        boolean waiting = point == TimeoutPoint.WAIT_FOR_LOCK || point == TimeoutPoint.WAIT_FOR_DROP;
        ReentrantLock lock = (ReentrantLock) fixture.manager.getStatisticsPublishLock(TABLE_ID);
        if (waiting) {
            lock.lock();
        }
        try {
            worker.start();
            if (waiting) {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(CONCURRENCY_TIMEOUT_SECONDS);
                while (!lock.hasQueuedThread(worker) && System.nanoTime() < deadline) {
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
                }
                Assertions.assertTrue(lock.hasQueuedThread(worker));
            } else {
                await(entered);
            }
            check.countDown();
            await(done);
            Assertions.assertTrue(last.isCancelled());
            if (!waiting) {
                // The scanner and INSERT both still use the shared task metadata.
                Assertions.assertFalse(analysis.tasks.get(2L).info.jobColumns.isEmpty());
            }
            if (point == TimeoutPoint.WAIT_FOR_DROP) {
                fixture.manager.dropStats(fixture.drop);
            }
            if (waiting) {
                worker.join(TimeUnit.SECONDS.toMillis(CONCURRENCY_TIMEOUT_SECONDS));
                Assertions.assertFalse(worker.isAlive(), "timeout must not wait for the publication lock");
            }
        } finally {
            check.countDown();
            resume.countDown();
            if (waiting) {
                lock.unlock();
            }
            worker.join(TimeUnit.SECONDS.toMillis(CONCURRENCY_TIMEOUT_SECONDS));
        }
        Assertions.assertFalse(worker.isAlive());
        Assertions.assertEquals(AnalysisState.FAILED, analysis.info.state);
        Assertions.assertFalse(fixture.manager.analysisJobIdToTaskMap.containsKey(analysis.info.jobId));
        for (BaseAnalysisTask task : analysis.tasks.values()) {
            Assertions.assertEquals(AnalysisState.FAILED, task.info.state);
            Assertions.assertTrue(task.info.message.contains("timeout"), task.info.message);
        }
        Assertions.assertTrue(analysis.job.buf.isEmpty());
        Assertions.assertTrue(analysis.tasks.get(2L).info.jobColumns.isEmpty());
        Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
        Assertions.assertTrue(fixture.journaledColumns.isEmpty());
        // An INSERT already in flight can commit. Its cache updates still have to reach every FE.
        List<String> expected = point == TimeoutPoint.INSERT ? ImmutableList.of("c1", "c2") : Collections.emptyList();
        Assertions.assertEquals(expected.isEmpty() ? 0 : 1, analysis.inserts.size());
        Assertions.assertEquals(expected, fixture.localColumnUpdates);
        Assertions.assertEquals(expected, fixture.columnsSentToFollowers);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void asyncJobFinishesOnlyAfterTableMetadataIsPublished(boolean failLookup) throws Exception {
        AsyncAnalysis analysis = new AsyncAnalysis(false, 200);
        Fixture fixture = analysis.fixture;
        analysis.info.partitionUpdateRows.put(1L, 17L);
        List<AnalysisState> duringPublication = new ArrayList<>();
        analysis.beforeInsert = () -> fixture.beforeFindTable = () -> {
            duringPublication.add(analysis.info.state);
            if (failLookup) {
                throw new IllegalStateException("catalog unavailable");
            }
        };

        analysis.tasks.get(2L).execute();

        Assertions.assertEquals(Collections.singletonList(AnalysisState.RUNNING), duringPublication);
        Assertions.assertEquals(failLookup ? AnalysisState.FAILED : AnalysisState.FINISHED, analysis.info.state);
        Mockito.verify(fixture.editLog).logCreateAnalysisJob(analysis.info);
        AnalysisInfo restored = roundTrip(fixture.manager).findJobInfo(analysis.info.jobId);
        Assertions.assertEquals(analysis.info.state, restored.state);
        Assertions.assertEquals(analysis.info.message, restored.message);
        Assertions.assertFalse(fixture.manager.analysisJobIdToTaskMap.containsKey(analysis.info.jobId));
        Assertions.assertTrue(analysis.info.jobColumns.isEmpty());
        Assertions.assertTrue(analysis.info.partitionUpdateRows.isEmpty());
        if (failLookup) {
            Assertions.assertTrue(analysis.info.message.contains("catalog unavailable"), analysis.info.message);
            Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
            Assertions.assertTrue(fixture.journaledColumns.isEmpty());
        } else {
            Assertions.assertEquals(Collections.singletonList(ANALYZE_COLUMNS), fixture.journaledColumns);
        }
        // The column INSERT has already committed even when publishing the table metadata fails.
        for (BaseAnalysisTask task : analysis.tasks.values()) {
            Assertions.assertEquals(AnalysisState.FINISHED, task.info.state);
        }
        Assertions.assertEquals(ImmutableList.of("c1", "c2"), fixture.localColumnUpdates);
        Assertions.assertEquals(fixture.localColumnUpdates, fixture.columnsSentToFollowers);
    }

    @Test
    void columnTaskHistoryDoesNotRetainJobSnapshots() throws Exception {
        Fixture fixture = new Fixture(true);
        AnalysisManager manager = new AnalysisManager();
        Mockito.when(fixture.analyze.getScheduleType()).thenReturn(AnalysisInfo.ScheduleType.ONCE);
        AnalysisInfo job = manager.buildAnalysisJobInfo(fixture.analyze);
        job.partitionUpdateRows.put(1L, 17L);
        Mockito.when(Env.getCurrentEnv().getNextId()).thenReturn(41L, 42L);
        Mockito.when(fixture.table.createAnalysisTask(Mockito.any(AnalysisInfo.class))).thenAnswer(invocation -> {
            OlapAnalysisTask task = new OlapAnalysisTask();
            task.info = invocation.getArgument(0);
            return task;
        });
        Map<Long, BaseAnalysisTask> tasks = new HashMap<>();
        manager.createTaskForEachColumns(job, tasks, false);
        manager.recordAnalysisJob(job);

        Assertions.assertEquals(ImmutableList.of(41L, 42L), job.taskIds);
        Assertions.assertEquals(Collections.singletonMap(1L, 17L), job.partitionUpdateRows);
        List<AnalysisInfo> history = manager.findTasksByTaskIds(job.jobId);
        Assertions.assertEquals(2, history.size());
        for (AnalysisInfo task : history) {
            Assertions.assertSame(tasks.get(task.taskId).info, task);
            Assertions.assertTrue(task.partitionUpdateRows.isEmpty());
            Assertions.assertNull(task.taskIds);
            task.markFinished();
        }
        job.markFinished();
        AnalysisManager restored = roundTrip(manager);
        List<AnalysisInfo> restoredTasks = restored.findTasksByTaskIds(job.jobId);
        Assertions.assertEquals(2, restoredTasks.size());
        for (int i = 0; i < restoredTasks.size(); i++) {
            Assertions.assertEquals(history.get(i).taskId, restoredTasks.get(i).taskId);
            Assertions.assertNull(restoredTasks.get(i).taskIds);
        }
    }

    private static AnalysisManager roundTrip(AnalysisManager manager) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            manager.write(out);
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            return AnalysisManager.readFields(in);
        }
    }

    @Test
    void timeoutOfPublishedBatchDoesNotFailRemainingTasks() throws Exception {
        AsyncAnalysis analysis = new AsyncAnalysis(false, 1);
        Assertions.assertEquals(AnalysisState.FINISHED, analysis.tasks.get(1L).info.state);
        // The first task can still be notifying followers when its timeout is reported.
        analysis.job.taskFailed(analysis.tasks.get(1L), "late timeout");
        Assertions.assertFalse(analysis.job.killed);
        analysis.tasks.get(2L).execute();
        Assertions.assertEquals(AnalysisState.FINISHED, analysis.info.state);
        Assertions.assertEquals(ImmutableList.of("c1", "c2"), analysis.fixture.columnsSentToFollowers);
        Assertions.assertNotNull(analysis.fixture.manager.findTableStatsStatus(TABLE_ID));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void timeoutAfterBatchCommitDoesNotWaitForJournalOrMetadata(boolean lastBatch) throws Exception {
        AsyncAnalysis analysis = new AsyncAnalysis(false, 1, lastBatch);
        BaseAnalysisTask task = analysis.tasks.get(lastBatch ? 2L : 1L);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Runnable pause = () -> {
            entered.countDown();
            await(resume);
        };
        if (lastBatch) {
            analysis.fixture.beforeFindTable = pause;
        } else {
            Mockito.doAnswer(call -> {
                pause.run();
                return null;
            }).when(analysis.fixture.editLog).logCreateAnalysisTasks(Mockito.same(task.info));
        }
        analysis.fixture.timeoutSeconds = 0;
        CountDownLatch check = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        AnalysisTaskWrapper wrapper = new AnalysisTaskWrapper(monitorOnce(check, done), task);
        Thread worker = new Thread(wrapper, "committed-batch");
        worker.setDaemon(true);
        worker.start();
        try {
            await(entered);
            Assertions.assertEquals(AnalysisState.FINISHED, task.info.state);
            check.countDown();
            Assertions.assertTrue(done.await(3, TimeUnit.SECONDS), "timeout monitor blocked on publication");
            Assertions.assertFalse(wrapper.isCancelled());
            Assertions.assertFalse(analysis.job.killed);
        } finally {
            check.countDown();
            resume.countDown();
            worker.join(TimeUnit.SECONDS.toMillis(CONCURRENCY_TIMEOUT_SECONDS));
            await(done);
        }
        Assertions.assertFalse(worker.isAlive());
        wrapper.get(CONCURRENCY_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        if (!lastBatch) {
            analysis.tasks.get(2L).execute();
        }
        Assertions.assertEquals(AnalysisState.FINISHED, analysis.info.state);
        Assertions.assertEquals(ImmutableList.of("c1", "c2"), analysis.fixture.columnsSentToFollowers);
        Assertions.assertNotNull(analysis.fixture.manager.findTableStatsStatus(TABLE_ID));
    }

    @Test
    void siblingTimeoutDoesNotLoseTheCommittedTaskStatus() throws Exception {
        AsyncAnalysis analysis = new AsyncAnalysis(false, 1, false);
        AnalysisManager manager = analysis.fixture.manager;
        BaseAnalysisTask first = analysis.tasks.get(1L);
        BaseAnalysisTask second = analysis.tasks.get(2L);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        analysis.job.analysisManager = new AnalysisManager() {
            @Override
            public void updateTaskStatus(AnalysisInfo info, AnalysisState state, String message, long time) {
                if (state == AnalysisState.FINISHED) {
                    entered.countDown();
                    await(resume);
                }
                manager.updateTaskStatus(info, state, message, time);
            }
        };
        AnalysisTaskWrapper wrapper = new AnalysisTaskWrapper(Mockito.mock(AnalysisTaskExecutor.class), first);
        Thread worker = new Thread(wrapper, "report-committed-column");
        worker.setDaemon(true);
        worker.start();
        try {
            await(entered);
            analysis.job.taskFailed(second, "timeout");
        } finally {
            resume.countDown();
            worker.join(TimeUnit.SECONDS.toMillis(CONCURRENCY_TIMEOUT_SECONDS));
        }
        Assertions.assertFalse(worker.isAlive());
        wrapper.get(CONCURRENCY_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        Assertions.assertEquals(AnalysisState.FINISHED, first.info.state);
        Assertions.assertEquals(AnalysisState.FAILED, second.info.state);
        Assertions.assertEquals(AnalysisState.FAILED, analysis.info.state);
        Assertions.assertFalse(manager.analysisJobIdToTaskMap.containsKey(analysis.info.jobId));
        Assertions.assertNull(manager.findTableStatsStatus(TABLE_ID));
        Assertions.assertEquals(Collections.singletonList("c1"), analysis.fixture.columnsSentToFollowers);
    }

    @Test
    void failureSummaryIsBoundedBeforeTheLastTaskFinishes() throws Exception {
        AsyncAnalysis analysis = new AsyncAnalysis(false, 200);
        int limit = StatisticConstants.MSG_LEN_UPPER_BOUND;
        AnalysisInfo first = analysis.tasks.get(1L).info;
        AnalysisInfo second = analysis.tasks.get(2L).info;
        analysis.fixture.manager.updateTaskStatus(first, AnalysisState.FAILED,
                StringUtils.repeat("x", limit + 100), 1);
        String prefix = "c1:[" + StringUtils.repeat("x", limit - 4);
        Assertions.assertEquals(prefix, analysis.info.message);
        analysis.fixture.manager.updateTaskStatus(second, AnalysisState.FAILED, "another failure", 2);
        Assertions.assertEquals(prefix, analysis.info.message);
        Assertions.assertEquals("another failure", second.message);
        Assertions.assertEquals(AnalysisState.FAILED, analysis.info.state);
    }

    @Test
    void lateCompletionCannotOverwriteFailedTask() throws Exception {
        AsyncAnalysis analysis = new AsyncAnalysis(false, 200);
        AnalysisManager manager = analysis.fixture.manager;
        AnalysisInfo first = analysis.tasks.get(1L).info;
        manager.updateTaskStatus(first, AnalysisState.FAILED, "timeout", 1);
        manager.updateTaskStatus(first, AnalysisState.RUNNING, "", 2);
        manager.updateTaskStatus(first, AnalysisState.FINISHED, "", 3);
        manager.updateTaskStatus(analysis.tasks.get(2L).info, AnalysisState.FINISHED, "", 4);
        Assertions.assertEquals(AnalysisState.FAILED, first.state);
        Assertions.assertEquals("timeout", first.message);
        Assertions.assertEquals(AnalysisState.FAILED, analysis.info.state);
        Assertions.assertNull(manager.findTableStatsStatus(TABLE_ID));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void historyEvictionDoesNotStrandOrResurrectActiveJob(boolean timeout) throws Exception {
        AsyncAnalysis analysis = new AsyncAnalysis(false, 200);
        AnalysisManager manager = analysis.fixture.manager;
        long jobId = analysis.info.jobId;
        AnalysisInfo newer = new AnalysisInfoBuilder().setJobId(jobId + 1).build();
        long limit = Config.analyze_record_limit;
        try {
            Config.analyze_record_limit = 1;
            manager.replayCreateAnalysisJob(newer);
        } finally {
            Config.analyze_record_limit = limit;
        }
        Assertions.assertNull(manager.findJobInfo(jobId));
        BaseAnalysisTask last = analysis.tasks.get(2L);
        if (timeout) {
            analysis.job.taskFailed(last, "timeout");
        } else {
            last.execute();
        }
        Assertions.assertFalse(manager.analysisJobIdToTaskMap.containsKey(jobId));
        Assertions.assertEquals(timeout ? AnalysisState.FAILED : AnalysisState.FINISHED, analysis.info.state);
        Assertions.assertEquals(!timeout, manager.findTableStatsStatus(TABLE_ID) != null);
        Assertions.assertNull(manager.findJobInfo(jobId));
        Assertions.assertSame(newer, manager.findJobInfo(newer.jobId));
        Mockito.verify(analysis.fixture.editLog, Mockito.never()).logCreateAnalysisJob(Mockito.any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void concurrentPartitionFallbackRetainsIndexCountsAndFailureState(boolean timeout) throws Exception {
        Fixture fixture = new Fixture(true);
        AnalysisManager manager = fixture.manager;
        MaterializedIndex index = Mockito.mock(MaterializedIndex.class);
        Mockito.when(index.getRowCount()).thenReturn(Long.MAX_VALUE);
        Mockito.when(fixture.table.getPartitionNames()).thenReturn(Collections.singleton("p1"));
        Mockito.when(fixture.table.getPartition("p1")).thenReturn(new Partition(1L, "p1", index, null));
        Mockito.when(fixture.table.getIndexIdList()).thenReturn(Collections.singletonList(INDEX_ID));
        AnalysisInfo info = new AnalysisInfoBuilder(fixture.manager.buildAnalysisJobInfo(fixture.analyze))
                .setJobType(AnalysisInfo.JobType.SYSTEM).setScheduleType(AnalysisInfo.ScheduleType.ONCE).build();
        info.statisticsPublication = manager.captureStatisticsPublication(TABLE_ID);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Map<Long, BaseAnalysisTask> tasks = new HashMap<>();
        for (long id = 1; id <= 2; id++) {
            OlapAnalysisTask task = new OlapAnalysisTask() {
                @Override
                protected void deleteNotExistPartitionStats(AnalysisInfo jobInfo) {
                    if (this.info.taskId == 2) {
                        entered.countDown();
                        await(resume);
                    }
                }

                @Override
                protected Map<String, String> buildSqlParams() {
                    return new HashMap<>();
                }

                @Override
                protected void doSample() {
                    if (this.info.taskId == 1) {
                        manager.findJobInfo(this.info.jobId).addIndexRowCount(INDEX_ID, 42L);
                    }
                    job.taskDoneWithoutData(this);
                }
            };
            task.info = new AnalysisInfoBuilder(info).setTaskId(id).setColName("c" + id).build();
            task.tbl = fixture.table;
            task.col = new Column(task.info.colName, Type.INT);
            task.db = fixture.table.getDatabase();
            task.catalog = task.db.getCatalog();
            tasks.put(id, task);
        }
        AnalysisJob job = new AnalysisJob(info, tasks.values());
        manager.registerSysJob(info, tasks);
        CountDownLatch done = new CountDownLatch(1);
        AnalysisTaskWrapper slow = new AnalysisTaskWrapper(monitorOnce(new CountDownLatch(0), done), tasks.get(2L));
        Thread worker = new Thread(slow, "partition-fallback");
        worker.setDaemon(true);
        worker.start();
        try {
            // Both columns have entered partition analysis. Let the first one fall back to SAMPLE.
            await(entered);
            tasks.get(1L).execute();
            Assertions.assertEquals(AnalysisMethod.SAMPLE, manager.findJobInfo(info.jobId).analysisMethod);
            if (timeout) {
                job.taskFailed(tasks.get(2L), "timeout");
            }
        } finally {
            resume.countDown();
            worker.join(TimeUnit.SECONDS.toMillis(CONCURRENCY_TIMEOUT_SECONDS));
        }
        Assertions.assertFalse(worker.isAlive());
        await(done);
        slow.get(CONCURRENCY_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        AnalysisInfo result = manager.findJobInfo(info.jobId);
        Assertions.assertEquals(timeout ? AnalysisState.FAILED : AnalysisState.FINISHED, result.state);
        Assertions.assertFalse(manager.analysisJobIdToTaskMap.containsKey(info.jobId));
        if (timeout) {
            Assertions.assertNull(manager.findTableStatsStatus(TABLE_ID));
        } else {
            Assertions.assertEquals(42L, manager.findTableStatsStatus(TABLE_ID).getRowCount(INDEX_ID));
        }
    }

    private enum PartitionStopPoint {
        INSERT, CACHE, PREPARING_TAIL
    }

    @ParameterizedTest
    @CsvSource({"5, INSERT", "3, CACHE", "2, INSERT", "1, CACHE", "3, PREPARING_TAIL"})
    void cancelledPartitionTaskCompletesOnlyItsCurrentBatch(int partitions, PartitionStopPoint point) throws Exception {
        boolean timeout = point == PartitionStopPoint.INSERT;
        Fixture fixture = new Fixture(true);
        Mockito.when(fixture.analyze.isSync()).thenReturn(!timeout);
        Mockito.when(fixture.analyze.getScheduleType()).thenReturn(AnalysisInfo.ScheduleType.ONCE);
        Set<String> names = new HashSet<>();
        for (int i = 0; i < partitions; i++) {
            names.add("p" + i);
        }
        Mockito.when(fixture.table.getPartitionNames()).thenReturn(names);
        AnalysisInfo info = fixture.manager.buildAnalysisJobInfo(fixture.analyze);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        List<String> statements = new ArrayList<>();
        List<Integer> updates = new ArrayList<>();
        List<Status> cancellations = new ArrayList<>();
        new MockUp<StmtExecutor>() {
            @Mock
            public void execute() {
                statements.add("insert");
                if (timeout) {
                    entered.countDown();
                    await(resume);
                }
            }

            @Mock
            public void cancel(Status status) {
                cancellations.add(status);
            }
        };
        new MockUp<AnalysisManager>() {
            @Mock
            public void updatePartitionStatsCache(long catalog, long db, long table, long index,
                    Set<String> parts, String column) {
                updates.add(parts.size());
                if (point == PartitionStopPoint.CACHE) {
                    entered.countDown();
                    await(resume);
                }
            }
        };
        OlapAnalysisTask task = new OlapAnalysisTask() {
            @Override
            public void doExecute() throws Exception {
                doPartitionTable();
            }

            @Override
            protected Map<String, String> buildSqlParams() {
                return new HashMap<>();
            }

            @Override
            protected String getPartitionInfo(String partitionName) {
                if (point == PartitionStopPoint.PREPARING_TAIL && !updates.isEmpty()) {
                    entered.countDown();
                    await(resume);
                }
                return super.getPartitionInfo(partitionName);
            }

            @Override
            protected void runQuery(String sql) {
                statements.add("merge");
            }
        };
        task.info = new AnalysisInfoBuilder(info).setTaskId(1).setColName("c1").build();
        task.tbl = fixture.table;
        task.col = new Column("c1", Type.INT);
        task.db = fixture.table.getDatabase();
        task.catalog = task.db.getCatalog();
        AnalysisJob job = new AnalysisJob(info, Collections.singleton(task));
        if (timeout) {
            fixture.manager.registerSysJob(info, Collections.singletonMap(1L, task));
            fixture.timeoutSeconds = 0;
        }
        CountDownLatch check = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        AnalysisTaskWrapper wrapper = new AnalysisTaskWrapper(monitorOnce(check, done), task);
        Thread worker = new Thread(wrapper, "cancel-partition-analysis");
        worker.setDaemon(true);
        worker.start();
        try {
            await(entered);
            if (timeout) {
                check.countDown();
                await(done);
                Assertions.assertTrue(wrapper.isCancelled());
            } else {
                job.cancel();
            }
        } finally {
            resume.countDown();
            check.countDown();
            worker.join(TimeUnit.SECONDS.toMillis(CONCURRENCY_TIMEOUT_SECONDS));
            await(done);
        }
        Assertions.assertFalse(worker.isAlive());
        Assertions.assertTrue(job.killed);
        Assertions.assertEquals(timeout ? 1 : 0, cancellations.size());
        Assertions.assertEquals(Collections.singletonList("insert"), statements);
        Assertions.assertEquals(Collections.singletonList(Math.min(2, partitions)), updates);
        Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
        if (timeout) {
            Assertions.assertEquals(AnalysisState.FAILED, info.state);
        } else {
            wrapper.get(CONCURRENCY_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    @Test
    void dropBeforeJobConstructionRejectsAsyncPartitionAnalysisEvenWithoutNewRows() throws Exception {
        Fixture fixture = new Fixture(true);
        Mockito.when(fixture.analyze.isSync()).thenReturn(false);
        AnalysisInfo info = fixture.manager.buildAnalysisJobInfo(fixture.analyze);
        fixture.manager.dropStats(fixture.drop);

        OlapAnalysisTask task = new OlapAnalysisTask();
        task.tbl = fixture.table;
        task.info = new AnalysisInfoBuilder(info).setColName("c1").setTaskId(1).build();
        AnalysisJob job = new AnalysisJob(info, Collections.singletonList(task));
        Assertions.assertNull(info.statisticsPublication);
        Assertions.assertThrows(AnalysisManager.StatisticsPublicationConflictException.class,
                () -> job.taskDoneWithoutData(task));
        Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
    }

    private static ColStatsData columnStats(String column) {
        return new ColStatsData(new StatsId("id", 0, 0, TABLE_ID, -1, column, null));
    }

    @Test
    void dropAfterSynchronousTasksFinishRejectsOldStatistics() throws Exception {
        Fixture fixture = new Fixture(true);
        fixture.failOnDelete = 2;

        fixture.beforeSyncPublication = () -> Assertions.assertThrows(DdlException.class,
                () -> fixture.manager.dropStats(fixture.drop));
        DdlException failure = Assertions.assertThrows(DdlException.class,
                fixture::runSync);
        Assertions.assertInstanceOf(AnalysisManager.StatisticsPublicationConflictException.class, failure.getCause());
        Assertions.assertTrue(failure.getMessage().contains("Statistics were dropped"));
        Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));

        fixture.beforeSyncPublication = () -> { };
        fixture.runSync();
        Assertions.assertEquals(ANALYZE_COLUMNS, fixture.manager.findTableStatsStatus(TABLE_ID).analyzeColumns());
    }

    @Test
    void defaultSynchronousAnalyzeCannotPublishAfterConcurrentDrop() throws Exception {
        Fixture fixture = new Fixture(false);
        Assertions.assertFalse(StatisticsUtil.enablePartitionAnalyze());
        CountDownLatch tasksFinished = new CountDownLatch(1);
        CountDownLatch allowPublication = new CountDownLatch(1);
        fixture.beforeSyncPublication = () -> {
            tasksFinished.countDown();
            await(allowPublication);
        };
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<AnalysisInfo> analyze = executor.submit(fixture::runSync);
            await(tasksFinished);
            fixture.manager.dropStats(fixture.drop);
            allowPublication.countDown();

            ExecutionException failure = Assertions.assertThrows(ExecutionException.class,
                    () -> analyze.get(CONCURRENCY_TIMEOUT_SECONDS, TimeUnit.SECONDS));
            Assertions.assertInstanceOf(DdlException.class, failure.getCause());
            Assertions.assertInstanceOf(AnalysisManager.StatisticsPublicationConflictException.class,
                    failure.getCause().getCause());
            Assertions.assertTrue(failure.getCause().getMessage().contains("Statistics were dropped"));
            Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
            Assertions.assertTrue(fixture.journaledColumns.isEmpty());

            fixture.runSync();
            Assertions.assertEquals(ANALYZE_COLUMNS, fixture.manager.findTableStatsStatus(TABLE_ID).analyzeColumns());
        } finally {
            allowPublication.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void columnDropClearsMetadataPublishedByConcurrentDefaultSynchronousAnalyze() throws Exception {
        Fixture fixture = new Fixture(false);
        Assertions.assertFalse(StatisticsUtil.enablePartitionAnalyze());
        CountDownLatch dropStarted = new CountDownLatch(1);
        CountDownLatch allowDrop = new CountDownLatch(1);
        Mockito.when(fixture.drop.getColumnNames()).thenAnswer(invocation -> {
            dropStarted.countDown();
            await(allowDrop);
            return DROP_COLUMNS;
        });
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> drop = executor.submit(() -> {
                fixture.manager.dropStats(fixture.drop);
                return null;
            });
            await(dropStarted);
            fixture.runSync();
            Assertions.assertEquals(ANALYZE_COLUMNS, fixture.manager.findTableStatsStatus(TABLE_ID).analyzeColumns());
            allowDrop.countDown();
            drop.get(CONCURRENCY_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            fixture.assertColumnDropKeptOtherMetadata();
        } finally {
            allowDrop.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void columnDropInvalidatesCurrentMetadataWhenItAppearsDuringDelete() throws Exception {
        Fixture fixture = new Fixture(false);
        Mockito.when(fixture.drop.getColumnNames()).thenReturn(DROP_COLUMNS);
        AnalysisInfo job = fixture.manager.buildAnalysisJobInfo(fixture.analyze);
        TableStatsMeta metadata = new TableStatsMeta(job.rowCount, job, fixture.table);
        fixture.duringFirstDelete = () -> fixture.manager.updateTableStatsStatus(metadata);

        fixture.manager.dropStats(fixture.drop);

        Assertions.assertSame(metadata, fixture.manager.findTableStatsStatus(TABLE_ID));
        fixture.assertColumnDropKeptOtherMetadata();
    }

    private static void await(CountDownLatch latch) {
        try {
            Assertions.assertTrue(latch.await(CONCURRENCY_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static class AsyncAnalysis {
        final Fixture fixture = new Fixture(false);
        final Map<Long, BaseAnalysisTask> tasks = new HashMap<>();
        final List<String> inserts = new ArrayList<>();
        final AnalysisInfo info;
        final AnalysisJob job;
        Runnable beforeLastScan = () -> { };
        Runnable beforeInsert = () -> { };

        AsyncAnalysis(boolean sample, int mergeCount) throws Exception {
            this(sample, mergeCount, true);
        }

        AsyncAnalysis(boolean sample, int mergeCount, boolean runFirst) throws Exception {
            fixture.mergeCount = mergeCount;
            Mockito.when(fixture.analyze.isSync()).thenReturn(false);
            Mockito.when(fixture.analyze.getScheduleType()).thenReturn(AnalysisInfo.ScheduleType.ONCE);
            Mockito.when(fixture.analyze.getSampleRows()).thenReturn(sample ? 5 : 0);
            Mockito.when(fixture.analyze.getAnalysisMethod()).thenReturn(sample
                    ? AnalysisMethod.SAMPLE : AnalysisMethod.FULL);
            info = fixture.manager.buildAnalysisJobInfo(fixture.analyze);
            for (long id = 1; id <= 2; id++) {
                BaseAnalysisTask task = new OlapAnalysisTask() {
                    @Override
                    public void doExecute() {
                        if (this.info.taskId == 2) {
                            beforeLastScan.run();
                        }
                        job.appendColumnStats(this, columnStats(this.info.colName));
                    }
                };
                task.info = new AnalysisInfoBuilder(info).setColName("c" + id).setTaskId(id).build();
                task.tbl = fixture.table;
                task.db = fixture.table.getDatabase();
                task.catalog = task.db.getCatalog();
                tasks.put(id, task);
            }
            job = new AnalysisJob(info, tasks.values()) {
                @Override
                protected boolean executeWithExceptionOnFail(StmtExecutor executor) {
                    beforeInsert.run();
                    inserts.add(executor.getOriginStmt().originStmt);
                    return true;
                }
            };
            fixture.manager.registerSysJob(info, tasks);
            if (runFirst) {
                tasks.get(1L).execute();
            }
        }
    }

    private static AnalysisTaskExecutor monitorOnce(CountDownLatch check, CountDownLatch done) {
        return new AnalysisTaskExecutor(1) {
            @Override
            protected void tryToCancel() {
                try {
                    await(check);
                    super.tryToCancel();
                } finally {
                    done.countDown();
                    Thread.currentThread().interrupt();
                }
            }
        };
    }

    private static class Fixture {
        private final DropStatsStmt drop = Mockito.mock(DropStatsStmt.class);
        private final AnalyzeTblStmt analyze = Mockito.mock(AnalyzeTblStmt.class);
        private final OlapTable table = Mockito.mock(OlapTable.class);
        private final EditLog editLog = Mockito.mock(EditLog.class);
        private final List<Set<Pair<String, String>>> journaledColumns = new ArrayList<>();
        private final List<String> deleteSqls = new ArrayList<>();
        private final List<String> localColumnUpdates = new ArrayList<>();
        private final List<String> columnsSentToFollowers = new ArrayList<>();
        private final CountDownLatch followerInvalidated = new CountDownLatch(1);
        private final DdlException deleteError = new DdlException("injected DELETE failure");
        private int mergeCount = 1;
        private int timeoutSeconds = 60;
        private int failOnDelete;
        private int deletes;
        private RuntimeException cacheError;
        private int cacheScans;
        private int localInvalidations;
        private int followerInvalidations;
        private Runnable beforeFindTable = () -> { };
        private Runnable beforeSyncPublication = () -> { };
        private Runnable duringFirstDelete = () -> { };
        private final AnalysisManager manager = new AnalysisManager() {
            @Override
            public void createTaskForEachColumns(AnalysisInfo info, Map<Long, BaseAnalysisTask> tasks, boolean isSync) {
                OlapAnalysisTask task = new OlapAnalysisTask() {
                    @Override
                    public void doExecute() {
                        job.taskDoneWithoutData(this);
                        beforeSyncPublication.run();
                    }
                };
                task.tbl = table;
                task.info = new AnalysisInfoBuilder(info).setColName("c1").setTaskId(1).build();
                tasks.put(1L, task);
            }

            @Override
            public void invalidateLocalStats(long catalogId, long dbId, long tableId, Set<String> columns,
                    TableStatsMeta stats, PartitionNames partitions) {
                localInvalidations++;
                super.invalidateLocalStats(catalogId, dbId, tableId, columns, stats, partitions);
            }
        };

        Fixture(boolean enablePartitionAnalyze) {
            Mockito.when(drop.getTblId()).thenReturn(TABLE_ID);
            Mockito.when(drop.getColumnNames()).thenReturn(null);
            Mockito.when(analyze.getTable()).thenReturn(table);
            Mockito.when(analyze.isSync()).thenReturn(true);
            Mockito.when(analyze.getAnalysisMethod()).thenReturn(AnalysisMethod.FULL);
            Mockito.when(analyze.getAnalysisType()).thenReturn(AnalysisType.FUNDAMENTALS);
            Mockito.when(analyze.getPartitionNames()).thenAnswer(invocation -> new HashSet<>());
            Mockito.when(analyze.getColumnNames()).thenReturn(ANALYZE_COLUMN_NAMES);

            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            Database database = Mockito.mock(Database.class);
            Mockito.when(database.getCatalog()).thenReturn(catalog);
            Mockito.when(table.getDatabase()).thenReturn(database);
            Mockito.when(table.getId()).thenReturn(TABLE_ID);
            Mockito.when(table.getName()).thenReturn(INDEX_NAME);
            Mockito.when(table.isPartitionedTable()).thenReturn(enablePartitionAnalyze);
            Mockito.when(table.getRowCount()).thenReturn(10L);
            Mockito.when(table.getBaseIndexId()).thenReturn(INDEX_ID);
            Mockito.when(table.getIndexNameById(INDEX_ID)).thenReturn(INDEX_NAME);
            Mockito.when(table.getIndexIdByName(INDEX_NAME)).thenReturn(INDEX_ID);
            Column firstColumn = new Column("c1", Type.INT);
            Column secondColumn = new Column("c2", Type.INT);
            MaterializedIndexMeta indexMeta = Mockito.mock(MaterializedIndexMeta.class);
            Mockito.when(indexMeta.getKeysType()).thenReturn(KeysType.DUP_KEYS);
            Mockito.when(indexMeta.getColumnByName("c1")).thenReturn(firstColumn);
            Mockito.when(indexMeta.getColumnByName("c2")).thenReturn(secondColumn);
            Mockito.when(table.getIndexMetaByIndexId(INDEX_ID)).thenReturn(indexMeta);
            Mockito.when(table.getColumnIndexPairs(ANALYZE_COLUMN_NAMES)).thenReturn(ANALYZE_COLUMNS);
            Mockito.when(table.getSchemaAllIndexes(false)).thenReturn(ImmutableSet.of(firstColumn, secondColumn));
            Mockito.when(table.getMvColumnIndexIds("c1")).thenReturn(Collections.singletonList(-1L));
            Mockito.when(table.getMvColumnIndexIds("c2")).thenReturn(Collections.singletonList(-1L));
            Mockito.doAnswer(invocation -> {
                TableStatsMeta stats = invocation.getArgument(0);
                journaledColumns.add(ImmutableSet.copyOf(stats.analyzeColumns()));
                return null;
            }).when(editLog).logCreateTableStats(Mockito.any(TableStatsMeta.class));

            StatisticsCache cache = new StatisticsCache() {
                @Override
                public void invalidateColumnStatsCache(long ctlId, long dbId, long tblId, long idxId, String colName) {
                    if (cacheError != null) {
                        throw cacheError;
                    }
                    super.invalidateColumnStatsCache(ctlId, dbId, tblId, idxId, colName);
                }

                @Override
                void invalidateByKey(long catalogId, long dbId, long tableId, Set<String> columns,
                        Set<String> partitions) {
                    cacheScans++;
                    super.invalidateByKey(catalogId, dbId, tableId, columns, partitions);
                }

                @Override
                void updateLocalColumnStats(ColStatsData data) {
                    localColumnUpdates.add(data.statsId.colId);
                }

                @Override
                void sendColumnStatsToFollowers(List<ColStatsData> stats) {
                    stats.forEach(data -> columnsSentToFollowers.add(data.statsId.colId));
                }

                @Override
                boolean invalidateFollowerStats(InvalidateStatsTarget target) {
                    Assertions.assertEquals(localInvalidations, followerInvalidations + 1);
                    followerInvalidations++;
                    followerInvalidated.countDown();
                    return false;
                }
            };
            Env env = Mockito.mock(Env.class);
            Mockito.when(env.getEditLog()).thenReturn(editLog);
            Mockito.when(env.getStatisticsCache()).thenReturn(cache);
            Mockito.when(env.getAnalysisManager()).thenReturn(manager);
            new MockUp<Env>() {
                @Mock
                public Env getCurrentEnv() {
                    return env;
                }

                @Mock
                public Env getServingEnv() {
                    return env;
                }
            };
            new MockUp<StatisticsUtil>() {
                @Mock
                public AutoCloseConnectContext buildConnectContext(boolean useFileCache) {
                    return new AutoCloseConnectContext(new ConnectContext());
                }

                @Mock
                public TableIf findTable(long catalogId, long dbId, long tableId) {
                    beforeFindTable.run();
                    return table;
                }

                @Mock
                public int getPartitionAnalyzeBatchSize() {
                    return 2;
                }

                @Mock
                protected SessionVariable findConfigFromGlobalSessionVar(String varName) {
                    SessionVariable variables = new SessionVariable();
                    variables.statsInsertMergeItemCount = mergeCount;
                    variables.analyzeTimeoutS = timeoutSeconds;
                    variables.enablePartitionAnalyze = enablePartitionAnalyze;
                    return variables;
                }

                @Mock
                public QueryState execUpdate(String sql) throws Exception {
                    deleteSqls.add(sql.replaceAll("\\s+", " ").trim());
                    if (++deletes == failOnDelete) {
                        throw deleteError;
                    }
                    if (deletes == 1) {
                        duringFirstDelete.run();
                    }
                    return new QueryState();
                }
            };
        }

        AnalysisInfo runSync() throws DdlException {
            try (AutoCloseConnectContext context = new AutoCloseConnectContext(new ConnectContext())) {
                context.call();
                return manager.buildAndAssignJob(analyze);
            }
        }

        TableStatsMeta populateStatistics() throws DdlException {
            runSync();
            TableStatsMeta metadata = manager.findTableStatsStatus(TABLE_ID);
            Assertions.assertNotNull(metadata);
            Assertions.assertEquals(ANALYZE_COLUMNS, metadata.analyzeColumns());
            metadata.updatedRows.set(17);
            return metadata;
        }

        void assertWholeTableDeleteSql(int offset) {
            Assertions.assertEquals("DELETE FROM " + StatisticConstants.DB_NAME + ".column_statistics"
                    + deletePredicate(), deleteSqls.get(offset));
            Assertions.assertEquals(partitionDeleteSql(), deleteSqls.get(offset + 1));
        }

        String partitionDeleteSql() {
            return "DELETE FROM " + StatisticConstants.DB_NAME + ".partition_statistics" + deletePredicate();
        }

        String deletePredicate() {
            return " WHERE `catalog_id` = '0' AND `db_id` = '0' AND `tbl_id` = '" + TABLE_ID + "'";
        }

        void assertColumnDropKeptOtherMetadata() {
            Assertions.assertEquals(RETAINED_COLUMNS, manager.findTableStatsStatus(TABLE_ID).analyzeColumns());
            Assertions.assertEquals(ImmutableList.of(ANALYZE_COLUMNS, RETAINED_COLUMNS), journaledColumns);
            Assertions.assertEquals(2, deletes);
            Assertions.assertEquals(1, localInvalidations);
            Assertions.assertEquals(1, followerInvalidations);
            Mockito.verify(editLog, Mockito.never()).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));
        }
    }
}
