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

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.common.Pair;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.statistics.util.StatisticsUtil;

import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;

public class AnalysisJobTest {

    private static AnalysisInfo withPublication(AnalysisInfo info) {
        info.statisticsPublication = Env.getCurrentEnv().getAnalysisManager().captureStatisticsPublication(info.tblId);
        return info;
    }

    @Test
    void missingBaselineMustNotCaptureANewerGeneration() {
        AnalysisInfo info = new AnalysisInfoBuilder().build();
        Assertions.assertThrows(NullPointerException.class, () -> new AnalysisJob(info, Collections.emptyList()));
    }

    // make user task has been set corresponding job
    @Test
    public void initTest(@Mocked AnalysisInfo jobInfo, @Mocked OlapAnalysisTask task) {
        AnalysisJob analysisJob = new AnalysisJob(withPublication(jobInfo), Arrays.asList(task));
        Assertions.assertSame(task.job, analysisJob);
    }

    @Test
    public void testAppendBufTest1(@Mocked AnalysisInfo analysisInfo,
            @Mocked OlapAnalysisTask olapAnalysisTask,
            @Mocked OlapAnalysisTask olapAnalysisTask2) {
        AtomicInteger writeBufInvokeTimes = new AtomicInteger();
        new MockUp<AnalysisJob>() {
            @Mock
            void flushBuffer(AnalysisJob.BatchPublication publication) {
                writeBufInvokeTimes.incrementAndGet();
            }

            @Mock
            public void updateTaskState(AnalysisState state, String msg) {
            }

            @Mock
            public void clearTaskMetadata() {
            }
        };
        AnalysisJob job = new AnalysisJob(withPublication(analysisInfo), Arrays.asList(olapAnalysisTask));
        job.queryingTask = new HashSet<>();
        job.queryingTask.add(olapAnalysisTask);
        job.queryingTask.add(olapAnalysisTask2);
        job.queryFinished = new HashSet<>();
        job.buf = new ArrayList<>();

        // not all task finished nor cached limit exceed, shouldn't  write
        job.appendBuf(olapAnalysisTask, Arrays.asList(new ColStatsData()));
        Assertions.assertEquals(0, writeBufInvokeTimes.get());
    }

    @Test
    public void testAppendBufTest2(@Mocked AnalysisInfo analysisInfo, @Mocked OlapAnalysisTask olapAnalysisTask) {
        AtomicInteger writeBufInvokeTimes = new AtomicInteger();
        AtomicInteger cleanupTimes = new AtomicInteger();

        new MockUp<AnalysisJob>() {
            @Mock
            void flushBuffer(AnalysisJob.BatchPublication publication) {
                writeBufInvokeTimes.incrementAndGet();
            }

            @Mock
            public void updateTaskState(AnalysisState state, String msg) {
            }

            @Mock
            public void clearTaskMetadata() {
                cleanupTimes.getAndIncrement();
            }
        };
        AnalysisJob job = new AnalysisJob(withPublication(analysisInfo), Arrays.asList(olapAnalysisTask));
        job.queryingTask = new HashSet<>();
        job.queryingTask.add(olapAnalysisTask);
        job.queryFinished = new HashSet<>();
        job.buf = new ArrayList<>();

        job.appendBuf(olapAnalysisTask, Arrays.asList(new ColStatsData()));
        // all task finished, should write and clear task metadata
        Assertions.assertEquals(1, writeBufInvokeTimes.get());
        Assertions.assertEquals(1, cleanupTimes.get());
    }

    @Test
    public void testAppendBufTest3(@Mocked AnalysisInfo analysisInfo, @Mocked OlapAnalysisTask olapAnalysisTask) {
        AtomicInteger writeBufInvokeTimes = new AtomicInteger();

        new MockUp<AnalysisJob>() {
            @Mock
            void flushBuffer(AnalysisJob.BatchPublication publication) {
                writeBufInvokeTimes.incrementAndGet();
            }

            @Mock
            public void updateTaskState(AnalysisState state, String msg) {
            }

            @Mock
            public void clearTaskMetadata() {
            }
        };
        AnalysisJob job = new AnalysisJob(withPublication(analysisInfo), Arrays.asList(olapAnalysisTask));
        job.queryingTask = new HashSet<>();
        job.queryingTask.add(olapAnalysisTask);
        job.queryFinished = new HashSet<>();
        job.buf = new ArrayList<>();
        ColStatsData colStatsData = new ColStatsData();
        for (int i = 0; i < StatisticsUtil.getInsertMergeCount(); i++) {
            job.buf.add(colStatsData);
        }

        job.appendBuf(olapAnalysisTask, Arrays.asList(new ColStatsData()));
        // cache limit exceed, should write them
        Assertions.assertEquals(1, writeBufInvokeTimes.get());
    }

    @Test
    public void testUpdateTaskState(
            @Mocked AnalysisInfo info,
            @Mocked OlapAnalysisTask task1,
            @Mocked OlapAnalysisTask task2) {
        AtomicInteger updateTaskStatusInvokeTimes = new AtomicInteger();
        new MockUp<AnalysisManager>() {
            @Mock
            public void updateTaskStatus(AnalysisInfo info, AnalysisState taskState, String message, long time) {
                updateTaskStatusInvokeTimes.getAndIncrement();
            }
        };
        AnalysisManager analysisManager = new AnalysisManager();
        new MockUp<Env>() {
            @Mock
            public AnalysisManager getAnalysisManager() {
                return analysisManager;
            }
        };
        AnalysisJob job = new AnalysisJob(withPublication(info), Collections.singletonList(task1));
        job.queryFinished = new HashSet<>();
        job.queryFinished.add(task2);
        job.updateTaskState(AnalysisState.FAILED, "");
        Assertions.assertEquals(2, updateTaskStatusInvokeTimes.get());
    }

    @Test
    public void testWriteBuf1(@Mocked AnalysisInfo info,
            @Mocked OlapAnalysisTask task1, @Mocked OlapAnalysisTask task2) {
        AnalysisJob job = new AnalysisJob(withPublication(info), Collections.singletonList(task1));
        job.queryFinished = new HashSet<>();
        job.queryFinished.add(task2);
        new MockUp<AnalysisJob>() {
            @Mock
            public void updateTaskState(AnalysisState state, String msg) {
            }

            @Mock
            protected boolean executeWithExceptionOnFail(StmtExecutor stmtExecutor) {
                return true;
            }

        };
        try (AnalysisJob.BatchPublication publication = new AnalysisJob.BatchPublication()) {
            job.flushBuffer(publication);
        }

        Assertions.assertEquals(0, job.queryFinished.size());
    }

    @Test
    public void testWriteBuf2(@Mocked AnalysisInfo info,
            @Mocked OlapAnalysisTask task1, @Mocked OlapAnalysisTask task2) {
        new MockUp<AnalysisJob>() {
            @Mock
            public void updateTaskState(AnalysisState state, String msg) {
            }

            @Mock
            protected boolean executeWithExceptionOnFail(StmtExecutor stmtExecutor) {
                return true;
            }

        };
        AnalysisJob job = new AnalysisJob(withPublication(info), Collections.singletonList(task1));
        job.buf.add(new ColStatsData());
        job.queryFinished = new HashSet<>();
        job.queryFinished.add(task2);
        try (AnalysisJob.BatchPublication publication = new AnalysisJob.BatchPublication()) {
            job.flushBuffer(publication);
        }
        Assertions.assertEquals(0, job.queryFinished.size());
    }

    @Test
    public void testSetSqlHash(@Mocked AnalysisInfo info,
            @Mocked OlapAnalysisTask task1, @Mocked OlapAnalysisTask task2) {
        AnalysisJob job = new AnalysisJob(withPublication(info), Collections.singletonList(task1));
        job.queryFinished = new HashSet<>();
        job.queryFinished.add(task2);
        new MockUp<AnalysisJob>() {
            @Mock
            public void updateTaskState(AnalysisState state, String msg) {
            }

            @Mock
            protected boolean executeWithExceptionOnFail(StmtExecutor stmtExecutor) {
                return true;
            }

        };
        job.buf.add(new ColStatsData());
        try (AnalysisJob.BatchPublication publication = new AnalysisJob.BatchPublication()) {
            job.flushBuffer(publication);
        }
        Assertions.assertEquals(0, job.queryFinished.size());
        Assertions.assertEquals(0, job.buf.size());
        Assertions.assertEquals("d8c3a1696769a1862331eec30d2c1ecb", job.stmtExecutor.getContext().getSqlHash());
    }

    @Test
    public void testPublishColumnStatsOnlyAfterInsert(@Mocked OlapAnalysisTask task) {
        List<String> operations = new ArrayList<>();
        AtomicBoolean failInsert = new AtomicBoolean();
        new MockUp<AnalysisJob>() {
            @Mock
            protected boolean executeWithExceptionOnFail(StmtExecutor stmtExecutor) {
                operations.add("insert");
                if (failInsert.get()) {
                    throw new IllegalStateException("insert failed");
                }
                return true;
            }

            @Mock
            public void updateTaskState(AnalysisState state, String message) {}

            @Mock
            public void clearTaskMetadata() {}
        };
        new MockUp<StatisticsCache>() {
            @Mock
            public void updateLocalColumnStats(ColStatsData data) {
                operations.add("cache");
            }
        };
        AnalysisInfo info = new AnalysisInfoBuilder().build();
        ColStatsData stats = new ColStatsData();
        AnalysisJob job = new AnalysisJob(withPublication(info), Collections.singletonList(task));
        job.appendColumnStats(task, stats, false);
        Assertions.assertEquals(Arrays.asList("insert", "cache"), operations);

        operations.clear();
        failInsert.set(true);
        AnalysisJob failedJob = new AnalysisJob(withPublication(info), Collections.singletonList(task));
        Assertions.assertThrows(RuntimeException.class, () -> failedJob.appendColumnStats(task, stats, false));
        Assertions.assertEquals(Collections.singletonList("insert"), operations);
    }

    @Test
    public void testPublishesWrittenBatchWhenSiblingFails(@Mocked OlapAnalysisTask writingTask,
            @Mocked OlapAnalysisTask failingTask) {
        assertPublicationWithSiblingFailure(writingTask, failingTask, true);
    }

    @Test
    public void testCancelledBatchThatDidNotWriteIsNotPublished(@Mocked OlapAnalysisTask writingTask,
            @Mocked OlapAnalysisTask failingTask) {
        assertPublicationWithSiblingFailure(writingTask, failingTask, false);
    }

    @Test
    public void testNoDataCompletionRetainsColumnProvenanceForSynchronousMetadata() {
        AnalysisInfo info = new AnalysisInfoBuilder().setTblId(26).build();
        OlapAnalysisTask task = new OlapAnalysisTask();
        task.info = new AnalysisInfoBuilder().setIndexId(-1L).setColName("a").build();
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getType()).thenReturn(TableType.OLAP);
        Mockito.when(table.getBaseIndexId()).thenReturn(1L);
        Mockito.when(table.getIndexNameById(1)).thenReturn("idx");
        task.tbl = table;
        AnalysisManager manager = Mockito.mock(AnalysisManager.class);
        AnalysisJob job = new AnalysisJob(withPublication(info), Collections.singletonList(task));
        job.analysisManager = manager;

        job.taskDoneWithoutData(task);

        Mockito.verify(manager).updateTaskStatus(Mockito.same(task.info), Mockito.eq(AnalysisState.FINISHED),
                Mockito.anyString(), Mockito.anyLong());
        Assertions.assertEquals(Collections.singleton(Pair.of("idx", "a")), info.sampleRepairUnchangedColumns);
        Assertions.assertNull(info.sampleRepairSources);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRegistersRepairAfterReleasingPublicationLock(boolean killedDuringFollowerUpdate) throws Exception {
        AnalysisInfo info = new AnalysisInfoBuilder().setTblId(26).setJobType(AnalysisInfo.JobType.SYSTEM).build();
        info.sampleRepairAllowed = true;
        OlapAnalysisTask task = new OlapAnalysisTask();
        task.info = info;
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getType()).thenReturn(TableType.OLAP);
        Mockito.when(table.getIndexNameById(1)).thenReturn("idx");
        task.tbl = table;
        ColStatsData sample = new ColStatsData(new ResultRow(Arrays.asList("sample", "0", "1", "26", "-1", "a",
                null, "10", "0", "10", "1", "1", "40", "2026-01-01 00:00:00")));
        SampleStatsRepair repair = new SampleStatsRepair(sample, 1, 2, 3);
        new MockUp<SampleStatsRepair>() {
            @Mock
            SampleStatsRepair forSample(ColStatsData stats, OlapTable ignored) {
                return repair;
            }
        };
        new MockUp<StatisticsUtil>() {
            @Mock
            public boolean enableAutoAnalyzeSampleRepair() {
                return true;
            }

            @Mock
            public int getInsertMergeCount() {
                return 1;
            }
        };
        CountDownLatch sendingToFollower = new CountDownLatch(1);
        CountDownLatch releaseFollower = new CountDownLatch(1);
        AtomicInteger localUpdates = new AtomicInteger();
        AtomicInteger followerUpdates = new AtomicInteger();
        StatisticsCache cache = new StatisticsCache();
        new MockUp<StatisticsCache>() {
            @Mock
            void updateLocalColumnStats(ColStatsData stats) {
                Assertions.assertSame(sample, stats);
                localUpdates.incrementAndGet();
            }

            @Mock
            void sendColumnStatsToFollowers(List<ColStatsData> stats) throws InterruptedException {
                Assertions.assertEquals(Collections.singletonList(sample), stats);
                sendingToFollower.countDown();
                Assertions.assertTrue(releaseFollower.await(10, TimeUnit.SECONDS));
                followerUpdates.incrementAndGet();
            }
        };
        new MockUp<Env>() {
            @Mock
            public StatisticsCache getStatisticsCache() {
                return cache;
            }
        };
        AtomicInteger inserts = new AtomicInteger();
        AnalysisJob job = new AnalysisJob(withPublication(info), Arrays.asList(task, new OlapAnalysisTask())) {
            @Override
            protected boolean executeWithExceptionOnFail(StmtExecutor executor) {
                inserts.incrementAndGet();
                return true;
            }

            @Override
            public void clearTaskMetadata() {
            }
        };
        ReentrantLock lock = (ReentrantLock) job.analysisManager.getStatisticsPublishLock(info.tblId);
        SampleRepairQueue queue = new SampleRepairQueue(() -> true, () -> 1);
        new MockUp<SampleRepairQueue>() {
            @Mock
            void register(Invocation invocation, List<SampleRepairRecord> staged) {
                Assertions.assertFalse(lock.isHeldByCurrentThread());
                Assertions.assertFalse(Thread.holdsLock(job));
                invocation.proceed(staged);
            }
        };
        AnalysisManager manager = Mockito.mock(AnalysisManager.class);
        Mockito.when(manager.getSampleRepairQueue()).thenReturn(queue);
        Mockito.doAnswer(invocation -> {
            Assertions.assertEquals(repair.sourceSignature(), info.sampleRepairSources.get(Pair.of("idx", "a")));
            return null;
        }).when(manager).updateTaskStatus(Mockito.same(info), Mockito.eq(AnalysisState.FINISHED),
                Mockito.anyString(), Mockito.anyLong());
        job.analysisManager = manager;

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> publication = executor.submit(() -> job.appendColumnStats(task, sample, true));
            Assertions.assertTrue(sendingToFollower.await(10, TimeUnit.SECONDS));
            Assertions.assertEquals(1, inserts.get());
            Assertions.assertEquals(1, localUpdates.get());
            Assertions.assertNull(queue.peekReady());
            Assertions.assertTrue(queue.isTracked(repair.columnKey));
            if (killedDuringFollowerUpdate) {
                executor.submit(job::markKilled).get(10, TimeUnit.SECONDS);
                Assertions.assertNull(info.sampleRepairSources);
            }
            releaseFollower.countDown();
            publication.get(10, TimeUnit.SECONDS);
            Assertions.assertEquals(1, followerUpdates.get());
            if (killedDuringFollowerUpdate) {
                Assertions.assertNull(queue.peekReady());
                Assertions.assertFalse(queue.isTracked(repair.columnKey));
            } else {
                Assertions.assertTrue(queue.peekReady().repair.matches(sample));
            }
        } finally {
            releaseFollower.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void testKilledOrdinaryBatchWaitingForPublicationLockDoesNotPublish() throws Exception {
        long tableId = 26;
        AnalysisInfo info = new AnalysisInfoBuilder().setTblId(tableId).setJobType(AnalysisInfo.JobType.SYSTEM)
                .setJobColumns(Collections.emptySet()).build();
        info.sampleRepairAllowed = true;
        OlapAnalysisTask task = new OlapAnalysisTask();
        task.info = info;
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getType()).thenReturn(TableType.OLAP);
        Mockito.when(table.getIndexNameById(1)).thenReturn("idx");
        task.tbl = table;
        ColStatsData sample = new ColStatsData(new ResultRow(Arrays.asList("sample", "0", "1",
                String.valueOf(tableId), "-1", "a", null, "10", "0", "10", "1", "1", "40", "2026-01-01 00:00:00")));
        SampleStatsRepair repair = new SampleStatsRepair(sample, 1, 2, 3);
        AtomicInteger candidates = new AtomicInteger();
        new MockUp<SampleStatsRepair>() {
            @Mock
            SampleStatsRepair forSample(ColStatsData stats, OlapTable olapTable) {
                candidates.incrementAndGet();
                return repair;
            }
        };
        new MockUp<StatisticsUtil>() {
            @Mock
            public boolean enableAutoAnalyzeSampleRepair() {
                return true;
            }
        };
        StatisticsCache cache = Mockito.mock(StatisticsCache.class);
        new MockUp<Env>() {
            @Mock
            public StatisticsCache getStatisticsCache() {
                return cache;
            }

        };
        AnalysisJob job = new AnalysisJob(withPublication(info), Collections.singletonList(task)) {
            @Override
            protected boolean executeWithExceptionOnFail(StmtExecutor stmtExecutor) {
                return Assertions.fail("Killed ordinary batch must not start its INSERT");
            }
        };
        ReentrantLock lock = (ReentrantLock) job.analysisManager.getStatisticsPublishLock(tableId);
        AnalysisManager manager = Mockito.mock(AnalysisManager.class);
        job.analysisManager = manager;

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Assertions.assertTrue(lock.tryLock());
            Future<?> publication;
            try {
                publication = executor.submit(() -> job.appendColumnStats(task, sample, true));
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!lock.hasQueuedThreads() && System.nanoTime() < deadline) {
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
                }
                Assertions.assertTrue(lock.hasQueuedThreads());
                Assertions.assertEquals(1, candidates.get());
                executor.submit(job::markKilled).get(10, TimeUnit.SECONDS);
                publication.get(10, TimeUnit.SECONDS);
            } finally {
                lock.unlock();
            }
            Assertions.assertTrue(job.buf.isEmpty());
            Assertions.assertNull(info.sampleRepairSources);
            Mockito.verifyNoInteractions(cache);
            Mockito.verify(manager, Mockito.never()).getSampleRepairQueue();
            Mockito.verify(manager, Mockito.never()).updateTaskStatus(
                    Mockito.any(), Mockito.eq(AnalysisState.FINISHED), Mockito.anyString(), Mockito.anyLong());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testFailureNotifiesTaskSnapshotsWhenCallbacksCompleteOtherTasks() {
        List<OlapAnalysisTask> tasks = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            OlapAnalysisTask task = new OlapAnalysisTask();
            task.info = new AnalysisInfoBuilder().setTaskId(i).setJobColumns(Collections.emptySet()).build();
            tasks.add(task);
        }
        AnalysisJob job = new AnalysisJob(withPublication(new AnalysisInfoBuilder().build()), tasks);
        job.taskDoneWithoutData(tasks.get(0));
        job.taskDoneWithoutData(tasks.get(1));

        AtomicBoolean completedDuringCancel = new AtomicBoolean();
        new MockUp<BaseAnalysisTask>() {
            @Mock
            public void cancel(Invocation invocation) {
                BaseAnalysisTask cancelling = invocation.getInvokedInstance();
                if (completedDuringCancel.compareAndSet(false, true)) {
                    BaseAnalysisTask completing = job.queryingTask.stream()
                            .filter(task -> task != cancelling).findFirst().get();
                    job.taskDoneWithoutData(completing);
                }
            }
        };
        AtomicBoolean completedDuringStatus = new AtomicBoolean();
        AnalysisManager manager = Mockito.mock(AnalysisManager.class);
        Mockito.doAnswer(invocation -> {
            AnalysisInfo completed = invocation.getArgument(0);
            if ((completed == tasks.get(0).info || completed == tasks.get(1).info)
                    && completedDuringStatus.compareAndSet(false, true)) {
                job.taskDoneWithoutData(job.queryingTask.iterator().next());
            }
            return null;
        }).when(manager).updateTaskStatus(Mockito.any(), Mockito.eq(AnalysisState.FAILED),
                Mockito.anyString(), Mockito.anyLong());
        job.analysisManager = manager;

        job.taskFailed(tasks.get(4), "column scan failed");

        Assertions.assertTrue(completedDuringCancel.get());
        Assertions.assertTrue(completedDuringStatus.get());
        for (OlapAnalysisTask task : tasks) {
            Mockito.verify(manager, Mockito.atLeastOnce()).updateTaskStatus(Mockito.same(task.info),
                    Mockito.eq(AnalysisState.FAILED), Mockito.eq("column scan failed"), Mockito.anyLong());
        }
        Mockito.verify(manager, Mockito.never()).updateTaskStatus(
                Mockito.any(), Mockito.eq(AnalysisState.FINISHED), Mockito.anyString(), Mockito.anyLong());
    }

    private void assertPublicationWithSiblingFailure(OlapAnalysisTask writingTask, OlapAnalysisTask failingTask,
            boolean writeBeforeFailure) {
        List<String> operations = new ArrayList<>();
        List<AnalysisState> states = new ArrayList<>();
        new MockUp<StatisticsUtil>() {
            @Mock
            public int getInsertMergeCount() {
                return 1;
            }
        };
        new MockUp<StmtExecutor>() {
            @Mock
            public void execute() {
                operations.add("insert");
            }
        };
        new MockUp<AnalysisManager>() {
            @Mock
            public void updateTaskStatus(AnalysisInfo info, AnalysisState state, String message, long time) {
                states.add(state);
            }
        };
        new MockUp<StatisticsCache>() {
            @Mock
            void updateLocalColumnStats(ColStatsData data) {
                operations.add("local");
            }

            @Mock
            void sendColumnStatsToFollowers(List<ColStatsData> stats) {
                operations.add("followers");
            }
        };
        AnalysisInfo info = new AnalysisInfoBuilder().setTblId(17).build();
        AnalysisJob job = new AnalysisJob(withPublication(info), Arrays.asList(writingTask, failingTask)) {
            @Override
            protected boolean executeWithExceptionOnFail(StmtExecutor stmtExecutor) throws Exception {
                if (!writeBeforeFailure) {
                    taskFailed(failingTask, "other column failed");
                }
                boolean written = super.executeWithExceptionOnFail(stmtExecutor);
                if (writeBeforeFailure) {
                    taskFailed(failingTask, "other column failed");
                }
                return written;
            }

            @Override
            public void clearTaskMetadata() {}
        };
        job.appendColumnStats(writingTask, new ColStatsData(), false);
        Assertions.assertEquals(Arrays.asList(AnalysisState.FAILED, AnalysisState.FAILED), states);
        Assertions.assertEquals(writeBeforeFailure ? Arrays.asList("insert", "local", "followers")
                : Collections.emptyList(), operations);
        Assertions.assertTrue(job.buf.isEmpty());
    }

    @Test
    public void testPublishesWrittenBatchWhenTaskStatusUpdateThrows() throws Exception {
        long tableId = 25;
        CountDownLatch statusAttempted = new CountDownLatch(1);
        CountDownLatch nextDelivered = new CountDownLatch(1);
        List<String> operations = Collections.synchronizedList(new ArrayList<>());
        IllegalStateException statusFailure = new IllegalStateException("task status update failed");
        ColStatsData data = new ColStatsData();
        OlapAnalysisTask task = new OlapAnalysisTask();
        AnalysisInfo info = new AnalysisInfoBuilder().setTblId(tableId).build();
        AnalysisJob job = new AnalysisJob(withPublication(info), Collections.singletonList(task)) {
            @Override
            protected boolean executeWithExceptionOnFail(StmtExecutor stmtExecutor) {
                operations.add("insert");
                return true;
            }

            @Override
            public void updateTaskState(AnalysisState state, String message) {
                Assertions.assertEquals(AnalysisState.FINISHED, state);
                operations.add("status");
                statusAttempted.countDown();
                throw statusFailure;
            }

            @Override
            public void clearTaskMetadata() {}
        };
        ReentrantLock lock = (ReentrantLock) job.analysisManager.getStatisticsPublishLock(tableId);
        StatisticsCache cache = Env.getCurrentEnv().getStatisticsCache();
        new MockUp<StatisticsCache>() {
            @Mock
            void updateLocalColumnStats(ColStatsData published) {
                Assertions.assertSame(data, published);
                operations.add("local");
            }

            @Mock
            void sendColumnStatsToFollowers(List<ColStatsData> published) {
                Assertions.assertEquals(Collections.singletonList(data), published);
                Assertions.assertFalse(Thread.holdsLock(job));
                Assertions.assertFalse(lock.isHeldByCurrentThread());
                operations.add("followers");
            }
        };
        StatisticsCache.FollowerUpdate previous;
        lock.lock();
        try {
            previous = cache.orderFollowerUpdate(tableId, () -> operations.add("previous"));
        } finally {
            lock.unlock();
        }

        ExecutorService executor = Executors.newSingleThreadExecutor();
        boolean previousDelivered = false;
        try {
            Future<?> publication = executor.submit(() -> job.appendColumnStats(task, data, false));
            Assertions.assertTrue(statusAttempted.await(10, TimeUnit.SECONDS));
            StatisticsCache.FollowerUpdate next;
            Assertions.assertTrue(lock.tryLock(10, TimeUnit.SECONDS));
            try {
                next = cache.orderFollowerUpdate(tableId, () -> {
                    operations.add("next");
                    nextDelivered.countDown();
                });
            } finally {
                lock.unlock();
            }
            next.dispatch();
            previous.run();
            previousDelivered = true;

            ExecutionException error = Assertions.assertThrows(ExecutionException.class,
                    () -> publication.get(10, TimeUnit.SECONDS));
            Assertions.assertSame(statusFailure, error.getCause());
            Assertions.assertTrue(nextDelivered.await(10, TimeUnit.SECONDS));
            Assertions.assertEquals(Arrays.asList("insert", "local", "status", "previous", "followers", "next"),
                    operations);
        } finally {
            if (!previousDelivered) {
                previous.run();
            }
            executor.shutdownNow();
        }
    }

    @Test
    public void testSlowFollowerDoesNotHoldPublishLockAndPreservesOrder() throws Exception {
        long tableId = 15;
        CountDownLatch slowFollower = new CountDownLatch(1);
        CountDownLatch releaseFollower = new CountDownLatch(1);
        CountDownLatch nextLocalUpdate = new CountDownLatch(1);
        List<String> delivered = new ArrayList<>();
        ColStatsData first = new ColStatsData();
        ColStatsData second = new ColStatsData();
        new MockUp<AnalysisJob>() {
            @Mock
            protected boolean executeWithExceptionOnFail(StmtExecutor stmtExecutor) {
                return true;
            }

            @Mock
            public void updateTaskState(AnalysisState state, String msg) {}
        };
        new MockUp<StatisticsCache>() {
            @Mock
            void updateLocalColumnStats(ColStatsData data) {
                if (data == second) {
                    nextLocalUpdate.countDown();
                }
            }

            @Mock
            void sendColumnStatsToFollowers(List<ColStatsData> stats) throws InterruptedException {
                if (stats.get(0) == first) {
                    slowFollower.countDown();
                    Assertions.assertTrue(releaseFollower.await(10, TimeUnit.SECONDS));
                }
                delivered.add(stats.get(0) == first ? "sample" : "injection");
            }
        };
        // A real job repeatedly publishing batches must also release its own monitor for the next task.
        new MockUp<StatisticsUtil>() {
            @Mock
            public int getInsertMergeCount() {
                return 1;
            }
        };
        AnalysisInfo info = new AnalysisInfoBuilder().setTblId(tableId).build();
        OlapAnalysisTask firstTask = new OlapAnalysisTask();
        OlapAnalysisTask secondTask = new OlapAnalysisTask();
        AnalysisJob job = new AnalysisJob(withPublication(info), Arrays.asList(firstTask, secondTask));
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> firstPublish = executor.submit(() -> job.appendColumnStats(firstTask, first, false));
            Assertions.assertTrue(slowFollower.await(10, TimeUnit.SECONDS));
            Lock lock = job.analysisManager.getStatisticsPublishLock(tableId);
            Assertions.assertTrue(lock.tryLock(10, TimeUnit.SECONDS));
            StatisticsCache.FollowerUpdate invalidation;
            try {
                invalidation = Env.getCurrentEnv().getStatisticsCache()
                        .orderFollowerUpdate(tableId, () -> delivered.add("invalidation"));
            } finally {
                lock.unlock();
            }
            invalidation.dispatch();
            Future<?> nextPublish = executor.submit(() -> job.appendColumnStats(secondTask, second, false));
            Assertions.assertTrue(nextLocalUpdate.await(10, TimeUnit.SECONDS));
            Assertions.assertFalse(nextPublish.isDone());
            releaseFollower.countDown();
            firstPublish.get(10, TimeUnit.SECONDS);
            nextPublish.get(10, TimeUnit.SECONDS);
            Assertions.assertEquals(Arrays.asList("sample", "invalidation", "injection"), delivered);
        } finally {
            releaseFollower.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void testDisablingRepairDuringScanPreventsPublication(@Mocked OlapAnalysisTask task) {
        AtomicBoolean enabled = new AtomicBoolean(true);
        AtomicInteger inserts = new AtomicInteger();
        mockRepairTable(1, 16, true, new OlapTable());
        new MockUp<StatisticsUtil>() {
            @Mock
            public boolean enableAutoAnalyzeSampleRepair() {
                return enabled.get();
            }
        };
        new MockUp<AnalysisJob>() {
            @Mock
            protected boolean executeWithExceptionOnFail(StmtExecutor stmtExecutor) {
                inserts.incrementAndGet();
                return true;
            }
        };
        AnalysisInfo info = new AnalysisInfoBuilder().setDBId(1).setTblId(16).build();
        ColStatsData sample = new ColStatsData(new StatsId("sample", 0, 1, 16, -1, "a", null));
        info.sampleRepair = new SampleStatsRepair(sample, 1, 2, 3);
        task.info = info;
        AnalysisJob job = new AnalysisJob(withPublication(info), Collections.singletonList(task));
        enabled.set(false);
        job.appendColumnStats(task, sample, false);
        Assertions.assertEquals(0, inserts.get());
        Assertions.assertTrue(job.buf.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testMissingRepairTablePreventsPublicationAndRetry(boolean databaseExists) {
        long tableId = 18;
        long dbId = 20;
        mockRepairTable(dbId, tableId, databaseExists, null);
        AnalysisInfo info = new AnalysisInfoBuilder().setDBId(dbId).setTblId(tableId).build();
        ColStatsData sample = new ColStatsData(new StatsId("sample", 0, dbId, tableId, -1, "a", null));
        info.sampleRepair = new SampleStatsRepair(sample, 1, 2, 3);
        OlapAnalysisTask task = new OlapAnalysisTask();
        task.info = info;
        AnalysisJob job = new AnalysisJob(withPublication(info), Collections.singletonList(task)) {
            @Override
            protected boolean executeWithExceptionOnFail(StmtExecutor stmtExecutor) {
                return Assertions.fail("Missing sample repair table must prevent publication");
            }
        };
        AnalysisManager manager = Mockito.mock(AnalysisManager.class);
        job.analysisManager = manager;

        job.appendColumnStats(task, sample, false);

        Assertions.assertTrue(info.suppressSampleRepairRetry);
        Assertions.assertTrue(job.buf.isEmpty());
        Mockito.verify(manager).updateTaskStatus(Mockito.same(info), Mockito.eq(AnalysisState.FAILED),
                Mockito.eq("Sample repair was superseded or disabled"), Mockito.anyLong());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testKilledRepairPreventsPublication(boolean killedDuringRevalidation) {
        long tableId = 19;
        long dbId = 20;
        OlapTable table = new OlapTable();
        mockRepairTable(dbId, tableId, true, table);
        AnalysisInfo info = new AnalysisInfoBuilder().setDBId(dbId).setTblId(tableId).build();
        ColStatsData sample = new ColStatsData(new StatsId("sample", 0, dbId, tableId, -1, "a", null));
        info.sampleRepair = new SampleStatsRepair(sample, 1, 2, 3);
        AtomicInteger revalidations = new AtomicInteger();
        new MockUp<SampleStatsRepair>() {
            @Mock
            boolean isCurrent(TableIf actualTable, AnalysisManager manager) {
                Assertions.assertSame(table, actualTable);
                revalidations.incrementAndGet();
                info.suppressSampleRepairRetry = true;
                return true;
            }
        };
        OlapAnalysisTask task = new OlapAnalysisTask();
        task.info = info;
        AnalysisJob job = new AnalysisJob(withPublication(info), Collections.singletonList(task)) {
            @Override
            protected boolean executeWithExceptionOnFail(StmtExecutor stmtExecutor) {
                return Assertions.fail("Killed sample repair must prevent publication");
            }
        };
        AnalysisManager manager = Mockito.mock(AnalysisManager.class);
        info.suppressSampleRepairRetry = !killedDuringRevalidation;
        job.analysisManager = manager;

        job.appendColumnStats(task, sample, false);

        Assertions.assertEquals(killedDuringRevalidation ? 1 : 0, revalidations.get());
        Assertions.assertTrue(job.buf.isEmpty());
        Mockito.verify(manager, Mockito.never()).updateTaskStatus(
                Mockito.any(), Mockito.any(), Mockito.anyString(), Mockito.anyLong());
    }

    private void mockRepairTable(long dbId, long tableId, boolean databaseExists, OlapTable table) {
        Database database = Mockito.mock(Database.class);
        Mockito.when(database.getTable(tableId)).thenReturn(Optional.ofNullable(table));
        new MockUp<InternalCatalog>() {
            @Mock
            public Database getDbNullable(Invocation invocation, long actualDbId) {
                return actualDbId == dbId ? (databaseExists ? database : null) : invocation.proceed(actualDbId);
            }
        };
    }

}
