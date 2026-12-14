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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Pair;
import org.apache.doris.qe.AuditLogHelper;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.QueryState.MysqlStateType;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.statistics.util.StatisticsUtil;

import org.apache.commons.codec.digest.DigestUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;

public class AnalysisJob {

    public static final Logger LOG = LogManager.getLogger(AnalysisJob.class);
    final AnalysisManager.StatisticsPublication statisticsPublication;

    // Keep task transitions and the stop flag independent of the monitor used for batch publication.
    private final Object taskStateLock = new Object();

    protected Set<BaseAnalysisTask> queryingTask;

    protected Set<BaseAnalysisTask> queryFinished;

    protected List<ColStatsData> buf;

    private final List<ColStatsData> pendingCacheUpdates = new ArrayList<>();
    private final Map<Pair<String, String>, SampleStatsRepair> pendingSampleRepairs = new LinkedHashMap<>();

    protected StmtExecutor stmtExecutor;

    protected volatile boolean killed;

    // Guarded by taskStateLock. A cancelled Future can still be scanning partitions or committing an INSERT.
    private int activeWorkers;
    private boolean cleanupPending;

    protected final AnalysisInfo jobInfo;

    protected AnalysisManager analysisManager;

    public AnalysisJob(AnalysisInfo jobInfo, Collection<? extends BaseAnalysisTask> queryingTask) {
        // Recapturing here could accept a baseline read before a concurrent DROP.
        this.statisticsPublication = Objects.requireNonNull(jobInfo.statisticsPublication);
        jobInfo.statisticsPublication = null;
        for (BaseAnalysisTask task : queryingTask) {
            task.job = this;
        }
        this.queryingTask = new HashSet<>(queryingTask);
        this.queryFinished = new HashSet<>();
        this.buf = new ArrayList<>();
        this.jobInfo = jobInfo;
        this.analysisManager = Env.getCurrentEnv().getAnalysisManager();
    }

    public void taskDoneWithoutData(BaseAnalysisTask task) {
        appendBuf(task, Collections.emptyList());
    }

    public void appendBuf(BaseAnalysisTask task, List<ColStatsData> statsData) {
        try (BatchPublication publication = new BatchPublication()) {
            synchronized (this) {
                if (killed) {
                    return;
                }
                if (statsData.isEmpty()) {
                    rememberUnchangedColumn(task);
                }
                finishTask(task, statsData, publication);
            }
        }
    }

    public void appendColumnStats(BaseAnalysisTask task, ColStatsData stats, boolean sampled) {
        try (BatchPublication publication = new BatchPublication()) {
            synchronized (this) {
                if (killed) {
                    return;
                }
                pendingCacheUpdates.add(stats);
                if (sampled && jobInfo.jobType == AnalysisInfo.JobType.SYSTEM && SampleStatsRepair.supports(task.tbl)
                        && stats.isInconsistentAllNullSample()) {
                    LOG.info("Automatic sample missed all non-NULL values, job {}, table {}, index {}, column {}",
                            jobInfo.jobId, stats.statsId.tblId, stats.statsId.idxId, stats.statsId.colId);
                    if (jobInfo.sampleRepairAllowed && StatisticsUtil.enableAutoAnalyzeSampleRepair()) {
                        addPendingSampleRepair(stats, (OlapTable) task.tbl);
                    }
                }
                finishTask(task, Collections.singletonList(stats), publication);
            }
        }
    }

    private void addPendingSampleRepair(ColStatsData stats, OlapTable table) {
        SampleStatsRepair repair = SampleStatsRepair.forSample(stats, table);
        // The index or column may have been dropped while the sample query was running.
        if (repair == null) {
            return;
        }
        String indexName = findIndexName(table, repair.indexId);
        if (indexName != null) {
            pendingSampleRepairs.put(Pair.of(indexName, stats.statsId.colId), repair);
        }
    }

    private void rememberUnchangedColumn(BaseAnalysisTask task) {
        if (!SampleStatsRepair.supports(task.tbl)) {
            return;
        }
        String indexName = findIndexName((OlapTable) task.tbl, task.info.indexId);
        if (indexName == null) {
            return;
        }
        synchronized (taskStateLock) {
            if (!killed) {
                if (jobInfo.sampleRepairUnchangedColumns == null) {
                    jobInfo.sampleRepairUnchangedColumns = new HashSet<>();
                }
                jobInfo.sampleRepairUnchangedColumns.add(Pair.of(indexName, task.info.colName));
            }
        }
    }

    private static String findIndexName(OlapTable table, long indexId) {
        table.readLock();
        try {
            return table.getIndexNameById(indexId == -1 ? table.getBaseIndexId() : indexId);
        } finally {
            table.readUnlock();
        }
    }

    private void finishTask(BaseAnalysisTask task, List<ColStatsData> statsData, BatchPublication publication) {
        boolean allFinished;
        synchronized (taskStateLock) {
            queryingTask.remove(task);
            queryFinished.add(task);
            allFinished = queryingTask.isEmpty();
        }
        buf.addAll(statsData);
        if (allFinished) {
            try {
                flushBuffer(publication);
            } finally {
                if (!killed) {
                    clearTaskMetadata();
                }
            }
        } else if (buf.size() >= StatisticsUtil.getInsertMergeCount()) {
            flushBuffer(publication);
        }
    }

    // The caller closes the publication after releasing both the table lock and the job monitor.
    static final class BatchPublication implements AutoCloseable {
        private Runnable followerUpdate;
        private Runnable repairRegistration;

        @Override
        public void close() {
            try {
                if (followerUpdate != null) {
                    followerUpdate.run();
                }
            } finally {
                if (repairRegistration != null) {
                    repairRegistration.run();
                }
            }
        }
    }

    void updateTaskState(AnalysisState state, String msg) {
        List<BaseAnalysisTask> pending = Collections.emptyList();
        List<BaseAnalysisTask> finished;
        synchronized (taskStateLock) {
            if (state == AnalysisState.FAILED) {
                pending = new ArrayList<>(queryingTask);
            } else if (state != AnalysisState.FINISHED || killed) {
                return;
            }
            finished = new ArrayList<>(queryFinished);
        }
        long time = System.currentTimeMillis();
        for (BaseAnalysisTask task : pending) {
            analysisManager.updateTaskStatus(task.info, state, msg, time);
            cancelTask(task);
        }
        for (BaseAnalysisTask task : finished) {
            analysisManager.updateTaskStatus(task.info, state, msg, time);
        }
    }

    void markKilled() {
        synchronized (taskStateLock) {
            killed = true;
            jobInfo.sampleRepairSources = null;
            jobInfo.sampleRepairUnchangedColumns = null;
        }
    }

    void flushBuffer(BatchPublication publication) {
        try {
            if (!statisticsPublication.publish(() -> killed, () -> publishBufferedStats(publication))) {
                clearBuffer();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while waiting to publish column statistics.", e);
        }
    }

    private void publishBufferedStats(BatchPublication publication) {
        if (jobInfo.sampleRepair != null && !canPublishSampleRepair()) {
            clearFinishedTasks();
            clearBuffer();
            return;
        }
        // A task that needs no new statistics can finish with an empty buffer.
        if (!buf.isEmpty()) {
            String insertStmt = StatisticConstants.INSERT_INTO_COLUMN_STATS_PREFIX;
            StringJoiner values = new StringJoiner(",");
            for (ColStatsData data : buf) {
                values.add(data.toSQL(true));
            }
            insertStmt += values.toString();
            try (AutoCloseConnectContext r = StatisticsUtil.buildConnectContext(false)) {
                ConnectContext context = r.connectContext;
                context.setSqlHash(DigestUtils.md5Hex(insertStmt));
                stmtExecutor = new StmtExecutor(context, insertStmt);
                if (!executeWithExceptionOnFail(stmtExecutor)) {
                    clearFinishedTasks();
                    clearBuffer();
                    return;
                }
            } catch (Exception t) {
                throw new RuntimeException("Failed to analyze: " + t.getMessage());
            }
        }
        // Register committed statistics in table order before updating task state or cleaning up the job.
        StatisticsCache cache = Env.getCurrentEnv().getStatisticsCache();
        if (!pendingCacheUpdates.isEmpty()) {
            List<ColStatsData> published = new ArrayList<>(pendingCacheUpdates);
            publication.followerUpdate = cache.orderFollowerUpdate(
                    jobInfo.tblId, () -> cache.sendColumnStatsToFollowers(published));
        }
        try {
            for (ColStatsData stats : pendingCacheUpdates) {
                cache.updateLocalColumnStats(stats);
            }
            if (!killed && !isSampleRepairStopped()) {
                rememberCommittedSampleRepairs();
                updateTaskState(AnalysisState.FINISHED, "");
                stagePendingSampleRepairs(publication);
            }
            clearFinishedTasks();
        } finally {
            clearBuffer();
        }
    }

    private void rememberCommittedSampleRepairs() {
        if (pendingSampleRepairs.isEmpty()) {
            return;
        }
        Map<Pair<String, String>, String> committed = new HashMap<>();
        pendingSampleRepairs.forEach((key, repair) -> committed.put(key, repair.sourceSignature()));
        synchronized (taskStateLock) {
            if (killed) {
                return;
            }
            if (jobInfo.sampleRepairSources == null) {
                jobInfo.sampleRepairSources = committed;
            } else {
                jobInfo.sampleRepairSources.putAll(committed);
            }
        }
    }

    private boolean canPublishSampleRepair() {
        if (killed || isSampleRepairStopped()) {
            return false;
        }
        boolean current = false;
        if (ownsSampleRepairClaim()) {
            TableIf table = Optional.ofNullable(Env.getCurrentEnv().getCatalogMgr().getCatalog(jobInfo.catalogId))
                    .flatMap(catalog -> catalog.getDb(jobInfo.dbId))
                    .flatMap(db -> db.getTable(jobInfo.tblId))
                    .orElse(null);
            current = jobInfo.sampleRepair.isCurrent(table, analysisManager) && ownsSampleRepairClaim();
        }
        // The repository query can run while KILL ANALYZE marks this repair as stopped.
        if (killed || isSampleRepairStopped()) {
            return false;
        }
        if (!current) {
            jobInfo.suppressSampleRepairRetry = true;
            for (BaseAnalysisTask task : snapshotTasks(queryFinished)) {
                analysisManager.updateTaskStatus(task.info, AnalysisState.FAILED,
                        "Sample repair was superseded or disabled", System.currentTimeMillis());
            }
        }
        return current;
    }

    private boolean ownsSampleRepairClaim() {
        return jobInfo.sampleRepairClaim == null || analysisManager.getSampleRepairQueue()
                .ownsClaim(jobInfo.sampleRepairClaim);
    }

    private boolean isSampleRepairStopped() {
        return jobInfo.sampleRepair != null && jobInfo.suppressSampleRepairRetry;
    }

    private void stagePendingSampleRepairs(BatchPublication publication) {
        if (pendingSampleRepairs.isEmpty()) {
            return;
        }
        synchronized (taskStateLock) {
            if (killed || isSampleRepairStopped()) {
                return;
            }
            SampleRepairQueue queue = analysisManager.getSampleRepairQueue();
            List<SampleRepairRecord> staged = queue.stage(new ArrayList<>(pendingSampleRepairs.values()));
            publication.repairRegistration = () -> {
                synchronized (taskStateLock) {
                    if (killed || isSampleRepairStopped()) {
                        queue.discard(staged);
                    } else {
                        queue.register(staged);
                    }
                }
            };
        }
    }

    private List<BaseAnalysisTask> snapshotTasks(Set<BaseAnalysisTask> tasks) {
        synchronized (taskStateLock) {
            return new ArrayList<>(tasks);
        }
    }

    private void clearFinishedTasks() {
        // The concurrent failure path still needs these tasks to record their FAILED state.
        synchronized (taskStateLock) {
            if (!killed) {
                queryFinished.clear();
            }
        }
    }

    private void clearBuffer() {
        buf.clear();
        pendingCacheUpdates.clear();
        pendingSampleRepairs.clear();
    }

    protected boolean executeWithExceptionOnFail(StmtExecutor stmtExecutor) throws Exception {
        if (killed || isSampleRepairStopped()) {
            return false;
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("execute internal sql: {}", stmtExecutor.getOriginStmt());
        }
        try {
            stmtExecutor.execute();
            QueryState queryState = stmtExecutor.getContext().getState();
            if (queryState.getStateType().equals(MysqlStateType.ERR)) {
                throw new RuntimeException(
                        "Failed to insert : " + stmtExecutor.getOriginStmt().originStmt + "Error msg: "
                                + queryState.getErrorMessage());
            }
            return true;
        } finally {
            AuditLogHelper.logAuditLog(stmtExecutor.getContext(), stmtExecutor.getOriginStmt().originStmt,
                    stmtExecutor.getParsedStmt(), stmtExecutor.getQueryStatisticsForAuditLog(),
                    true);
        }
    }

    boolean switchToSample() {
        synchronized (taskStateLock) {
            if (killed) {
                return false;
            }
            // All columns share one job, including index row counts and sample repair sources.
            jobInfo.analysisMethod = AnalysisInfo.AnalysisMethod.SAMPLE;
            return true;
        }
    }

    boolean startWorker() {
        synchronized (taskStateLock) {
            if (killed) {
                return false;
            }
            activeWorkers++;
            return true;
        }
    }

    void finishWorker() {
        synchronized (taskStateLock) {
            if (--activeWorkers != 0 || !cleanupPending) {
                return;
            }
        }
        clearTaskMetadata();
    }

    void taskFailed(BaseAnalysisTask task, String reason) {
        synchronized (taskStateLock) {
            // An earlier batch can still be notifying followers after its tasks have finished.
            if (killed || (!queryingTask.contains(task) && !queryFinished.contains(task))) {
                return;
            }
            killed = true;
        }
        // Never wait on the writer's monitor or cancel an INSERT that might already have committed.
        try {
            updateTaskState(AnalysisState.FAILED, reason);
        } finally {
            clearTaskMetadata();
        }
    }

    public void cancel() {
        markKilled();
        for (BaseAnalysisTask task : snapshotTasks(queryingTask)) {
            cancelTask(task);
        }
    }

    void cancelTask(BaseAnalysisTask task) {
        try {
            task.cancel();
        } catch (RuntimeException e) {
            LOG.warn("Failed to cancel analysis task {}", task, e);
        }
    }

    void clearTaskMetadata() {
        List<BaseAnalysisTask> tasks;
        synchronized (taskStateLock) {
            if (activeWorkers != 0) {
                cleanupPending = true;
                return;
            }
            jobInfo.sampleRepairSources = null;
            // A synchronous ANALYZE publishes its metadata after the tasks finish.
            if (killed) {
                clearBuffer();
                jobInfo.sampleRepairUnchangedColumns = null;
            }
            tasks = new ArrayList<>(queryingTask);
            tasks.addAll(queryFinished);
        }
        for (BaseAnalysisTask task : tasks) {
            task.info.jobColumns.clear();
            if (task.info.partitionNames != null) {
                task.info.partitionNames.clear();
            }
        }
    }

    public AnalysisInfo getJobInfo() {
        return jobInfo;
    }
}
