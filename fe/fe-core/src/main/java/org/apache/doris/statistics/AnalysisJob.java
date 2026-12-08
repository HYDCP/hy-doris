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
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.locks.Lock;

public class AnalysisJob {

    public static final Logger LOG = LogManager.getLogger(AnalysisJob.class);

    protected Set<BaseAnalysisTask> queryingTask;

    protected Set<BaseAnalysisTask> queryFinished;

    protected List<ColStatsData> buf;

    private final List<ColStatsData> pendingCacheUpdates = new ArrayList<>();
    private final List<SampleStatsRepair> pendingSampleRepairs = new ArrayList<>();

    protected StmtExecutor stmtExecutor;

    protected volatile boolean killed;

    protected long start;

    protected AnalysisInfo jobInfo;

    protected AnalysisManager analysisManager;

    public AnalysisJob(AnalysisInfo jobInfo, Collection<? extends BaseAnalysisTask> queryingTask) {
        for (BaseAnalysisTask task : queryingTask) {
            task.job = this;
        }
        this.queryingTask = Collections.synchronizedSet(new HashSet<>(queryingTask));
        this.queryFinished = Collections.synchronizedSet(new HashSet<>());
        this.buf = new ArrayList<>();
        start = System.currentTimeMillis();
        this.jobInfo = jobInfo;
        this.analysisManager = Env.getCurrentEnv().getAnalysisManager();
    }

    public void taskDoneWithoutData(BaseAnalysisTask task) {
        appendBuf(task, Collections.emptyList());
    }

    public void appendBuf(BaseAnalysisTask task, List<ColStatsData> statsData) {
        Runnable followerUpdate;
        synchronized (this) {
            followerUpdate = finishTask(task, statsData);
        }
        if (followerUpdate != null) {
            followerUpdate.run();
        }
    }

    public void appendColumnStats(BaseAnalysisTask task, ColStatsData stats, boolean sampled) {
        Runnable followerUpdate;
        synchronized (this) {
            pendingCacheUpdates.add(stats);
            if (sampled && jobInfo.jobType == AnalysisInfo.JobType.SYSTEM && SampleStatsRepair.supports(task.tbl)
                    && stats.isInconsistentAllNullSample()) {
                LOG.info("Automatic sample missed all non-NULL values, job {}, table {}, index {}, column {}",
                        jobInfo.jobId, stats.statsId.tblId, stats.statsId.idxId, stats.statsId.colId);
                if (jobInfo.sampleRepairAllowed && StatisticsUtil.enableAutoAnalyzeSampleRepair()) {
                    SampleStatsRepair repair = SampleStatsRepair.forSample(stats, (OlapTable) task.tbl);
                    // The index or column may have been dropped while the sample query was running.
                    if (repair != null) {
                        pendingSampleRepairs.add(repair);
                    }
                }
            }
            followerUpdate = finishTask(task, Collections.singletonList(stats));
        }
        if (followerUpdate != null) {
            followerUpdate.run();
        }
    }

    private Runnable finishTask(BaseAnalysisTask task, List<ColStatsData> statsData) {
        queryingTask.remove(task);
        buf.addAll(statsData);
        queryFinished.add(task);
        if (queryingTask.isEmpty()) {
            try {
                return flushBuffer();
            } finally {
                deregisterJob();
            }
        }
        return buf.size() >= StatisticsUtil.getInsertMergeCount() ? flushBuffer() : null;
    }

    // CHECKSTYLE OFF
    // fallthrough here is expected
    public void updateTaskState(AnalysisState state, String msg) {
        long time = System.currentTimeMillis();
        switch (state) {
            case FAILED:
                for (BaseAnalysisTask task : queryingTask) {
                    analysisManager.updateTaskStatus(task.info, state, msg, time);
                    task.cancel();
                }
                killed = true;
            case FINISHED:
                for (BaseAnalysisTask task : queryFinished) {
                    analysisManager.updateTaskStatus(task.info, state, msg, time);
                }
            default:
                // DO NOTHING
        }
    }

    protected Runnable flushBuffer() {
        if (killed) {
            return null;
        }
        // Serialize replacement of a sampled result with other publications for this table.
        Lock publishLock = analysisManager.getStatisticsPublishLock(jobInfo.tblId);
        publishLock.lock();
        try {
            return publishBufferedStats();
        } finally {
            publishLock.unlock();
        }
    }

    private Runnable publishBufferedStats() {
        if (killed) {
            return null;
        }
        if (jobInfo.sampleRepair != null && !canPublishSampleRepair()) {
            clearBuffer();
            return null;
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
                    clearBuffer();
                    return null;
                }
            } catch (Exception t) {
                throw new RuntimeException("Failed to analyze: " + t.getMessage());
            }
        }
        // A failed sibling task can cancel the job while this batch's INSERT succeeds.
        // Replicate committed statistics even when the job can no longer finish successfully.
        StatisticsCache cache = Env.getCurrentEnv().getStatisticsCache();
        for (ColStatsData stats : pendingCacheUpdates) {
            cache.updateLocalColumnStats(stats);
        }
        if (!killed && !isSampleRepairStopped()) {
            updateTaskState(AnalysisState.FINISHED, "");
            for (SampleStatsRepair repair : pendingSampleRepairs) {
                Env.getCurrentEnv().getStatisticsAutoCollector().enqueueSampleRepair(repair);
            }
        }
        List<ColStatsData> published = new ArrayList<>(pendingCacheUpdates);
        clearBuffer();
        return published.isEmpty() ? null
                : cache.orderFollowerUpdate(jobInfo.tblId, () -> cache.sendColumnStatsToFollowers(published));
    }

    private boolean canPublishSampleRepair() {
        if (isSampleRepairStopped()) {
            return false;
        }
        TableIf table = Optional.ofNullable(Env.getCurrentEnv().getCatalogMgr().getCatalog(jobInfo.catalogId))
                .flatMap(catalog -> catalog.getDb(jobInfo.dbId))
                .flatMap(db -> db.getTable(jobInfo.tblId))
                .orElse(null);
        boolean current = jobInfo.sampleRepair.isCurrent(table, analysisManager);
        // The repository query can run while KILL ANALYZE marks this repair as stopped.
        if (isSampleRepairStopped()) {
            return false;
        }
        if (!current) {
            jobInfo.suppressSampleRepairRetry = true;
            for (BaseAnalysisTask task : queryFinished) {
                analysisManager.updateTaskStatus(task.info, AnalysisState.FAILED,
                        "Sample repair was superseded or disabled", System.currentTimeMillis());
            }
        }
        return current;
    }

    private boolean isSampleRepairStopped() {
        return jobInfo.sampleRepair != null && jobInfo.suppressSampleRepairRetry;
    }

    private void clearBuffer() {
        // The concurrent failure path still needs these tasks to record their FAILED state.
        if (!killed) {
            queryFinished.clear();
        }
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

    public void taskFailed(BaseAnalysisTask task, String reason) {
        try {
            updateTaskState(AnalysisState.FAILED, reason);
            cancel();
        } finally {
            deregisterJob();
        }
    }

    public void cancel() {
        for (BaseAnalysisTask task : queryingTask) {
            task.cancel();
        }
    }

    public void deregisterJob() {
        analysisManager.removeJob(jobInfo.jobId);
        for (BaseAnalysisTask task : queryingTask) {
            task.info.jobColumns.clear();
            if (task.info.partitionNames != null) {
                task.info.partitionNames.clear();
            }
        }
        for (BaseAnalysisTask task : queryFinished) {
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
