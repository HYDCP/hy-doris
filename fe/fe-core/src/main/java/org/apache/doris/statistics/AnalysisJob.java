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
import java.util.Objects;
import java.util.Set;
import java.util.StringJoiner;
import java.util.function.BooleanSupplier;

public class AnalysisJob {

    public static final Logger LOG = LogManager.getLogger(AnalysisJob.class);
    final AnalysisManager.StatisticsPublication statisticsPublication;

    // Keep task transitions and the stop flag independent of the monitor used for batch publication.
    private final Object taskStateLock = new Object();

    protected Set<BaseAnalysisTask> queryingTask;

    protected Set<BaseAnalysisTask> queryFinished;

    protected List<ColStatsData> buf;

    private final List<ColStatsData> pendingCacheUpdates = new ArrayList<>();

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
        appendBuf(task, statsData, false);
    }

    public void appendColumnStats(BaseAnalysisTask task, ColStatsData stats) {
        appendBuf(task, Collections.singletonList(stats), true);
    }

    private void appendBuf(BaseAnalysisTask task, List<ColStatsData> statsData, boolean updateCache) {
        try (BatchPublication publication = new BatchPublication()) {
            synchronized (this) {
                if (killed) {
                    return;
                }
                if (updateCache) {
                    pendingCacheUpdates.addAll(statsData);
                }
                finishTask(task, statsData, publication);
            }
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

        @Override
        public void close() {
            if (followerUpdate != null) {
                followerUpdate.run();
            }
        }
    }

    void updateTaskState(AnalysisState state, String msg) {
        List<BaseAnalysisTask> pending = Collections.emptyList();
        Collection<BaseAnalysisTask> finished;
        synchronized (taskStateLock) {
            if (state == AnalysisState.FAILED) {
                pending = new ArrayList<>(queryingTask);
                finished = new ArrayList<>(queryFinished);
            } else if (state == AnalysisState.FINISHED && !killed) {
                // Detach the committed batch before any task journal or table metadata write can block.
                // A timeout can still win during the INSERT, but cannot fail a batch owned by this publisher.
                finished = queryFinished;
                queryFinished = new HashSet<>();
            } else {
                return;
            }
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
            updateTaskState(AnalysisState.FINISHED, "");
        } finally {
            clearBuffer();
        }
    }

    private void clearBuffer() {
        buf.clear();
        pendingCacheUpdates.clear();
    }

    protected boolean executeWithExceptionOnFail(StmtExecutor stmtExecutor) throws Exception {
        if (killed) {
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
            // Keep counts collected by other columns on the same job.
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
        taskFailed(task, reason, () -> true);
    }

    boolean taskFailed(BaseAnalysisTask task, String reason, BooleanSupplier claimFailure) {
        synchronized (taskStateLock) {
            // Future completion and batch publication can each beat the timeout monitor.
            if (killed || (!queryingTask.contains(task) && !queryFinished.contains(task))
                    || !claimFailure.getAsBoolean()) {
                return false;
            }
            killed = true;
        }
        // Never wait on the writer's monitor or cancel an INSERT that might already have committed.
        try {
            updateTaskState(AnalysisState.FAILED, reason);
            return true;
        } finally {
            clearTaskMetadata();
        }
    }

    public void cancel() {
        List<BaseAnalysisTask> pending;
        synchronized (taskStateLock) {
            killed = true;
            pending = new ArrayList<>(queryingTask);
        }
        for (BaseAnalysisTask task : pending) {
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
        synchronized (taskStateLock) {
            if (activeWorkers != 0) {
                cleanupPending = true;
                return;
            }
            if (killed) {
                clearBuffer();
            }
            // Successful synchronous jobs still need these inputs after the workers finish.
            if (killed || jobInfo.state == AnalysisState.FAILED) {
                jobInfo.clearAnalysisInputs();
            }
        }
    }

    public AnalysisInfo getJobInfo() {
        return jobInfo;
    }
}
