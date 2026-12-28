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

package org.apache.doris.alter;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionStateToken;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.FeMetaVersion;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.io.Writable;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.task.AgentBatchTask;
import org.apache.doris.task.AgentTask;
import org.apache.doris.task.AgentTaskExecutor;
import org.apache.doris.task.AgentTaskQueue;
import org.apache.doris.task.AlterInvertedIndexTask;
import org.apache.doris.thrift.TColumn;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TTaskType;

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.gson.annotations.SerializedName;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.List;
import java.util.function.Consumer;


public class IndexChangeJob implements Writable {
    private static final Logger LOG = LogManager.getLogger(IndexChangeJob.class);
    static final int MAX_FAILED_NUM = 10;
    static final int MIN_FAILED_NUM = 3;

    public enum JobState {
        // CHECKSTYLE OFF
        WAITING_TXN, // waiting for previous txns to be finished
        // CHECKSTYLE ON
        RUNNING, // waiting for inverted index tasks finished.
        FINISHED, // job is done
        CANCELLED; // job is cancelled

        public boolean isFinalState() {
            return this == JobState.FINISHED || this == JobState.CANCELLED;
        }
    }

    @SerializedName(value = "jobId")
    private long jobId;
    // The state and the end time are read without a lock by the threads of a backup and a restore and by the one that
    // removes the jobs that expired (isDone, isExpire, mayChangeIndexFilesSince), which must not wait for the job: it
    // holds its own lock while it waits for the lock of the table. So they are volatile, and the job writes them, with
    // the write lock of the table held, in the order that the readers rely on: the state token of the partition is
    // changed (invalidated by a finish, tainted by a cancel), then the message of a cancel and the end time are set,
    // and the state is the last thing that is set. A reader reads the state first: one that sees the job done sees
    // all of that. See markFinished, markCancelled and mayChangeIndexFilesSince.
    @SerializedName(value = "jobState")
    private volatile JobState jobState;

    @SerializedName(value = "dbId")
    private long dbId;
    @SerializedName(value = "tableId")
    private long tableId;
    @SerializedName(value = "tableName")
    private String tableName;
    @SerializedName(value = "partitionId")
    private long partitionId;
    @SerializedName(value = "partitionName")
    private String partitionName;

    @SerializedName(value = "errMsg")
    private String errMsg = "";
    @SerializedName(value = "createTimeMs")
    private long createTimeMs = -1;
    @SerializedName(value = "finishedTimeMs")
    private volatile long finishedTimeMs = -1;
    @SerializedName(value = "watershedTxnId")
    protected long watershedTxnId = -1;

    @SerializedName(value = "isDropOp")
    private boolean isDropOp = false;
    @SerializedName(value = "alterInvertedIndexes")
    private List<Index> alterInvertedIndexes = null;
    @SerializedName(value = "originIndexId")
    private long originIndexId;
    @SerializedName(value = "invertedIndexBatchTask")
    AgentBatchTask invertedIndexBatchTask = new AgentBatchTask();
    @SerializedName(value = "timeoutMs")
    protected long timeoutMs = -1;

    public IndexChangeJob() {
        this.jobId = -1;
        this.dbId = -1;
        this.tableId = -1;
        this.tableName = "";

        this.createTimeMs = System.currentTimeMillis();
        this.jobState = JobState.WAITING_TXN;
    }

    public IndexChangeJob(long jobId, long dbId, long tableId, String tableName, long timeoutMs) throws Exception {
        this.jobId = jobId;
        this.dbId = dbId;
        this.tableId = tableId;
        this.tableName = tableName;

        this.createTimeMs = System.currentTimeMillis();
        this.jobState = JobState.WAITING_TXN;
        this.watershedTxnId = Env.getCurrentGlobalTransactionMgr().getNextTransactionId();
        this.timeoutMs = timeoutMs;
    }

    public long getJobId() {
        return jobId;
    }

    public long getOriginIndexId() {
        return originIndexId;
    }

    public JobState getJobState() {
        return jobState;
    }

    public void setJobState(JobState jobState) {
        this.jobState = jobState;
    }

    public void setPartitionId(long partitionId) {
        this.partitionId = partitionId;
    }

    public void setPartitionName(String partitionName) {
        this.partitionName = partitionName;
    }

    public void setOriginIndexId(long originIndexId) {
        this.originIndexId = originIndexId;
    }

    public void setAlterInvertedIndexInfo(boolean isDropOp, List<Index> alterInvertedIndexes) {
        this.isDropOp = isDropOp;
        this.alterInvertedIndexes = alterInvertedIndexes;
    }

    public boolean hasSameAlterInvertedIndex(boolean isDropOp, List<Index> inputAlterInvertedIndexes) {
        if (this.isDropOp == isDropOp) {
            for (Index inputIndex : inputAlterInvertedIndexes) {
                for (Index existIndex : this.alterInvertedIndexes) {
                    if (inputIndex.getIndexId() == existIndex.getIndexId()) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    public long getDbId() {
        return dbId;
    }

    public long getTableId() {
        return tableId;
    }

    public String getTableName() {
        return tableName;
    }

    public long getPartitionId() {
        return partitionId;
    }

    public String getPartitionName() {
        return partitionName;
    }

    // Takes no lock. The state is read before the end time: a job that is seen done has its end time, see jobState. A
    // job that was seen done before it had one would be taken for one that ended long ago, and be removed at once.
    public boolean isExpire() {
        return isDone() && (System.currentTimeMillis() - finishedTimeMs) / 1000 > Config.history_job_keep_max_second;
    }

    public boolean isDone() {
        return jobState.isFinalState();
    }

    public long getFinishedTimeMs() {
        return finishedTimeMs;
    }

    public void setFinishedTimeMs(long finishedTimeMs) {
        this.finishedTimeMs = finishedTimeMs;
    }

    public boolean isTimeout() {
        return System.currentTimeMillis() - createTimeMs > timeoutMs;
    }

    /**
     * The keyword 'synchronized' only protects 2 methods:
     * run() and cancel()
     * Only these 2 methods can be visited by different thread(internal working thread and user connection thread)
     * So using 'synchronized' to make sure only one thread can run the job at one time.
     *
     * lock order:
     *      synchronized
     *      db lock
     */
    public synchronized void run() {
        if (isTimeout()) {
            cancelImpl("Timeout");
            return;
        }
        try {
            switch (jobState) {
                case WAITING_TXN:
                    runWaitingTxnJob();
                    break;
                case RUNNING:
                    runRunningJob();
                    break;
                default:
                    break;
            }
        } catch (AlterCancelException e) {
            cancelImpl(e.getMessage());
        }
    }

    public final synchronized boolean cancel(String errMsg) {
        return cancelImpl(errMsg);
    }

    /**
     * should be called before executing the job.
     * return false if table is not stable.
     */
    protected boolean checkTableStable(OlapTable tbl) throws AlterCancelException {
        tbl.writeLockOrAlterCancelException();
        try {
            boolean isStable = tbl.isStable(Env.getCurrentSystemInfo(),
                    Env.getCurrentEnv().getTabletScheduler());

            if (!isStable) {
                errMsg = "table is unstable";
                LOG.warn("wait table {} to be stable before doing index change job", tableId);
                return false;
            } else {
                // table is stable
                LOG.info("table {} is stable, start index change job {}", tableId, jobId);
                errMsg = "";
                return true;
            }
        } finally {
            tbl.writeUnlock();
        }
    }

    // Check whether transactions of the given database which txnId is less than 'watershedTxnId' are finished.
    protected boolean isPreviousLoadFinished() throws AnalysisException {
        return Env.getCurrentGlobalTransactionMgr().isPreviousTransactionsFinished(
                watershedTxnId, dbId, Lists.newArrayList(tableId));
    }

    protected void runWaitingTxnJob() throws AlterCancelException {
        Preconditions.checkState(jobState == JobState.WAITING_TXN, jobState);
        try {
            if (!isPreviousLoadFinished()) {
                LOG.info("wait transactions before {} to be finished, inverted index job: {}", watershedTxnId, jobId);
                return;
            }
        } catch (AnalysisException e) {
            throw new AlterCancelException(e.getMessage());
        }

        LOG.info("previous transactions are all finished, begin to send build or delete inverted index file tasks."
                + "job: {}, is delete: {}", jobId, isDropOp);
        Database db = Env.getCurrentInternalCatalog()
                .getDbOrException(dbId, s -> new AlterCancelException("Database " + s + " does not exist"));
        OlapTable olapTable;
        try {
            olapTable = (OlapTable) db.getTableOrMetaException(tableId, TableType.OLAP);
        } catch (MetaNotFoundException e) {
            throw new AlterCancelException(e.getMessage());
        }

        if (!checkTableStable(olapTable)) {
            return;
        }

        olapTable.readLock();
        try {
            List<Column> originSchemaColumns = olapTable.getSchemaByIndexId(originIndexId, true);
            for (Column col : originSchemaColumns) {
                TColumn tColumn = col.toThrift();
                col.setIndexFlag(tColumn, olapTable);
            }
            int originSchemaHash = olapTable.getSchemaHashByIndexId(originIndexId);
            Partition partition = olapTable.getPartition(partitionId);
            MaterializedIndex origIdx = partition.getIndex(originIndexId);
            for (Tablet originTablet : origIdx.getTablets()) {
                long taskSignature = Env.getCurrentEnv().getNextId();
                long originTabletId = originTablet.getId();
                List<Replica> originReplicas = originTablet.getReplicas();
                for (Replica originReplica : originReplicas) {
                    if (originReplica.getBackendIdWithoutException() < 0) {
                        LOG.warn("replica:{}, backendId: {}", originReplica,
                                originReplica.getBackendIdWithoutException());
                        throw new AlterCancelException("originReplica:" + originReplica.getId()
                                + " backendId < 0");
                    }
                    AlterInvertedIndexTask alterInvertedIndexTask = new AlterInvertedIndexTask(
                            originReplica.getBackendIdWithoutException(), db.getId(), olapTable.getId(),
                            partitionId, originIndexId, originTabletId,
                            originSchemaHash, olapTable.getIndexes(),
                            alterInvertedIndexes, originSchemaColumns,
                            isDropOp, taskSignature, jobId);
                    invertedIndexBatchTask.addTask(alterInvertedIndexTask);
                }
            } // end for tablet

            LOG.info("invertedIndexBatchTask:{}", invertedIndexBatchTask);
            AgentTaskQueue.addBatchTask(invertedIndexBatchTask);
            if (!FeConstants.runningUnitTest) {
                AgentTaskExecutor.submit(invertedIndexBatchTask);
            }
        } finally {
            olapTable.readUnlock();
        }
        this.jobState = JobState.RUNNING;
        // DO NOT write edit log here, tasks will be sent again if FE restart or master changed.
        LOG.info("transfer inverted index job {} state to {}", jobId, this.jobState);
    }

    protected void runRunningJob() throws AlterCancelException {
        Preconditions.checkState(jobState == JobState.RUNNING, jobState);
        // must check if db or table still exist first.
        // or if table is dropped, the tasks will never be finished,
        // and the job will be in RUNNING state forever.
        Database db = Env.getCurrentInternalCatalog()
                .getDbOrException(dbId, s -> new AlterCancelException("Database " + s + " does not exist"));
        OlapTable tbl;
        try {
            tbl = (OlapTable) db.getTableOrMetaException(tableId, TableType.OLAP);
        } catch (MetaNotFoundException e) {
            throw new AlterCancelException(e.getMessage());
        }

        if (!invertedIndexBatchTask.isFinished()) {
            LOG.info("inverted index tasks not finished. job: {}, partitionId: {}", jobId, partitionId);
            List<AgentTask> tasks = invertedIndexBatchTask.getUnfinishedTasks(2000);
            for (AgentTask task : tasks) {
                if (task.getFailedTimes() >= MIN_FAILED_NUM) {
                    LOG.warn("alter inverted index task failed: " + task.getErrorMsg());
                    // If error is obtaining lock failed.
                    // we should do more tries.
                    if (task.getErrorCode().equals(TStatusCode.OBTAIN_LOCK_FAILED)) {
                        if (task.getFailedTimes() < MAX_FAILED_NUM) {
                            continue;
                        }
                        throw new AlterCancelException("inverted index tasks failed times reach threshold "
                            + MAX_FAILED_NUM + ", error: " + task.getErrorMsg());
                    }
                    throw new AlterCancelException("inverted index tasks failed times reach threshold "
                        + MIN_FAILED_NUM + ", error: " + task.getErrorMsg());
                }
            }
            return;
        }

        // write the edit log with the write lock of the table held, as the state token changes with it
        tbl.writeLockOrAlterCancelException();
        try {
            onFinished(tbl);
            markFinished(System.currentTimeMillis());

            if (!FeConstants.runningUnitTest) {
                Env.getCurrentEnv().getEditLog().logIndexChangeJob(this);
            }
        } finally {
            tbl.writeUnlock();
        }
        LOG.info("inverted index job finished: {}", jobId);
    }

    /**
     * cancelImpl() can be called any time any place.
     * We need to clean any possible residual of this job.
     */
    protected boolean cancelImpl(String errMsg) {
        if (jobState.isFinalState()) {
            return false;
        }

        cancelInternal();

        // the database or the table may have been dropped, which is a reason to cancel
        OlapTable tbl = getTableNullable();
        if (tbl == null) {
            markCancelled(errMsg, System.currentTimeMillis());
            logCancelledJob();
        } else {
            // The partition is tainted, and then the job is marked cancelled and the edit log written, with the write
            // lock of the table held: the job is not seen done while it waits for the lock, and a thread that sees it
            // done, which takes no lock, sees the partition tainted.
            tbl.writeLock();
            try {
                onCancelled(tbl);
                markCancelled(errMsg, System.currentTimeMillis());
                logCancelledJob();
            } finally {
                tbl.writeUnlock();
            }
        }
        LOG.info("cancel index job {}, err: {}", jobId, errMsg);
        return true;
    }

    // The end of the job, written by a finish and by a cancel, on the master and on replay: after the change of the
    // state token of the partition, the message of a cancel and the end time first, and the state last, which is what
    // a thread that takes no lock reads first (isDone, isExpire, mayChangeIndexFilesSince), see jobState.
    private void markFinished(long finishedTimeMs) {
        setFinishedTimeMs(finishedTimeMs);
        setJobState(JobState.FINISHED);
    }

    private void markCancelled(String errMsg, long finishedTimeMs) {
        this.errMsg = errMsg;
        setFinishedTimeMs(finishedTimeMs);
        setJobState(JobState.CANCELLED);
    }

    private void logCancelledJob() {
        if (!FeConstants.runningUnitTest) {
            Env.getCurrentEnv().getEditLog().logIndexChangeJob(this);
        }
    }

    private void cancelInternal() {
        // clear tasks if has
        AgentTaskQueue.removeBatchTask(invertedIndexBatchTask, TTaskType.ALTER_INVERTED_INDEX);
        // TODO maybe delete already build index files
    }

    private OlapTable getTableNullable() {
        Database db = Env.getCurrentInternalCatalog().getDbNullable(dbId);
        if (db == null) {
            return null;
        }
        return (OlapTable) db.getTableNullable(tableId);
    }

    /**
     * Whether the tasks of the job may change the inverted index files of the replicas of its partition at or after
     * the time. They write or delete the files in place, one replica after the other, while the version stays the
     * same and the table stays NORMAL, so a snapshot taken meanwhile has the files of some replicas as they were and
     * of others as they are, and the state token of the partition does not name them. That is so while the job is not
     * done (the tasks are sent when WAITING_TXN passes to RUNNING, which is not logged, and a new master sends them
     * again), and for a job that ended (finished or cancelled) at or after the time: the tasks of a job that
     * finished are all done by then. The job does not taint the partition for that, see PartitionStateToken: a backup
     * that began at the time records no token of the partition (BackupJob#omitStateTokenOfTaintedPartitions) and a
     * restore does not keep the partition while the job is not done (RestoreReuseJudge#checkIndexChangeJob). The times
     * are those of the clock of the master that set them, see BackupJob#omitStateTokenOfTaintedPartitions.
     *
     * <p>Takes no lock (a caller must not take the lock of the job, which is held while it takes the lock of the
     * table). The state and the end time are volatile, and the job writes them with the write lock of the table held,
     * after the state token of the partition is changed, and the state last (runRunningJob, cancelImpl, and the
     * replay of them, see markFinished and markCancelled). They are read here in the opposite order, the state first:
     * a job that is seen done has its end time and its partition tainted or its token invalidated. A state that is
     * not seen yet is the one of a job that is not done, which is the same: a job that waits for the lock of the
     * table to end is not done.
     */
    public boolean mayChangeIndexFilesSince(long timeMs) {
        return !isDone() || finishedTimeMs >= timeMs;
    }

    /**
     * The job is created: its tasks write or delete the inverted index files of the rowsets of the partition on every
     * replica, in place, one replica after the other, while the version stays the same and the table stays NORMAL, so
     * the id of the job is pending in the state token of the partition until the job ends, see PartitionStateToken.
     * The token is in the image, and the job is not: this is what a restart that loads the image does not forget.
     * Adding the id twice changes nothing. The caller holds the write lock of the table, on the master and on replay.
     * The partition may have been dropped (replay).
     */
    void onCreated(OlapTable tbl) {
        Partition partition = tbl.getPartition(partitionId);
        if (partition != null) {
            PartitionStateToken.addPendingIndexJob(partition, jobId);
        }
    }

    /**
     * The tasks wrote or deleted the inverted index files of the rowsets of the partition on every replica and the
     * version stays the same: the state token no longer names the files, see PartitionStateToken, and the job is no
     * longer pending. The caller holds the write lock of the table, on the master and on replay. The partition may
     * have been dropped after the tasks finished; RECOVER PARTITION taints it.
     */
    private void onFinished(OlapTable tbl) {
        Partition partition = tbl.getPartition(partitionId);
        if (partition != null) {
            PartitionStateToken.invalidateAfterIndexJob(partition, jobId);
        }
    }

    /**
     * Tasks that ran changed the inverted index files of the replicas they reached, and the cancel does not undo
     * them: the replicas of the partition may differ, so the partition is tainted, see PartitionStateToken, and the
     * job is no longer pending. Tainted in any state: the tasks are sent when WAITING_TXN passes to RUNNING, which is
     * not logged, and a new master sends the tasks of a job again, so neither a follower nor a new master can tell
     * whether some ran. The caller holds the write lock of the table, on the master and on replay. The partition may
     * have been dropped.
     */
    private void onCancelled(OlapTable tbl) {
        Partition partition = tbl.getPartition(partitionId);
        if (partition != null) {
            PartitionStateToken.taintAfterIndexJob(partition, jobId);
        }
    }

    public void replay(IndexChangeJob replayedJob) {
        try {
            IndexChangeJob replayedIndexChangeJob = (IndexChangeJob) replayedJob;
            switch (replayedJob.jobState) {
                case WAITING_TXN:
                    replayCreateJob(replayedIndexChangeJob);
                    break;
                case FINISHED:
                    replayRunningJob(replayedIndexChangeJob);
                    break;
                case CANCELLED:
                    replayCancelled(replayedIndexChangeJob);
                    break;
                default:
                    break;
            }
        } catch (MetaNotFoundException e) {
            LOG.warn("[INCONSISTENT META] replay inverted index job failed {}", replayedJob.getJobId(), e);
        }
    }

    private void replayCreateJob(IndexChangeJob replayedJob) throws MetaNotFoundException {
        // resend inverted index task to be. The state token of the partition has the id of the job pending until the
        // job finishes (invalidated) or is cancelled (tainted), see PartitionStateToken.
        replayUnderTableLock(this::onCreated, () -> {
            this.watershedTxnId = replayedJob.watershedTxnId;
            this.jobState = JobState.WAITING_TXN;
        });
        LOG.info("replay waiting_txn inverted index job: {}, table id: {}", jobId, tableId);
    }

    private void replayRunningJob(IndexChangeJob replayedJob) {
        replayUnderTableLock(this::onFinished, () -> markFinished(replayedJob.finishedTimeMs));
        LOG.info("replay finished inverted index job: {} table id: {}", jobId, tableId);
    }

    /**
     * Replay job in CANCELLED state.
     */
    private void replayCancelled(IndexChangeJob replayedJob) {
        cancelInternal();
        replayUnderTableLock(this::onCancelled, () -> markCancelled(replayedJob.errMsg, replayedJob.finishedTimeMs));
        LOG.info("cancel index job {}, err: {}", jobId, errMsg);
    }

    // As on the master, the state token of the partition is changed and then the state of the job, with the write lock
    // of the table held. The table may have been dropped by a log that is replayed later than the one of the job (a
    // cancel after the drop).
    private void replayUnderTableLock(Consumer<OlapTable> changeStateToken, Runnable setState) {
        OlapTable tbl = getTableNullable();
        if (tbl == null) {
            setState.run();
            return;
        }
        tbl.writeLock();
        try {
            changeStateToken.accept(tbl);
            setState.run();
        } finally {
            tbl.writeUnlock();
        }
    }

    public String toJson() {
        return GsonUtils.GSON.toJson(this);
    }

    public static IndexChangeJob read(DataInput in) throws IOException {
        if (Env.getCurrentEnvJournalVersion() < FeMetaVersion.VERSION_122) {
            IndexChangeJob job = new IndexChangeJob();
            job.readFields(in);
            return job;
        } else {
            String json = Text.readString(in);
            return GsonUtils.GSON.fromJson(json, IndexChangeJob.class);
        }
    }

    @Override
    public void write(DataOutput out) throws IOException {
        String json = GsonUtils.GSON.toJson(this, IndexChangeJob.class);
        Text.writeString(out, json);
    }

    protected void readFields(DataInput in) throws IOException {
        if (Env.getCurrentEnvJournalVersion() < FeMetaVersion.VERSION_122) {
            jobId = in.readLong();
            jobState = JobState.valueOf(Text.readString(in));
            dbId = in.readLong();
            tableId = in.readLong();
            tableName = Text.readString(in);
            partitionId = in.readLong();
            partitionName = Text.readString(in);
            errMsg = Text.readString(in);
            createTimeMs = in.readLong();
            finishedTimeMs = in.readLong();
            watershedTxnId = in.readLong();
            isDropOp = in.readBoolean();
            alterInvertedIndexes = Lists.newArrayList();
            int alterInvertedIndexesSize = in.readInt();
            for (int i = 0; i < alterInvertedIndexesSize; ++i) {
                Index alterIndex = Index.read(in);
                alterInvertedIndexes.add(alterIndex);
            }
            originIndexId = in.readLong();
            invertedIndexBatchTask = new AgentBatchTask();
        }
    }

    public String getAlterInvertedIndexesInfo() {
        String info = null;
        List<String> infoList = Lists.newArrayList();
        String invertedIndexChangeInfo = "";
        for (Index invertedIndex : alterInvertedIndexes) {
            invertedIndexChangeInfo += "[" + (isDropOp ? "DROP " : "ADD ") + invertedIndex.toString() + "], ";
        }
        infoList.add(invertedIndexChangeInfo);
        info = Joiner.on(", ").join(infoList.subList(0, infoList.size()));
        return info;
    }

    public void getInfo(List<List<Comparable>> infos) {
        // calc progress first. all index share the same process
        String progress = FeConstants.null_string;
        if (jobState == JobState.RUNNING && invertedIndexBatchTask.getTaskNum() > 0) {
            progress = invertedIndexBatchTask.getFinishedTaskNum() + "/" + invertedIndexBatchTask.getTaskNum();
        }

        List<Comparable> info = Lists.newArrayList();
        info.add(jobId);
        info.add(tableName);
        info.add(partitionName);
        info.add(getAlterInvertedIndexesInfo());
        info.add(TimeUtils.longToTimeStringWithms(createTimeMs));
        info.add(TimeUtils.longToTimeStringWithms(finishedTimeMs));
        info.add(watershedTxnId);
        info.add(jobState.name());
        info.add(errMsg);
        info.add(progress);

        infos.add(info);
    }
}
