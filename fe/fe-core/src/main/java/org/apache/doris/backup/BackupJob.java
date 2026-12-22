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

package org.apache.doris.backup;

import org.apache.doris.analysis.BackupStmt;
import org.apache.doris.analysis.BackupStmt.BackupContent;
import org.apache.doris.analysis.TableRef;
import org.apache.doris.backup.Status.ErrCode;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FsBroker;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.OdbcTable;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionStateToken;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Resource;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.View;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeMetaVersion;
import org.apache.doris.common.GZIPUtils;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.persist.BarrierLog;
import org.apache.doris.persist.gson.GsonPostProcessable;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.task.AgentBatchTask;
import org.apache.doris.task.AgentTask;
import org.apache.doris.task.AgentTaskExecutor;
import org.apache.doris.task.AgentTaskQueue;
import org.apache.doris.task.ReleaseSnapshotTask;
import org.apache.doris.task.SnapshotTask;
import org.apache.doris.task.UploadTask;
import org.apache.doris.thrift.TFinishTaskRequest;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TTaskType;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Predicates;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Collections2;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.file.FileVisitOption;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;


public class BackupJob extends AbstractJob implements GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(BackupJob.class);
    private static final String TABLE_COMMIT_SEQ_PREFIX = "table_commit_seq:";
    private static final String SNAPSHOT_COMMIT_SEQ = "commit_seq";
    // internal properties of the job (not set by the user), decided when the snapshot tasks are made
    private static final String PROP_LOGICAL_DIGEST_SKIP = "logical_digest_skip";
    private static final String PROP_NO_MANIFEST = "no_manifest";

    public enum BackupJobState {
        PENDING, // Job is newly created. Send snapshot tasks and save copied meta info, then transfer to SNAPSHOTING
        SNAPSHOTING, // Wait for finishing snapshot tasks. When finished, transfer to UPLOAD_SNAPSHOT
        UPLOAD_SNAPSHOT, // Begin to send upload task to BE, then transfer to UPLOADING
        UPLOADING, // Wait for finishing upload tasks. When finished, transfer to SAVE_META
        SAVE_META, // Save copied meta info to local file. When finished, transfer to UPLOAD_INFO
        UPLOAD_INFO, // Upload meta and job info file to repository. When finished, transfer to FINISHED
        FINISHED, // Job is finished.
        CANCELLED // Job is cancelled.
    }

    // all objects which need backup
    @SerializedName("ref")
    private List<TableRef> tableRefs = Lists.newArrayList();

    @SerializedName("st")
    private volatile BackupJobState state;

    @SerializedName("sft")
    private long snapshotFinishedTime = -1;
    @SerializedName("suft")
    private long snapshotUploadFinishedTime = -1;

    // save task id map to the backend it be executed
    private Map<Long, Long> unfinishedTaskIds = Maps.newConcurrentMap();
    // tablet id -> snapshot info
    @SerializedName("si")
    private Map<Long, SnapshotInfo> snapshotInfos = Maps.newConcurrentMap();
    // save all related table[partition] info
    @SerializedName("meta")
    private BackupMeta backupMeta;
    // job info file content
    private BackupJobInfo jobInfo;

    // save the local dir of this backup job
    // after job is done, this dir should be deleted
    private Path localJobDirPath = null;
    // save the local file path of meta info and job info file
    @SerializedName("mifp")
    private String localMetaInfoFilePath = null;
    @SerializedName("jifp")
    private String localJobInfoFilePath = null;
    /**
     * Coordinates local staging-dir lifetime with getSnapshot materialization.
     * Separate from the job state monitor so heavy IO does not block BackupJob.run().
     */
    private final Object localJobDirLock = new Object();
    private int localJobDirReaders = 0;
    private boolean localJobDirCleaned = false;
    // backup properties && table commit seq with table id
    @SerializedName("prop")
    private Map<String, String> properties = Maps.newHashMap();

    // The outcome of the logical digest, for the column LogicalDigest of SHOW BACKUP. Null before it is recorded.
    @SerializedName("ldsm")
    private String logicalDigestSummary;

    // Record table IDs that were dropped during backup
    @SerializedName("dt")
    private Set<Long> droppedTables = ConcurrentHashMap.newKeySet();

    // Record partition IDs that were dropped during backup (tableId -> set of partitionIds)
    @SerializedName("dp")
    private Map<Long, Set<Long>> droppedPartitionsByTable = Maps.newConcurrentMap();

    private long commitSeq = 0;

    public BackupJob() {
        super(JobType.BACKUP);
    }

    public BackupJob(JobType jobType) {
        super(jobType);
        assert jobType == JobType.BACKUP || jobType == JobType.BACKUP_COMPRESSED;
    }

    public BackupJob(String label, long dbId, String dbName, List<TableRef> tableRefs, long timeoutMs,
                     BackupContent content, Env env, long repoId, long commitSeq) {
        super(JobType.BACKUP, label, dbId, dbName, timeoutMs, env, repoId);
        this.tableRefs = tableRefs;
        this.state = BackupJobState.PENDING;
        this.commitSeq = commitSeq;
        properties.put(BackupStmt.PROP_CONTENT, content.name());
        properties.put(SNAPSHOT_COMMIT_SEQ, String.valueOf(commitSeq));
    }

    public BackupJobState getState() {
        return state;
    }

    public BackupMeta getBackupMeta() {
        return backupMeta;
    }

    public BackupJobInfo getJobInfo() {
        return jobInfo;
    }

    public String getLocalJobInfoFilePath() {
        return localJobInfoFilePath;
    }

    public String getLocalMetaInfoFilePath() {
        return localMetaInfoFilePath;
    }

    // Whether to compute the SHA-256 of the snapshot files when making snapshots, for the manifest of a backup
    // kept on local (the http download path). The files uploaded to a remote repository always have it.
    public void setManifestDigest(boolean manifestDigest) {
        properties.put(BackupStmt.PROP_MANIFEST_DIGEST, String.valueOf(manifestDigest));
    }

    public boolean isManifestDigest() {
        return Boolean.parseBoolean(properties.get(BackupStmt.PROP_MANIFEST_DIGEST));
    }

    // Whether the job writes no manifest (enable_backup_manifest was false when the snapshot tasks were made).
    private boolean isManifestDisabled() {
        return Boolean.parseBoolean(properties.get(PROP_NO_MANIFEST));
    }

    // Whether the backend computes the logical digest of each tablet in the snapshot task, and the job info records
    // it per tablet. Local (non cloud) tablets only.
    public void setLogicalDigest(boolean logicalDigest) {
        properties.put(BackupStmt.PROP_LOGICAL_DIGEST, String.valueOf(logicalDigest));
    }

    public boolean isLogicalDigest() {
        return Boolean.parseBoolean(properties.get(BackupStmt.PROP_LOGICAL_DIGEST));
    }

    // Why the job does not record the logical digest although it is asked to (e.g. TOO_MANY_TABLETS:<n>><limit>),
    // null if it records it. Decided when the snapshot tasks are made, see Config.backup_logical_digest_max_tablets.
    public String getLogicalDigestSkipReason() {
        return properties.get(PROP_LOGICAL_DIGEST_SKIP);
    }

    /**
     * Whether the backend computes the logical digest of the tablets of the table in the snapshot task. A duplicate
     * table, and a unique merge-on-write table without a sequence column (the version 2 digest, whatever the value of
     * restore_reuse_mow: the backup must have it when the switch is turned on later), are computed. A merge-on-write
     * table or a unique merge-on-read table with a sequence column has no digest. A unique merge-on-read table is not
     * reused by a restore unless the source cluster allows the hidden state models
     * (restore_reuse_allow_hidden_state_models), so its digest is neither computed nor recorded otherwise. An aggregate
     * table has none: the backend digests the duplicate and the unique tables only (restore_digest.cpp build_plan
     * answers NOT_SUPPORTED for the others), and a restore never reuses an aggregate table (AGGREGATE_TABLE), so it is
     * not asked for it, and its tablets are counted as not asked, not as without a digest, in the LogicalDigest column
     * of SHOW BACKUP. This only leaves out a flag of the snapshot task, which every backend accepts: a backend that is
     * asked anyway (a job of an older frontend) answers NOT_SUPPORTED, which never fails the snapshot, and a restore
     * treats a tablet without a digest as before.
     */
    private boolean computeLogicalDigestInSnapshot(OlapTable table) {
        if (!isLogicalDigest() || Config.isCloudMode() || getLogicalDigestSkipReason() != null) {
            return false;
        }
        if (table.getKeysType() == KeysType.DUP_KEYS) {
            return true;
        }
        if (table.getKeysType() != KeysType.UNIQUE_KEYS) {
            return false;
        }
        if (table.hasSequenceCol() || table.getSequenceMapCol() != null) {
            // the backend answers NOT_SUPPORTED for a unique table with a sequence column, merge-on-write or
            // merge-on-read (restore_digest.cpp build_plan), and a restore never reuses one
            return false;
        }
        if (table.getEnableUniqueKeyMergeOnWrite()) {
            return true;
        }
        return Config.restore_reuse_allow_hidden_state_models;
    }

    private boolean computeDigestInSnapshot() {
        return repoId == Repository.KEEP_ON_LOCAL_REPO_ID && isManifestDigest() && !isManifestDisabled();
    }

    // What SHOW BACKUP shows in the column LogicalDigest.
    private String getLogicalDigestStatus() {
        if (!isLogicalDigest()) {
            return "OFF";
        }
        String skipReason = getLogicalDigestSkipReason();
        if (skipReason != null) {
            return "SKIPPED:" + skipReason;
        }
        return logicalDigestSummary != null ? logicalDigestSummary : "ON";
    }

    public BackupContent getContent() {
        if (properties.containsKey(BackupStmt.PROP_CONTENT)) {
            return BackupStmt.BackupContent.valueOf(properties.get(BackupStmt.PROP_CONTENT).toUpperCase());
        }
        return BackupContent.ALL;
    }

    private synchronized boolean tryNewTabletSnapshotTask(SnapshotTask task) {
        Table table = env.getInternalCatalog().getTableByTableId(task.getTableId());
        if (table == null) {
            return false;
        }
        OlapTable tbl = (OlapTable) table;
        tbl.readLock();
        try {
            if (tbl.getId() != task.getTableId()) {
                return false;
            }
            Partition partition = tbl.getPartition(task.getPartitionId());
            if (partition == null) {
                return false;
            }
            MaterializedIndex index = partition.getIndex(task.getIndexId());
            if (index == null) {
                return false;
            }
            Tablet tablet = index.getTablet(task.getTabletId());
            if (tablet == null) {
                return false;
            }
            Replica replica = chooseReplica(tablet, task.getVersion());
            if (replica == null) {
                return false;
            }

            //clear old task
            AgentTaskQueue.removeTaskOfType(TTaskType.MAKE_SNAPSHOT, task.getSignature());
            unfinishedTaskIds.remove(task.getSignature());
            taskProgress.remove(task.getSignature());
            taskErrMsg.remove(task.getSignature());

            long signature = env.getNextId();
            long beId = replica.getBackendIdWithoutException();
            SnapshotTask newTask = new SnapshotTask(null, beId, signature,
                    task.getJobId(), task.getDbId(), tbl.getId(), task.getPartitionId(),
                    task.getIndexId(), task.getTabletId(),
                    task.getVersion(),
                    task.getSchemaHash(), timeoutMs, false /* not restore task */);
            newTask.setComputeDigest(computeDigestInSnapshot());
            // the same as the task it replaces
            newTask.setComputeLogicalDigest(task.isComputeLogicalDigest());
            newTask.setWriteManifest(task.isWriteManifest());
            unfinishedTaskIds.put(signature, beId);

            //send task
            AgentBatchTask batchTask = new AgentBatchTask(newTask);
            AgentTaskQueue.addTask(newTask);
            AgentTaskExecutor.submit(batchTask);

        } finally {
            tbl.readUnlock();
        }

        return true;
    }

    private boolean handleTabletMissing(SnapshotTask task) {
        LOG.info("handleTabletMissing task: {}", task);
        Table table = env.getInternalCatalog().getTableByTableId(task.getTableId());
        if (table == null) {
            // Table was dropped (including cases where database was dropped)
            droppedTables.add(task.getTableId());
            LOG.info("table {} marked as dropped during backup. {}", task.getTableId(), this);
            return true;
        }

        if (!(table instanceof OlapTable)) {
            return false;
        }

        OlapTable olapTable = (OlapTable) table;
        olapTable.readLock();
        try {
            Partition partition = olapTable.getPartition(task.getPartitionId());
            if (partition == null) {
                // Partition was dropped or truncated (partition ID changed)
                droppedPartitionsByTable.computeIfAbsent(task.getTableId(), k -> ConcurrentHashMap.newKeySet())
                                       .add(task.getPartitionId());
                LOG.info("partition {} from table {} marked as dropped during backup (dropped or truncated). {}",
                        task.getPartitionId(), task.getTableId(), this);
                return true;
            }

            // If partition still exists, tablet missing is caused by other reasons
            return false;
        } finally {
            olapTable.readUnlock();
        }
    }

    public synchronized boolean finishTabletSnapshotTask(SnapshotTask task, TFinishTaskRequest request) {
        Preconditions.checkState(task.getJobId() == jobId);

        if (request.getTaskStatus().getStatusCode() != TStatusCode.OK) {
            taskErrMsg.put(task.getSignature(), Joiner.on(",").join(request.getTaskStatus().getErrorMsgs()));
            // snapshot task could not finish if status_code is OLAP_ERR_VERSION_ALREADY_MERGED,
            // so cancel this job
            if (request.getTaskStatus().getStatusCode() == TStatusCode.OLAP_ERR_VERSION_ALREADY_MERGED) {
                status = new Status(ErrCode.OLAP_VERSION_ALREADY_MERGED,
                        "make snapshot failed, version already merged");
                cancelInternal();
            }

            if (request.getTaskStatus().getStatusCode() == TStatusCode.TABLET_MISSING) {
                if (handleTabletMissing(task)) {
                    // Successfully handled drop case, remove from task queue
                    taskProgress.remove(task.getSignature());
                    taskErrMsg.remove(task.getSignature());
                    Long oldValue = unfinishedTaskIds.remove(task.getSignature());
                    // it may be the last task the state waits for, like a finished one
                    nudgeIfIdle(oldValue != null && unfinishedTaskIds.isEmpty());
                    return oldValue != null;
                } else {
                    // Not caused by drop, follow original logic
                    if (!tryNewTabletSnapshotTask(task)) {
                        status = new Status(ErrCode.NOT_FOUND,
                                "make snapshot failed, failed to get tablet, table will be dropped or truncated");
                        cancelInternal();
                    }
                }
            }

            if (request.getTaskStatus().getStatusCode() == TStatusCode.NOT_IMPLEMENTED_ERROR) {
                status = new Status(ErrCode.COMMON_ERROR,
                    "make snapshot failed, currently not support backup tablet with cooldowned remote data");
                cancelInternal();
            }

            return false;
        }

        Preconditions.checkState(request.isSetSnapshotPath());
        Preconditions.checkState(request.isSetSnapshotFiles());
        // snapshot path does not contains last 'tablet_id' and 'schema_hash' dir
        // eg:
        //      /path/to/your/be/data/snapshot/20180410102311.0.86400/
        // Full path will look like:
        //      /path/to/your/be/data/snapshot/20180410102311.0.86400/10006/352781111/
        SnapshotInfo info = new SnapshotInfo(task.getDbId(), task.getTableId(), task.getPartitionId(),
                task.getIndexId(), task.getTabletId(), task.getBackendId(),
                task.getSchemaHash(), request.getSnapshotPath(),
                request.getSnapshotFiles());
        // the root of the manifest written with the snapshot. For a remote repository, it is replaced by the root
        // of the manifest uploaded by the upload task.
        if (request.isSetManifestRoot()) {
            info.setManifestRoot(request.getManifestRoot());
        }
        // The logical digest never fails the snapshot: NOT_SUPPORTED and errors are recorded as the reason why
        // the tablet has no digest.
        if (task.isComputeLogicalDigest()) {
            info.setLogicalDigest(LogicalDigestInfo.fromThrift(
                    request.isSetLogicalDigest() ? request.getLogicalDigest() : null));
            // the decomposed digest file is optional: a tablet without one (unique MoR, ...) just has no root
            if (request.isSetLogicalDigest() && request.getLogicalDigest().isSetPrefixRoot()) {
                info.setPrefixDigestRoot(request.getLogicalDigest().getPrefixRoot());
            }
        }

        snapshotInfos.put(task.getTabletId(), info);
        taskProgress.remove(task.getSignature());
        taskErrMsg.remove(task.getSignature());
        Long oldValue = unfinishedTaskIds.remove(task.getSignature());
        if (LOG.isDebugEnabled()) {
            LOG.debug("get finished snapshot info: {}, unfinished tasks num: {}, remove result: {}. {}",
                    info, unfinishedTaskIds.size(), (oldValue != null), this);
        }

        nudgeIfIdle(oldValue != null && unfinishedTaskIds.isEmpty());
        return oldValue != null;
    }

    public synchronized boolean finishSnapshotUploadTask(UploadTask task, TFinishTaskRequest request) {
        Preconditions.checkState(task.getJobId() == jobId);

        if (request.getTaskStatus().getStatusCode() != TStatusCode.OK) {
            taskErrMsg.put(task.getSignature(), Joiner.on(",").join(request.getTaskStatus().getErrorMsgs()));
            return false;
        }

        Preconditions.checkState(request.isSetTabletFiles());
        Map<Long, List<String>> tabletFileMap = request.getTabletFiles();
        if (tabletFileMap.isEmpty()) {
            LOG.warn("upload snapshot files failed because nothing is uploaded. be: {}. {}",
                     task.getBackendId(), this);
            return false;
        }

        // remove checksum suffix in reported file name before checking files
        Map<Long, List<String>> newTabletFileMap = Maps.newHashMap();
        for (Map.Entry<Long, List<String>> entry : tabletFileMap.entrySet()) {
            List<String> files = entry.getValue().stream()
                    .map(name -> Repository.decodeFileNameWithChecksum(name).first).collect(Collectors.toList());
            newTabletFileMap.put(entry.getKey(), files);
        }

        // check if uploaded files are correct
        for (long tabletId : newTabletFileMap.keySet()) {
            SnapshotInfo info = snapshotInfos.get(tabletId);
            List<String> tabletFiles = info.getFiles();
            List<String> uploadedFiles = newTabletFileMap.get(tabletId);

            if (tabletFiles.size() != uploadedFiles.size()) {
                LOG.warn("upload snapshot files failed because file num is wrong. "
                        + "expect: {}, actual:{}, tablet: {}, be: {}. {}",
                         tabletFiles.size(), uploadedFiles.size(), tabletId, task.getBackendId(), this);
                return false;
            }

            if (!Collections2.filter(tabletFiles, Predicates.not(Predicates.in(uploadedFiles))).isEmpty()) {
                LOG.warn("upload snapshot files failed because file is different. "
                        + "expect: [{}], actual: [{}], tablet: {}, be: {}. {}",
                         tabletFiles, uploadedFiles, tabletId, task.getBackendId(), this);
                return false;
            }

            // reset files in snapshot info with checksum filename
            info.setFiles(tabletFileMap.get(tabletId));
            // the root of the manifest uploaded next to the files. Absent if the backend is an old version, then the
            // job has no manifest.
            info.setManifestRoot(request.isSetManifestRoots() ? request.getManifestRoots().get(tabletId) : null);
            // the decomposed digest file uploaded next to the files, only a tablet which had one has a root.
            if (info.getPrefixDigestRoot() != null) {
                info.setPrefixDigestRoot(request.isSetPrefixDigestRoots()
                        ? request.getPrefixDigestRoots().get(tabletId) : null);
            }
        }

        taskProgress.remove(task.getSignature());
        Long oldValue = unfinishedTaskIds.remove(task.getSignature());
        taskErrMsg.remove(task.getSignature());
        if (LOG.isDebugEnabled()) {
            LOG.debug("get finished upload snapshot task, unfinished tasks num: {}, remove result: {}. {}",
                    unfinishedTaskIds.size(), (oldValue != null), this);
        }
        nudgeIfIdle(oldValue != null && unfinishedTaskIds.isEmpty());
        return oldValue != null;
    }

    @Override
    public synchronized void replayRun() {
        // Checkpoint replay only reconstructs state for the image. Writing staging files
        // here recreates directories that were already cleaned by the serving FE.
        if (state == BackupJobState.SAVE_META && !Env.isCheckpointThread()) {
            saveMetaInfo(true);
        }
    }

    @Override
    public synchronized void replayCancel() {
        // nothing to do
    }

    @Override
    public boolean isPending() {
        return state == BackupJobState.PENDING;
    }

    @Override
    public boolean isCancelled() {
        return state == BackupJobState.CANCELLED;
    }

    @Override
    public boolean isFinished() {
        return state == BackupJobState.FINISHED;
    }

    @Override
    public synchronized Status updateRepo(Repository repo) {
        this.repo = repo;

        if (this.state == BackupJobState.UPLOADING) {
            for (Map.Entry<Long, Long> entry : unfinishedTaskIds.entrySet()) {
                long signature = entry.getKey();
                long beId = entry.getValue();
                AgentTask task = AgentTaskQueue.getTask(beId, TTaskType.UPLOAD, signature);
                if (task == null || task.getTaskType() != TTaskType.UPLOAD) {
                    continue;
                }
                ((UploadTask) task).updateBrokerProperties(
                        repo.getRemoteFileSystem().getStorageProperties().getBackendConfigProperties());
                AgentTaskQueue.updateTask(beId, TTaskType.UPLOAD, signature, task);
            }
            LOG.info("finished to update upload job properties. {}", this);
        }
        LOG.info("finished to update repo of job. {}", this);
        return Status.OK;
    }

    // Polling the job state and do the right things.
    @Override
    public synchronized void run() {
        if (state == BackupJobState.FINISHED || state == BackupJobState.CANCELLED) {
            return;
        }

        // check timeout
        if (System.currentTimeMillis() - createTime > timeoutMs) {
            status = new Status(ErrCode.TIMEOUT, "");
            cancelInternal();
            return;
        }

        // get repo if not set
        if (repo == null && repoId != Repository.KEEP_ON_LOCAL_REPO_ID) {
            repo = env.getBackupHandler().getRepoMgr().getRepo(repoId);
            if (repo == null) {
                status = new Status(ErrCode.COMMON_ERROR, "failed to get repository: " + repoId);
                cancelInternal();
                return;
            }
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("run backup job: {}", this);
        }

        if (state == BackupJobState.PENDING) {
            String pausedLabel = DebugPointUtil.getDebugParamOrDefault("FE.PAUSE_PENDING_BACKUP_JOB", "");
            if (!pausedLabel.isEmpty() && label.startsWith(pausedLabel)) {
                LOG.info("pause pending backup job by debug point: {}", this);
                return;
            }
        }

        // run job base on current state. With backup_restore_merge_idle_ticks the next state is run in this round
        // as well when the state reached waits for nothing (status is not reset: a failure ends the round as before).
        int steps = 0;
        do {
            BackupJobState before = state;
            switch (state) {
                case PENDING:
                    prepareAndSendSnapshotTask();
                    break;
                case SNAPSHOTING:
                    waitingAllSnapshotsFinished();
                    break;
                case UPLOAD_SNAPSHOT:
                    uploadSnapshot();
                    break;
                case UPLOADING:
                    waitingAllUploadingFinished();
                    break;
                case SAVE_META:
                    saveMetaInfo(false);
                    break;
                case UPLOAD_INFO:
                    uploadMetaAndJobInfoFile();
                    break;
                default:
                    break;
            }
            if (!Config.backup_restore_merge_idle_ticks || !status.ok() || state == before || isWaitingState()
                    || ++steps >= MAX_MERGED_STEPS_BACKUP) {
                break;
            }
            LOG.info("go on with state {} in the same round. {}", state, this);
        } while (true);

        // we don't want to cancel the job if we already in state UPLOAD_INFO,
        // which is the final step of backup job. just retry it.
        // if it encounters some unrecoverable errors, just retry it until timeout.
        if (!status.ok() && state != BackupJobState.UPLOAD_INFO) {
            cancelInternal();
        }
    }

    // Whether the state waits for the backends (or is done): the next round looks again, nothing to run now.
    private boolean isWaitingState() {
        switch (state) {
            case SNAPSHOTING:
            case UPLOADING:
                return !unfinishedTaskIds.isEmpty();
            case FINISHED:
            case CANCELLED:
                return true;
            default:
                return false;
        }
    }

    // cancel by user
    @Override
    public synchronized Status cancel() {
        if (isDone()) {
            return new Status(ErrCode.COMMON_ERROR,
                    "Job with label " + label + " can not be cancelled. state: " + state);
        }

        status = new Status(ErrCode.COMMON_ERROR, "user cancelled");
        cancelInternal();
        return Status.OK;
    }

    @Override
    public boolean isDone() {
        return state == BackupJobState.FINISHED || state == BackupJobState.CANCELLED;
    }

    private void prepareAndSendSnapshotTask() {
        Database db = env.getInternalCatalog().getDbNullable(dbId);
        if (db == null) {
            status = new Status(ErrCode.NOT_FOUND, "database " + dbId + " does not exist");
            return;
        }

        // generate job id
        jobId = env.getNextId();
        unfinishedTaskIds.clear();
        taskProgress.clear();
        taskErrMsg.clear();
        // decided again whenever the tasks are made again (e.g. after a restart)
        properties.remove(PROP_LOGICAL_DIGEST_SKIP);
        properties.remove(PROP_NO_MANIFEST);
        logicalDigestSummary = null;
        if (!Config.enable_backup_manifest) {
            properties.put(PROP_NO_MANIFEST, "true");
        }
        // copy all related schema at this moment
        List<Table> copiedTables = Lists.newArrayList();
        List<Resource> copiedResources = Lists.newArrayList();
        AgentBatchTask batchTask = new AgentBatchTask(Config.backup_restore_batch_task_num_per_rpc);
        // Track if we have any valid tables for backup
        boolean hasValidTables = false;
        for (TableRef tableRef : tableRefs) {
            String tblName = tableRef.getName().getTbl();
            Table tbl = db.getTableNullable(tblName);
            if (tbl == null) {
                // Table was dropped, skip it and continue with other tables
                LOG.info("table {} does not exist, it was dropped during backup preparation, skip it. {}",
                        tblName, this);
                continue;
            }
            hasValidTables = true;
            if (tbl.getType() == TableType.OLAP && getContent() == BackupContent.ALL) {
                // a partition whose state token was invalidated gets a new one before the versions are taken
                env.namePartitionsWithoutStateToken(db, (OlapTable) tbl);
            }
            tbl.readLock();
            try {
                switch (tbl.getType()) {
                    case MATERIALIZED_VIEW:
                        break;
                    case OLAP:
                        OlapTable olapTable = (OlapTable) tbl;
                        checkOlapTable(olapTable, tableRef);
                        if (getContent() == BackupContent.ALL) {
                            prepareSnapshotTaskForOlapTableWithoutLock(db, (OlapTable) tbl, tableRef, batchTask);
                        }
                        prepareBackupMetaForOlapTableWithoutLock(tableRef, olapTable, copiedTables);
                        break;
                    case VIEW:
                        prepareBackupMetaForViewWithoutLock((View) tbl, copiedTables);
                        break;
                    case ODBC:
                        prepareBackupMetaForOdbcTableWithoutLock((OdbcTable) tbl, copiedTables, copiedResources);
                        break;
                    default:
                        status = new Status(ErrCode.COMMON_ERROR,
                                "backup job does not support this type of table " + tblName);
                        return;
                }
            } finally {
                tbl.readUnlock();
            }

            // Avoid submitting a lot of tasks but cancel them immediately.
            if (!status.ok()) {
                return;
            }
        }
        // If no valid tables found, cancel the job
        if (!hasValidTables) {
            status = new Status(ErrCode.NOT_FOUND, "no valid tables found for backup");
            return;
        }
        // Limit the max num of tablets involved in a backup job, to avoid OOM.
        if (unfinishedTaskIds.size() > Config.max_backup_tablets_per_job) {
            String msg = String.format("the num involved tablets %d exceeds the limit %d, "
                    + "which might cause the FE OOM, change config `max_backup_tablets_per_job` "
                    + "to change this limitation",
                    unfinishedTaskIds.size(), Config.max_backup_tablets_per_job);
            LOG.warn(msg);
            status = new Status(ErrCode.COMMON_ERROR, msg);
            return;
        }

        // Too many tablets: do not compute and record the logical digest (nor the decomposed digest), the backup
        // itself is not affected.
        long digestLimit = Config.backup_logical_digest_max_tablets;
        if (isLogicalDigest() && !Config.isCloudMode() && digestLimit > 0 && unfinishedTaskIds.size() > digestLimit) {
            String reason = String.format("TOO_MANY_TABLETS:%d>%d", unfinishedTaskIds.size(), digestLimit);
            properties.put(PROP_LOGICAL_DIGEST_SKIP, reason);
            for (AgentTask task : batchTask.getAllTasks()) {
                ((SnapshotTask) task).setComputeLogicalDigest(false);
            }
            LOG.info("the logical digest is not recorded: {}, change config `backup_logical_digest_max_tablets` to "
                    + "change this limitation. {}", reason, this);
        }

        backupMeta = new BackupMeta(copiedTables, copiedResources);

        // send tasks
        for (AgentTask task : batchTask.getAllTasks()) {
            AgentTaskQueue.addTask(task);
        }
        AgentTaskExecutor.submit(batchTask);

        state = BackupJobState.SNAPSHOTING;

        // DO NOT write log here, state will be reset to PENDING after FE restart. Then all snapshot tasks
        // will be re-generated and be sent again
        LOG.info("finished to send snapshot tasks to backend. {}", this);
    }

    private void checkOlapTable(OlapTable olapTable, TableRef backupTableRef) {
        olapTable.readLock();
        try {
            // check backup table again
            if (backupTableRef.getPartitionNames() != null) {
                for (String partName : backupTableRef.getPartitionNames().getPartitionNames()) {
                    Partition partition = olapTable.getPartition(partName);
                    if (partition == null) {
                        status = new Status(ErrCode.NOT_FOUND, "partition " + partName
                                + " does not exist  in table" + backupTableRef.getName().getTbl());
                        return;
                    }
                }
            }
        }  finally {
            olapTable.readUnlock();
        }
    }

    private void prepareSnapshotTaskForOlapTableWithoutLock(Database db, OlapTable olapTable,
            TableRef backupTableRef, AgentBatchTask batchTask) {
        // Add barrier editlog for barrier commit seq
        long dbId = db.getId();
        String dbName = db.getFullName();
        long tableId = olapTable.getId();
        String tableName = olapTable.getName();
        BarrierLog barrierLog = new BarrierLog(dbId, dbName, tableId, tableName);
        long commitSeq = env.getEditLog().logBarrier(barrierLog);
        // format as "table:{tableId}"
        String tableKey = String.format("%s%d", TABLE_COMMIT_SEQ_PREFIX, olapTable.getId());
        properties.put(tableKey, String.valueOf(commitSeq));

        // check backup table again
        if (backupTableRef.getPartitionNames() != null) {
            for (String partName : backupTableRef.getPartitionNames().getPartitionNames()) {
                Partition partition = olapTable.getPartition(partName, false); // exclude tmp partitions
                if (partition == null) {
                    if (olapTable.getPartition(partName, true) != null) {
                        status = new Status(ErrCode.NOT_FOUND, "backup tmp partition " + partName
                                + " in table " + backupTableRef.getName().getTbl() + " is not supported");
                    } else {
                        status = new Status(ErrCode.NOT_FOUND, "partition " + partName
                                + " does not exist in table " + backupTableRef.getName().getTbl());
                    }
                    return;
                }
            }
        }

        // create snapshot tasks
        List<Partition> partitions = Lists.newArrayList();
        if (backupTableRef.getPartitionNames() == null) {
            partitions.addAll(olapTable.getPartitions()); // no temp partitions in OlapTable.getPartitions()
        } else {
            for (String partName : backupTableRef.getPartitionNames().getPartitionNames()) {
                Partition partition = olapTable.getPartition(partName, false);  // exclude tmp partitions
                partitions.add(partition);
            }
        }

        // snapshot partitions
        for (Partition partition : partitions) {
            long visibleVersion = partition.getVisibleVersion();
            List<MaterializedIndex> indexes = partition.getMaterializedIndices(IndexExtState.VISIBLE);
            for (MaterializedIndex index : indexes) {
                int schemaHash = olapTable.getSchemaHashByIndexId(index.getId());
                List<Tablet> tablets = index.getTablets();
                for (Tablet tablet : tablets) {
                    Replica replica = chooseReplica(tablet, visibleVersion);
                    if (replica == null) {
                        status = new Status(ErrCode.COMMON_ERROR,
                                "failed to choose replica to make snapshot for tablet " + tablet.getId()
                                        + ". visible version: " + visibleVersion);
                        return;
                    }
                    long signature = env.getNextId();
                    long beId = replica.getBackendIdWithoutException();
                    SnapshotTask task = new SnapshotTask(null, beId, signature,
                            jobId, dbId, olapTable.getId(), partition.getId(),
                            index.getId(), tablet.getId(),
                            visibleVersion,
                            schemaHash, timeoutMs, false /* not restore task */);
                    task.setComputeDigest(computeDigestInSnapshot());
                    task.setComputeLogicalDigest(computeLogicalDigestInSnapshot(olapTable));
                    task.setWriteManifest(!isManifestDisabled());
                    batchTask.addTask(task);
                    unfinishedTaskIds.put(signature, beId);
                }
            }

            LOG.info("snapshot for partition {}, version: {}, job: {}",
                    partition.getId(), visibleVersion, label);
        }
    }

    private void checkResourceForOdbcTable(OdbcTable odbcTable) {
        if (odbcTable.getOdbcCatalogResourceName() != null) {
            String odbcResourceName = odbcTable.getOdbcCatalogResourceName();
            Resource resource = Env.getCurrentEnv().getResourceMgr()
                    .getResource(odbcResourceName);
            if (resource == null) {
                status = new Status(ErrCode.NOT_FOUND, "resource " + odbcResourceName
                        + " related to " + odbcTable.getName() + "does not exist.");
                return;
            }
        }
    }

    private void prepareBackupMetaForOlapTableWithoutLock(TableRef tableRef, OlapTable olapTable,
                                                          List<Table> copiedTables) {
        // only copy visible indexes
        List<String> reservedPartitions = tableRef.getPartitionNames() == null ? null
                : tableRef.getPartitionNames().getPartitionNames();
        OlapTable copiedTbl = olapTable.selectiveCopy(reservedPartitions, IndexExtState.VISIBLE, true);
        if (copiedTbl == null) {
            status = new Status(ErrCode.COMMON_ERROR, "failed to copy table: " + olapTable.getName());
            return;
        }

        removeUnsupportProperties(copiedTbl);
        copiedTables.add(copiedTbl);
    }

    private void prepareBackupMetaForViewWithoutLock(View view, List<Table> copiedTables) {
        View copiedView = view.clone();
        if (copiedView == null) {
            status = new Status(ErrCode.COMMON_ERROR, "failed to copy view: " + view.getName());
            return;
        }
        copiedTables.add(copiedView);
    }

    private void prepareBackupMetaForOdbcTableWithoutLock(OdbcTable odbcTable, List<Table> copiedTables,
            List<Resource> copiedResources) {
        OdbcTable copiedOdbcTable = odbcTable.clone();
        if (copiedOdbcTable == null) {
            status = new Status(ErrCode.COMMON_ERROR, "failed to copy odbc table: " + odbcTable.getName());
            return;
        }
        copiedTables.add(copiedOdbcTable);
        if (copiedOdbcTable.getOdbcCatalogResourceName() != null) {
            Resource resource = Env.getCurrentEnv().getResourceMgr()
                    .getResource(copiedOdbcTable.getOdbcCatalogResourceName());
            Resource copiedResource = resource.clone();
            if (copiedResource == null) {
                status = new Status(ErrCode.COMMON_ERROR, "failed to copy odbc resource: "
                        + resource.getName());
                return;
            }
            copiedResources.add(copiedResource);
        }
    }

    private void removeUnsupportProperties(OlapTable tbl) {
        // We cannot support the colocate attribute because the colocate information is not backed up
        // synchronously when backing up.
        tbl.setColocateGroup(null);
    }

    private void waitingAllSnapshotsFinished() {
        if (unfinishedTaskIds.isEmpty()) {
            // Invalidate state tokens in backupMeta for partitions tainted or affected by inverted index jobs
            // during snapshot before logging UPLOAD_SNAPSHOT, so a checkpoint + restart during upload (which drops
            // in-memory indexChangeJobs history) will not resurrect a stale state token in saveMetaInfo().
            omitStateTokenInBackupMeta();
            if (env.getEditLog().exceedMaxJournalSize(this)) {
                status = new Status(ErrCode.COMMON_ERROR, "backupJob is too large ");
                return;
            }

            snapshotFinishedTime = System.currentTimeMillis();
            state = BackupJobState.UPLOAD_SNAPSHOT;

            // log
            env.getEditLog().logBackupJob(this);
            LOG.info("finished to make snapshots. {}", this);
            return;
        }

        LOG.info("waiting {} tablets to make snapshot. {}", unfinishedTaskIds.size(), this);
    }

    private void uploadSnapshot() {
        if (repoId == Repository.KEEP_ON_LOCAL_REPO_ID) {
            state = BackupJobState.UPLOADING;
            return;
        }

        // reuse this set to save all unfinished tablets
        unfinishedTaskIds.clear();
        taskProgress.clear();
        taskErrMsg.clear();

        // We classify the snapshot info by backend
        ArrayListMultimap<Long, SnapshotInfo> beToSnapshots = ArrayListMultimap.create();
        for (SnapshotInfo info : snapshotInfos.values()) {
            beToSnapshots.put(info.getBeId(), info);
        }

        AgentBatchTask batchTask = new AgentBatchTask(Config.backup_restore_batch_task_num_per_rpc);
        for (Long beId : beToSnapshots.keySet()) {
            List<SnapshotInfo> infos = beToSnapshots.get(beId);
            int totalNum = infos.size();
            // each task contains several upload sub tasks
            int taskNumPerBatch = Config.backup_upload_snapshot_batch_size;
            LOG.info("backend {} has total {} snapshots, per task batch size {}, {}",
                    beId, totalNum, taskNumPerBatch, this);

            List<FsBroker> brokers = Lists.newArrayList();
            Status st = repo.getBrokerAddress(beId, env, brokers);
            if (!st.ok()) {
                status = st;
                return;
            }
            Preconditions.checkState(brokers.size() == 1);

            // allot tasks
            for (int index = 0; index < totalNum; index += taskNumPerBatch) {
                Map<String, String> srcToDest = Maps.newHashMap();
                for (int j = 0; j < taskNumPerBatch && index + j < totalNum; j++) {
                    SnapshotInfo info = infos.get(index + j);
                    String src = info.getTabletPath();
                    String dest = repo.getRepoTabletPathBySnapshotInfo(label, info);
                    if (dest == null) {
                        status = new Status(ErrCode.COMMON_ERROR, "Invalid dest path: " + info);
                        return;
                    }
                    srcToDest.put(src, dest);
                }
                long signature = env.getNextId();
                UploadTask task = new UploadTask(null, beId, signature, jobId, dbId, srcToDest,
                        brokers.get(0),
                        repo.getRemoteFileSystem().getStorageProperties().getBackendConfigProperties(),
                        repo.getRemoteFileSystem().getStorageType(), repo.getLocation());
                task.setWriteManifest(!isManifestDisabled());
                batchTask.addTask(task);
                unfinishedTaskIds.put(signature, beId);
            }
        }

        // send tasks
        for (AgentTask task : batchTask.getAllTasks()) {
            AgentTaskQueue.addTask(task);
        }
        AgentTaskExecutor.submit(batchTask);

        state = BackupJobState.UPLOADING;

        // DO NOT write log here, upload tasks will be resend after FE crashed.
        LOG.info("finished to send upload tasks. {}", this);
    }

    private void waitingAllUploadingFinished() {
        if (unfinishedTaskIds.isEmpty()) {
            snapshotUploadFinishedTime = System.currentTimeMillis();
            state = BackupJobState.SAVE_META;

            // log
            env.getEditLog().logBackupJob(this);
            LOG.info("finished uploading snapshots. {}", this);
            return;
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("waiting {} tablets to upload snapshot. {}", unfinishedTaskIds.size(), this);
        }
    }

    private void cleanupDroppedTablesAndPartitions() {
        if (backupMeta == null) {
            return;
        }

        // Remove dropped partitions first (before removing tables)
        for (Map.Entry<Long, Set<Long>> entry : droppedPartitionsByTable.entrySet()) {
            Long tableId = entry.getKey();
            Set<Long> droppedPartitionIds = entry.getValue();

            Table table = backupMeta.getTable(tableId);
            if (table instanceof OlapTable) {
                OlapTable olapTable = (OlapTable) table;

                // Directly get partitions by ID instead of iterating all partitions
                for (Long droppedPartitionId : droppedPartitionIds) {
                    Partition partition = olapTable.getPartition(droppedPartitionId);
                    if (partition != null) {
                        LOG.info("remove dropped partition {} from table {} (id: {}) in backup meta. {}",
                                partition.getName(), table.getName(), tableId, this);
                        olapTable.dropPartitionAndReserveTablet(partition.getName());
                    }
                }
            }
        }

        // Remove dropped tables after processing partitions
        for (Long tableId : droppedTables) {
            Table removedTable = backupMeta.getTable(tableId);
            if (removedTable != null) {
                LOG.info("remove dropped table {} (id: {}) from backup meta. {}",
                        removedTable.getName(), tableId, this);
                backupMeta.removeTable(tableId);
            }
        }
    }

    /**
     * The local staging dir this job writes in saveMetaInfo(). Derived from repo id, label and
     * create time, so callers can resolve it before the directory exists and before
     * localJobDirPath is set, and protect the directory across the whole write.
     */
    public Path getLocalStagingDirPath() {
        String createTimeStr = TimeUtils.longToTimeString(createTime,
                TimeUtils.getDatetimeFormatWithHyphenWithTimeZone());
        // local job dir: backup/repo__repo_id/label__createtime/
        // Add repo_id to isolate jobs from different repos.
        return Paths.get(BackupHandler.BACKUP_ROOT_DIR.toString(),
                         "repo__" + repoId, label + "__" + createTimeStr).normalize();
    }

    /**
     * Strip state tokens from the copied partitions in {@link #backupMeta} for any partition that was tainted or
     * overlapped with an inverted index job (unfinished, or finished/cancelled at or after {@link #createTime}) before
     * the {@code UPLOAD_SNAPSHOT} journal is logged.
     *
     * <p>Why here in addition to {@link #omitStateTokenOfTaintedPartitions()}: {@code indexChangeJobs} lives only in
     * FE memory and is not persisted in the image. If an inverted index job finishes normally during SNAPSHOTING
     * (removing its pending id from the live partition's token and invalidating the token without leaving a taint),
     * and the FE later takes a checkpoint and restarts while the backup is in UPLOAD_SNAPSHOT/UPLOADING, the restarted
     * FE would have an empty {@code indexChangeJobs} history and no taint/pending mark on the live partition, so
     * {@link #saveMetaInfo(boolean)} would otherwise read the stale token copied into {@code backupMeta}. Invalidating
     * the token in {@code backupMeta} before logging {@code UPLOAD_SNAPSHOT} persists the exclusion in the journal and
     * image without adding any new serialized field.
     */
    @VisibleForTesting
    public void omitStateTokenInBackupMeta() {
        if (backupMeta == null || getContent() != BackupContent.ALL) {
            return;
        }
        Map<Long, Set<Long>> partitionIdsOfJobs = null;
        Boolean historyExpired = null;
        Database db = env.getInternalCatalog().getDbNullable(dbId);
        for (Table tbl : backupMeta.getTables().values()) {
            if (!(tbl instanceof OlapTable)) {
                continue;
            }
            OlapTable copiedTbl = (OlapTable) tbl;
            boolean hasAnyToken = false;
            for (Partition copiedPart : copiedTbl.getPartitions()) {
                if (PartitionStateToken.effective(copiedPart) != null) {
                    hasAnyToken = true;
                    break;
                }
            }
            if (!hasAnyToken) {
                continue;
            }
            if (partitionIdsOfJobs == null) {
                // Read active/retained index jobs BEFORE checking the purged watermark (which is updated before
                // removal) so a concurrent purge cannot slip between both checks.
                partitionIdsOfJobs = env.getSchemaChangeHandler().getPartitionIdsOfIndexChangeJobsSince(createTime);
                historyExpired = isIndexJobHistoryPotentiallyExpired();
            }
            if (historyExpired) {
                LOG.info("backup job {} age exceeds history_job_keep_max_second ({}s), invalidate state tokens of "
                        + "table {} in backupMeta", jobId, Config.history_job_keep_max_second, copiedTbl.getName());
                for (Partition copiedPart : copiedTbl.getPartitions()) {
                    if (PartitionStateToken.effective(copiedPart) != null) {
                        PartitionStateToken.invalidate(copiedPart);
                    }
                }
                continue;
            }
            Set<Long> affectedPartIds = partitionIdsOfJobs.getOrDefault(copiedTbl.getId(), Collections.emptySet());
            Table liveTbl = db == null ? null : db.getTableNullable(copiedTbl.getId());
            OlapTable liveOlapTbl = liveTbl instanceof OlapTable ? (OlapTable) liveTbl : null;
            if (liveOlapTbl != null) {
                liveOlapTbl.readLock();
            }
            try {
                for (Partition copiedPart : copiedTbl.getPartitions()) {
                    String copiedToken = PartitionStateToken.effective(copiedPart);
                    if (copiedToken == null) {
                        continue;
                    }
                    boolean hasIndexJob = affectedPartIds.contains(copiedPart.getId());
                    Partition livePart = liveOlapTbl == null ? null : liveOlapTbl.getPartition(copiedPart.getId());
                    boolean taintedOrPending = livePart != null
                            && PartitionStateToken.isTaintedOrHasPendingIndexJob(livePart);
                    // Defense in depth: also strip if the live partition's token was invalidated in place at the same
                    // visible version (e.g., an index job finished and expired from history_job_keep_max_second).
                    boolean invalidatedAtSameVersion = livePart != null
                            && livePart.getVisibleVersion() == copiedPart.getVisibleVersion()
                            && !copiedToken.equals(PartitionStateToken.effective(livePart));
                    if (hasIndexJob || taintedOrPending || invalidatedAtSameVersion) {
                        LOG.info("partition {} is tainted, invalidated at the same version, or overlapped with an "
                                + "inverted index job during snapshot, invalidate its state token in backupMeta. {}",
                                copiedPart.getId(), this);
                        PartitionStateToken.invalidate(copiedPart);
                    }
                }
            } finally {
                if (liveOlapTbl != null) {
                    liveOlapTbl.readUnlock();
                }
            }
        }
    }

    /**
     * The tokens of the job info are those of the partitions copied before the snapshots were taken. A partition
     * tainted since then (a replica lost and recovered as an empty one at the same version, see
     * Env#taintPartitionOfLostReplica) may have its snapshot taken from that replica: its token does not name the
     * data of the backup, record none. Called when all snapshots are taken; a partition still tainted from before the
     * copy has no token in the job info already.
     *
     * <p>The same for a partition that has an inverted index job (BUILD INDEX, DROP INDEX) whose tasks may have
     * changed its index files since this job was created (IndexChangeJob#mayChangeIndexFilesSince): the job is not
     * done, or it finished or was cancelled at or after createTime. The tasks change the files of the replicas in
     * place, one after the other, while the table stays NORMAL, so a snapshot taken meanwhile has the files of some
     * replicas as they were and of others as they are, and the token does not name them. The job does not taint the
     * partition for that, which only a download would undo (a DROP INDEX makes a job for every partition of the
     * table). The id of a job that is not done is pending in the token of its partition, which is in the image when
     * the job is not (PartitionStateToken), so a partition that has one is looked at as a tainted one, also when the
     * frontend does not know the job any more. A job that ended before createTime is left alone: its tasks were all
     * done before the tokens were copied. A job that was created after the snapshots were taken is looked at as
     * well, which costs the token of this backup only.
     *
     * <p>The decision is recorded in the job info, which is what is uploaded, and nothing replays it: a follower that
     * replays the log of SAVE_META takes it again for its own copy of the job info, from the jobs it has replayed up
     * to that log, and a job that is created later was created after all the snapshots were taken. The end time of a
     * job is the clock of the master that ended it, createTime that of the master that created this job: the same
     * clock unless a master switch is between the two, and the clocks of two frontends differ by less than
     * Config#max_bdbje_clock_delta_ms (a frontend that is further off does not stay in the group), so the order can
     * be wrong only for a job that ends, on another master than the one that created this job, within that delta of
     * the creation of this job. A job that is done is removed by the master after Config#history_job_keep_max_second
     * (7 days), so a job that ended since createTime is still there while this job is younger than that, which its
     * timeout (Config#backup_job_default_timeout_ms, 1 day) makes sure of unless it is set beyond it.
     */
    @VisibleForTesting
    public void omitStateTokenOfTaintedPartitions() {
        omitStateTokenOfPartitionsWithIndexChangeJob();
        Database db = env.getInternalCatalog().getDbNullable(dbId);
        if (db == null) {
            return;
        }
        for (BackupJobInfo.BackupOlapTableInfo tblInfo : jobInfo.backupOlapTableObjects.values()) {
            Table tbl = db.getTableNullable(tblInfo.id);
            if (!(tbl instanceof OlapTable)) {
                continue;
            }
            OlapTable olapTbl = (OlapTable) tbl;
            olapTbl.readLock();
            try {
                for (BackupJobInfo.BackupPartitionInfo partInfo : tblInfo.partitions.values()) {
                    Partition part = olapTbl.getPartition(partInfo.id);
                    if (partInfo.stateToken != null && part != null
                            && PartitionStateToken.isTaintedOrHasPendingIndexJob(part)) {
                        LOG.info("partition {} is tainted or has an inverted index job that is not done after its "
                                + "metadata was copied ({}), no state token in the backup. {}", part.getId(),
                                part.getStateToken(), this);
                        partInfo.stateToken = null;
                    }
                }
            } finally {
                olapTbl.readUnlock();
            }
        }
    }

    // See omitStateTokenOfTaintedPartitions. The jobs are asked once, and only if a token is recorded. No lock is
    // taken: the jobs are read as they are, and a state that is not seen yet is the one of a job that is not done.
    private void omitStateTokenOfPartitionsWithIndexChangeJob() {
        Map<Long, Set<Long>> partitionIdsOfJobs = null;
        Boolean historyExpired = null;
        for (BackupJobInfo.BackupOlapTableInfo tblInfo : jobInfo.backupOlapTableObjects.values()) {
            for (BackupJobInfo.BackupPartitionInfo partInfo : tblInfo.partitions.values()) {
                if (partInfo.stateToken == null) {
                    continue;
                }
                if (partitionIdsOfJobs == null) {
                    // Read index jobs BEFORE checking the purged watermark (updated before removal).
                    partitionIdsOfJobs = env.getSchemaChangeHandler().getPartitionIdsOfIndexChangeJobsSince(createTime);
                    historyExpired = isIndexJobHistoryPotentiallyExpired();
                }
                if (historyExpired) {
                    LOG.info("backup job {} age exceeds history_job_keep_max_second ({}s), omit state token of "
                            + "partition {}", jobId, Config.history_job_keep_max_second, partInfo.id);
                    partInfo.stateToken = null;
                    continue;
                }
                if (partitionIdsOfJobs.getOrDefault(tblInfo.id, Collections.emptySet()).contains(partInfo.id)) {
                    LOG.info("partition {} has an inverted index job that is not done or ended since this job was "
                            + "created, no state token in the backup. {}", partInfo.id, this);
                    partInfo.stateToken = null;
                }
            }
        }
    }

    // Whether an inverted index job that finished at or after createTime may already have been pruned from
    // SchemaChangeHandler#indexChangeJobs (either actually pruned earlier when history_job_keep_max_second was
    // smaller, or eligible to expire under the current history_job_keep_max_second). When true, history completeness
    // cannot be proven even if a partition later advanced its visible version, so backup state tokens must be omitted.
    private boolean isIndexJobHistoryPotentiallyExpired() {
        if (createTime > 0 && env.getSchemaChangeHandler().hasPurgedIndexChangeJobSince(createTime)) {
            return true;
        }
        if (Config.history_job_keep_max_second <= 0) {
            return true;
        }
        return createTime > 0
                && (System.currentTimeMillis() - createTime) >= (long) Config.history_job_keep_max_second * 1000L;
    }

    private void saveMetaInfo(boolean replay) {
        String createTimeStr = TimeUtils.longToTimeString(createTime,
                TimeUtils.getDatetimeFormatWithHyphenWithTimeZone());
        // Keep a local copy: the reservation and the lock must be released with the same path
        // even if localJobDirPath is cleared meanwhile.
        Path jobDirPath = getLocalStagingDirPath();
        localJobDirPath = jobDirPath;

        // Keep the orphan staging deleter away from this directory for the whole write: the
        // write lock serializes the file operations, and the reservation both covers the moment
        // before the lock is taken and hands the localJobDirPath assignment above to the deleter,
        // which checks the reservation before deleting. On the replay path this reservation nests
        // inside the one replayAddJob holds until the job is published.
        BackupHandler.reserveUnpublishedStagingDir(jobDirPath);
        ReentrantLock jobDirWriteLock = BackupHandler.getJobDirWriteLock(jobDirPath);
        jobDirWriteLock.lock();
        try {
            // 1. create local job dir of this backup job
            File jobDir = new File(localJobDirPath.toString());
            if (jobDir.exists()) {
                // if dir exists, delete it first
                Files.walk(localJobDirPath, FileVisitOption.FOLLOW_LINKS).sorted(Comparator.reverseOrder())
                        .map(Path::toFile).forEach(File::delete);
            }
            if (!jobDir.mkdirs()) {
                status = new Status(ErrCode.COMMON_ERROR, "Failed to create tmp dir: " + localJobDirPath);
                return;
            }

            // 2. Clean up dropped tables and partitions from backup metadata
            cleanupDroppedTablesAndPartitions();

            // 3. save meta info file
            File metaInfoFile = new File(jobDir, Repository.FILE_META_INFO);
            if (!metaInfoFile.createNewFile()) {
                status = new Status(ErrCode.COMMON_ERROR,
                        "Failed to create meta info file: " + metaInfoFile.toString());
                return;
            }
            backupMeta.writeToFile(metaInfoFile);
            localMetaInfoFilePath = metaInfoFile.getAbsolutePath();

            // 4. save job info file
            Map<Long, Long> tableCommitSeqMap = Maps.newHashMap();
            // iterate properties, convert key, value from string to long
            // key is "${TABLE_COMMIT_SEQ_PREFIX}{tableId}", only need tableId to long
            for (Map.Entry<String, String> entry : properties.entrySet()) {
                String key = entry.getKey();
                String value = entry.getValue();
                if (key.startsWith(TABLE_COMMIT_SEQ_PREFIX)) {
                    long tableId = Long.parseLong(key.substring(TABLE_COMMIT_SEQ_PREFIX.length()));
                    long commitSeq = Long.parseLong(value);
                    tableCommitSeqMap.put(tableId, commitSeq);
                }
            }
            // Filter out snapshot infos for dropped tables and partitions
            Map<Long, SnapshotInfo> filteredSnapshotInfos = Maps.newHashMap();
            for (Map.Entry<Long, SnapshotInfo> entry : snapshotInfos.entrySet()) {
                SnapshotInfo info = entry.getValue();
                boolean isDroppedTable = droppedTables.contains(info.getTblId());
                boolean isDroppedPartition = droppedPartitionsByTable.getOrDefault(info.getTblId(),
                        Collections.emptySet()).contains(info.getPartitionId());

                if (!isDroppedTable && !isDroppedPartition) {
                    filteredSnapshotInfos.put(entry.getKey(), info);
                }
            }

            jobInfo = BackupJobInfo.fromCatalog(createTime, label, dbName, dbId,
                    getContent(), backupMeta, filteredSnapshotInfos, tableCommitSeqMap);
            omitStateTokenOfTaintedPartitions();
            // the cluster the backup comes from, the lineage check of a restore compares it
            jobInfo.srcClusterId = (long) env.getClusterId();
            // the files uploaded to a repository always have the digests, a backup kept on local has them only if
            // required by the manifest_digest property.
            String digestAlgorithm = repoId != Repository.KEEP_ON_LOCAL_REPO_ID || isManifestDigest()
                    ? BackupJobInfo.DIGEST_SHA256 : BackupJobInfo.DIGEST_NONE;
            if (isManifestDisabled()) {
                LOG.info("backup manifest: disabled by enable_backup_manifest. {}", this);
            } else {
                boolean hasManifest = jobInfo.buildManifest(filteredSnapshotInfos, digestAlgorithm);
                LOG.info("backup manifest: {}, digest algorithm: {}. {}", hasManifest, jobInfo.digestAlgorithm,
                        this);
            }
            if (isLogicalDigest()) {
                String skipReason = getLogicalDigestSkipReason();
                if (skipReason != null) {
                    jobInfo.logicalDigestSkipReason = skipReason;
                    logicalDigestSummary = null;
                } else {
                    int withDigest = jobInfo.buildLogicalDigests(filteredSnapshotInfos);
                    int notAsked = (int) filteredSnapshotInfos.values().stream()
                            .filter(info -> info.getLogicalDigest() == null).count();
                    LOG.info("backup logical digest: {} of {} tablets have a digest, {} tablets were not asked for "
                            + "it. {}", withDigest, filteredSnapshotInfos.size(), notAsked, this);
                    int withPrefix = jobInfo.buildPrefixDigests(filteredSnapshotInfos);
                    LOG.info("backup decomposed digest: {} of {} tablets have a decomposed digest file. {}",
                            withPrefix, filteredSnapshotInfos.size(), this);
                    logicalDigestSummary = String.format("RECORDED:digest=%d,no_digest=%d,not_asked=%d", withDigest,
                            filteredSnapshotInfos.size() - withDigest - notAsked, notAsked);
                }
            }
            if (LOG.isDebugEnabled()) {
                LOG.debug("job info: {}. {}", jobInfo, this);
            }
            File jobInfoFile = new File(jobDir, Repository.PREFIX_JOB_INFO + createTimeStr);
            if (!jobInfoFile.createNewFile()) {
                status = new Status(ErrCode.COMMON_ERROR, "Failed to create job info file: " + jobInfoFile.toString());
                return;
            }
            jobInfo.writeToFile(jobInfoFile);
            localJobInfoFilePath = jobInfoFile.getAbsolutePath();
        } catch (Exception e) {
            status = new Status(ErrCode.COMMON_ERROR, "failed to save meta info and job info file: " + e.getMessage());
            return;
        } finally {
            jobDirWriteLock.unlock();
            BackupHandler.releaseUnpublishedStagingDir(jobDirPath);
        }

        if (replay) {
            return;
        }

        state = BackupJobState.UPLOAD_INFO;

        // meta info and job info has been saved to local file, this can be cleaned to reduce log size
        backupMeta = null;
        jobInfo = null;

        // release all snapshots before clearing the snapshotInfos.
        if (repoId != Repository.KEEP_ON_LOCAL_REPO_ID) {
            releaseSnapshots();
        }

        snapshotInfos.clear();

        // Clean up temporary records to reduce editlog size
        droppedPartitionsByTable.clear();
        droppedTables.clear();

        // log
        env.getEditLog().logBackupJob(this);
        LOG.info("finished to save meta the backup job info file to local.[{}], [{}] {}",
                 localMetaInfoFilePath, localJobInfoFilePath, this);
    }

    private void releaseSnapshots() {
        if (snapshotInfos.isEmpty()) {
            return;
        }
        // we do not care about the release snapshot tasks' success or failure,
        // the GC thread on BE will sweep the snapshot, finally.
        AgentBatchTask batchTask = new AgentBatchTask(Config.backup_restore_batch_task_num_per_rpc);
        for (SnapshotInfo info : snapshotInfos.values()) {
            ReleaseSnapshotTask releaseTask = new ReleaseSnapshotTask(null, info.getBeId(), info.getDbId(),
                    info.getTabletId(), info.getPath(), false/* no used */);
            batchTask.addTask(releaseTask);
        }
        AgentTaskExecutor.submit(batchTask);
        LOG.info("send {} release snapshot tasks, job: {}", snapshotInfos.size(), this);
    }

    private void uploadMetaAndJobInfoFile() {
        if (repoId != Repository.KEEP_ON_LOCAL_REPO_ID) {
            String remoteMetaInfoFile = repo.assembleMetaInfoFilePath(label);
            if (!uploadFile(localMetaInfoFilePath, remoteMetaInfoFile)) {
                return;
            }

            String remoteJobInfoFile = repo.assembleJobInfoFilePath(label, createTime);
            if (!uploadFile(localJobInfoFilePath, remoteJobInfoFile)) {
                return;
            }
        }

        finishedTime = System.currentTimeMillis();
        state = BackupJobState.FINISHED;

        // log
        env.getEditLog().logBackupJob(this);
        LOG.info("job is finished. {}", this);

        if (repoId == Repository.KEEP_ON_LOCAL_REPO_ID) {
            env.getBackupHandler().addSnapshot(label, this);
            return;
        }
    }

    private boolean uploadFile(String localFilePath, String remoteFilePath) {
        if (!validateLocalFile(localFilePath)) {
            return false;
        }

        status = repo.upload(localFilePath, remoteFilePath);
        if (!status.ok()) {
            return false;
        }
        return true;
    }

    private boolean validateLocalFile(String filePath) {
        File file = new File(filePath);
        if (!file.exists() || !file.canRead()) {
            status = new Status(ErrCode.COMMON_ERROR, "file is invalid: " + filePath);
            return false;
        }
        return true;
    }

    /*
     * Choose a replica order by replica id.
     * This is to expect to choose the same replica at each backup job.
     */
    private Replica chooseReplica(Tablet tablet, long visibleVersion) {
        List<Long> replicaIds = Lists.newArrayList();
        for (Replica replica : tablet.getReplicas()) {
            replicaIds.add(replica.getId());
        }

        Collections.sort(replicaIds);
        for (Long replicaId : replicaIds) {
            Replica replica = tablet.getReplicaById(replicaId);
            if (replica.getLastFailedVersion() < 0 && replica.getVersion() >= visibleVersion) {
                return replica;
            }
        }
        return null;
    }

    private void cancelInternal() {
        // We need to clean the residual due to current state
        switch (state) {
            case SNAPSHOTING:
                // remove all snapshot tasks in AgentTaskQueue
                for (Long taskId : unfinishedTaskIds.keySet()) {
                    AgentTaskQueue.removeTaskOfType(TTaskType.MAKE_SNAPSHOT, taskId);
                }
                break;
            case UPLOADING:
                // remove all upload tasks in AgentTaskQueue
                for (Long taskId : unfinishedTaskIds.keySet()) {
                    AgentTaskQueue.removeTaskOfType(TTaskType.UPLOAD, taskId);
                }
                break;
            default:
                break;
        }

        // meta info and job info not need save in log when cancel, we need to clean them here
        backupMeta = null;
        jobInfo = null;
        releaseSnapshots();
        snapshotInfos.clear();

        BackupJobState curState = state;
        finishedTime = System.currentTimeMillis();
        state = BackupJobState.CANCELLED;

        // log
        env.getEditLog().logBackupJob(this);
        LOG.info("finished to cancel backup job. current state: {}. {}", curState.name(), this);
    }

    public boolean isLocalSnapshot() {
        return repoId == Repository.KEEP_ON_LOCAL_REPO_ID;
    }

    public long getCommitSeq() {
        return commitSeq;
    }

    /**
     * Materialize a local snapshot for getSnapshot RPC.
     *
     * <p>Job state is checked under the job monitor only briefly. File lifetime is
     * protected by a separate reader refcount so heavy IO/compression does not block
     * {@link #run()} / other jobs on the backup daemon. Uncompressed payloads that
     * exceed the thrift ~2GB limit are rejected before reading content. Compressed
     * payloads are stream-compressed with an output size bound. IO failures propagate
     * as {@link IOException} (not "snapshot not exist").
     */
    public Snapshot getSnapshot(boolean enableCompress) throws IOException {
        String metaPathStr = null;
        String jobInfoPathStr = null;
        long expiredAt = 0;
        long commitSeqSnapshot = 0;
        String snapshotLabel = null;
        Snapshot expiredSnapshot = null;
        boolean pinned = false;

        synchronized (this) {
            if (state != BackupJobState.FINISHED || repoId != Repository.KEEP_ON_LOCAL_REPO_ID) {
                return null;
            }

            // Avoid loading expired meta.
            expiredAt = createTime + timeoutMs;
            if (System.currentTimeMillis() >= expiredAt) {
                expiredSnapshot = new Snapshot(label, null, null, 0, 0, false, expiredAt, commitSeq);
            } else {
                metaPathStr = localMetaInfoFilePath;
                jobInfoPathStr = localJobInfoFilePath;
                if (metaPathStr == null || jobInfoPathStr == null) {
                    return null;
                }
                if (!acquireLocalJobDirRead()) {
                    // Dir already cleaned or never created.
                    return null;
                }
                pinned = true;
                commitSeqSnapshot = commitSeq;
                snapshotLabel = label;
            }
        }

        if (expiredSnapshot != null) {
            return expiredSnapshot;
        }

        try {
            Path metaPath = Paths.get(metaPathStr);
            Path jobInfoPath = Paths.get(jobInfoPathStr);
            long metaSize = Files.size(metaPath);
            long jobInfoSize = Files.size(jobInfoPath);

            // Uncompressed thrift payload cannot exceed Integer.MAX_VALUE (~2GB).
            // Reject before reading so FE heap is not blown by large local snapshots.
            if (!enableCompress && metaSize + jobInfoSize >= Integer.MAX_VALUE) {
                return new Snapshot(snapshotLabel, null, null, metaSize, jobInfoSize, false, expiredAt,
                        commitSeqSnapshot);
            }

            byte[] meta;
            byte[] jobInfo;
            if (enableCompress) {
                // Stream compress with a hard cap so low-compressibility data cannot
                // grow an unbounded ByteArrayOutputStream on the FE heap.
                meta = GZIPUtils.compress(metaPath.toFile(), Integer.MAX_VALUE);
                int remaining = Integer.MAX_VALUE - meta.length;
                if (remaining <= 0) {
                    throw new IOException(String.format(
                            "Compressed snapshot meta alone is too large (%d bytes >= 2GB).", meta.length));
                }
                jobInfo = GZIPUtils.compress(jobInfoPath.toFile(), remaining);
                if ((long) meta.length + jobInfo.length >= Integer.MAX_VALUE) {
                    throw new IOException(String.format(
                            "Compressed snapshot is too large (%d bytes >= 2GB).",
                            (long) meta.length + jobInfo.length));
                }
            } else {
                meta = Files.readAllBytes(metaPath);
                jobInfo = Files.readAllBytes(jobInfoPath);
            }
            return new Snapshot(snapshotLabel, meta, jobInfo, metaSize, jobInfoSize, enableCompress, expiredAt,
                    commitSeqSnapshot);
        } finally {
            if (pinned) {
                releaseLocalJobDirRead();
            }
        }
    }

    /**
     * Cancelled and remote finished jobs have no staging value, while a local finished
     * snapshot must remain available until its configured expiration time.
     */
    boolean cleanupLocalJobDirIfNecessary(long nowMs) {
        boolean shouldCleanup;
        synchronized (this) {
            shouldCleanup = isCancelled() || (isFinished() && (repoId != Repository.KEEP_ON_LOCAL_REPO_ID
                    || nowMs >= createTime + timeoutMs));
        }
        if (shouldCleanup) {
            return cleanupLocalJobDir();
        }
        return true;
    }

    /**
     * Clean up local staging dir after this job is evicted from the per-db deque.
     * Local snapshot lifetime is bounded by both {@link #timeoutMs} and
     * {@code max_backup_restore_job_num_per_db} queue eviction.
     */
    boolean cleanupLocalJobDirAfterRemoved() {
        boolean shouldCleanup;
        synchronized (this) {
            shouldCleanup = isDone();
        }
        if (shouldCleanup) {
            return cleanupLocalJobDir();
        }
        return true;
    }

    /**
     * Delete local staging dir when no getSnapshot reader is active; otherwise defer
     * until a later backup handler cleanup cycle after the last reader releases.
     * Deletion uses {@link #localJobDirLock} only and never runs while holding the job
     * monitor or on the getSnapshot RPC thread.
     */
    private boolean cleanupLocalJobDir() {
        synchronized (localJobDirLock) {
            if (localJobDirCleaned) {
                return true;
            }
            if (localJobDirReaders > 0) {
                return false;
            }
            return cleanupLocalJobDirUnderLock();
        }
    }

    private boolean acquireLocalJobDirRead() {
        synchronized (localJobDirLock) {
            if (localJobDirCleaned) {
                return false;
            }
            if (getLocalJobDirPathForCleanup() == null) {
                return false;
            }
            localJobDirReaders++;
            return true;
        }
    }

    private void releaseLocalJobDirRead() {
        synchronized (localJobDirLock) {
            localJobDirReaders--;
        }
    }

    /** Caller must hold {@link #localJobDirLock}. */
    private boolean cleanupLocalJobDirUnderLock() {
        Path jobDirPath = getLocalJobDirPathForCleanup();
        if (jobDirPath == null) {
            localJobDirCleaned = true;
            return true;
        }
        Path normalizedJobDirPath = jobDirPath.toAbsolutePath().normalize();
        if (!isValidLocalJobDirForCleanup(normalizedJobDirPath)) {
            LOG.warn("skip cleaning invalid backup job dir: {}. {}", normalizedJobDirPath, this);
            localJobDirCleaned = true;
            return true;
        }
        long cleanupStartNanos = System.nanoTime();
        try {
            File jobDir = normalizedJobDirPath.toFile();
            if (jobDir.exists()) {
                deleteLocalJobDir(normalizedJobDirPath);
                LOG.info("cleaned backup job dir: {}, elapsed_ms={}. {}", normalizedJobDirPath,
                        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - cleanupStartNanos), this);
            }
            localJobDirPath = null;
            localMetaInfoFilePath = null;
            localJobInfoFilePath = null;
            localJobDirCleaned = true;
            return true;
        } catch (Exception e) {
            LOG.warn("failed to clean the backup job dir: {}, elapsed_ms={}. {}", normalizedJobDirPath,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - cleanupStartNanos), this, e);
            return false;
        }
    }

    Path getLocalJobDirPath() {
        synchronized (localJobDirLock) {
            Path jobDirPath = getLocalJobDirPathForCleanup();
            return jobDirPath == null ? null : jobDirPath.toAbsolutePath().normalize();
        }
    }

    void deleteLocalJobDir(Path jobDirPath) throws IOException {
        deleteLocalJobDirRecursively(jobDirPath);
    }

    static void deleteLocalJobDirRecursively(Path jobDirPath) throws IOException {
        try (Stream<Path> paths = Files.walk(jobDirPath)) {
            List<Path> pathsToDelete = paths.sorted(Comparator.reverseOrder()).collect(Collectors.toList());
            for (Path path : pathsToDelete) {
                Files.deleteIfExists(path);
            }
        }
    }

    private Path getLocalJobDirPathForCleanup() {
        if (localJobDirPath != null) {
            return localJobDirPath;
        }
        if (localMetaInfoFilePath != null) {
            return Paths.get(localMetaInfoFilePath).getParent();
        }
        if (localJobInfoFilePath != null) {
            return Paths.get(localJobInfoFilePath).getParent();
        }
        return null;
    }

    private boolean isValidLocalJobDirForCleanup(Path jobDirPath) {
        Path backupRootDir = BackupHandler.BACKUP_ROOT_DIR.toAbsolutePath().normalize();
        return jobDirPath.startsWith(backupRootDir) && !jobDirPath.equals(backupRootDir);
    }

    public synchronized List<String> getInfo() {
        String unfinishedTaskIdsStr = unfinishedTaskIds.entrySet().stream()
                .map(e -> "[" + e.getKey() + "=" + e.getValue() + "]")
                .limit(100)
                .collect(Collectors.joining(", "));
        String taskProgressStr = taskProgress.entrySet().stream()
                .map(e -> "[" + e.getKey() + ": " + e.getValue().first + "/" + e.getValue().second + "]")
                .limit(100)
                .collect(Collectors.joining(", "));
        String taskErrMsgStr = taskErrMsg.entrySet().stream()
                .map(e -> "[" + e.getKey() + ": " + e.getValue() + "]")
                .limit(100)
                .collect(Collectors.joining(", "));

        List<String> info = Lists.newArrayList();
        info.add(String.valueOf(jobId));
        info.add(label);
        info.add(dbName);
        info.add(state.name());
        info.add(getBackupObjs());
        info.add(TimeUtils.longToTimeString(createTime));
        info.add(TimeUtils.longToTimeString(snapshotFinishedTime));
        info.add(TimeUtils.longToTimeString(snapshotUploadFinishedTime));
        info.add(TimeUtils.longToTimeString(finishedTime));
        info.add(unfinishedTaskIdsStr);
        info.add(taskProgressStr);
        info.add(taskErrMsgStr);
        info.add(status.toString());
        info.add(String.valueOf(timeoutMs / 1000));
        info.add(getLogicalDigestStatus());
        return info;
    }

    private String getBackupObjs() {
        List<String> list = tableRefs.stream().map(n -> "[" + n.toString() + "]").collect(Collectors.toList());
        return Joiner.on(", ").join(list);
    }

    public static BackupJob read(DataInput in) throws IOException {
        if (Env.getCurrentEnvJournalVersion() < FeMetaVersion.VERSION_136) {
            BackupJob job = new BackupJob();
            job.readFields(in);
            return job;
        } else {
            byte[] jsonBytes = GsonUtils.readJsonBytes(in);
            if (AbstractJob.isCompressedJobMarker(jsonBytes)) {
                return GsonUtils.fromJsonCompressed(in, BackupJob.class);
            } else {
                return GsonUtils.fromJsonBytes(jsonBytes, BackupJob.class);
            }
        }
    }

    public void readFields(DataInput in) throws IOException {
        super.readFields(in);
        if (type == JobType.BACKUP_COMPRESSED) {
            type = JobType.BACKUP;

            Text text = new Text();
            text.readFields(in);

            ByteArrayInputStream byteStream = new ByteArrayInputStream(text.getBytes());
            try (GZIPInputStream gzipStream = new GZIPInputStream(byteStream)) {
                try (DataInputStream stream = new DataInputStream(gzipStream)) {
                    readOthers(stream);
                }
            }
        } else {
            readOthers(in);
        }
    }

    public void readOthers(DataInput in) throws IOException {
        // table refs
        int size = in.readInt();
        tableRefs = Lists.newArrayList();
        for (int i = 0; i < size; i++) {
            TableRef tblRef = TableRef.read(in);
            tableRefs.add(tblRef);
        }

        state = BackupJobState.valueOf(Text.readString(in));

        // times
        snapshotFinishedTime = in.readLong();
        snapshotUploadFinishedTime = in.readLong();

        // snapshot info
        size = in.readInt();
        for (int i = 0; i < size; i++) {
            SnapshotInfo snapshotInfo = SnapshotInfo.read(in);
            snapshotInfos.put(snapshotInfo.getTabletId(), snapshotInfo);
        }

        // backup meta
        if (in.readBoolean()) {
            backupMeta = BackupMeta.read(in);
        }

        // No need to persist job info. It is generated then write to file

        // metaInfoFilePath and jobInfoFilePath
        if (in.readBoolean()) {
            localMetaInfoFilePath = Text.readString(in);
        }

        if (in.readBoolean()) {
            localJobInfoFilePath = Text.readString(in);
        }
        // read properties
        size = in.readInt();
        for (int i = 0; i < size; i++) {
            String key = Text.readString(in);
            String value = Text.readString(in);
            properties.put(key, value);
        }

        gsonPostProcess();
    }

    public void gsonPostProcess() throws IOException {
        if (properties.containsKey(SNAPSHOT_COMMIT_SEQ)) {
            commitSeq = Long.parseLong(properties.get(SNAPSHOT_COMMIT_SEQ));
        }
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder(super.toString());
        sb.append(", state: ").append(state.name());
        return sb.toString();
    }
}
