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

import org.apache.doris.analysis.BackupStmt.BackupContent;
import org.apache.doris.analysis.RestoreStmt;
import org.apache.doris.backup.BackupJobInfo.BackupIndexInfo;
import org.apache.doris.backup.BackupJobInfo.BackupOlapTableInfo;
import org.apache.doris.backup.BackupJobInfo.BackupPartitionInfo;
import org.apache.doris.backup.BackupJobInfo.BackupTabletInfo;
import org.apache.doris.backup.RestoreFileMapping.IdChain;
import org.apache.doris.backup.RestoreReuseJudge.CheckLevel;
import org.apache.doris.backup.Status.ErrCode;
import org.apache.doris.catalog.BinlogConfig;
import org.apache.doris.catalog.DataProperty;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.catalog.FsBroker;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OdbcCatalogResource;
import org.apache.doris.catalog.OdbcTable;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Partition.PartitionState;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionStateToken;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Replica.ReplicaState;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.Resource;
import org.apache.doris.catalog.ResourceMgr;
import org.apache.doris.catalog.RestoreLineage;
import org.apache.doris.catalog.RestoreSource;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletMeta;
import org.apache.doris.catalog.View;
import org.apache.doris.clone.DynamicPartitionScheduler;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.FeMetaVersion;
import org.apache.doris.common.MarkedCountDownLatch;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.io.Writable;
import org.apache.doris.common.util.DbUtil;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.DynamicPartitionUtil;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.journal.SerializedJournalEntity;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.gson.GsonPostProcessable;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.resource.Tag;
import org.apache.doris.system.Backend;
import org.apache.doris.system.Frontend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.task.AgentBatchTask;
import org.apache.doris.task.AgentBoundedBatchTask;
import org.apache.doris.task.AgentTask;
import org.apache.doris.task.AgentTaskExecutor;
import org.apache.doris.task.AgentTaskQueue;
import org.apache.doris.task.CreateReplicaTask;
import org.apache.doris.task.DirMoveTask;
import org.apache.doris.task.DownloadTask;
import org.apache.doris.task.ReleaseSnapshotTask;
import org.apache.doris.task.RestoreDigestTask;
import org.apache.doris.task.SnapshotTask;
import org.apache.doris.thrift.TFinishTaskRequest;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TRemoteTabletSnapshot;
import org.apache.doris.thrift.TRestoreBackupDigest;
import org.apache.doris.thrift.TRestoreDigestPrefixSource;
import org.apache.doris.thrift.TRestoreIncrementalRange;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.thrift.TTaskType;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.HashBasedTable;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;
import com.google.common.collect.Table.Cell;
import com.google.gson.annotations.JsonAdapter;
import com.google.gson.annotations.SerializedName;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.zip.GZIPInputStream;

public class RestoreJob extends AbstractJob implements GsonPostProcessable, Cloneable {
    private static final String PROP_RESERVE_REPLICA = RestoreStmt.PROP_RESERVE_REPLICA;
    private static final String PROP_RESERVE_DYNAMIC_PARTITION_ENABLE =
            RestoreStmt.PROP_RESERVE_DYNAMIC_PARTITION_ENABLE;
    private static final String PROP_IS_BEING_SYNCED = PropertyAnalyzer.PROPERTIES_IS_BEING_SYNCED;
    private static final String PROP_CLEAN_TABLES = RestoreStmt.PROP_CLEAN_TABLES;
    private static final String PROP_CLEAN_PARTITIONS = RestoreStmt.PROP_CLEAN_PARTITIONS;
    private static final String PROP_ATOMIC_RESTORE = RestoreStmt.PROP_ATOMIC_RESTORE;
    private static final String PROP_REUSE_CHECK_LEVEL = RestoreStmt.PROP_REUSE_CHECK_LEVEL;
    private static final String PROP_FORCE_REPLACE = RestoreStmt.PROP_FORCE_REPLACE;
    // The prefix of the error message of a downloaded snapshot which does not match the manifest of the backup.
    public static final String RESTORE_MANIFEST_MISMATCH = "[RESTORE_MANIFEST_MISMATCH]";
    private static final String ATOMIC_RESTORE_TABLE_PREFIX = "__doris_atomic_restore_prefix__";

    private static final Logger LOG = LogManager.getLogger(RestoreJob.class);

    // How many times the job serializes its DOWNLOAD journal itself before it leaves that to the EditLog flusher.
    // The second time is for a restored table that has been written once in the meantime.
    @VisibleForTesting
    static final int MAX_PRE_SERIALIZE_DOWNLOAD_JOURNAL_NUM = 2;

    // CHECKSTYLE OFF
    public enum RestoreJobState {
        PENDING, // Job is newly created. Check and prepare meta in catalog. Create replica if necessary.
                 // Waiting for replica creation finished synchronously, then sending snapshot tasks.
                 // then transfer to CREATING.
        CREATING, // Creating replica on BE. Transfer to VERIFYING (if some existing partitions are candidates of
                  // partition level reuse) or SNAPSHOTING after all replicas created.
        VERIFYING, // Computing the logical digest of the local replicas of the candidate partitions, to decide which
                   // partitions keep their local data. Nothing local is changed. Not persisted, a job restarted
                   // in this state is redone from PENDING. Transfer to SNAPSHOTING.
        SNAPSHOTING, // Waiting for snapshot finished. Than transfer to DOWNLOAD.
        DOWNLOAD, // Send download tasks.
        DOWNLOADING, // Waiting for download finished.
        COMMIT, // After download finished, all data is ready for taking effect.
                    // Send movement tasks to BE, than transfer to COMMITTING
        COMMITTING, // wait all tasks finished. Transfer to FINISHED
        FINISHED,
        CANCELLED
    }
    // CHECKSTYLE ON

    @SerializedName("bts")
    private String backupTimestamp;

    @SerializedName("j")
    protected BackupJobInfo jobInfo;
    @SerializedName("al")
    private boolean allowLoad;

    @SerializedName("st")
    protected volatile RestoreJobState state;

    @SerializedName("meta")
    private BackupMeta backupMeta;

    @SerializedName("fm")
    protected RestoreFileMapping fileMapping = new RestoreFileMapping();

    @SerializedName("mpt")
    protected long metaPreparedTime = -1;
    @SerializedName("sft")
    protected long snapshotFinishedTime = -1;
    @SerializedName("dft")
    protected long downloadFinishedTime = -1;

    @SerializedName("ra")
    private ReplicaAllocation replicaAlloc;

    private boolean reserveReplica = false;
    private boolean reserveDynamicPartitionEnable = false;
    private long createReplicasTimeStamp = -1;
    // this 2 members is to save all newly restored objs
    // tbl name -> part
    @SerializedName("rp")
    protected List<Pair<String, Partition>> restoredPartitions = Lists.newArrayList();
    @SerializedName("rt")
    protected List<Table> restoredTbls = Lists.newArrayList();
    @SerializedName("rr")
    protected List<Resource> restoredResources = Lists.newArrayList();

    // save all restored partitions' version info which are already exist in catalog
    // table id -> partition id -> (version, version hash)
    // use the streaming adapter to avoid materializing the huge JsonElement DOM tree
    // when persisting a job with a large number of tablets
    @SerializedName("rvi")
    @JsonAdapter(GsonUtils.GuavaTableTypeAdapterFactory.class)
    private com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo = HashBasedTable.create();
    // tablet id->(be id -> snapshot info)
    @SerializedName("si")
    @JsonAdapter(GsonUtils.GuavaTableTypeAdapterFactory.class)
    protected com.google.common.collect.Table<Long, Long, SnapshotInfo> snapshotInfos = HashBasedTable.create();

    // How many partitions (and bytes) could be kept locally instead of downloading if partition level reuse
    // were enabled, computed before the job modifies anything. Only for display, null if not computed.
    @SerializedName("rss")
    private RestoreReuseShadowStats reuseShadowStats;

    // The result of the manifest check of the downloaded snapshots, fixed when the download finishes or the job is
    // cancelled while downloading. Null if the backup has no manifest, or not fixed yet.
    @SerializedName("mck")
    private RestoreManifestCheck manifestCheck;
    // (tablet id, backend id) of the replicas whose downloaded snapshot is checked against the manifest by the
    // backend, and those whose file digests are checked too. Only while downloading, not persisted: download tasks
    // are sent again after a restart.
    private Set<Pair<Long, Long>> manifestVerifiedReplicas = Sets.newHashSet();

    // How much of the data was reused locally instead of downloaded, summed over the download tasks. Null if the job
    // has not started downloading, or was restarted from an old version.
    @SerializedName("dls")
    private RestoreDownloadStats downloadStats;
    private Set<Pair<Long, Long>> manifestDigestCheckedReplicas = Sets.newHashSet();

    // Whether atomic kept partitions load their local source during SNAPSHOTING instead of COMMITTING,
    // captured when reuse candidates are selected so mid-job config changes cannot mismatch capability checks
    // and snapshot task flags. Null for jobs serialized before this field existed (falls back to config).
    @SerializedName("klat")
    private Boolean keptLoadAtSnapshot;

    // The outcome of partition level reuse: the partitions that keep their local data, and the reason of each
    // decision. Null if partition level reuse is not enabled. Fixed when VERIFYING ends (it is in the edit log
    // written when entering DOWNLOAD), kept after the job finishes.
    @SerializedName("rru")
    private RestoreReuseResult reuseResult;
    // whether the master tracked the state tokens when it committed the job: the restored partitions adopt the
    // tokens of the backup only then, see stampStateToken. Set on the master before the stamp, persisted with the
    // finished job for the replay.
    @SerializedName("stt")
    private boolean stampStateTokens;
    // the partitions in restoredVersionInfo whose taint the master cleared where it logged the DOWNLOAD state, see
    // clearTaintOfDownloadedPartitions. Persisted with that log: its replay clears these partitions only.
    @SerializedName("ctp")
    private Set<Long> taintClearedPartitionIds = Sets.newHashSet();
    // The tables and partitions that this job restores, by id, fixed by the master where it prepares the job (see
    // checkAndPrepareMeta), when it chooses the tables and the partitions that the file mapping, the versions to set
    // and the decisions of the reuse are made for: backup table name -> the table that stands for it, and its
    // partitions by the name that they have in the backup. The existing tables and partitions are the local ones
    // that are written, the partitions are the ones made for them, and the tables of an atomic restore are the staging
    // tables. Nothing is found by what the names stand for after that, a DDL may have dropped a table (DROP TABLE
    // FORCE is not refused in the RESTORE state) and renamed another table to its name: the commit cancels the job
    // if an object is not there any more (checkRestoredOlapTables), and the restore lineage and the state tokens are
    // written to these objects only, also after the tables are released, on the master and on replay alike, see
    // stampRestoreLineage. Assigned once, and persisted with the journals of the job from the DOWNLOAD one on (the
    // finished job has lost every other record of these ids, the restored tables and partitions are cleared from
    // it); no new journal operation is needed, a frontend that does not know the field ignores it. Null before the
    // job is prepared, and in a job that was prepared by a frontend without this field: its objects are found by name
    // as that frontend did. Not null (also if empty) once this build has prepared it, until the job is cancelled.
    @SerializedName("rot")
    private Map<String, RestoredOlapTable> restoredOlapTables;
    // Whether the master skipped stamping lineage and state token on aliased unpartitioned tables (whose sole
    // partition name no longer matches the backup partition name) for mixed-version compatibility with older
    // followers that look up partitions by original backup name in stampRestoreLineage.
    @SerializedName("saul")
    private boolean skipAliasedUnpartitionedLineage = false;
    // Table ids created or modified by this job once the DOWNLOAD journal is logged, used lock-free by
    // InternalCatalog#dropTable to prevent dropping active restored tables while older frontends without
    // cancel-by-id capability exist in the cluster. Immutable, replaced as a whole, rebuilt in gsonPostProcess().
    private volatile Set<Long> loggedRestoredTableIds = Collections.emptySet();

    // Only the master that finished downloading knows no MOVE has been submitted. A replayed
    // COMMIT may already have sent MOVE because the transition to COMMITTING is not logged.
    private transient boolean beforeFirstMove;
    // Persist only the cancellation decision. Older CANCELLED records keep the conservative default.
    @SerializedName("cbm")
    private boolean cancelledBeforeMove;

    // The tablets whose logical digests jobInfo keeps after releaseJobInfoDigests(), null if it has not been called.
    // Not persisted: the DOWNLOAD state change carries it for the replay to release the same digests. A restart
    // redoes the job from PENDING, with the job info of the creation journal.
    private Set<Long> keptLogicalDigestTablets;

    // The ids of the staging partitions of an atomic restore whose data is loaded from a local source (kept or
    // incrementally appended partitions): the tablet scheduler must not repair their replicas by clone while the job
    // runs, a clone would replace the data the job loaded. Immutable, only replaced as a whole, so the tablet
    // scheduler reads it without any lock. Built in finishVerifying (before the snapshot tasks are sent), empty
    // before that and when the job is done, rebuilt from reuseResult when the job is replayed.
    private volatile Set<Long> localSourceStagingPartitions = Collections.emptySet();

    // The first node which does not report the capability that the digest tasks and the incremental append need, set
    // when the candidates are selected, null if none. Not persisted.
    private volatile String reuseDigestIncapableNode = null;

    // The prefix of the error message of a backend which says that retrying the task cannot succeed.
    public static final String RESTORE_NOT_RETRYABLE = "[RESTORE_NOT_RETRYABLE]";
    // The version of the restore reuse protocol of this build, reported in the heartbeat of the frontend. A node of
    // an old version reports none (0), a node which keeps a partition by its state token only (the local source
    // snapshot and the load of a kept partition by the snapshot task) reports 1, version 3 adds digest + incremental
    // append, version 4 is reserved for BE restore_epoch binlog GC validation, and this FE build (which adds
    // cancel-by-id and id-based lineage stamping) reports 5.
    public static final int RESTORE_REUSE_CAPABILITY_REPORTED = 5;
    // What partition level reuse needs of every node: 1, the local source snapshot and the load of a kept partition,
    // enough to keep a partition by its state token.
    public static final int RESTORE_REUSE_CAPABILITY_MIN_REQUIRED = 1;
    // What a reuse proved by the logical digest needs of every node: 3, the RESTORE_DIGEST task (with the digest of
    // algorithm version 2 for a unique merge-on-write table) and the incremental download and append. A node of
    // version 1 does not understand them: while one is in the cluster, partitions are kept by their state token only.
    public static final int RESTORE_REUSE_CAPABILITY_DIGEST = 3;
    // What a non-atomic overwrite restore of a binlog-enabled partition needs of each target BE: 4, persisting
    // restore_epoch in TabletMetaPB on MOVE/full-clone and checking it in Tablet::gc_binlogs so stale in-flight
    // GC_BINLOG tasks built before the restore cannot delete retained post-restore binlogs.
    public static final int RESTORE_REUSE_CAPABILITY_BINLOG_GC_EPOCH = 4;
    // FE capability required on every follower and observer before mixed-version cancel DDL protection and aliased
    // unpartitioned lineage skipping may be lifted: 5 (distinct from capability 4 used for BE binlog GC epoch).
    public static final int RESTORE_REUSE_CAPABILITY_CANCEL_BY_ID = 5;
    // The reason of downloading all the data when a node does not have the capability.
    public static final String MIXED_VERSIONS = "MIXED_VERSIONS";
    // The reason of downloading a partition of an atomic restore when the backend of a replica of it is not alive.
    public static final String REPLICA_BACKEND_DOWN = "REPLICA_BACKEND_DOWN";
    // The reason of downloading all the data when the backup has more tablets than restore_reuse_max_tablets.
    public static final String TOO_MANY_TABLETS = "TOO_MANY_TABLETS";
    // The working state of partition level reuse while PENDING..VERIFYING, never persisted: the job is redone
    // from PENDING after a restart or a master switch.
    private transient List<ReuseCandidate> reuseCandidates = Lists.newArrayList();
    // signature of a digest task -> the digest reported, or none() if the task failed
    // Only the results of the partitions which are not decided yet: the partition is decided as soon as the results
    // of all its replicas are in, and its results are dropped then.
    private transient Map<Long, LogicalDigestInfo> digestResults = Maps.newHashMap();
    // signature of a digest task -> the candidate it belongs to, until the candidate is decided
    private transient Map<Long, ReuseCandidate> digestSignatureToCandidate = Maps.newHashMap();
    private transient long verifyRoundStartMs = 0;
    // The batch task of the digest round, see waitingAllDigestsFinished(): a timeout cancels it.
    private transient AgentBoundedBatchTask digestBatchTask = null;
    // 1: the sampled partitions (or all, if there is no sampling), 2: the others, after the sample found a mismatch
    private transient int verifyRound = 0;
    private transient Random sampleRandom = new Random();
    // What the backup meta carried before it was cleared: backup table name -> its restore source and the restore
    // lineage of its partitions (by partition name), for the reverse L0 checks.
    private transient Map<String, BackupStamps> backupStamps = Maps.newHashMap();
    // Atomic restore: the staging tablet to the tablet of the table being replaced it is bound to, as the candidates
    // were selected. The binding is checked again when the decisions are fixed, see findChangeOfCandidate.
    private transient Map<Long, TabletRef> atomicTabletBases = Collections.emptyMap();

    // the meta version is used when reading backup meta from file.
    // we do not persist this field, because this is just a temporary solution.
    // the true meta version should be get from backup job info, which is saved when doing backup job.
    // But the earlier version of Doris do not save the meta version in backup job info, so we allow user to
    // set this 'metaVersion' in restore stmt.
    // NOTICE: because we do not persist it, this info may be lost if Frontend restart,
    // and if you don't want to losing it, backup your data again by using latest Doris version.
    private int metaVersion = -1;

    private boolean isBeingSynced = false;

    // Whether to delete existing tables that are not involved in the restore.
    private boolean isCleanTables = false;
    // Whether to delete existing partitions that are not involved in the restore.
    private boolean isCleanPartitions = false;
    // Whether to restore the data into a temp table, and then replace the origin one.
    protected boolean isAtomicRestore = false;

    // Whether the master has not logged the DOWNLOAD journal because a restored object has been dropped, and the job
    // is to be cancelled in state DOWNLOAD. Not persisted: the state of a job that is replayed or loaded from an image
    // is the state of a journal that has been logged.
    private boolean isDownloadJournalSkipped = false;
    // Whether to restore the table by replacing the exists but conflicted table.
    protected boolean isForceReplace = false;

    // restore properties
    @SerializedName("prop")
    protected Map<String, String> properties = Maps.newHashMap();

    private Map<Long, AgentBoundedBatchTask> batchTaskPerTable = new HashMap<>();

    // Bounded batch tasks register tasks to AgentTaskQueue asynchronously, they must be cancelled
    // before cleaning up AgentTaskQueue when this job is cancelled. Only the batch tasks which are
    // not stopped yet are kept here.
    private List<AgentBoundedBatchTask> submittedBatchTasks = Lists.newArrayList();

    private MarkedCountDownLatch<Long, Long> createReplicaTasksLatch = null;

    public RestoreJob() {
        super(JobType.RESTORE);
    }

    public RestoreJob(JobType jobType) {
        super(jobType);
    }

    public RestoreJob(String label, String backupTs, long dbId, String dbName, BackupJobInfo jobInfo, boolean allowLoad,
            ReplicaAllocation replicaAlloc, long timeoutMs, int metaVersion, boolean reserveReplica,
            boolean reserveDynamicPartitionEnable, boolean isBeingSynced, boolean isCleanTables,
            boolean isCleanPartitions, boolean isAtomicRestore, boolean isForceReplace, Env env, long repoId) {
        super(JobType.RESTORE, label, dbId, dbName, timeoutMs, env, repoId);
        this.backupTimestamp = backupTs;
        this.jobInfo = jobInfo;
        this.allowLoad = allowLoad;
        this.replicaAlloc = replicaAlloc;
        this.state = RestoreJobState.PENDING;
        this.metaVersion = metaVersion;
        this.reserveReplica = reserveReplica;
        // if backup snapshot is come from a cluster with force replication allocation,
        // ignore the origin allocation
        if (jobInfo.isForceReplicationAllocation) {
            this.reserveReplica = false;
        }
        this.reserveDynamicPartitionEnable = reserveDynamicPartitionEnable;
        this.isBeingSynced = isBeingSynced;
        this.isCleanTables = isCleanTables;
        this.isCleanPartitions = isCleanPartitions;
        this.isAtomicRestore = isAtomicRestore;
        if (this.isAtomicRestore) {
            this.isForceReplace = isForceReplace;
        }
        properties.put(PROP_RESERVE_REPLICA, String.valueOf(reserveReplica));
        properties.put(PROP_RESERVE_DYNAMIC_PARTITION_ENABLE, String.valueOf(reserveDynamicPartitionEnable));
        properties.put(PROP_IS_BEING_SYNCED, String.valueOf(isBeingSynced));
        properties.put(PROP_CLEAN_TABLES, String.valueOf(isCleanTables));
        properties.put(PROP_CLEAN_PARTITIONS, String.valueOf(isCleanPartitions));
        properties.put(PROP_ATOMIC_RESTORE, String.valueOf(isAtomicRestore));
        properties.put(PROP_FORCE_REPLACE, String.valueOf(isForceReplace));
    }

    public RestoreJob(String label, String backupTs, long dbId, String dbName, BackupJobInfo jobInfo, boolean allowLoad,
            ReplicaAllocation replicaAlloc, long timeoutMs, int metaVersion, boolean reserveReplica,
            boolean reserveDynamicPartitionEnable, boolean isBeingSynced, boolean isCleanTables,
            boolean isCleanPartitions, boolean isAtomicRestore, boolean isForceReplace, Env env, long repoId,
            BackupMeta backupMeta) {
        this(label, backupTs, dbId, dbName, jobInfo, allowLoad, replicaAlloc, timeoutMs, metaVersion, reserveReplica,
                reserveDynamicPartitionEnable, isBeingSynced, isCleanTables, isCleanPartitions, isAtomicRestore,
                isForceReplace, env,
                repoId);
        this.backupMeta = backupMeta;
    }

    /** The check level of partition level reuse, null means the default of the FE config. */
    public void setReuseCheckLevel(String level) {
        if (level != null) {
            properties.put(PROP_REUSE_CHECK_LEVEL, level);
        }
    }

    public boolean isFromLocalSnapshot() {
        return repoId == Repository.KEEP_ON_LOCAL_REPO_ID;
    }

    public RestoreJobState getState() {
        return state;
    }

    public int getMetaVersion() {
        return metaVersion;
    }

    public boolean isBeingSynced() {
        return isBeingSynced;
    }

    public synchronized boolean finishTabletSnapshotTask(SnapshotTask task, TFinishTaskRequest request) {
        if (isLateTaskOfDoneJob(task, request)) {
            return true;
        }
        if (task.isRestoreLocalSource() && task.getJobId() == jobId
                && cancelOnLocalSourceTaskFailure(task, request, RestoreJobState.SNAPSHOTING)) {
            return false;
        }
        if (checkTaskStatus(task, task.getJobId(), request)) {
            return false;
        }
        if (task.isRestoreLocalSource() && !isLocalSourceSnapshotReport(request)) {
            handleUnexpectedLocalSourceReport(task, request);
            return false;
        }

        Preconditions.checkState(request.isSetSnapshotPath());

        // snapshot path does not contains last 'tablet_id' and 'schema_hash' dir
        // eg:
        // /path/to/your/be/data/snapshot/20180410102311.0/
        // Full path will look like:
        // /path/to/your/be/data/snapshot/20180410102311.0/10006/352781111/
        SnapshotInfo info = new SnapshotInfo(task.getDbId(), task.getTableId(), task.getPartitionId(),
                task.getIndexId(), task.getTabletId(), task.getBackendId(),
                task.getSchemaHash(), request.getSnapshotPath(), Lists.newArrayList());

        snapshotInfos.put(task.getTabletId(), task.getBackendId(), info);
        taskProgress.remove(task.getSignature());
        Long removedTabletId = unfinishedSignatureToId.remove(task.getSignature());
        if (removedTabletId != null) {
            recordLocalSourceStats(request);
            taskErrMsg.remove(task.getSignature());
            Preconditions.checkState(task.getTabletId() == removedTabletId, removedTabletId);
            if (LOG.isDebugEnabled()) {
                LOG.debug("get finished snapshot info: {}, unfinished tasks num: {}, remove result: {}. {}",
                          info, unfinishedSignatureToId.size(), this, removedTabletId);
            }
            nudgeIfIdle(unfinishedSignatureToId.isEmpty());
            return true;
        }
        return false;
    }

    // The backend reports the mismatch of a downloaded snapshot with the manifest of the backup as an INTERNAL_ERROR
    // (an old frontend does not know a new status code), with the prefix RESTORE_MANIFEST_MISMATCH in the message.
    @VisibleForTesting
    static boolean isManifestMismatch(TStatus taskStatus) {
        if (taskStatus == null || taskStatus.getStatusCode() == TStatusCode.OK || !taskStatus.isSetErrorMsgs()) {
            return false;
        }
        return Joiner.on(",").join(taskStatus.getErrorMsgs()).contains(RESTORE_MANIFEST_MISMATCH);
    }

    // The backend says that retrying the task cannot succeed, with the prefix RESTORE_NOT_RETRYABLE in the message of
    // the failed status (as for the tasks of the local source, see cancelOnLocalSourceTaskFailure).
    @VisibleForTesting
    static boolean isNotRetryable(TStatus taskStatus) {
        if (taskStatus == null || taskStatus.getStatusCode() == TStatusCode.OK || !taskStatus.isSetErrorMsgs()) {
            return false;
        }
        return Joiner.on(",").join(taskStatus.getErrorMsgs()).contains(RESTORE_NOT_RETRYABLE);
    }

    // The finish report of a RESTORE_DIGEST task: the logical digest of one local replica, see
    // TFinishTaskRequest.logical_digest. A failed task, or a report without a valid digest, is recorded as a replica
    // without digest, and the partition is downloaded. Returns true to remove the task from AgentTaskQueue.
    public synchronized boolean finishRestoreDigestTask(RestoreDigestTask task, TFinishTaskRequest request) {
        if (state != RestoreJobState.VERIFYING || task.getJobId() != jobId) {
            // the job moved on (e.g. the task timed out), or a task of another job
            return true;
        }
        Long tabletId = unfinishedSignatureToId.remove(task.getSignature());
        if (tabletId == null || tabletId != task.getTabletId()) {
            LOG.warn("unknown restore digest task: {}. {}", task, this);
            return true;
        }
        LogicalDigestInfo digest;
        if (request.getTaskStatus().getStatusCode() != TStatusCode.OK) {
            LOG.warn("restore digest task failed: {}, status: {}. {}", task, request.getTaskStatus(), this);
            digest = LogicalDigestInfo.none(LogicalDigestInfo.REASON_ERROR);
        } else {
            digest = LogicalDigestInfo.fromThrift(request.isSetLogicalDigest() ? request.getLogicalDigest() : null);
        }
        ReuseCandidate candidate = digestSignatureToCandidate.get(task.getSignature());
        if (candidate == null || candidate.decided) {
            // the partition is decided (e.g. changed while verifying), nothing to keep
            digestSignatureToCandidate.remove(task.getSignature());
            return true;
        }
        digestResults.put(task.getSignature(), digest);
        judgeCandidate(candidate, false);
        nudgeIfIdle(unfinishedSignatureToId.isEmpty());
        return true;
    }

    public synchronized boolean finishTabletDownloadTask(DownloadTask task, TFinishTaskRequest request) {
        if (isLateTaskOfDoneJob(task, request)) {
            return true;
        }
        if (isManifestMismatch(request.getTaskStatus()) && task.getJobId() == jobId) {
            // The downloaded snapshot does not match the manifest of the backup even after the backend downloaded
            // it again: the backup is broken, waiting until the timeout does not help. Cancel the job at once.
            handleManifestMismatch(task, request);
            return false;
        }
        if (isNotRetryable(request.getTaskStatus()) && task.getJobId() == jobId) {
            // The backend says that the download cannot succeed if it is sent again (e.g. the request of an
            // incremental download of a tablet carries no manifest root): the task would be resent until the job times
            // out. Cancel the job at once, as for the tasks of the local source.
            handleNotRetryableDownloadFailure(task, request);
            return false;
        }
        if (checkTaskStatus(task, task.getJobId(), request)) {
            return false;
        }

        Preconditions.checkState(request.isSetDownloadedTabletIds());

        for (Long tabletId : request.getDownloadedTabletIds()) {
            SnapshotInfo info = snapshotInfos.get(tabletId, task.getBackendId());
            if (info == null) {
                LOG.warn("failed to find snapshot infos of tablet {} in be {}, {}",
                          tabletId, task.getBackendId(), this);
                return false;
            }
        }

        taskProgress.remove(task.getSignature());
        Long beId = unfinishedSignatureToId.remove(task.getSignature());
        if (beId == null || beId != task.getBackendId()) {
            LOG.warn("invalid download task: {}. {}", task, this);
            return false;
        }

        taskErrMsg.remove(task.getSignature());
        recordManifestCheck(task.getBackendId(), request);
        recordDownloadStats(task.getBackendId(), request);
        nudgeIfIdle(unfinishedSignatureToId.isEmpty());
        return true;
    }

    // Add the stats of a snapshot made from the local tablet of the table being replaced (atomic restore). It never
    // fails the job.
    @VisibleForTesting
    void recordLocalSourceStats(TFinishTaskRequest request) {
        try {
            if (!request.isSetDownloadStats() || !request.getDownloadStats().isSetLocalSourceTablets()) {
                return;
            }
            if (downloadStats == null) {
                downloadStats = new RestoreDownloadStats();
            }
            downloadStats.addLocalSource(request.getDownloadStats());
        } catch (Exception e) {
            LOG.warn("failed to record the local source stats, ignore it. {}", this, e);
        }
    }

    // Add the download stats reported by the backend. An old backend does not report it, its replicas are counted as
    // not reported. It never fails the job.
    @VisibleForTesting
    void recordDownloadStats(long beId, TFinishTaskRequest request) {
        try {
            if (!request.isSetDownloadStats()) {
                return;
            }
            if (downloadStats == null) {
                downloadStats = new RestoreDownloadStats();
            }
            downloadStats.add(request.getDownloadStats(), request.getDownloadedTabletIds().size());
        } catch (Exception e) {
            LOG.warn("failed to record the download stats of backend {}, ignore it. {}", beId, this, e);
        }
    }

    public RestoreDownloadStats getDownloadStats() {
        return downloadStats;
    }

    private void resetDownloadStats() {
        RestoreDownloadStats before = downloadStats;
        downloadStats = new RestoreDownloadStats();
        if (before != null) {
            // what the snapshot tasks made from the local tablets, which is before the download
            downloadStats.carryLocalSource(before);
        }
    }

    // Fix the replicas to download in the stats, when the download finishes or the job is cancelled.
    @VisibleForTesting
    void fixDownloadStats() {
        if (downloadStats != null && !downloadStats.isFixed()) {
            downloadStats.fix(countSnapshotsToDownload());
            LOG.info("download stats: {}. {}", downloadStats, this);
        }
    }

    private void handleManifestMismatch(DownloadTask task, TFinishTaskRequest request) {
        String errMsg = request.getTaskStatus().isSetErrorMsgs()
                ? Joiner.on(",").join(request.getTaskStatus().getErrorMsgs()) : "";
        taskErrMsg.put(task.getSignature(), errMsg);
        if (state != RestoreJobState.DOWNLOADING) {
            LOG.warn("ignore manifest mismatch of download task {} in state {}: {}. {}",
                    task.getSignature(), state, errMsg, this);
            return;
        }
        LOG.warn("cancel restore job, the downloaded snapshot does not match the manifest, backend {}: {}. {}",
                task.getBackendId(), errMsg, this);
        status = new Status(ErrCode.COMMON_ERROR, "restore manifest check failed on backend "
                + task.getBackendId() + ": " + errMsg);
        cancelInternal(false);
    }

    // The failure of a download task which the backend says is useless to retry (RESTORE_NOT_RETRYABLE): cancel the
    // job (cancelInternal removes the download tasks of the job from AgentTaskQueue), as for the failure of a task of
    // the local source, see cancelOnLocalSourceTaskFailure. A report of another state is not the one the job waits
    // for, and is ignored.
    private void handleNotRetryableDownloadFailure(DownloadTask task, TFinishTaskRequest request) {
        String errMsg = request.getTaskStatus().isSetErrorMsgs()
                ? Joiner.on(",").join(request.getTaskStatus().getErrorMsgs()) : "";
        taskErrMsg.put(task.getSignature(), errMsg);
        if (state != RestoreJobState.DOWNLOADING) {
            LOG.warn("ignore the failure of download task {} in state {}, retrying is useless: {}. {}",
                    task.getSignature(), state, errMsg, this);
            return;
        }
        LOG.warn("cancel restore job, download task {} failed on backend {}, retrying is useless: {}. {}",
                task.getSignature(), task.getBackendId(), errMsg, this);
        status = new Status(ErrCode.COMMON_ERROR, "the backend " + task.getBackendId()
                + " cannot go on with the download: " + errMsg);
        cancelInternal(false);
    }

    // Record the tablets checked against the manifest by the backend. An old backend does not report it, its
    // tablets are counted as unverified.
    @VisibleForTesting
    void recordManifestCheck(long beId, TFinishTaskRequest request) {
        if (!request.isSetManifestVerifiedTablets()) {
            return;
        }
        boolean digestChecked = request.isSetManifestDigestChecked() && request.isManifestDigestChecked();
        for (Long tabletId : request.getManifestVerifiedTablets()) {
            Pair<Long, Long> replica = Pair.of(tabletId, beId);
            manifestVerifiedReplicas.add(replica);
            if (digestChecked) {
                manifestDigestCheckedReplicas.add(replica);
            }
        }
    }

    // The manifest check result so far, null if the backup has no manifest.
    @VisibleForTesting
    RestoreManifestCheck computeManifestCheck() {
        if (jobInfo == null || !jobInfo.hasManifest()) {
            return null;
        }
        long total = Math.max(countSnapshotsToDownload(), manifestVerifiedReplicas.size());
        long verified = manifestVerifiedReplicas.size();
        boolean digestChecked = verified > 0 && manifestDigestCheckedReplicas.size() == verified;
        return new RestoreManifestCheck(jobInfo.manifestVersion, jobInfo.digestAlgorithm, verified,
                total - verified, digestChecked);
    }

    public RestoreManifestCheck getManifestCheck() {
        return manifestCheck != null ? manifestCheck : computeManifestCheck();
    }

    // The manifest root of a tablet in the backup for the backend to download by the manifest and check the
    // downloaded snapshot, null if the backup has no manifest.
    @VisibleForTesting
    String getExpectedManifestRoot(long repoPartitionId, long repoIndexId, long repoTabletId) {
        if (Config.isCloudMode() || jobInfo == null || !jobInfo.hasManifest()) {
            return null;
        }
        return jobInfo.getManifestRoot(repoPartitionId, repoIndexId, repoTabletId);
    }

    private void resetManifestCheck() {
        manifestCheck = null;
        releaseManifestCheckReplicas();
    }

    // The replicas checked are only needed to compute the result of the check, which is fixed (manifestCheck) when
    // the download finishes or the job is cancelled. Do not hold them as long as the job is kept in the history.
    private void releaseManifestCheckReplicas() {
        manifestVerifiedReplicas = Sets.newHashSet();
        manifestDigestCheckedReplicas = Sets.newHashSet();
    }

    @VisibleForTesting
    int getManifestCheckReplicaNum() {
        return manifestVerifiedReplicas.size() + manifestDigestCheckedReplicas.size();
    }

    public synchronized boolean finishDirMoveTask(DirMoveTask task, TFinishTaskRequest request) {
        if (isLateTaskOfDoneJob(task, request)) {
            return true;
        }
        boolean convergeLocalSource = (task.getIncrementalRange() != null || task.isLocalSourceKept())
                && task.isLocalSourceLoaded();
        boolean notRetryableNonAtomicIncremental = task.getIncrementalRange() != null
                && isNotRetryable(request.getTaskStatus());
        if (task.getJobId() == jobId && (convergeLocalSource || notRetryableNonAtomicIncremental)
                && cancelOnLocalSourceTaskFailure(task, request, RestoreJobState.COMMITTING)) {
            return false;
        }
        if (checkTaskStatus(task, task.getJobId(), request)) {
            return false;
        }

        taskProgress.remove(task.getSignature());
        Long tabletId = unfinishedSignatureToId.remove(task.getSignature());
        if (tabletId == null || tabletId != task.getTabletId()) {
            LOG.warn("invalid dir move task: {}. {}", task, this);
            return false;
        }

        taskErrMsg.remove(task.getSignature());
        nudgeIfIdle(unfinishedSignatureToId.isEmpty());
        return true;
    }

    private boolean submitBatchTask(AgentBoundedBatchTask batchTask) {
        releaseStoppedBatchTasks();
        // A rejected batch task never runs, so it never registers any task and never stops, do not keep it.
        // It is kept after it is submitted, cancel() can not run in between because the job lock is held.
        if (AgentTaskExecutor.submit(batchTask)) {
            submittedBatchTasks.add(batchTask);
            return true;
        }
        return false;
    }

    // Only keep the batch tasks which may still register tasks, release the stopped ones (e.g. those of the
    // previous phases) so that their tasks can be garbage collected. A batch task may stop after the job
    // has moved to the next phase, so this is also done in every run() of the job.
    private void releaseStoppedBatchTasks() {
        submittedBatchTasks.removeIf(AgentBoundedBatchTask::isStopped);
    }

    // A finished or cancelled job no longer waits for any task, but its tasks may still be reported,
    // e.g. tasks that were registered to AgentTaskQueue after the job was cancelled. Such a task must be
    // removed from AgentTaskQueue, otherwise ReportHandler keeps resending it to BE forever.
    private boolean isLateTaskOfDoneJob(AgentTask task, TFinishTaskRequest request) {
        if (!isDone()) {
            return false;
        }
        LOG.info("remove late {} task {} of done restore job, task status: {}. {}", task.getTaskType(),
                task.getSignature(), request.getTaskStatus().getStatusCode(), this);
        return true;
    }

    /**
     * The failure of a task of the local source (the snapshot task which loads the local source into a staging
     * tablet, the move task which appends the increment or confirms a kept tablet): other tasks are resent without
     * end, but these cannot
     * succeed forever if the tablet is not what the job expects, so the job is cancelled (an atomic restore leaves
     * the original table alone) when
     *  - the backend says that retrying is useless (the error has RESTORE_NOT_RETRYABLE), or
     *  - the task failed more than Config.restore_local_source_task_max_retry times. A failure to obtain the tablet
     *    locks is not counted: it is retried at once by design.
     * The failure of the other tasks (whole snapshot, download, move) is not touched.
     *
     * @return true if the job is cancelled
     */
    private boolean cancelOnLocalSourceTaskFailure(AgentTask task, TFinishTaskRequest request,
                                                   RestoreJobState expectedState) {
        if (request.getTaskStatus().getStatusCode() == TStatusCode.OK) {
            return false;
        }
        String errMsg = request.getTaskStatus().isSetErrorMsgs()
                ? Joiner.on(",").join(request.getTaskStatus().getErrorMsgs()) : "";
        if (request.getTaskStatus().getStatusCode() == TStatusCode.OBTAIN_LOCK_FAILED) {
            // not counted
            task.revertFailed();
            return false;
        }
        boolean notRetryable = errMsg.contains(RESTORE_NOT_RETRYABLE);
        if (!notRetryable && task.getFailedTimes() <= Config.restore_local_source_task_max_retry) {
            return false;
        }
        taskErrMsg.put(task.getSignature(), errMsg);
        if (state != expectedState) {
            LOG.warn("ignore the failure of {} task {} in state {}: {}. {}", task.getTaskType(), task.getSignature(),
                    state, errMsg, this);
            return false;
        }
        LOG.warn("cancel restore job, {} task {} of tablet {} failed {} times on backend {}{}: {}. {}",
                task.getTaskType(), task.getSignature(), task.getTabletId(), task.getFailedTimes(),
                task.getBackendId(), notRetryable ? ", retrying is useless" : "", errMsg, this);
        status = new Status(ErrCode.COMMON_ERROR, (notRetryable
                ? "the backend " + task.getBackendId() + " cannot go on with tablet " + task.getTabletId()
                : task.getTaskType() + " task of tablet " + task.getTabletId() + " failed "
                        + task.getFailedTimes() + " times on backend " + task.getBackendId())
                + ": " + errMsg);
        cancelInternal(false);
        return true;
    }

    /**
     * Whether the report of a finished snapshot task of the local source (restore_local_source: a partition that keeps
     * its local data, or the base of an incremental one, in an atomic restore) is what a backend that understood the
     * task answers, which is
     * <ul>
     * <li>the snapshot made from the local tablet, which says so with the stats of the local source
     * (TDownloadStats.local_source_tablets, only the local source path of the backend sets it): the kept partition
     * which the backend did not load by itself, because it does not know restore_kept_load, is loaded by the move
     * task of the commit;</li>
     * <li>or the empty snapshot of a tablet that the backend loaded from the local tablet by itself
     * (restore_kept_load, restore_incremental), which has the same stats, and nothing left to move.</li>
     * </ul>
     * A snapshot with files and without the stats is what a backend which does not know restore_local_source makes:
     * the snapshot of the staging tablet, which has no data (of the tablet being replaced, if it is on the same disk
     * as the staging tablet). A report which lists no file is taken as an empty snapshot.
     */
    @VisibleForTesting
    static boolean isLocalSourceSnapshotReport(TFinishTaskRequest request) {
        if (request.isSetDownloadStats() && request.getDownloadStats().isSetLocalSourceTablets()
                && request.getDownloadStats().getLocalSourceTablets() > 0) {
            return true;
        }
        return !request.isSetSnapshotFiles() || request.getSnapshotFiles().isEmpty();
    }

    /**
     * The backend answered the snapshot task of the local source with an ordinary snapshot (see
     * isLocalSourceSnapshotReport): it does not understand the task, e.g. it was started again with an old version
     * after the job decided to reuse the local data, which the check of the nodes in the beginning of the job does not
     * see. The task is not failed, so it is never retried by the failure limit, and the job would skip the download
     * of the partition and restore it from the snapshot of the staging tablet, which is empty. Cancel the job at once
     * (an atomic restore leaves the table being replaced alone), as the failure the backend says is useless to retry.
     * A report of another state is not the one the job waits for, and is ignored.
     */
    private void handleUnexpectedLocalSourceReport(SnapshotTask task, TFinishTaskRequest request) {
        int files = request.isSetSnapshotFiles() ? request.getSnapshotFiles().size() : 0;
        String unknownFields = task.isRestoreKeptLoad() ? "restore_local_source and restore_kept_load"
                : "restore_local_source";
        String errMsg = "backend " + task.getBackendId() + " answered the snapshot task of the local source of tablet "
                + task.getTabletId() + " (version " + task.getVersion() + ") with an ordinary snapshot of " + files
                + " files: it does not know " + unknownFields + ", e.g. it was rolled back to an old version after "
                + "the restore job decided to keep local data. Restore again after all the backends are of the same "
                + "new version";
        taskErrMsg.put(task.getSignature(), errMsg);
        if (state != RestoreJobState.SNAPSHOTING) {
            LOG.warn("ignore the unexpected report of {} task {} in state {}: {}. {}", task.getTaskType(),
                    task.getSignature(), state, errMsg, this);
            return;
        }
        LOG.warn("cancel restore job, {} task {} of tablet {} on backend {}: {}. {}", task.getTaskType(),
                task.getSignature(), task.getTabletId(), task.getBackendId(), errMsg, this);
        status = new Status(ErrCode.COMMON_ERROR, errMsg);
        cancelInternal(false);
    }

    private boolean checkTaskStatus(AgentTask task, long jobId, TFinishTaskRequest request) {
        Preconditions.checkState(jobId == this.jobId);
        Preconditions.checkState(dbId == task.getDbId());

        if (request.getTaskStatus().getStatusCode() != TStatusCode.OK) {
            taskErrMsg.put(task.getSignature(), Joiner.on(",").join(request.getTaskStatus().getErrorMsgs()));
            return true;
        }
        return false;
    }

    @Override
    public synchronized void replayRun() {
        LOG.info("replay run restore job: {}", this);
        switch (state) {
            case DOWNLOAD:
                replayCheckAndPrepareMeta();
                break;
            case FINISHED:
                replayWaitingAllTabletsCommitted();
                break;
            default:
                break;
        }
    }

    synchronized void replayCancel(RestoreJob cancelledJob) {
        cancelledBeforeMove = cancelledJob.cancelledBeforeMove;
        replayCancel();
    }

    @Override
    public synchronized void replayCancel() {
        cancelInternal(true /* is replay */);
    }

    // Whether the job writes OP_RESTORE_JOB_STATE instead of the whole job when it enters DOWNLOAD and COMMIT.
    private boolean isStateJournalEnabled() {
        // CloudRestoreJob has its own persisted fields and its own DOWNLOAD journal, it keeps writing the whole job.
        return Config.enable_restore_job_state_journal && !Config.isCloudMode();
    }

    // The journal of the DOWNLOAD or COMMIT state the job has just entered, with only what changed since the
    // previous journal of the job.
    private RestoreJobStateChange newStateChange() {
        // Same as AbstractJob.write, in the same order
        Map<Long, String> savedTaskErrMsg = Maps.newLinkedHashMap();
        taskErrMsg.entrySet().stream().limit(3).forEach(e -> savedTaskErrMsg.put(e.getKey(), e.getValue()));

        RestoreJobStateChange stateChange = new RestoreJobStateChange(dbId, label, state, jobId, metaPreparedTime,
                snapshotFinishedTime, downloadFinishedTime, savedTaskErrMsg);
        // These are the objects of the job, not copies, so the journal carries the same objects as the whole job,
        // as they are when it is serialized.
        if (state == RestoreJobState.DOWNLOAD) {
            // Everything checkAndPrepareMeta, the reuse decision and the snapshot tasks produced. jobInfo is not
            // included: they only release digests of it, which the replay releases the same way.
            stateChange.backupMeta = backupMeta;
            stateChange.fileMapping = fileMapping;
            stateChange.restoredPartitions = restoredPartitions;
            stateChange.restoredTbls = restoredTbls;
            stateChange.restoredResources = restoredResources;
            stateChange.restoredVersionInfo = restoredVersionInfo;
            stateChange.snapshotInfos = snapshotInfos;
            stateChange.reuseShadowStats = reuseShadowStats;
            stateChange.downloadStats = downloadStats;
            stateChange.reuseResult = reuseResult;
            // filled right before the journal left to the flusher is logged, see clearTaintOfDownloadedPartitions
            stateChange.taintClearedPartitionIds = taintClearedPartitionIds;
            stateChange.keptLogicalDigestTablets = keptLogicalDigestTablets;
            stateChange.restoredOlapTables = restoredOlapTables;
            stateChange.keptLoadAtSnapshot = keptLoadAtSnapshot;
        } else {
            // Between DOWNLOAD and COMMIT, backupMeta is dropped, the manifest roots of jobInfo are released, which
            // the replay does as well, and the result of the download is fixed.
            Preconditions.checkState(state == RestoreJobState.COMMIT, state);
            stateChange.manifestCheck = manifestCheck;
            stateChange.downloadStats = downloadStats;
        }
        return stateChange;
    }

    // Log the COMMIT state the job has just entered. The DOWNLOAD state is logged in logDownloadJournal().
    private void logCommitJournal() {
        Preconditions.checkState(state == RestoreJobState.COMMIT, state);
        if (isStateJournalEnabled()) {
            env.getEditLog().logRestoreJobStateChange(newStateChange());
        } else {
            env.getEditLog().logRestoreJob(this);
        }
    }

    // Releases the digests of jobInfo that are no longer needed, and records it for the DOWNLOAD state change.
    @VisibleForTesting
    void releaseJobInfoDigests(Set<Long> keepLogicalDigestTablets) {
        jobInfo.releaseDigests(keepLogicalDigestTablets);
        // Releasing with one set and then another keeps the logical digests of the tablets in both.
        if (keptLogicalDigestTablets == null) {
            keptLogicalDigestTablets = Sets.newHashSet(keepLogicalDigestTablets);
        } else {
            keptLogicalDigestTablets.retainAll(keepLogicalDigestTablets);
        }
    }

    /**
     * Apply the journal of entering the DOWNLOAD or COMMIT state to this job, which is in the state of
     * its previous journal. This leaves the job the same as replaying an OP_RESTORE_JOB written at the
     * same point, except that the job is not replaced, so restoredTbls and restoredPartitions stay the
     * objects that replayCheckAndPrepareMeta has put into the catalog.
     */
    public synchronized void replayStateChange(RestoreJobStateChange stateChange) {
        Preconditions.checkState(label.equals(stateChange.label), "%s, %s", stateChange, this);
        if (stateChange.state == RestoreJobState.DOWNLOAD) {
            Preconditions.checkState(state == RestoreJobState.PENDING, "%s, %s", stateChange, this);
        } else {
            Preconditions.checkState(stateChange.state == RestoreJobState.COMMIT, "%s, %s", stateChange, this);
            Preconditions.checkState(state == RestoreJobState.DOWNLOAD, "%s, %s", stateChange, this);
        }

        // First: the job id, set in checkAndPrepareMeta, is how the backup handler keeps the job, see
        // setLocalSourceStagingPartitions.
        jobId = stateChange.jobId;
        metaPreparedTime = stateChange.metaPreparedTime;
        snapshotFinishedTime = stateChange.snapshotFinishedTime;
        downloadFinishedTime = stateChange.downloadFinishedTime;
        taskErrMsg = stateChange.taskErrMsg;
        state = stateChange.state;

        if (stateChange.state == RestoreJobState.DOWNLOAD) {
            backupMeta = stateChange.backupMeta;
            fileMapping = stateChange.fileMapping;
            restoredPartitions = stateChange.restoredPartitions;
            restoredTbls = stateChange.restoredTbls;
            restoredResources = stateChange.restoredResources;
            restoredVersionInfo = stateChange.restoredVersionInfo;
            snapshotInfos = stateChange.snapshotInfos;
            reuseShadowStats = stateChange.reuseShadowStats;
            downloadStats = stateChange.downloadStats;
            reuseResult = stateChange.reuseResult;
            taintClearedPartitionIds = stateChange.taintClearedPartitionIds;
            restoredOlapTables = stateChange.restoredOlapTables;
            keptLoadAtSnapshot = stateChange.keptLoadAtSnapshot;
            if (stateChange.keptLogicalDigestTablets != null) {
                jobInfo.releaseDigests(stateChange.keptLogicalDigestTablets);
            }
            // Like gsonPostProcess of a job that is not done, which a replaced job would have run.
            setLocalSourceStagingPartitions(computeLocalSourceStagingPartitions(reuseResult));
            // Full-job replay rebuilds this index in gsonPostProcess before replayRun.
            refreshLoggedRestoredTableIds();
        } else {
            backupMeta = null;
            jobInfo.releaseManifestRoots();
            manifestCheck = stateChange.manifestCheck;
            downloadStats = stateChange.downloadStats;
        }

        replayRun();
    }

    @Override
    public boolean isPending() {
        return state == RestoreJobState.PENDING;
    }

    @Override
    public boolean isCancelled() {
        return state == RestoreJobState.CANCELLED;
    }

    @Override
    public boolean isFinished() {
        return state == RestoreJobState.FINISHED;
    }

    @Override
    public synchronized Status updateRepo(Repository repo) {
        this.repo = repo;

        if (this.state == RestoreJobState.DOWNLOADING) {
            for (Map.Entry<Long, Long> entry : unfinishedSignatureToId.entrySet()) {
                long signature = entry.getKey();
                long beId = entry.getValue();
                AgentTask task = AgentTaskQueue.getTask(beId, TTaskType.DOWNLOAD, signature);
                if (task == null || task.getTaskType() != TTaskType.DOWNLOAD) {
                    continue;
                }
                ((DownloadTask) task).updateBrokerProperties(
                        repo.getRemoteFileSystem().getStorageProperties().getBackendConfigProperties());
                AgentTaskQueue.updateTask(beId, TTaskType.DOWNLOAD, signature, task);
            }
            LOG.info("finished to update download job properties. {}", this);
        }
        LOG.info("finished to update repo of job. {}", this);
        return Status.OK;
    }

    @Override
    public synchronized void run() {
        if (state == RestoreJobState.FINISHED || state == RestoreJobState.CANCELLED) {
            return;
        }

        releaseStoppedBatchTasks();

        if (System.currentTimeMillis() - createTime > timeoutMs) {
            status = new Status(ErrCode.TIMEOUT, "restore job with label: " + label + "  timeout.");
            cancelInternal(false);
            return;
        }

        // get repo if not set
        if (repo == null && !isFromLocalSnapshot()) {
            repo = env.getBackupHandler().getRepoMgr().getRepo(repoId);
            if (repo == null) {
                status = new Status(ErrCode.COMMON_ERROR, "failed to get repository: " + repoId);
                cancelInternal(false);
                return;
            }
        }

        LOG.info("run restore job: {}", this);

        // With backup_restore_merge_idle_ticks the next state is run in this round as well when the state reached
        // waits for nothing (the cancel check and the pause of the debug point are done before every state).
        int steps = 0;
        do {
            RestoreJobState before = state;
            checkIfNeedCancel();

            if (status.ok()) {
                if (state != RestoreJobState.PENDING && state != RestoreJobState.CREATING
                        && label.equals(DebugPointUtil.getDebugParamOrDefault("FE.PAUSE_NON_PENDING_RESTORE_JOB",
                                ""))) {
                    LOG.info("pause restore job by debug point: {}", this);
                    return;
                }

                switch (state) {
                    case PENDING:
                        checkAndPrepareMeta();
                        break;
                    case CREATING:
                        waitingAllReplicasCreated();
                        break;
                    case VERIFYING:
                        waitingAllDigestsFinished();
                        break;
                    case SNAPSHOTING:
                        waitingAllSnapshotsFinished();
                        break;
                    case DOWNLOAD:
                        downloadSnapshots();
                        break;
                    case DOWNLOADING:
                        waitingAllDownloadFinished();
                        break;
                    case COMMIT:
                        commit();
                        break;
                    case COMMITTING:
                        waitingAllTabletsCommitted();
                        break;
                    default:
                        break;
                }
            }
            if (!Config.backup_restore_merge_idle_ticks || !status.ok() || state == before || isWaitingState()
                    || ++steps >= MAX_MERGED_STEPS_RESTORE) {
                break;
            }
            LOG.info("go on with state {} in the same round. {}", state, this);
        } while (true);

        if (!status.ok()) {
            cancelInternal(false);
        }
    }

    // Whether the state waits for the backends (or is done): the next round looks again, nothing to run now.
    // CREATING polls the create replica tasks every round as before.
    private boolean isWaitingState() {
        switch (state) {
            case CREATING:
            case FINISHED:
            case CANCELLED:
                return true;
            case VERIFYING:
            case SNAPSHOTING:
            case DOWNLOADING:
            case COMMITTING:
                return !unfinishedSignatureToId.isEmpty();
            default:
                return false;
        }
    }

    /**
     * return true if some restored objs have been dropped.
     */
    protected void checkIfNeedCancel() {
        if (state == RestoreJobState.PENDING || state == RestoreJobState.CREATING) {
            return;
        }

        Database db = env.getInternalCatalog().getDbNullable(dbId);
        if (db == null) {
            status = new Status(ErrCode.NOT_FOUND, "database " + dbId + " has been dropped");
            return;
        }

        // Also check tables/partitions fixed in restoredOlapTables: a non-atomic table whose partitions were all kept
        // by reuse (removed from fileMapping in finishVerifying) or a table with no partitions is not in fileMapping,
        // so without this check a concurrent DROP TABLE FORCE + replacement would go unnoticed until after DOWNLOAD is
        // logged.
        Status restoredStatus = checkRestoredOlapTables(db);
        if (!restoredStatus.ok()) {
            status = restoredStatus;
            return;
        }

        for (IdChain idChain : fileMapping.getMapping().keySet()) {
            OlapTable tbl = (OlapTable) db.getTableNullable(idChain.getTblId());
            if (tbl == null) {
                status = new Status(ErrCode.NOT_FOUND, "table " + idChain.getTblId() + " has been dropped");
                return;
            }
            tbl.readLock();
            try {
                Partition part = tbl.getPartition(idChain.getPartId());
                if (part == null) {
                    status = new Status(ErrCode.NOT_FOUND, "partition " + idChain.getPartId() + " has been dropped");
                    return;
                }

                MaterializedIndex index = part.getIndex(idChain.getIdxId());
                if (index == null) {
                    status = new Status(ErrCode.NOT_FOUND, "index " + idChain.getIdxId() + " has been dropped");
                    return;
                }
            } finally {
                tbl.readUnlock();
            }
        }
    }

    /**
     * Restore rules as follow:
     * OlapTable
     * A. Table already exist
     *      A1. Partition already exist, generate file mapping
     *      A2. Partition does not exist, add restored partition to the table.
     *          Reset all index/tablet/replica id, and create replica on BE outside the table lock.
     * B. Table does not exist
     *      B1. Add table to the db, reset all table/index/tablet/replica id,
     *          and create replica on BE outside the db lock.
     * View
     *      * A. View already exist. The same signature is allowed.
     *      * B. View does not exist.
     * All newly created table/partition/index/tablet/replica should be saved for rolling back.
     *
     * Step:
     * 1. download and deserialize backup meta from repository.
     * 2. set all existing restored table's state to RESTORE.
     * 3. check if the expected restore objs are valid.
     * 4. create replicas if necessary.
     * 5. add restored objs to catalog.
     * 6. make snapshot for all replicas for incremental download later.
     */
    private void checkAndPrepareMeta() {
        Database db = env.getInternalCatalog().getDbNullable(dbId);
        if (db == null) {
            status = new Status(ErrCode.NOT_FOUND, "database " + dbId + " does not exist");
            return;
        }

        // generate job id
        jobId = env.getNextId();

        // deserialize meta
        if (!downloadAndDeserializeMetaInfo()) {
            return;
        }
        Preconditions.checkNotNull(backupMeta);

        // Must be done before any local partition is modified by this job.
        captureBackupStamps();
        computeReuseShadowStats(db);
        // The backup meta carries the restore lineage of the source partitions, which must not be inherited.
        clearRestoreLineageInBackupMeta();

        // Check the olap table state.
        //
        // If isAtomicRestore is not set, set all restored tbls' state to RESTORE,
        // the table's origin state must be NORMAL and does not have unfinished load job.
        //
        // The id of each local table that is set here, by the name of the table in the backup. The tables that are
        // restored are fixed by id below, where they are looked at under the database lock: a table that is not the
        // one set here (DROP TABLE FORCE, then another table renamed to the name) is not restored over.
        Map<String, Long> tableIdsWithStateSet = Maps.newHashMap();
        for (String tableName : jobInfo.backupOlapTableObjects.keySet()) {
            Table tbl = db.getTableNullable(jobInfo.getAliasByOriginNameIfSet(tableName));
            if (tbl == null) {
                continue;
            }

            if (tbl.getType() != TableType.OLAP) {
                status = new Status(ErrCode.COMMON_ERROR, "Only support restore OLAP table: " + tbl.getName());
                return;
            }

            OlapTable olapTbl = (OlapTable) tbl;
            if (!olapTbl.writeLockIfExist()) {
                continue;
            }
            try {
                if (olapTbl.getState() != OlapTableState.NORMAL) {
                    status = new Status(ErrCode.COMMON_ERROR,
                            "Table " + tbl.getName() + "'s state is not NORMAL: " + olapTbl.getState().name());
                    return;
                }

                if (olapTbl.existTempPartitions()) {
                    status = new Status(ErrCode.COMMON_ERROR, "Do not support restoring table with temp partitions");
                    return;
                }

                tableIdsWithStateSet.put(tableName, olapTbl.getId());
                if (isAtomicRestore) {
                    // We will create new OlapTable in atomic restore, so does not set the RESTORE state.
                    // Instead, set table in atomic restore state, to forbid the alter table operation.
                    olapTbl.setInAtomicRestore();
                    continue;
                }

                olapTbl.setState(OlapTableState.RESTORE);
                // set restore status for partitions
                BackupOlapTableInfo tblInfo = jobInfo.backupOlapTableObjects.get(tableName);
                for (Map.Entry<String, BackupPartitionInfo> partitionEntry : tblInfo.partitions.entrySet()) {
                    String partitionName = partitionEntry.getKey();
                    Partition partition = olapTbl.getPartition(partitionName);
                    if (partition == null) {
                        continue;
                    }
                    partition.setState(PartitionState.RESTORE);
                }
            } finally {
                olapTbl.writeUnlock();
            }
        }

        for (BackupJobInfo.BackupViewInfo backupViewInfo : jobInfo.newBackupObjects.views) {
            Table tbl = db.getTableNullable(jobInfo.getAliasByOriginNameIfSet(backupViewInfo.name));
            if (tbl == null) {
                continue;
            }
            if (tbl.getType() != TableType.VIEW) {
                status = new Status(ErrCode.COMMON_ERROR,
                        "The local table " + tbl.getName()
                                + " with the same name but a different type of backup meta.");
                return;
            }
        }
        for (BackupJobInfo.BackupOdbcTableInfo backupOdbcTableInfo : jobInfo.newBackupObjects.odbcTables) {
            Table tbl = db.getTableNullable(jobInfo.getAliasByOriginNameIfSet(backupOdbcTableInfo.dorisTableName));
            if (tbl == null) {
                continue;
            }
            if (tbl.getType() != TableType.ODBC) {
                status = new Status(ErrCode.COMMON_ERROR,
                        "The local table " + tbl.getName()
                                + " with the same name but a different type of backup meta.");
                return;
            }
        }
        for (BackupJobInfo.BackupOdbcResourceInfo backupOdbcResourceInfo : jobInfo.newBackupObjects.odbcResources) {
            Resource resource = Env.getCurrentEnv().getResourceMgr().getResource(backupOdbcResourceInfo.name);
            if (resource == null) {
                continue;
            }
            if (resource.getType() != Resource.ResourceType.ODBC_CATALOG) {
                status = new Status(ErrCode.COMMON_ERROR,
                        "The local resource " + resource.getName()
                                + " with the same name but a different type of backup meta.");
                return;
            }
        }
        // the new tablets -> { local tablet, schema hash, storage medium }, used in atomic restore.
        Map<Long, TabletRef> tabletBases = new HashMap<>();
        // the staging tables of atomic restore whose tablets are bound to the tablets of the table being replaced,
        // by the name of the table in the backup
        Map<String, OlapTable> atomicStaging = new HashMap<>();

        // Check and prepare meta objects.

        // The tables that are restored but not committed, because the table name may be changed.
        List<Table> stagingRestoreTables = Lists.newArrayList();
        // The tables and the partitions that this job restores, by id, fixed here where they are chosen, see
        // restoredOlapTables: backup table name -> the table and, by the name that the partition has in the backup, its
        // partitions. They are the existing tables and partitions that are written, and the partitions that are
        // created for them, or the new tables, which are the staging tables of an atomic restore.
        Map<String, RestoredOlapTable> restoredOlapTablesToFix = Maps.newHashMap();
        db.readLock();
        try {
            for (Map.Entry<String, BackupOlapTableInfo> olapTableEntry : jobInfo.backupOlapTableObjects.entrySet()) {
                String tableName = olapTableEntry.getKey();
                BackupOlapTableInfo tblInfo = olapTableEntry.getValue();
                Table remoteTbl = backupMeta.getTable(tableName);
                Preconditions.checkNotNull(remoteTbl);
                Table localTbl = db.getTableNullable(jobInfo.getAliasByOriginNameIfSet(tableName));
                // the table that was set to RESTORE above, or no table if there was none
                Long tableIdWithStateSet = tableIdsWithStateSet.get(tableName);
                if (localTbl == null ? tableIdWithStateSet != null
                        : tableIdWithStateSet == null || tableIdWithStateSet != localTbl.getId()) {
                    status = new Status(ErrCode.COMMON_ERROR, "Table " + jobInfo.getAliasByOriginNameIfSet(tableName)
                            + " was dropped or replaced by another table while the restore job was prepared");
                    return;
                }
                boolean isSchemaChanged = false;
                if (localTbl != null && localTbl.getType() != TableType.OLAP) {
                    // table already exist, but is not OLAP
                    status = new Status(ErrCode.COMMON_ERROR,
                            "The type of local table should be same as type of remote table: "
                                    + remoteTbl.getName());
                    return;
                }

                if (localTbl != null) {
                    OlapTable localOlapTbl = (OlapTable) localTbl;
                    OlapTable remoteOlapTbl = (OlapTable) remoteTbl;
                    // what a non-atomic restore writes: this table and its partitions. An atomic restore writes the
                    // staging table, which is fixed below.
                    RestoredOlapTable restoredLocalTbl = new RestoredOlapTable(localOlapTbl.getId());

                    localOlapTbl.readLock();
                    try {
                        List<String> intersectPartNames = Lists.newArrayList();
                        Status st = localOlapTbl.getIntersectPartNamesWith(remoteOlapTbl, intersectPartNames);
                        if (!st.ok()) {
                            if (isForceReplace) {
                                LOG.info("{}, will force replace, job: {}",
                                        st.getErrMsg(), this);
                                isSchemaChanged = true;
                            } else {
                                status = st;
                                return;
                            }
                        }
                        if (LOG.isDebugEnabled()) {
                            LOG.debug("get intersect part names: {}, job: {}", intersectPartNames, this);
                        }
                        String localTblSignature = localOlapTbl.getSignature(
                                BackupHandler.SIGNATURE_VERSION, intersectPartNames);
                        String remoteTblSignature = remoteOlapTbl.getSignature(
                                BackupHandler.SIGNATURE_VERSION, intersectPartNames);
                        if (!localTblSignature.equals(remoteTblSignature)) {
                            if (isForceReplace) {
                                LOG.info("Table {} already exists but with different schema, will force replace, "
                                        + "local table: {}, remote table: {}",
                                        tableName, localTblSignature, remoteTblSignature);
                                isSchemaChanged = true;
                            } else {
                                String alias = jobInfo.getAliasByOriginNameIfSet(tableName);
                                LOG.warn("Table {} already exists but with different schema, "
                                        + "local table: {}, remote table: {}",
                                        alias, localTblSignature, remoteTblSignature);
                                status = new Status(ErrCode.COMMON_ERROR, "Table "
                                        + alias + " already exist but with different schema");
                                return;
                            }
                        }

                        checkStorageVault(localOlapTbl);
                        if (!status.ok()) {
                            return;
                        }

                        // Table with same name and has same schema. Check partition
                        for (Map.Entry<String, BackupPartitionInfo> partitionEntry : tblInfo.partitions.entrySet()) {
                            String partitionName = partitionEntry.getKey();
                            BackupPartitionInfo backupPartInfo = partitionEntry.getValue();
                            Partition localPartition = localOlapTbl.getPartition(partitionName);
                            Partition remotePartition = remoteOlapTbl.getPartition(partitionName);
                            if (localPartition != null) {
                                // Partition already exist.
                                if (Config.isCloudMode()) {
                                    // cloud mode don't allow restoring on existing partition now.
                                    status = new Status(ErrCode.COMMON_ERROR, "cloud mode don't allow restore"
                                            + " on a exising partition now. local table: " + localTbl.getName()
                                            + " restore partition: " + partitionName);
                                    return;
                                }
                                PartitionInfo localPartInfo = localOlapTbl.getPartitionInfo();
                                PartitionInfo remotePartInfo = remoteOlapTbl.getPartitionInfo();
                                ReplicaAllocation remoteReplicaAlloc = remotePartInfo.getReplicaAllocation(
                                        remotePartition.getId());
                                if (localPartInfo.getType() == PartitionType.RANGE
                                        || localPartInfo.getType() == PartitionType.LIST) {
                                    PartitionItem localItem = localPartInfo.getItem(localPartition.getId());
                                    PartitionItem remoteItem = remoteOlapTbl
                                            .getPartitionInfo().getItem(backupPartInfo.id);
                                    if (!localItem.equals(remoteItem)) {
                                        // Same partition name, different range
                                        if (isForceReplace) {
                                            isSchemaChanged = true;
                                        } else {
                                            status = new Status(ErrCode.COMMON_ERROR, "Partition " + partitionName
                                            + " in table " + localTbl.getName()
                                            + " has different partition item with partition in repository");
                                            return;
                                        }
                                    }
                                }

                                if (isAtomicRestore) {
                                    // skip gen file mapping for atomic restore.
                                    continue;
                                }
                                restoredLocalTbl.getPartitionIds().put(partitionName, localPartition.getId());

                                // Same partition, same range or a single partitioned table.
                                if (genFileMappingWhenBackupReplicasEqual(localPartInfo, localPartition,
                                        localTbl, backupPartInfo, partitionName, tblInfo, remoteReplicaAlloc)) {
                                    return;
                                }
                            } else if (!isAtomicRestore) {
                                // partitions does not exist
                                PartitionInfo localPartitionInfo = localOlapTbl.getPartitionInfo();
                                if (localPartitionInfo.getType() == PartitionType.RANGE
                                        || localPartitionInfo.getType() == PartitionType.LIST) {
                                    PartitionItem remoteItem = remoteOlapTbl.getPartitionInfo()
                                            .getItem(backupPartInfo.id);
                                    if (localPartitionInfo.getAnyIntersectItem(remoteItem, false) != null) {
                                        status = new Status(ErrCode.COMMON_ERROR, "Partition " + partitionName
                                                + " in table " + localTbl.getName()
                                                + " has conflict partition item with existing items");
                                        return;
                                    } else {
                                        // this partition can be added to this table, set ids
                                        ReplicaAllocation restoreReplicaAlloc = replicaAlloc;
                                        if (reserveReplica) {
                                            PartitionInfo remotePartInfo = remoteOlapTbl.getPartitionInfo();
                                            restoreReplicaAlloc = remotePartInfo.getReplicaAllocation(
                                                remotePartition.getId());
                                        }
                                        Partition restorePart = resetPartitionForRestore(localOlapTbl, remoteOlapTbl,
                                                partitionName,
                                                restoreReplicaAlloc);
                                        if (restorePart == null) {
                                            return;
                                        }
                                        restoredPartitions.add(Pair.of(localOlapTbl.getName(), restorePart));
                                        restoredLocalTbl.getPartitionIds().put(partitionName, restorePart.getId());
                                    }
                                } else {
                                    // It is impossible that a single partitioned table exist
                                    // without any existing partition
                                    status = new Status(ErrCode.COMMON_ERROR,
                                            "No partition exist in single partitioned table " + localOlapTbl.getName());
                                    return;
                                }
                            }
                        }
                        if (!isAtomicRestore) {
                            restoredOlapTablesToFix.put(tableName, restoredLocalTbl);
                        }
                    } finally {
                        localOlapTbl.readUnlock();
                    }
                }

                // Table does not exist or atomic restore
                if (localTbl == null || isAtomicRestore) {
                    OlapTable remoteOlapTbl = (OlapTable) remoteTbl;
                    // Retain only expected restore partitions in this table;
                    Set<String> allPartNames = remoteOlapTbl.getPartitionNames();
                    for (String partName : allPartNames) {
                        if (!tblInfo.containsPart(partName)) {
                            remoteOlapTbl.dropPartitionAndReserveTablet(partName);
                        }
                    }

                    // reset all ids in this table
                    String srcDbName = jobInfo.dbName;
                    Status st = remoteOlapTbl.resetIdsForRestore(env, db, replicaAlloc, reserveReplica, srcDbName);
                    if (!st.ok()) {
                        status = st;
                        return;
                    }

                    // reset next version to visible version + 1 for all partitions
                    remoteOlapTbl.resetVersionForRestore();

                    // Reset properties to correct values.
                    remoteOlapTbl.resetPropertiesForRestore(reserveDynamicPartitionEnable, reserveReplica,
                                                            replicaAlloc, isBeingSynced);

                    // DO NOT set remote table's new name here, cause we will still need the origin name later
                    // remoteOlapTbl.setName(jobInfo.getAliasByOriginNameIfSet(tblInfo.name));
                    remoteOlapTbl.setState(allowLoad ? OlapTableState.RESTORE_WITH_LOAD : OlapTableState.RESTORE);

                    // The new table (the staging table of an atomic restore) and its partitions, by the name that they
                    // have in the backup: the name of the table is set below, which also renames the only partition
                    // of an unpartitioned table, and the name of the staging table is not the one of the table after it
                    // replaces the origin table.
                    RestoredOlapTable restoredNewTbl = new RestoredOlapTable(remoteOlapTbl.getId());
                    for (Partition remotePart : remoteOlapTbl.getPartitions()) {
                        restoredNewTbl.getPartitionIds().put(remotePart.getName(), remotePart.getId());
                    }
                    restoredOlapTablesToFix.put(tableName, restoredNewTbl);

                    if (isAtomicRestore && localTbl != null && !isSchemaChanged) {
                        // bind the backends and base tablets from local tbl.
                        status = bindLocalAndRemoteOlapTableReplicas((OlapTable) localTbl, remoteOlapTbl, tabletBases);
                        if (!status.ok()) {
                            return;
                        }
                        atomicStaging.put(tableName, remoteOlapTbl);
                    }
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("put remote table {} to restoredTbls", remoteOlapTbl.getName());
                    }
                    stagingRestoreTables.add(remoteOlapTbl);
                }
            } // end of all restore olap tables

            // restore views
            for (BackupJobInfo.BackupViewInfo backupViewInfo : jobInfo.newBackupObjects.views) {
                String backupViewName = backupViewInfo.name;
                Table localTbl = db.getTableNullable(jobInfo.getAliasByOriginNameIfSet(backupViewName));
                View remoteView = (View) backupMeta.getTable(backupViewName);
                if (localTbl != null) {
                    Preconditions.checkState(localTbl.getType() == TableType.VIEW);
                    View localView = (View) localTbl;
                    String localViewSignature = localView.getSignature(BackupHandler.SIGNATURE_VERSION);
                    // keep compatible with old version, compare the signature without reset view def
                    if (!localViewSignature.equals(remoteView.getSignature(BackupHandler.SIGNATURE_VERSION))) {
                        // reset view def to dest db name and compare signature again
                        String srcDbName = jobInfo.dbName;
                        remoteView.resetViewDefForRestore(srcDbName, db.getName());
                        if (!localViewSignature.equals(remoteView.getSignature(BackupHandler.SIGNATURE_VERSION))) {
                            if (isForceReplace) {
                                LOG.info("View {} already exist but with different schema, will force replace, "
                                        + "local view: {}, remote view: {}",
                                        backupViewName, localViewSignature,
                                        remoteView.getSignature(BackupHandler.SIGNATURE_VERSION));
                            } else {
                                LOG.warn("View {} already exist but with different schema, will force replace, "
                                        + "local view: {}, remote view: {}",
                                        backupViewName, localViewSignature,
                                        remoteView.getSignature(BackupHandler.SIGNATURE_VERSION));
                                status = new Status(ErrCode.COMMON_ERROR, "View "
                                        + jobInfo.getAliasByOriginNameIfSet(backupViewName)
                                        + " already exist but with different schema");
                                return;
                            }
                        }
                    }
                }
                if (localTbl == null || isAtomicRestore) {
                    String srcDbName = jobInfo.dbName;
                    remoteView.resetViewDefForRestore(srcDbName, db.getName());
                    remoteView.resetIdsForRestore(env);
                    stagingRestoreTables.add(remoteView);
                }
            }

            // restore odbc external table
            for (BackupJobInfo.BackupOdbcTableInfo backupOdbcTableInfo : jobInfo.newBackupObjects.odbcTables) {
                String backupOdbcTableName = backupOdbcTableInfo.dorisTableName;
                Table localTbl = db.getTableNullable(jobInfo.getAliasByOriginNameIfSet(backupOdbcTableName));
                OdbcTable remoteOdbcTable = (OdbcTable) backupMeta.getTable(backupOdbcTableName);
                if (localTbl != null) {
                    Preconditions.checkState(localTbl.getType() == TableType.ODBC);
                    OdbcTable localOdbcTable = (OdbcTable) localTbl;
                    if (!localOdbcTable.getSignature(BackupHandler.SIGNATURE_VERSION)
                            .equals(remoteOdbcTable.getSignature(BackupHandler.SIGNATURE_VERSION))) {
                        status = new Status(ErrCode.COMMON_ERROR, "Odbc table "
                                + jobInfo.getAliasByOriginNameIfSet(backupOdbcTableName)
                                + " already exist but with different schema");
                        return;
                    }
                } else {
                    remoteOdbcTable.resetIdsForRestore(env);
                    stagingRestoreTables.add(remoteOdbcTable);
                }
            }

            if (LOG.isDebugEnabled()) {
                LOG.debug("finished to prepare restored partitions and tables. {}", this);
            }
            // for now, nothing is modified in catalog

            if (isAtomicRestore && !restoredPartitions.isEmpty()) {
                throw new RuntimeException("atomic restore is set, but the restored partitions is not empty");
            }

            // generate create replica tasks for all restored partitions
            for (Pair<String, Partition> entry : restoredPartitions) {
                OlapTable localTbl = (OlapTable) db.getTableNullable(entry.first);
                Preconditions.checkNotNull(localTbl, localTbl.getName());
                Partition restorePart = entry.second;
                OlapTable remoteTbl = (OlapTable) backupMeta.getTable(entry.first);
                BackupPartitionInfo backupPartitionInfo
                        = jobInfo.getOlapTableInfo(entry.first).getPartInfo(restorePart.getName());
                createReplicas(db, localTbl, restorePart);
                genFileMapping(localTbl, restorePart, remoteTbl.getId(), backupPartitionInfo,
                        !allowLoad /* if allow load, do not overwrite when commit */);
            }

            // generate create replica task for all restored tables
            for (Table restoreTbl : stagingRestoreTables) {
                if (restoreTbl.getType() == TableType.OLAP) {
                    OlapTable restoreOlapTable = (OlapTable) restoreTbl;
                    for (Partition restorePart : restoreOlapTable.getPartitions()) {
                        createReplicas(db, restoreOlapTable, restorePart, tabletBases);
                        BackupOlapTableInfo backupOlapTableInfo = jobInfo.getOlapTableInfo(restoreOlapTable.getName());
                        genFileMapping(restoreOlapTable, restorePart, backupOlapTableInfo.id,
                                backupOlapTableInfo.getPartInfo(restorePart.getName()),
                                !allowLoad /* if allow load, do not overwrite when commit */,
                                tabletBases);
                    }
                }
                // set restored table's new name after all 'genFileMapping'
                String tableName = jobInfo.getAliasByOriginNameIfSet(restoreTbl.getName());
                if (Env.isStoredTableNamesLowerCase()) {
                    tableName = tableName.toLowerCase();
                }
                if ((restoreTbl.getType() == TableType.OLAP || restoreTbl
                        .getType() == TableType.VIEW) && isAtomicRestore) {
                    tableName = tableAliasWithAtomicRestore(tableName);
                }
                restoreTbl.setName(tableName);
                restoredTbls.add(restoreTbl);
            }

            if (LOG.isDebugEnabled()) {
                LOG.debug("finished to generate create replica tasks. {}", this);
            }
        } finally {
            db.readUnlock();
        }

        if (!status.ok()) {
            return;
        }

        // Fixed from here until the job is finished or cancelled. It is not changed any more, so the journals, which
        // serialize the job without a lock, carry it as it is.
        restoredOlapTables = restoredOlapTablesToFix;

        // The data of the existing partitions to overwrite is about to change. Their lineage must not outlive
        // the data it describes, e.g. if the job is cancelled after some tablets are moved in COMMITTING.
        // This is persisted with the DOWNLOAD edit log (replayed by replayCheckAndPrepareMeta), which is
        // written before any tablet data is moved, and the lineage is written again in allTabletCommitted.
        // The candidates of partition level reuse keep their lineage until they are decided in VERIFYING, nothing
        // local is changed before that.
        //
        // Until the DOWNLOAD log is written, only this master has the invalidation. That never reuses wrong data: no
        // local data is changed before the log, and the master is never less strict than the followers. A master that
        // loses its role exits (Env#startStateListener) and the master that takes over runs the PENDING job again,
        // so the two differ only after a cancel before the log: this master has no lineage and no state token for
        // the partitions, the followers have those of the data that is still there. That costs this master the reuse
        // of the partitions, until they get a token (the next write or backup) and a lineage (the next restore) or
        // the master restarts. It is neither undone by the cancel nor logged: a new journal operation would break
        // the followers of an older version.
        Set<Pair<Long, Long>> candidateKeys = selectReuseCandidates(db, atomicStaging, tabletBases);
        invalidateRestoreLineageOfOverwrittenPartitions(db, candidateKeys);

        // check and restore resources
        checkAndRestoreResources();
        if (!status.ok()) {
            return;
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("finished to restore resources. {}", this.jobId);
        }

        doCreateReplicas();
        if (!status.ok()) {
            return;
        }

        // No log here, PENDING state restore job will redo this method
        state = RestoreJobState.CREATING;
    }

    protected void doCreateReplicas() {
        // Send create replica task to BE outside the db lock
        int numBatchTasks = batchTaskPerTable.values()
                .stream()
                .mapToInt(AgentBatchTask::getTaskNum)
                .sum();
        createReplicaTasksLatch = new MarkedCountDownLatch<>(numBatchTasks);
        if (numBatchTasks > 0) {
            LOG.info("begin to send create replica tasks to BE for restore. total {} tasks. {}",
                    numBatchTasks, this);
            for (AgentBoundedBatchTask batchTask : batchTaskPerTable.values()) {
                for (AgentTask task : batchTask.getAllTasks()) {
                    createReplicaTasksLatch.addMark(task.getBackendId(), task.getTabletId());
                    ((CreateReplicaTask) task).setLatch(createReplicaTasksLatch);
                }
                submitBatchTask(batchTask);
            }
        }

        // No log here, PENDING state restore job will redo this method
        state = RestoreJobState.CREATING;
        createReplicasTimeStamp = System.currentTimeMillis();
        batchTaskPerTable.clear();
    }

    protected void checkStorageVault(OlapTable localTable) {
        // do nothing
    }

    protected void waitingAllReplicasCreated() {
        boolean ok = true;
        try {
            if (!createReplicaTasksLatch.await(0, TimeUnit.SECONDS)) {
                LOG.info("waiting {} create replica tasks for restore to finish. {}",
                        createReplicaTasksLatch.getCount(), this);
                long createReplicasTimeOut = DbUtil.getCreateReplicasTimeoutMs(createReplicaTasksLatch.getMarkCount());
                long tryCreateTime = System.currentTimeMillis() - createReplicasTimeStamp;
                if (tryCreateTime > createReplicasTimeOut) {
                    status = new Status(ErrCode.TIMEOUT,
                            "restore job with create replicas timeout: " + tryCreateTime + " with label: " + label);
                    cancelInternal(false);
                    LOG.warn("restore job {} create replicas timeout, cancel {}", jobId, this);
                }
                return;
            }
        } catch (InterruptedException e) {
            LOG.warn("InterruptedException, {}", this, e);
            ok = false;
        }

        if (!(ok && createReplicaTasksLatch.getStatus().ok())) {
            // only show at most 10 results
            List<String> subList = createReplicaTasksLatch.getLeftMarks().stream().limit(10)
                    .map(item -> "(backendId = " + item.getKey() + ", tabletId = "  + item.getValue() + ")")
                    .collect(Collectors.toList());
            String idStr = Joiner.on(", ").join(subList);
            String reason = "TIMEDOUT";
            if (!createReplicaTasksLatch.getStatus().ok()) {
                reason = createReplicaTasksLatch.getStatus().getErrorMsg();
            }
            String errMsg = String.format(
                    "Failed to create replicas for restore: %s, unfinished marks: %s", reason, idStr);
            status = new Status(ErrCode.COMMON_ERROR, errMsg);
            return;
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("finished to create all restored replicas. {}", this);
        }
        allReplicasCreated();
    }

    protected void allReplicasCreated() {
        Database db = env.getInternalCatalog().getDbNullable(dbId);
        if (db == null) {
            status = new Status(ErrCode.NOT_FOUND, "database " + dbId + " does not exist");
            return;
        }

        // add restored partitions.
        // table should be in State RESTORE, so no other partitions can be
        // added to or removed from this table during the restore process.
        Map<Long, String> backupTableNameById = restoredPartitions.isEmpty()
                ? null : buildBackupTableNameByRestoredTableId();
        for (Pair<String, Partition> entry : restoredPartitions) {
            OlapTable localTbl = asOlapTable(db.getTableNullable(entry.first));
            if (backupTableNameById != null) {
                String backupTableName = localTbl == null ? null : backupTableNameById.get(localTbl.getId());
                RestoredOlapTable restored = backupTableName == null ? null : restoredOlapTables.get(backupTableName);
                Long fixedPartId = restored == null ? null : restored.getPartitionIds().get(entry.second.getName());
                if (fixedPartId == null || fixedPartId != entry.second.getId()) {
                    // the partition is made for a table that was fixed when the job was prepared, which a DDL has
                    // dropped and replaced by another table under the name (DROP TABLE FORCE, then a RENAME)
                    status = new Status(ErrCode.NOT_FOUND, "table " + entry.first
                            + " was dropped or replaced by another table while the restore job was running");
                    return;
                }
            } else if (localTbl == null) {
                status = new Status(ErrCode.NOT_FOUND, "table " + entry.first + " does not exist");
                return;
            }
            localTbl.writeLock();
            try {
                Partition restoredPart = entry.second;
                OlapTable remoteTbl = (OlapTable) backupMeta.getTable(entry.first);
                if (localTbl.getPartitionInfo().getType() == PartitionType.RANGE
                        || localTbl.getPartitionInfo().getType() == PartitionType.LIST) {

                    PartitionInfo remotePartitionInfo = remoteTbl.getPartitionInfo();
                    PartitionInfo localPartitionInfo = localTbl.getPartitionInfo();
                    BackupPartitionInfo backupPartitionInfo
                            = jobInfo.getOlapTableInfo(entry.first).getPartInfo(restoredPart.getName());
                    long remotePartId = backupPartitionInfo.id;
                    PartitionItem remoteItem = remoteTbl.getPartitionInfo().getItem(remotePartId);
                    DataProperty remoteDataProperty = remotePartitionInfo.getDataProperty(remotePartId);
                    ReplicaAllocation restoreReplicaAlloc = replicaAlloc;
                    if (reserveReplica) {
                        restoreReplicaAlloc = remotePartitionInfo.getReplicaAllocation(remotePartId);
                    }
                    localPartitionInfo.addPartition(restoredPart.getId(), false, remoteItem,
                            remoteDataProperty, restoreReplicaAlloc,
                            remotePartitionInfo.getIsInMemory(remotePartId),
                            remotePartitionInfo.getIsMutable(remotePartId));
                }
                localTbl.addPartition(restoredPart);
            } finally {
                localTbl.writeUnlock();
            }
        }

        // add restored tables
        for (Table tbl : restoredTbls) {
            if (!db.writeLockIfExist()) {
                status = new Status(ErrCode.COMMON_ERROR, "Database " + db.getFullName() + " has been dropped");
                return;
            }
            tbl.writeLock();
            try {
                if (!db.registerTable(tbl)) {
                    status = new Status(ErrCode.COMMON_ERROR, "Table " + tbl.getName()
                            + " already exist in db: " + db.getFullName());
                    return;
                }
            } finally {
                tbl.writeUnlock();
                db.writeUnlock();
            }
        }

        LOG.info("finished to prepare meta. {}", this);

        if (jobInfo.content == null || jobInfo.content == BackupContent.ALL) {
            if (!reuseCandidates.isEmpty()) {
                // The snapshots of the partitions that keep their data are not needed, decide them first.
                metaPreparedTime = System.currentTimeMillis();
                startVerifying(db);
                return;
            }
            // nothing to verify, no digest is needed any more
            releaseDigestsOfJobInfo();
            prepareAndSendSnapshotTaskForOlapTable(db);
            if (!status.ok()) {
                return;
            }
        }

        metaPreparedTime = System.currentTimeMillis();
        state = RestoreJobState.SNAPSHOTING;
        // No log here, PENDING state restore job will redo this method
    }

    private Status bindLocalAndRemoteOlapTableReplicas(
            OlapTable localOlapTbl, OlapTable remoteOlapTbl,
            Map<Long, TabletRef> tabletBases) {
        localOlapTbl.readLock();
        try {
            // The storage medium of the remote olap table's storage is HDD, because we want to
            // restore the tables in another cluster might without SSD.
            //
            // Keep the storage medium of the new olap table the same as the old one, so that
            // the replicas in the new olap table will not be migrated to other storage mediums.
            remoteOlapTbl.setStorageMedium(localOlapTbl.getStorageMedium());
            for (Partition partition : remoteOlapTbl.getPartitions()) {
                Partition localPartition = localOlapTbl.getPartition(partition.getName());
                if (localPartition == null) {
                    continue;
                }
                // Since the replicas are bound to the same disk, the storage medium must be the same
                // to avoid media migration.
                TStorageMedium storageMedium = localOlapTbl.getPartitionInfo()
                        .getDataProperty(localPartition.getId()).getStorageMedium();
                remoteOlapTbl.getPartitionInfo().getDataProperty(partition.getId())
                        .setStorageMedium(storageMedium);
                if (LOG.isDebugEnabled()) {
                    LOG.debug("bind local partition {} and remote partition {} with same storage medium {}, name: {}",
                            localPartition.getId(), partition.getId(), storageMedium, partition.getName());
                }
                for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.VISIBLE)) {
                    String indexName = remoteOlapTbl.getIndexNameById(index.getId());
                    Long localIndexId = localOlapTbl.getIndexIdByName(indexName);
                    MaterializedIndex localIndex = localIndexId == null ? null : localPartition.getIndex(localIndexId);
                    if (localIndex == null) {
                        continue;
                    }
                    int schemaHash = localOlapTbl.getSchemaHashByIndexId(localIndexId);
                    if (schemaHash == -1) {
                        return new Status(ErrCode.COMMON_ERROR, String.format(
                                "schema hash of local index %d is not found, remote table=%d, remote index=%d, "
                                + "local table=%d, local index=%d", localIndexId, remoteOlapTbl.getId(), index.getId(),
                                localOlapTbl.getId(), localIndexId));
                    }

                    List<Tablet> localTablets = localIndex.getTablets();
                    List<Tablet> remoteTablets = index.getTablets();
                    if (localTablets.size() != remoteTablets.size()) {
                        LOG.warn("skip bind replicas because the size of local tablet {} is not equals to "
                                + "the remote {}, is_atomic_restore=true, remote table={}, remote index={}, "
                                + "local table={}, local index={}", localTablets.size(), remoteTablets.size(),
                                remoteOlapTbl.getId(), index.getId(), localOlapTbl.getId(), localIndexId);
                        continue;
                    }
                    for (int i = 0; i < remoteTablets.size(); i++) {
                        Tablet localTablet = localTablets.get(i);
                        Tablet remoteTablet = remoteTablets.get(i);
                        List<Replica> localReplicas = localTablet.getReplicas();
                        List<Replica> remoteReplicas = remoteTablet.getReplicas();
                        if (localReplicas.size() != remoteReplicas.size()) {
                            LOG.warn("skip bind replicas because the size of local replicas {} is not equals to "
                                    + "the remote {}, is_atomic_restore=true, remote table={}, remote index={}, "
                                    + "local table={}, local index={}, local tablet={}, remote tablet={}",
                                    localReplicas.size(), remoteReplicas.size(), remoteOlapTbl.getId(),
                                    index.getId(), localOlapTbl.getId(), localIndexId, localTablet.getId(),
                                    remoteTablet.getId());
                            continue;
                        }
                        for (int j = 0; j < remoteReplicas.size(); j++) {
                            long backendId = localReplicas.get(j).getBackendIdWithoutException();
                            remoteReplicas.get(j).setBackendId(backendId);
                            if (LOG.isDebugEnabled()) {
                                LOG.debug("bind local replica {} and remote replica {} with same backend {}, table={}",
                                        localReplicas.get(j).getId(), remoteReplicas.get(j).getId(), backendId,
                                        localOlapTbl.getName());
                            }
                        }
                        tabletBases.put(remoteTablet.getId(), new TabletRef(localTablet.getId(), schemaHash));
                    }
                }
            }
        } finally {
            localOlapTbl.readUnlock();
        }
        return Status.OK;
    }

    protected void prepareAndSendSnapshotTaskForOlapTable(Database db) {
        LOG.info("begin to make snapshot. {} when restore content is ALL", this);
        // begin to make snapshots for all replicas
        // snapshot is for incremental download
        unfinishedSignatureToId.clear();
        taskProgress.clear();
        taskErrMsg.clear();
        Multimap<Long, Long> bePathsMap = HashMultimap.create();
        AgentBoundedBatchTask batchTask = new AgentBoundedBatchTask(
                Config.backup_restore_batch_task_num_per_rpc, Config.restore_task_concurrency_per_be);
        db.readLock();
        try {
            for (Map.Entry<IdChain, IdChain> entry : fileMapping.getMapping().entrySet()) {
                IdChain idChain = entry.getKey();
                Table rawTbl = db.getTableNullable(idChain.getTblId());
                if (!(rawTbl instanceof OlapTable)) {
                    unfinishedSignatureToId.clear();
                    status = new Status(ErrCode.NOT_FOUND, "table " + idChain.getTblId() + " does not exist");
                    return;
                }
                OlapTable tbl = (OlapTable) rawTbl;
                tbl.readLock();
                try {
                    Partition part = tbl.getPartition(idChain.getPartId());
                    if (part == null) {
                        unfinishedSignatureToId.clear();
                        status = new Status(ErrCode.NOT_FOUND, "partition " + idChain.getPartId()
                                + " of table " + tbl.getName() + " does not exist");
                        return;
                    }
                    MaterializedIndex index = part.getIndex(idChain.getIdxId());
                    if (index == null) {
                        unfinishedSignatureToId.clear();
                        status = new Status(ErrCode.NOT_FOUND, "index " + idChain.getIdxId()
                                + " of partition " + part.getName() + " does not exist");
                        return;
                    }
                    Tablet tablet = index.getTablet(idChain.getTabletId());
                    if (tablet == null) {
                        unfinishedSignatureToId.clear();
                        status = new Status(ErrCode.NOT_FOUND, "tablet " + idChain.getTabletId()
                                + " of index " + index.getId() + " does not exist");
                        return;
                    }
                    Replica replica = tablet.getReplicaById(idChain.getReplicaId());
                    if (replica == null) {
                        unfinishedSignatureToId.clear();
                        status = new Status(ErrCode.NOT_FOUND, "replica " + idChain.getReplicaId()
                                + " of tablet " + tablet.getId() + " does not exist");
                        return;
                    }
                    long signature = env.getNextId();
                    boolean isRestoreTask = true;
                    // We don't care the visible version in restore job, the end version is used.
                    long visibleVersion = -1L;
                    // Atomic restore, a partition that keeps the data of the table being replaced, or its base: the
                    // snapshot is made from the local tablet at this version (the one of the proof).
                    RestoreReuseResult.Decision atomicDecision = getAtomicLocalDecision(tbl.getId(), part.getId());
                    if (atomicDecision != null) {
                        if (!entry.getValue().hasRefTabletId()) {
                            unfinishedSignatureToId.clear();
                            status = new Status(ErrCode.COMMON_ERROR, "the tablet " + tablet.getId()
                                    + " of the partition " + atomicDecision.tableName + "."
                                    + atomicDecision.partitionName + " is not bound to a local tablet");
                            return;
                        }
                        visibleVersion = atomicDecision.version;
                    }
                    long beId = replica.getBackendIdWithoutException();
                    SnapshotTask task = new SnapshotTask(null, beId,
                            signature, jobId, db.getId(),
                            tbl.getId(), part.getId(), index.getId(), tablet.getId(), visibleVersion,
                            tbl.getSchemaHashByIndexId(index.getId()), timeoutMs, isRestoreTask);
                    if (entry.getValue().hasRefTabletId()) {
                        task.setRefTabletId(entry.getValue().getRefTabletId());
                    }
                    if (atomicDecision != null) {
                        task.setRestoreLocalSource(true);
                        if (atomicDecision.kept && isKeptLoadAtSnapshotEnabled()) {
                            // loaded into the staging tablet by the snapshot task, the move only confirms it
                            task.setRestoreKeptLoad(true);
                        }
                    }
                    if (isIncrementalPartition(tbl.getId(), part.getId())) {
                        // an empty dir, only the increment is downloaded into it
                        task.setRestoreIncremental(true);
                    }
                    batchTask.addTask(task);
                    unfinishedSignatureToId.put(signature, tablet.getId());
                    bePathsMap.put(beId, replica.getPathHash());
                } finally {
                    tbl.readUnlock();
                }
            }
        } finally {
            db.readUnlock();
        }

        // check disk capacity
        org.apache.doris.common.Status st = Env.getCurrentSystemInfo().checkExceedDiskCapacityLimit(bePathsMap, true);
        if (!st.ok()) {
            unfinishedSignatureToId.clear();
            status = new Status(ErrCode.COMMON_ERROR, st.getErrorMsg());
            return;
        }

        submitBatchTask(batchTask);
        LOG.info("finished to send snapshot tasks, num: {}. {}", batchTask.getTaskNum(), this);
    }

    private void checkAndRestoreResources() {
        ResourceMgr resourceMgr = Env.getCurrentEnv().getResourceMgr();
        for (BackupJobInfo.BackupOdbcResourceInfo backupOdbcResourceInfo : jobInfo.newBackupObjects.odbcResources) {
            String backupResourceName = backupOdbcResourceInfo.name;
            Resource localResource = resourceMgr.getResource(backupResourceName);
            OdbcCatalogResource remoteOdbcResource = (OdbcCatalogResource) backupMeta.getResource(backupResourceName);
            if (localResource != null) {
                if (localResource.getType() != Resource.ResourceType.ODBC_CATALOG) {
                    status = new Status(ErrCode.COMMON_ERROR, "The type of local resource "
                            + backupResourceName + " is not same as restored resource");
                    return;
                }
                OdbcCatalogResource localOdbcResource = (OdbcCatalogResource) localResource;
                if (localOdbcResource.getSignature(BackupHandler.SIGNATURE_VERSION)
                        != remoteOdbcResource.getSignature(BackupHandler.SIGNATURE_VERSION)) {
                    status = new Status(ErrCode.COMMON_ERROR, "Odbc resource "
                            + jobInfo.getAliasByOriginNameIfSet(backupResourceName)
                            + " already exist but with different properties");
                    return;
                }
            } else {
                try {
                    // restore resource
                    resourceMgr.createResource(remoteOdbcResource, false);
                } catch (DdlException e) {
                    status = new Status(ErrCode.COMMON_ERROR, e.getMessage());
                    return;
                }
                restoredResources.add(remoteOdbcResource);
            }
        }
    }

    private boolean genFileMappingWhenBackupReplicasEqual(PartitionInfo localPartInfo, Partition localPartition,
            Table localTbl, BackupPartitionInfo backupPartInfo, String partitionName, BackupOlapTableInfo tblInfo,
            ReplicaAllocation remoteReplicaAlloc) {
        short restoreReplicaNum;
        short localReplicaNum = localPartInfo.getReplicaAllocation(localPartition.getId()).getTotalReplicaNum();
        if (!reserveReplica) {
            restoreReplicaNum = replicaAlloc.getTotalReplicaNum();
        } else {
            restoreReplicaNum = remoteReplicaAlloc.getTotalReplicaNum();
        }
        if (localReplicaNum != restoreReplicaNum) {
            status = new Status(ErrCode.COMMON_ERROR, "Partition " + partitionName
                    + " in table " + localTbl.getName()
                    + " has different replication num '"
                    + localReplicaNum
                    + "' with partition in repository, which is " + restoreReplicaNum);
            return true;
        }

        // No need to check range, just generate file mapping
        OlapTable localOlapTbl = (OlapTable) localTbl;
        genFileMapping(localOlapTbl, localPartition, tblInfo.id, backupPartInfo,
                true /* overwrite when commit */);
        restoredVersionInfo.put(localOlapTbl.getId(), localPartition.getId(), backupPartInfo.version);
        return false;
    }

    protected void createReplicas(Database db, OlapTable localTbl, Partition restorePart) {
        createReplicas(db, localTbl, restorePart, null);
    }

    protected void createReplicas(Database db, OlapTable localTbl, Partition restorePart,
            Map<Long, TabletRef> tabletBases) {
        Set<String> bfColumns = localTbl.getCopiedBfColumns();
        double bfFpp = localTbl.getBfFpp();

        AgentBoundedBatchTask batchTask = batchTaskPerTable.get(localTbl.getId());
        if (batchTask == null) {
            batchTask = new AgentBoundedBatchTask(
                    Config.backup_restore_batch_task_num_per_rpc, Config.restore_task_concurrency_per_be);
            batchTaskPerTable.put(localTbl.getId(), batchTask);
        }

        BinlogConfig binlogConfig;
        localTbl.readLock();
        try {
            binlogConfig = new BinlogConfig(localTbl.getBinlogConfig());
        } finally {
            localTbl.readUnlock();
        }
        Map<Object, Object> objectPool = new HashMap<Object, Object>();
        List<String> rowStoreColumns = localTbl.getTableProperty().getCopiedRowStoreColumns();
        for (MaterializedIndex restoredIdx : restorePart.getMaterializedIndices(IndexExtState.VISIBLE)) {
            MaterializedIndexMeta indexMeta = localTbl.getIndexMetaByIndexId(restoredIdx.getId());
            List<Index> indexes = restoredIdx.getId() == localTbl.getBaseIndexId()
                                    ? localTbl.getCopiedIndexes() : null;
            List<Integer> clusterKeyIndexes = null;
            if (indexMeta.getIndexId() == localTbl.getBaseIndexId() || localTbl.isShadowIndex(indexMeta.getIndexId())) {
                clusterKeyIndexes = OlapTable.getClusterKeyIndexes(indexMeta.getSchema());
            }
            for (Tablet restoreTablet : restoredIdx.getTablets()) {
                TabletRef baseTabletRef = tabletBases == null ? null : tabletBases.get(restoreTablet.getId());
                // All restored replicas will be saved to HDD by default.
                TStorageMedium storageMedium = TStorageMedium.HDD;
                if (tabletBases != null) {
                    // ensure this tablet is bound to the same backend disk as the origin table's tablet.
                    storageMedium = localTbl.getPartitionInfo().getDataProperty(restorePart.getId()).getStorageMedium();
                }
                TabletMeta tabletMeta = new TabletMeta(db.getId(), localTbl.getId(), restorePart.getId(),
                        restoredIdx.getId(), indexMeta.getSchemaHash(), storageMedium);
                Env.getCurrentInvertedIndex().addTablet(restoreTablet.getId(), tabletMeta);
                for (Replica restoreReplica : restoreTablet.getReplicas()) {
                    Env.getCurrentInvertedIndex().addReplica(restoreTablet.getId(), restoreReplica);
                    CreateReplicaTask task = new CreateReplicaTask(restoreReplica.getBackendIdWithoutException(), dbId,
                            localTbl.getId(), restorePart.getId(), restoredIdx.getId(),
                            restoreTablet.getId(), restoreReplica.getId(), indexMeta.getShortKeyColumnCount(),
                            indexMeta.getSchemaHash(), restoreReplica.getVersion(),
                            indexMeta.getKeysType(), TStorageType.COLUMN,
                            storageMedium,
                            indexMeta.getSchema(), bfColumns, bfFpp, null,
                            indexes,
                            localTbl.isInMemory(),
                            localTbl.getPartitionInfo().getTabletType(restorePart.getId()),
                            null,
                            localTbl.getCompressionType(),
                            localTbl.getEnableUniqueKeyMergeOnWrite(), localTbl.getStoragePolicy(),
                            localTbl.disableAutoCompaction(),
                            localTbl.enableSingleReplicaCompaction(),
                            localTbl.skipWriteIndexOnLoad(),
                            localTbl.getCompactionPolicy(),
                            localTbl.getTimeSeriesCompactionGoalSizeMbytes(),
                            localTbl.getTimeSeriesCompactionFileCountThreshold(),
                            localTbl.getTimeSeriesCompactionTimeThresholdSeconds(),
                            localTbl.getTimeSeriesCompactionEmptyRowsetsThreshold(),
                            localTbl.getTimeSeriesCompactionLevelThreshold(),
                            localTbl.storeRowColumn(),
                            binlogConfig,
                            localTbl.getRowStoreColumnsUniqueIds(rowStoreColumns),
                            objectPool,
                            localTbl.rowStorePageSize(),
                            localTbl.variantEnableFlattenNested(),
                            localTbl.storagePageSize(), localTbl.getTDEAlgorithm(),
                            localTbl.storageDictPageSize());
                    task.setInvertedIndexFileStorageFormat(localTbl.getInvertedIndexFileStorageFormat());
                    task.setInRestoreMode(true);
                    if (baseTabletRef != null) {
                        // ensure this replica is bound to the same backend disk as the origin table's replica.
                        task.setBaseTablet(baseTabletRef.tabletId, baseTabletRef.schemaHash);
                        LOG.info("set base tablet {} for replica {} in restore job {}, tablet id={}",
                                baseTabletRef.tabletId, restoreReplica.getId(), jobId, restoreTablet.getId());
                    }
                    if (!CollectionUtils.isEmpty(clusterKeyIndexes)) {
                        task.setClusterKeyIndexes(clusterKeyIndexes);
                        LOG.info("table: {}, partition: {}, index: {}, tablet: {}, cluster key indexes: {}",
                                localTbl.getId(), restorePart.getId(), restoredIdx.getId(), restoreTablet.getId(),
                                clusterKeyIndexes);
                    }
                    batchTask.addTask(task);
                }
            }
        }
    }

    // reset remote partition.
    // reset all id in remote partition, but DO NOT modify any exist catalog objects.
    @VisibleForTesting
    protected Partition resetPartitionForRestore(OlapTable localTbl, OlapTable remoteTbl, String partName,
                                                 ReplicaAllocation replicaAlloc) {
        Preconditions.checkState(localTbl.getPartition(partName) == null);
        Partition remotePart = remoteTbl.getPartition(partName);
        Preconditions.checkNotNull(remotePart);
        PartitionInfo localPartitionInfo = localTbl.getPartitionInfo();
        Preconditions.checkState(localPartitionInfo.getType() == PartitionType.RANGE
                || localPartitionInfo.getType() == PartitionType.LIST);

        // generate new partition id
        long newPartId = env.getNextId();
        long oldPartId = remotePart.getId();
        remotePart.setIdForRestore(newPartId);

        // indexes
        Map<String, Long> localIdxNameToId = localTbl.getIndexNameToId();
        for (String localIdxName : localIdxNameToId.keySet()) {
            // set ids of indexes in remote partition to the local index ids
            long remoteIdxId = remoteTbl.getIndexIdByName(localIdxName);
            MaterializedIndex remoteIdx = remotePart.getIndex(remoteIdxId);
            long localIdxId = localIdxNameToId.get(localIdxName);
            remoteIdx.setIdForRestore(localIdxId);
            if (localIdxId != localTbl.getBaseIndexId()) {
                // not base table, reset
                remotePart.deleteRollupIndex(remoteIdxId);
                remotePart.createRollupIndex(remoteIdx);
            }
        }

        // save version info for creating replicas
        long visibleVersion = remotePart.getVisibleVersion();
        remotePart.setNextVersion(visibleVersion + 1);
        LOG.info("reset partition {} for restore, visible version: {}, old partition id: {}",
                newPartId, visibleVersion, oldPartId);

        return resetTabletForRestore(localTbl, remoteTbl, remotePart, replicaAlloc);
    }

    protected Partition resetTabletForRestore(OlapTable localTbl, OlapTable remoteTbl, Partition remotePart,
                                         ReplicaAllocation replicaAlloc) {
        // tablets
        long visibleVersion = remotePart.getVisibleVersion();
        Map<Tag, Integer> nextIndexes = Maps.newHashMap();
        for (MaterializedIndex remoteIdx : remotePart.getMaterializedIndices(IndexExtState.VISIBLE)) {
            int schemaHash = remoteTbl.getSchemaHashByIndexId(remoteIdx.getId());
            int remotetabletSize = remoteIdx.getTablets().size();
            remoteIdx.clearTabletsForRestore();
            for (int i = 0; i < remotetabletSize; i++) {
                // generate new tablet id
                long newTabletId = env.getNextId();
                Tablet newTablet = EnvFactory.getInstance().createTablet(newTabletId);
                // add tablet to index, but not add to TabletInvertedIndex
                remoteIdx.addTablet(newTablet, null /* tablet meta */, true /* is restore */);
                // replicas
                try {
                    Pair<Map<Tag, List<Long>>, TStorageMedium> beIdsAndMedium = Env.getCurrentSystemInfo()
                            .selectBackendIdsForReplicaCreation(replicaAlloc, nextIndexes, null, false, false);
                    Map<Tag, List<Long>> beIds = beIdsAndMedium.first;
                    for (Map.Entry<Tag, List<Long>> entry : beIds.entrySet()) {
                        for (Long beId : entry.getValue()) {
                            long newReplicaId = env.getNextId();
                            Replica newReplica = new Replica(newReplicaId, beId, ReplicaState.NORMAL, visibleVersion,
                                    schemaHash);
                            newTablet.addReplica(newReplica, true /* is restore */);
                        }
                    }
                } catch (DdlException e) {
                    status = new Status(ErrCode.COMMON_ERROR, e.getMessage());
                    return null;
                }
            }
        }
        return remotePart;
    }

    // files in repo to files in local
    protected void genFileMapping(OlapTable localTbl, Partition localPartition, Long remoteTblId,
            BackupPartitionInfo backupPartInfo, boolean overwrite) {
        genFileMapping(localTbl, localPartition, remoteTblId, backupPartInfo, overwrite, null);
    }

    protected void genFileMapping(OlapTable localTbl, Partition localPartition, Long remoteTblId,
                                  BackupPartitionInfo backupPartInfo, boolean overwrite,
                                  Map<Long, TabletRef> tabletBases) {
        for (MaterializedIndex localIdx : localPartition.getMaterializedIndices(IndexExtState.VISIBLE)) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("get index id: {}, index name: {}", localIdx.getId(),
                        localTbl.getIndexNameById(localIdx.getId()));
            }
            BackupIndexInfo backupIdxInfo = backupPartInfo.getIdx(localTbl.getIndexNameById(localIdx.getId()));
            Preconditions.checkState(backupIdxInfo.sortedTabletInfoList.size() == localIdx.getTablets().size());
            for (int i = 0; i < localIdx.getTablets().size(); i++) {
                Tablet localTablet = localIdx.getTablets().get(i);
                BackupTabletInfo backupTabletInfo = backupIdxInfo.sortedTabletInfoList.get(i);
                if (LOG.isDebugEnabled()) {
                    LOG.debug("get tablet mapping: {} to {}, index {}", backupTabletInfo.id, localTablet.getId(), i);
                }
                for (Replica localReplica : localTablet.getReplicas()) {
                    long refTabletId = -1L;
                    if (tabletBases != null && tabletBases.containsKey(localTablet.getId())) {
                        refTabletId = tabletBases.get(localTablet.getId()).tabletId;
                        if (LOG.isDebugEnabled()) {
                            LOG.debug("restored tablet {} is based on exists tablet {}",
                                    localTablet.getId(), refTabletId);
                        }
                    }

                    long noReplicaId = -1L;
                    long noRefTabletId = -1L;
                    IdChain src = new IdChain(remoteTblId, backupPartInfo.id, backupIdxInfo.id,
                            backupTabletInfo.id, noReplicaId, refTabletId);
                    IdChain dest = new IdChain(localTbl.getId(), localPartition.getId(), localIdx.getId(),
                            localTablet.getId(), localReplica.getId(), noRefTabletId);
                    fileMapping.putMapping(dest, src, overwrite);
                }
            }
        }
    }

    private boolean downloadAndDeserializeMetaInfo() {
        if (isFromLocalSnapshot()) {
            if (backupMeta != null) {
                return true;
            }

            status = new Status(ErrCode.COMMON_ERROR, "backupMeta is null");
            return false;
        }

        List<BackupMeta> backupMetas = Lists.newArrayList();
        Status st = repo.getSnapshotMetaFile(jobInfo.name, backupMetas,
                this.metaVersion == -1 ? jobInfo.metaVersion : this.metaVersion);
        if (!st.ok()) {
            status = st;
            return false;
        }
        Preconditions.checkState(backupMetas.size() == 1);
        backupMeta = backupMetas.get(0);
        return true;
    }

    private void replayCheckAndPrepareMeta() {
        Database db;
        try {
            db = env.getInternalCatalog().getDbOrMetaException(dbId);
        } catch (MetaNotFoundException e) {
            LOG.warn("[INCONSISTENT META] replayCheckAndPrepareMeta failed", e);
            return;
        }

        invalidateRestoreLineageOfOverwrittenPartitions(db);
        replayClearTaintOfDownloadedPartitions(db);

        // replay set all existing tables's state to RESTORE
        for (String tableName : jobInfo.backupOlapTableObjects.keySet()) {
            // For a non-atomic restore with restoredOlapTables fixed, find the table and partitions by id so a
            // concurrent DROP TABLE FORCE + replacement (e.g. a View or another OlapTable) is never touched or cast
            // unsafely. For an atomic restore, restoredOlapTables records staging tables rather than origin tables,
            // so look up the origin table by name with an OLAP type guard.
            OlapTable olapTbl = isAtomicRestore ? findOlapTableByName(db, tableName)
                    : findRestoredOlapTable(db, tableName);
            if (olapTbl == null) {
                continue;
            }
            olapTbl.writeLock();
            try {
                if (isAtomicRestore) {
                    // Atomic restore will creates new replica of the OlapTable.
                    olapTbl.setInAtomicRestore();
                    continue;
                }

                olapTbl.setState(OlapTableState.RESTORE);
                // set restore status for partitions
                BackupOlapTableInfo tblInfo = jobInfo.backupOlapTableObjects.get(tableName);
                for (Map.Entry<String, BackupPartitionInfo> partitionEntry : tblInfo.partitions.entrySet()) {
                    String partitionName = partitionEntry.getKey();
                    Partition partition = findRestoredPartition(olapTbl, tableName, partitionName);
                    if (partition == null) {
                        continue;
                    }
                    partition.setState(PartitionState.RESTORE);
                }
            } finally {
                olapTbl.writeUnlock();
            }
        }

        // restored partitions
        Map<Long, Long> tableIdByRestoredPartId = restoredPartitions.isEmpty()
                ? null : buildTableIdByRestoredPartitionId();
        for (Pair<String, Partition> entry : restoredPartitions) {
            OlapTable localTbl;
            if (tableIdByRestoredPartId != null) {
                Long fixedTblId = tableIdByRestoredPartId.get(entry.second.getId());
                localTbl = fixedTblId == null ? null : asOlapTable(db.getTableNullable(fixedTblId));
            } else {
                localTbl = asOlapTable(db.getTableNullable(entry.first));
            }
            if (localTbl == null) {
                LOG.warn("[INCONSISTENT META] table {} for restored partition {} is not found on replay. {}",
                        entry.first, entry.second.getName(), this);
                continue;
            }
            Partition restorePart = entry.second;
            OlapTable remoteTbl = (OlapTable) backupMeta.getTable(entry.first);
            PartitionInfo localPartitionInfo = localTbl.getPartitionInfo();
            PartitionInfo remotePartitionInfo = remoteTbl.getPartitionInfo();
            BackupPartitionInfo backupPartitionInfo = jobInfo.getOlapTableInfo(entry.first)
                    .getPartInfo(restorePart.getName());
            long remotePartId = backupPartitionInfo.id;
            DataProperty remoteDataProperty = remotePartitionInfo.getDataProperty(remotePartId);
            ReplicaAllocation restoreReplicaAlloc = replicaAlloc;
            if (reserveReplica) {
                restoreReplicaAlloc = remotePartitionInfo.getReplicaAllocation(remotePartId);
            }
            localPartitionInfo.addPartition(restorePart.getId(), false, remotePartitionInfo.getItem(remotePartId),
                    remoteDataProperty, restoreReplicaAlloc,
                    remotePartitionInfo.getIsInMemory(remotePartId),
                    remotePartitionInfo.getIsMutable(remotePartId));
            localTbl.addPartition(restorePart);

            // modify tablet inverted index
            for (MaterializedIndex restoreIdx : restorePart.getMaterializedIndices(IndexExtState.VISIBLE)) {
                int schemaHash = localTbl.getSchemaHashByIndexId(restoreIdx.getId());
                for (Tablet restoreTablet : restoreIdx.getTablets()) {
                    TabletMeta tabletMeta = new TabletMeta(db.getId(), localTbl.getId(), restorePart.getId(),
                            restoreIdx.getId(), schemaHash, TStorageMedium.HDD);
                    Env.getCurrentInvertedIndex().addTablet(restoreTablet.getId(), tabletMeta);
                    for (Replica restoreReplica : restoreTablet.getReplicas()) {
                        Env.getCurrentInvertedIndex().addReplica(restoreTablet.getId(), restoreReplica);
                    }
                }
            }
        }


        // restored tables
        for (Table restoreTbl : restoredTbls) {
            db.writeLock();
            restoreTbl.writeLock();
            try {
                db.registerTable(restoreTbl);
            } finally {
                restoreTbl.writeUnlock();
                db.writeUnlock();
            }
            if (restoreTbl.getType() != TableType.OLAP) {
                continue;
            }
            OlapTable olapRestoreTbl = (OlapTable) restoreTbl;
            olapRestoreTbl.writeLock();
            try {
                // modify tablet inverted index
                for (Partition restorePart : olapRestoreTbl.getPartitions()) {
                    for (MaterializedIndex restoreIdx : restorePart.getMaterializedIndices(IndexExtState.VISIBLE)) {
                        int schemaHash = olapRestoreTbl.getSchemaHashByIndexId(restoreIdx.getId());
                        for (Tablet restoreTablet : restoreIdx.getTablets()) {
                            TabletMeta tabletMeta = new TabletMeta(db.getId(), restoreTbl.getId(), restorePart.getId(),
                                    restoreIdx.getId(), schemaHash, TStorageMedium.HDD);
                            Env.getCurrentInvertedIndex().addTablet(restoreTablet.getId(), tabletMeta);
                            for (Replica restoreReplica : restoreTablet.getReplicas()) {
                                Env.getCurrentInvertedIndex().addReplica(restoreTablet.getId(), restoreReplica);
                            }
                        }
                    }
                }
            } finally {
                olapRestoreTbl.writeUnlock();
            }
        }

        // restored resource
        ResourceMgr resourceMgr = Env.getCurrentEnv().getResourceMgr();
        for (Resource resource : restoredResources) {
            resourceMgr.replayCreateResource(resource);
        }

        LOG.info("replay check and prepare meta. {}", this);
    }

    /**
     * Logs the job entering DOWNLOAD.
     *
     * This journal carries objects that have been in the catalog of the master since allReplicasCreated(), which is
     * not logged: restoredTbls, and restoredPartitions inside tables that existed before. An FE that replays the
     * journal registers them as they are in the journal, and has skipped every journal about them that comes
     * earlier, because it did not know them yet. So the journal must carry them as they are at its place in the log:
     * 1. an object that has been dropped must not be in the journal, or the replay brings it back;
     * 2. a change of an object that has been logged earlier must be in the journal, or the replay loses it.
     *
     * Serializing the job can take minutes, which is too long both for the EditLog flusher, where it blocks every
     * other journal, and for holding the locks of the objects. So the job is serialized here without any lock, and
     * is then logged under the db read lock and the read locks of the tables, if they prove that the bytes are still
     * right: the tables are still registered, which a drop changes under the db write lock, and their write locks,
     * which every other change needs, have not been taken since before the serialization. The locks are released
     * as soon as the journal has its place in the log, without waiting for it to be written.
     *
     * If a table has been written in the meantime, the job is serialized again. If that happens repeatedly, the
     * tables are being written all the time, like a table restored with allow_load, and the journal is left to the
     * flusher, as it was before the job serialized itself: the flusher serializes the job after the journal has got
     * its place in the log, so it meets 2 whatever has been written before. A job with objects that are changed and
     * logged without the write lock of a table is always left to the flusher, see
     * isEveryLoggedChangeUnderTableWriteLock(). A journal left to the flusher keeps the locks until it has been
     * written, so the flusher does not serialize objects that another thread is changing under the write lock of a
     * table, like ReportHandler deleting a replica, which would fail the serialization and exit the FE. This is
     * chosen over exiting the FE, though it holds the locks for as long as the serialization takes: writers of the
     * tables and of the db wait, and so do readers queued behind them. The flusher writes no other journal then
     * either, as before the job serialized itself. Objects changed without the write lock of a table, like a
     * restored resource, are not protected by it.
     *
     * If clearsTaint, the taint of the partitions to download is cleared with the journal, see
     * clearTaintOfDownloadedPartitions(). A job that has such a taint to clear leaves the journal to the flusher, so
     * that the journal carries the partitions whose taint has been cleared under the locks, which are then held until
     * the journal has been written. The journal of a job that has none, or serialized here, clears no taint: a taint
     * that comes after the check is kept on every frontend.
     *
     * If a restored object has been dropped, the journal is not logged and the status tells run() to cancel the job.
     * No taint is cleared then.
     *
     * With enable_restore_job_state_journal, the journal is the state change of the job instead of the job, see
     * newStateChange(). It carries the same objects, so all of the above applies to it in the same way.
     */
    protected void logDownloadJournal(boolean clearsTaint) {
        logDownloadJournalUnlessDropped(clearsTaint);
        isDownloadJournalSkipped = !status.ok();
    }

    // The DOWNLOAD journal: the state change if stateJournal, see isStateJournalEnabled(), otherwise the whole job.
    private Writable newDownloadJournal(boolean stateJournal) {
        return stateJournal ? newStateChange() : this;
    }

    private void logDownloadJournalUnlessDropped(boolean clearsTaint) {
        Preconditions.checkState(state == RestoreJobState.DOWNLOAD, state);
        // Filled only right before the journal left to the flusher is logged. A journal serialized here carries none.
        taintClearedPartitionIds.clear();
        Database db = env.getInternalCatalog().getDbNullable(dbId);
        if (db == null) {
            status = new Status(ErrCode.NOT_FOUND, "database " + dbId + " has been dropped");
            return;
        }
        // Decided once, the config may be changed in the meantime.
        boolean stateJournal = isStateJournalEnabled();

        int preSerializeNum = clearsTaint && !getTablesToClearTaint(db).isEmpty()
                ? 0 : MAX_PRE_SERIALIZE_DOWNLOAD_JOURNAL_NUM;
        for (int i = 0; i < preSerializeNum; i++) {
            List<Table> tables = getCatalogTablesOfDownloadJournal(db);
            if (!status.ok()) {
                return;
            }
            if (!isEveryLoggedChangeUnderTableWriteLock(tables)) {
                break;
            }
            List<Long> writeLockCounts = Lists.newArrayList();
            for (Table table : tables) {
                table.readLock();
                try {
                    writeLockCounts.add(table.getWriteLockCount());
                } finally {
                    table.readUnlock();
                }
            }
            // Null if another thread has changed a restored object in the middle of the serialization, like
            // ReportHandler deleting a replica from the list that is being written. It takes the write lock of the
            // table, so the job is serialized again, as if the serialization had completed with outdated bytes.
            SerializedJournalEntity journal = SerializedJournalEntity.serialize(
                    stateJournal ? OperationType.OP_RESTORE_JOB_STATE : OperationType.OP_RESTORE_JOB,
                    newDownloadJournal(stateJournal));
            if (journal != null
                    && logDownloadJournalIfUnchanged(db, stateJournal, journal, tables, writeLockCounts, false)) {
                return;
            }
            LOG.info("the DOWNLOAD journal is outdated or failed to be serialized, times: {}. {}", i + 1, this);
        }

        boolean logged = logDownloadJournalIfUnchanged(db, stateJournal, newDownloadJournal(stateJournal), null, null,
                clearsTaint);
        Preconditions.checkState(logged, "the DOWNLOAD journal serialized by the flusher can not be outdated");
    }

    /**
     * Whether every logged change of the objects in the DOWNLOAD journal takes the write lock of one of the tables.
     * Only then do the write lock counts of the tables prove that a serialized journal is not outdated.
     */
    protected boolean isEveryLoggedChangeUnderTableWriteLock(List<Table> tables) {
        // ResourceMgr changes and logs resources without any lock.
        if (!restoredResources.isEmpty()) {
            return false;
        }
        Set<Long> restoredTblIds = restoredTbls.stream().map(Table::getId).collect(Collectors.toSet());
        for (Table table : tables) {
            if (table.getType() != TableType.OLAP) {
                continue;
            }
            OlapTable olapTable = (OlapTable) table;
            // CooldownConfHandler changes the cooldown replica of tablets with a storage policy without any lock.
            if (!Strings.isNullOrEmpty(olapTable.getStoragePolicy())) {
                return false;
            }
            // A load takes a range of auto increment ids under the lock of AutoIncrementGenerator only, even a load
            // that can not commit into a table in RESTORE state. The generator is part of a restored table.
            if (olapTable.getAutoIncrementGenerator() != null && restoredTblIds.contains(olapTable.getId())) {
                return false;
            }
        }
        return true;
    }

    /**
     * Returns the tables in the catalog that the DOWNLOAD journal carries in whole or in part, ordered by id.
     */
    private List<Table> getCatalogTablesOfDownloadJournal(Database db) {
        Map<Long, Table> tables = Maps.newTreeMap();
        for (Table restoredTbl : restoredTbls) {
            tables.put(restoredTbl.getId(), restoredTbl);
        }
        for (Pair<String, Partition> entry : restoredPartitions) {
            // The replay looks up the table of a restored partition by this name, too.
            Table tbl = db.getTableNullable(entry.first);
            if (tbl == null) {
                status = new Status(ErrCode.NOT_FOUND, "table " + entry.first + " has been dropped");
                break;
            }
            tables.put(tbl.getId(), tbl);
        }
        return Lists.newArrayList(tables.values());
    }

    /**
     * Returns the tables that are locked to log the DOWNLOAD journal, ordered by id: the tables of the journal, the
     * tables whose taint is cleared, and the tables in fileMapping, which checkIfNeedCancel() read locks one by one.
     * They are all locked at once in the order of ids, like every thread that locks several tables, such as a load
     * that commits into them. Locking a table of fileMapping after the others, out of that order, could deadlock with
     * such a thread.
     */
    private List<Table> getTablesToLockForDownloadJournal(Database db, List<Table> tables,
            List<Table> tablesToClearTaint) {
        Map<Long, Table> tablesToLock = Maps.newTreeMap();
        for (Table table : tables) {
            tablesToLock.put(table.getId(), table);
        }
        for (Table table : tablesToClearTaint) {
            tablesToLock.put(table.getId(), table);
        }
        for (IdChain idChain : fileMapping.getMapping().keySet()) {
            if (!tablesToLock.containsKey(idChain.getTblId())) {
                Table tbl = db.getTableNullable(idChain.getTblId());
                // A dropped table is told by checkIfNeedCancel().
                if (tbl != null) {
                    tablesToLock.put(tbl.getId(), tbl);
                }
            }
        }
        if (restoredOlapTables != null) {
            for (RestoredOlapTable restored : restoredOlapTables.values()) {
                if (!tablesToLock.containsKey(restored.getTableId())) {
                    Table tbl = db.getTableNullable(restored.getTableId());
                    // A dropped table is told by checkIfNeedCancel() -> checkRestoredOlapTables().
                    if (tbl != null) {
                        tablesToLock.put(tbl.getId(), tbl);
                    }
                }
            }
        }
        return Lists.newArrayList(tablesToLock.values());
    }

    /**
     * Logs the DOWNLOAD journal unless a table it carries has been written since serializedTables and
     * writeLockCounts were taken, which was before the journal was serialized. They are null if the journal is not
     * serialized yet, see newDownloadJournal(), and is left to the flusher. stateJournal tells which journal it is.
     *
     * If clearsTaint, which needs the journal not to be serialized yet, the tables that have a tainted partition to
     * download are write locked instead of read locked, and their taint is cleared right before the journal is
     * logged, see clearTaintOfDownloadedPartitions().
     *
     * Returns false if the journal is outdated. Returns true if it has been logged, or if a restored object has
     * been dropped, which is told by the status.
     */
    private boolean logDownloadJournalIfUnchanged(Database db, boolean stateJournal, Writable journal,
            List<Table> serializedTables, List<Long> writeLockCounts, boolean clearsTaint) {
        Preconditions.checkState(!clearsTaint || serializedTables == null, "a taint is cleared with the job only");
        List<Table> lockedTables = Lists.newArrayList();
        Set<Table> writeLockedTables = Sets.newIdentityHashSet();
        AtomicBoolean locked = new AtomicBoolean(true);
        Runnable unlock = () -> {
            if (locked.compareAndSet(true, false)) {
                for (int i = lockedTables.size() - 1; i >= 0; i--) {
                    Table table = lockedTables.get(i);
                    if (writeLockedTables.contains(table)) {
                        table.writeUnlock();
                    } else {
                        table.readUnlock();
                    }
                }
                db.readUnlock();
            }
        };
        db.readLock();
        try {
            List<Table> tables = getCatalogTablesOfDownloadJournal(db);
            if (!status.ok()) {
                return true;
            }
            // Under the db read lock, a table can not be dropped until the journal has been written.
            List<Table> tablesToClearTaint = clearsTaint ? getTablesToClearTaint(db) : Lists.newArrayList();
            writeLockedTables.addAll(tablesToClearTaint);
            for (Table table : getTablesToLockForDownloadJournal(db, tables, tablesToClearTaint)) {
                if (writeLockedTables.contains(table)) {
                    table.writeLock();
                } else {
                    table.readLock();
                }
                lockedTables.add(table);
            }

            // It read locks the tables in fileMapping again, which only reenters the locks taken above.
            checkIfNeedCancel();
            // checkIfNeedCancel() only checks the OLAP tables in fileMapping, while a restored view or another
            // non-OLAP table can be dropped even without FORCE.
            for (Table restoredTbl : restoredTbls) {
                if (status.ok() && db.getTableNullable(restoredTbl.getId()) != restoredTbl) {
                    status = new Status(ErrCode.NOT_FOUND, "table " + restoredTbl.getName() + " has been dropped");
                }
            }
            if (!status.ok()) {
                return true;
            }

            if (serializedTables != null) {
                // The same table objects, not equal ones: OlapTable.equals() compares the content.
                if (tables.size() != serializedTables.size()) {
                    return false;
                }
                for (int i = 0; i < tables.size(); i++) {
                    if (tables.get(i) != serializedTables.get(i)
                            || tables.get(i).getWriteLockCount() != writeLockCounts.get(i)) {
                        return false;
                    }
                }
            }
            if (clearsTaint) {
                clearTaintOfDownloadedPartitions(tablesToClearTaint);
            }
            // Mark newly restored tables as protected before releasing db.readLock() so a mixed-version DROP FORCE
            // cannot race ahead of DOWNLOAD/CANCELLED.
            refreshLoggedRestoredTableIds();
            // A journal left to the flusher keeps the locks until it has been written, see logDownloadJournal(), and
            // so do the write locks of the tables whose taint has been cleared, which only such a journal has.
            Runnable afterQueued = serializedTables != null ? unlock : () -> { };
            if (stateJournal) {
                env.getEditLog().logRestoreJobStateChange(journal, afterQueued);
            } else {
                env.getEditLog().logRestoreJob(journal, afterQueued);
            }
            return true;
        } finally {
            unlock.run();
        }
    }

    protected void waitingAllSnapshotsFinished() {
        if (unfinishedSignatureToId.isEmpty()) {
            snapshotFinishedTime = System.currentTimeMillis();
            state = RestoreJobState.DOWNLOAD;

            // restoredTbls are the same objects as the tables in backupMeta, so this journal would carry them twice.
            // From now on, backupMeta is only read to replay restoredPartitions.
            backupMeta.retainTables(restoredPartitions.stream().map(entry -> entry.first).collect(Collectors.toSet()));

            // the taint of the partitions to download is cleared with the journal
            logDownloadJournal(true);
            LOG.info("finished making snapshots. {}", this);
            return;
        }

        LOG.info("waiting {} replicas to make snapshot. {}", unfinishedSignatureToId.size(), this);
        return;
    }

    private void downloadSnapshots() {
        // Fast-fail before downloading any snapshot if a target BE of a binlog-enabled non-atomic overwritten
        // partition has already reported a capability < RESTORE_REUSE_CAPABILITY_BINLOG_GC_EPOCH. Unreported BEs
        // (e.g. before the first heartbeat after FE failover) are allowed through here and re-checked in commit().
        Status capabilityStatus = checkBinlogGcRestoreEpochCapability(false, null);
        if (!capabilityStatus.ok()) {
            status = capabilityStatus;
            return;
        }
        if (isFromLocalSnapshot()) {
            downloadLocalSnapshots();
        } else {
            downloadRemoteSnapshots();
        }
    }

    protected void downloadRemoteSnapshots() {
        // Categorize snapshot infos by db id.
        ArrayListMultimap<Long, SnapshotInfo> dbToSnapshotInfos = ArrayListMultimap.create();
        for (SnapshotInfo info : snapshotInfos.values()) {
            dbToSnapshotInfos.put(info.getDbId(), info);
        }

        // Send download tasks
        unfinishedSignatureToId.clear();
        taskProgress.clear();
        taskErrMsg.clear();
        resetManifestCheck();
        resetDownloadStats();
        AgentBoundedBatchTask batchTask = new AgentBoundedBatchTask(
                Config.backup_restore_batch_task_num_per_rpc, Config.restore_task_concurrency_per_be);
        for (long dbId : dbToSnapshotInfos.keySet()) {
            List<SnapshotInfo> infos = dbToSnapshotInfos.get(dbId);

            Database db = env.getInternalCatalog().getDbNullable(dbId);
            if (db == null) {
                status = new Status(ErrCode.NOT_FOUND, "db " + dbId + " does not exist");
                return;
            }

            // We classify the snapshot info by backend
            ArrayListMultimap<Long, SnapshotInfo> beToSnapshots = ArrayListMultimap.create();
            for (SnapshotInfo info : infos) {
                if (isKeptPartition(info.getTblId(), info.getPartitionId())) {
                    // made from the local tablets by the snapshot task
                    continue;
                }
                beToSnapshots.put(info.getBeId(), info);
            }

            db.readLock();
            try {
                for (Long beId : beToSnapshots.keySet()) {
                    List<SnapshotInfo> beSnapshotInfos = beToSnapshots.get(beId);
                    int totalNum = beSnapshotInfos.size();
                    // each task contains several upload sub tasks
                    int taskNumPerBatch = Config.restore_download_snapshot_batch_size;
                    LOG.info("backend {} has total {} snapshots, per task batch size {}, {}",
                            beId, totalNum, taskNumPerBatch, this);

                    List<FsBroker> brokerAddrs = null;
                    brokerAddrs = Lists.newArrayList();
                    Status st = repo.getBrokerAddress(beId, env, brokerAddrs);
                    if (!st.ok()) {
                        status = st;
                        return;
                    }
                    Preconditions.checkState(brokerAddrs.size() == 1);

                    // allot tasks
                    for (int index = 0; index < totalNum; index += taskNumPerBatch) {
                        Map<String, String> srcToDest = Maps.newHashMap();
                        Map<String, String> manifestRoots = Maps.newHashMap();
                        Map<String, TRestoreIncrementalRange> incrementalRanges = Maps.newHashMap();
                        for (int j = 0; j < taskNumPerBatch && index + j < totalNum; j++) {
                            SnapshotInfo info = beSnapshotInfos.get(index + j);
                            Table tbl = db.getTableNullable(info.getTblId());
                            if (tbl == null) {
                                status = new Status(ErrCode.NOT_FOUND, "restored table "
                                        + info.getTabletId() + " does not exist");
                                return;
                            }
                            OlapTable olapTbl = (OlapTable) tbl;
                            olapTbl.readLock();
                            try {
                                Pair<IdChain, IdChain> result = getFileMappingForSnapshots(olapTbl, info);
                                if (!status.ok() || result == null) {
                                    return;
                                }
                                String repoTabletPath = jobInfo.getFilePath(result.second);
                                // eg:
                                // bos://location/__palo_repository_my_repo/_ss_my_ss/_ss_content/__db_10000/
                                // __tbl_10001/__part_10002/_idx_10001/__10003
                                String src = repo.getRepoPath(label, repoTabletPath);
                                if (src == null) {
                                    status = new Status(ErrCode.COMMON_ERROR, "invalid src path: " + repoTabletPath);
                                    return;
                                }
                                SnapshotInfo snapshotInfo = snapshotInfos.get(info.getTabletId(), info.getBeId());
                                Preconditions.checkNotNull(snapshotInfo, info.getTabletId() + "-" + info.getBeId());
                                // download to previous exist snapshot dir
                                String dest = snapshotInfo.getTabletPath();
                                srcToDest.put(src, dest);
                                String manifestRoot = getExpectedManifestRoot(result.second.getPartId(),
                                        result.second.getIdxId(), result.second.getTabletId());
                                if (manifestRoot != null) {
                                    manifestRoots.put(src, manifestRoot);
                                }
                                RestoreReuseResult.Decision incremental = getIncrementalDecision(info.getTblId(),
                                        info.getPartitionId());
                                if (incremental != null) {
                                    if (manifestRoot == null) {
                                        status = new Status(ErrCode.COMMON_ERROR, "the manifest of tablet "
                                                + result.second.getTabletId() + " is required by the incremental "
                                                + "restore");
                                        return;
                                    }
                                    incrementalRanges.put(src, new TRestoreIncrementalRange(incremental.version,
                                            incremental.targetVersion));
                                }
                                if (LOG.isDebugEnabled()) {
                                    LOG.debug("create download src path: {}, dest path: {}", src, dest);
                                }

                            } finally {
                                olapTbl.readUnlock();
                            }
                        }
                        long signature = env.getNextId();
                        DownloadTask task = createDownloadTask(beId, signature, jobId, dbId, srcToDest,
                                brokerAddrs.get(0));
                        if (!manifestRoots.isEmpty()) {
                            task.setManifestRoots(manifestRoots);
                        }
                        if (!incrementalRanges.isEmpty()) {
                            task.setIncrementalRanges(incrementalRanges);
                        }
                        batchTask.addTask(task);
                        unfinishedSignatureToId.put(signature, beId);
                    }
                }
            } finally {
                db.readUnlock();
            }
        }

        submitBatchTask(batchTask);

        state = RestoreJobState.DOWNLOADING;

        // No edit log here
        LOG.info("finished to send download tasks to BE. num: {}. {}", batchTask.getTaskNum(), this);
    }

    protected void downloadLocalSnapshots() {
        // Categorize snapshot infos by db id.
        ArrayListMultimap<Long, SnapshotInfo> dbToSnapshotInfos = ArrayListMultimap.create();
        for (SnapshotInfo info : snapshotInfos.values()) {
            dbToSnapshotInfos.put(info.getDbId(), info);
        }

        // Send download tasks
        unfinishedSignatureToId.clear();
        taskProgress.clear();
        taskErrMsg.clear();
        resetManifestCheck();
        resetDownloadStats();
        AgentBoundedBatchTask batchTask = new AgentBoundedBatchTask(
                Config.backup_restore_batch_task_num_per_rpc, Config.restore_task_concurrency_per_be);
        for (long dbId : dbToSnapshotInfos.keySet()) {
            List<SnapshotInfo> infos = dbToSnapshotInfos.get(dbId);

            Database db = env.getInternalCatalog().getDbNullable(dbId);
            if (db == null) {
                status = new Status(ErrCode.NOT_FOUND, "db " + dbId + " does not exist");
                return;
            }

            // We classify the snapshot info by backend
            ArrayListMultimap<Long, SnapshotInfo> beToSnapshots = ArrayListMultimap.create();
            for (SnapshotInfo info : infos) {
                if (isKeptPartition(info.getTblId(), info.getPartitionId())) {
                    // made from the local tablets by the snapshot task
                    continue;
                }
                beToSnapshots.put(info.getBeId(), info);
            }

            db.readLock();
            try {
                for (Long beId : beToSnapshots.keySet()) {
                    List<SnapshotInfo> beSnapshotInfos = beToSnapshots.get(beId);
                    int totalNum = beSnapshotInfos.size();
                    // each task contains several upload sub tasks
                    int taskNumPerBatch = Config.restore_download_snapshot_batch_size;
                    LOG.info("backend {} has total {} snapshots, per task batch size {}, {}",
                            beId, totalNum, taskNumPerBatch, this);

                    // allot tasks
                    for (int index = 0; index < totalNum; index += taskNumPerBatch) {
                        List<TRemoteTabletSnapshot> remoteTabletSnapshots = Lists.newArrayList();
                        for (int j = 0; j < taskNumPerBatch && index + j < totalNum; j++) {
                            TRemoteTabletSnapshot remoteTabletSnapshot = new TRemoteTabletSnapshot();
                            SnapshotInfo info = beSnapshotInfos.get(index + j);
                            Table tbl = db.getTableNullable(info.getTblId());
                            if (tbl == null) {
                                status = new Status(ErrCode.NOT_FOUND, "restored table "
                                        + info.getTabletId() + " does not exist");
                                return;
                            }
                            OlapTable olapTbl = (OlapTable) tbl;
                            olapTbl.readLock();
                            try {
                                Pair<IdChain, IdChain> result = getFileMappingForSnapshots(olapTbl, info);
                                if (!status.ok() || result == null) {
                                    return;
                                }
                                SnapshotInfo snapshotInfo = snapshotInfos.get(info.getTabletId(), info.getBeId());
                                Preconditions.checkNotNull(snapshotInfo, info.getTabletId() + "-" + info.getBeId());
                                // download to previous exist snapshot dir
                                String dest = snapshotInfo.getTabletPath();

                                Long localTabletId = info.getTabletId();
                                String localSnapshotPath = dest;
                                IdChain repoIds = result.second;
                                Long remoteTabletId = repoIds.getTabletId();
                                Long remoteBeId = jobInfo.getBeId(remoteTabletId);
                                String remoteSnapshotPath = jobInfo.getTabletSnapshotPath(remoteTabletId);
                                if (remoteSnapshotPath == null) {
                                    status = new Status(ErrCode.NOT_FOUND,
                                            "failed to get remote snapshot path of tablet: " + remoteTabletId);
                                    return;
                                }
                                Long schemaHash = jobInfo.getSchemaHash(
                                        repoIds.getTblId(), repoIds.getPartId(), repoIds.getIdxId());
                                if (schemaHash == null) {
                                    status = new Status(ErrCode.NOT_FOUND,
                                            "failed to get schema hash of table: " + repoIds.getTblId()
                                                    + ", partition: " + repoIds.getPartId()
                                                    + ", index: " + repoIds.getIdxId());
                                    return;
                                }
                                // remoteSnapshotPath = "${remoteSnapshotPath}/${remoteTabletId}/${schemaHash}"
                                remoteSnapshotPath =
                                        String.format("%s/%d/%d", remoteSnapshotPath, remoteTabletId, schemaHash);
                                TNetworkAddress remoteBeAddr = jobInfo.getBeAddr(remoteBeId);
                                if (remoteBeAddr == null) {
                                    status = new Status(ErrCode.NOT_FOUND,
                                            "failed to get remote be address of be: " + remoteBeId);
                                    return;
                                }
                                String remoteToken = jobInfo.getToken();

                                remoteTabletSnapshot.setLocalTabletId(localTabletId);
                                remoteTabletSnapshot.setLocalSnapshotPath(localSnapshotPath);
                                remoteTabletSnapshot.setRemoteTabletId(remoteTabletId);
                                remoteTabletSnapshot.setRemoteBeId(remoteBeId);
                                remoteTabletSnapshot.setRemoteBeAddr(remoteBeAddr);
                                remoteTabletSnapshot.setRemoteSnapshotPath(remoteSnapshotPath);
                                remoteTabletSnapshot.setRemoteToken(remoteToken);
                                String manifestRoot = getExpectedManifestRoot(repoIds.getPartId(), repoIds.getIdxId(),
                                        remoteTabletId);
                                if (manifestRoot != null) {
                                    remoteTabletSnapshot.setManifestRoot(manifestRoot);
                                }
                                RestoreReuseResult.Decision incremental = getIncrementalDecision(info.getTblId(),
                                        info.getPartitionId());
                                if (incremental != null) {
                                    if (manifestRoot == null) {
                                        status = new Status(ErrCode.COMMON_ERROR, "the manifest of tablet "
                                                + remoteTabletId + " is required by the incremental restore");
                                        return;
                                    }
                                    remoteTabletSnapshot.setIncremental(new TRestoreIncrementalRange(
                                            incremental.version, incremental.targetVersion));
                                }

                                remoteTabletSnapshots.add(remoteTabletSnapshot);
                            } finally {
                                olapTbl.readUnlock();
                            }
                        }
                        long signature = env.getNextId();
                        DownloadTask task = new DownloadTask(null, beId, signature, jobId, dbId, remoteTabletSnapshots);
                        batchTask.addTask(task);
                        unfinishedSignatureToId.put(signature, beId);
                    }
                }
            } finally {
                db.readUnlock();
            }
        }

        submitBatchTask(batchTask);

        state = RestoreJobState.DOWNLOADING;

        // No edit log here
        LOG.info("finished to send download tasks to BE. num: {}. {}", batchTask.getTaskNum(), this);
    }

    /** The decision of the partition if it is restored by appending the increment, otherwise null. */
    private RestoreReuseResult.Decision getIncrementalDecision(long tblId, long partId) {
        return reuseResult == null ? null : reuseResult.getIncremental(tblId, partId);
    }

    private boolean isIncrementalPartition(long tblId, long partId) {
        return getIncrementalDecision(tblId, partId) != null;
    }

    /** The partition (of the staging table) keeps the data of the table being replaced: nothing to download. */
    private boolean isKeptPartition(long tblId, long partId) {
        return reuseResult != null && reuseResult.getKept(tblId, partId) != null;
    }

    /**
     * Atomic restore: the decision of the staging partition if its data is made from the local tablets of the table
     * being replaced (kept, or the base of an incremental partition), otherwise null.
     */
    private RestoreReuseResult.Decision getAtomicLocalDecision(long tblId, long partId) {
        if (reuseResult == null) {
            return null;
        }
        RestoreReuseResult.Decision decision = reuseResult.getKept(tblId, partId);
        if (decision == null) {
            decision = reuseResult.getIncremental(tblId, partId);
        }
        return decision != null && decision.atomic ? decision : null;
    }

    /** The snapshots the download works on: those of the partitions that keep their data are not downloaded. */
    private long countSnapshotsToDownload() {
        long count = 0;
        for (SnapshotInfo info : snapshotInfos.values()) {
            if (!isKeptPartition(info.getTblId(), info.getPartitionId())) {
                count++;
            }
        }
        return count;
    }

    protected DownloadTask createDownloadTask(long beId, long signature, long jobId, long dbId,
                                              Map<String, String> srcToDest, FsBroker brokerAddr) {
        return new DownloadTask(null, beId, signature, jobId, dbId, srcToDest,
            brokerAddr, repo.getRemoteFileSystem().getStorageProperties().getBackendConfigProperties(),
            repo.getRemoteFileSystem().getStorageType(), repo.getLocation(), "");
    }

    // Get the id mapping for snapshot, user should hold the lock of table.
    protected Pair<IdChain, IdChain> getFileMappingForSnapshots(OlapTable olapTbl, SnapshotInfo info) {
        Partition part = olapTbl.getPartition(info.getPartitionId());
        if (part == null) {
            status = new Status(ErrCode.NOT_FOUND, "partition " + info.getPartitionId()
                    + " does not exist in restored table: " + olapTbl.getName());
            return null;
        }

        MaterializedIndex idx = part.getIndex(info.getIndexId());
        if (idx == null) {
            status = new Status(ErrCode.NOT_FOUND, "index " + info.getIndexId() + " does not exist in partion "
                    + part.getName() + "of restored table " + olapTbl.getName());
            return null;
        }

        Tablet tablet = idx.getTablet(info.getTabletId());
        if (tablet == null) {
            status = new Status(ErrCode.NOT_FOUND,
                    "tablet " + info.getTabletId() + " does not exist in restored table "
                    + olapTbl.getName());
            return null;
        }

        Replica replica = tablet.getReplicaByBackendId(info.getBeId());
        if (replica == null) {
            status = new Status(ErrCode.NOT_FOUND,
                    "replica in be " + info.getBeId() + " of tablet " + tablet.getId()
                    + " does not exist in restored table " + olapTbl.getName());
            return null;
        }

        long refTabletId = -1L;  // no ref tablet id
        IdChain catalogIds = new IdChain(olapTbl.getId(), part.getId(), idx.getId(),
                info.getTabletId(), replica.getId(), refTabletId);
        IdChain repoIds = fileMapping.get(catalogIds);
        if (repoIds == null) {
            status = new Status(ErrCode.NOT_FOUND, "failed to get id mapping of catalog ids: " + catalogIds);
            LOG.info("current file mapping: {}", fileMapping);
            return null;
        }
        return Pair.of(catalogIds, repoIds);
    }

    private void waitingAllDownloadFinished() {
        if (unfinishedSignatureToId.isEmpty()) {
            downloadFinishedTime = System.currentTimeMillis();
            state = RestoreJobState.COMMIT;
            beforeFirstMove = true;

            // backupMeta is useless now
            backupMeta = null;
            manifestCheck = computeManifestCheck();
            releaseManifestCheckReplicas();
            fixDownloadStats();
            // The download is done, and the job never downloads again from COMMIT on: the manifest roots (and the
            // job info in the edit log below) do not need to carry them.
            jobInfo.releaseManifestRoots();

            logCommitJournal();
            LOG.info("finished to download, manifest check: {}. {}", manifestCheck, this);
        }

        LOG.info("waiting {} tasks to finish downloading from repo. {}", unfinishedSignatureToId.size(), this);
    }

    /**
     * Non-atomic overwrite restore of an existing binlog-enabled partition relies on BE recording
     * {@code restore_epoch} in the tablet meta to reject stale in-flight GC_BINLOG tasks built before the
     * restore.
     *
     * Checks each target BE of every binlog-enabled non-incremental overwritten partition:
     * <ul>
     *   <li>If a BE has already reported its capability and {@code capability < 4}, returns an error status
     *       immediately (used both for fast-fail before {@code DOWNLOAD} and as the final guard in
     *       {@code COMMIT}).</li>
     *   <li>If a BE has not yet reported its first heartbeat capability since FE startup/failover
     *       ({@code !be.hasReportedRestoreReuseCapability()}) and {@code unreportedBackends != null}, records it
     *       so {@code commit()} can defer without cancelling the job until the first heartbeat arrives.</li>
     * </ul>
     */
    @VisibleForTesting
    Status checkBinlogGcRestoreEpochCapability() {
        return checkBinlogGcRestoreEpochCapability(false, null);
    }

    @VisibleForTesting
    Status checkBinlogGcRestoreEpochCapability(boolean collectUnreported, List<String> unreportedBackends) {
        if (!Config.enable_feature_binlog || Config.isCloudMode() || isAtomicRestore
                || restoredVersionInfo.isEmpty() || !Config.restore_reuse_require_capability) {
            return Status.OK;
        }
        Database db = env.getInternalCatalog().getDbNullable(dbId);
        if (db == null) {
            return Status.OK;
        }
        boolean dbBinlogEnable = db.getBinlogConfig().isEnable();
        Map<Long, Boolean> tableBinlogEnabled = Maps.newHashMap();
        Set<Long> seenUnreportedBeIds = collectUnreported ? Sets.newHashSet() : null;
        for (Cell<Long, Long, SnapshotInfo> cell : snapshotInfos.cellSet()) {
            SnapshotInfo info = cell.getValue();
            long tblId = info.getTblId();
            long partId = info.getPartitionId();
            if (!restoredVersionInfo.contains(tblId, partId) || isIncrementalPartition(tblId, partId)) {
                continue;
            }
            boolean enabled = tableBinlogEnabled.computeIfAbsent(tblId, id -> {
                if (dbBinlogEnable) {
                    return true;
                }
                Table tbl = db.getTableNullable(id);
                return tbl instanceof OlapTable && ((OlapTable) tbl).getBinlogConfig().isEnable();
            });
            if (!enabled) {
                continue;
            }
            long beId = cell.getColumnKey();
            Backend be = Env.getCurrentSystemInfo().getBackend(beId);
            if (be == null) {
                continue;
            }
            if (!be.hasReportedRestoreReuseCapability()) {
                if (collectUnreported && unreportedBackends != null && seenUnreportedBeIds.add(beId)) {
                    unreportedBackends.add(be.getHost() + "(id=" + beId + ",alive=" + be.isAlive() + ")");
                }
                continue;
            }
            int capability = be.getRestoreReuseCapability();
            if (capability < RESTORE_REUSE_CAPABILITY_BINLOG_GC_EPOCH) {
                return new Status(ErrCode.COMMON_ERROR,
                        "cannot commit non-atomic overwrite restore for binlog-enabled table " + tblId
                                + " partition " + partId + " because backend " + be.getHost() + " (id=" + beId
                                + ", capability=" + capability + ") does not support binlog GC restore_epoch "
                                + "(required " + RESTORE_REUSE_CAPABILITY_BINLOG_GC_EPOCH
                                + "); upgrade BE before FE, use atomic_restore = true, or disable binlog");
            }
        }
        return Status.OK;
    }

    protected void commit() {
        // Fail before any tablet is moved if a partition that keeps its data was written.
        Status keptStatus = checkKeptPartitions();
        if (!keptStatus.ok()) {
            status = keptStatus;
            return;
        }
        List<String> unreportedBackends = Lists.newArrayList();
        Status capabilityStatus = checkBinlogGcRestoreEpochCapability(true, unreportedBackends);
        if (!capabilityStatus.ok()) {
            status = capabilityStatus;
            return;
        }
        if (!unreportedBackends.isEmpty()) {
            // Keep state == COMMIT and status == OK so the job is retried on the next tick once the first
            // heartbeat arrives after FE startup/failover (permanent unavailability falls back to job timeout).
            LOG.info("defer committing non-atomic overwrite restore on binlog-enabled partition(s) until "
                    + "backend(s) {} report their first heartbeat capability. {}", unreportedBackends, this);
            return;
        }

        // Send task to move the download dir
        unfinishedSignatureToId.clear();
        taskProgress.clear();
        taskErrMsg.clear();
        AgentBoundedBatchTask batchTask = new AgentBoundedBatchTask(
                Config.backup_restore_batch_task_num_per_rpc, Config.restore_task_concurrency_per_be);
        // the tablet in the backup of each tablet of the restore, for the digest sent with an incremental append
        Map<Long, IdChain> backupTabletIds = null;
        // tablet id->(be id -> download info)
        for (Cell<Long, Long, SnapshotInfo> cell : snapshotInfos.cellSet()) {
            SnapshotInfo info = cell.getValue();
            long signature = env.getNextId();
            DirMoveTask task = new DirMoveTask(null, cell.getColumnKey(), signature, jobId, dbId, info.getTblId(),
                    info.getPartitionId(), info.getTabletId(), cell.getRowKey(), info.getTabletPath(),
                    info.getSchemaHash(), true /* need reload tablet header */);
            RestoreReuseResult.Decision incremental = getIncrementalDecision(info.getTblId(), info.getPartitionId());
            if (incremental != null) {
                task.setIncrementalRange(incremental.version, incremental.targetVersion);
                // only the atomic restore loads the tablet from a local source (with the evidence)
                task.setLocalSourceLoaded(incremental.atomic);
                if (backupTabletIds == null) {
                    backupTabletIds = buildBackupTabletIds();
                }
                task.setBackupLogicalDigest(getBackupLogicalDigest(backupTabletIds, info.getTabletId()));
            } else {
                if (!isAtomicRestore && restoredVersionInfo.contains(info.getTblId(), info.getPartitionId())) {
                    // Non-atomic overwrite of an existing partition reuses tablet ids and can reset versions.
                    // Record jobId as the tablet's restore epoch on BE so stale in-flight GC_BINLOG tasks are
                    // rejected even if post-restore writes reach the same version.
                    task.setRestoreEpoch(jobId);
                }
                RestoreReuseResult.Decision kept = getAtomicLocalDecision(info.getTblId(), info.getPartitionId());
                if (kept != null && kept.kept) {
                    // The snapshot task may have loaded the tablet (restore_reuse_kept_load_at_snapshot), then the
                    // backend judges the move by the evidence of the load: its failure is converged like the one of
                    // an append. The request of the move is the same either way.
                    task.setLocalSourceKept(true);
                    task.setLocalSourceLoaded(true);
                }
            }
            batchTask.addTask(task);
            unfinishedSignatureToId.put(signature, info.getTabletId());
        }

        if (submitBatchTask(batchTask) && !snapshotInfos.isEmpty()) {
            beforeFirstMove = false;
        }

        state = RestoreJobState.COMMITTING;

        // No log here
        LOG.info("finished to send move dir tasks. num: {}. {}", batchTask.getTaskNum(), this);
        return;
    }

    // The tablet of the backup for each tablet of the restore, by the file mapping.
    private Map<Long, IdChain> buildBackupTabletIds() {
        Map<Long, IdChain> ids = Maps.newHashMap();
        for (Map.Entry<IdChain, IdChain> entry : fileMapping.getMapping().entrySet()) {
            ids.put(entry.getKey().getTabletId(), entry.getValue());
        }
        return ids;
    }

    /**
     * The logical digest of the backup of a tablet to send with its incremental append, null if the backup has none.
     * With it the backend can tell that a tablet at the end version without the evidence of the append equals the
     * backup, otherwise it fails the task.
     */
    @VisibleForTesting
    TRestoreBackupDigest getBackupLogicalDigest(Map<Long, IdChain> backupTabletIds, long tabletId) {
        IdChain backupIds = backupTabletIds.get(tabletId);
        LogicalDigestInfo digest = backupIds == null || jobInfo == null ? null
                : jobInfo.getLogicalDigest(backupIds.getPartId(), backupIds.getIdxId(), backupIds.getTabletId());
        if (digest == null || !digest.hasDigest() || digest.algoVersion == null || digest.schemaSig == null) {
            return null;
        }
        TRestoreBackupDigest thrift = new TRestoreBackupDigest();
        thrift.setAlgoVersion(digest.algoVersion);
        thrift.setSchemaSig(digest.schemaSig);
        thrift.setRoot(digest.root);
        thrift.setStatusCode("OK");
        return thrift;
    }

    protected void waitingAllTabletsCommitted() {
        if (unfinishedSignatureToId.isEmpty()) {
            LOG.info("finished to commit all tablet. {}", this);
            Status st = allTabletCommitted(false /* not replay */);
            if (!st.ok()) {
                status = st;
            }
            return;
        }
        LOG.info("waiting {} tablets to commit. {}", unfinishedSignatureToId.size(), this);
    }

    protected Status allTabletCommitted(boolean isReplay) {
        Database db = env.getInternalCatalog().getDbNullable(dbId);
        if (db == null) {
            return new Status(ErrCode.NOT_FOUND, "database " + dbId + " does not exist");
        }

        if (!isReplay) {
            // The tables and the partitions that were fixed when the job was prepared are all still there, or the
            // job is cancelled: a table that was force dropped and replaced by another one of the name since the last
            // check of the job is not restored over, and nothing is written to it. What is written below goes to the
            // objects of these ids only, also after the next steps release the tables.
            Status restoredStatus = checkRestoredOlapTables(db);
            if (!restoredStatus.ok()) {
                return restoredStatus;
            }
            // The partitions that keep their local data must not have been written, or the restored data is not
            // consistent with the backup. Never commit silently.
            Status keptStatus = checkKeptPartitions();
            if (!keptStatus.ok()) {
                return keptStatus;
            }
        }

        // replace the origin tables in atomic.
        if (isAtomicRestore) {
            Status st = atomicReplaceOlapTables(db, isReplay);
            if (!st.ok()) {
                return st;
            }
        }

        // Update restored partition/replica versions, stamp lineage/state tokens, and clean non-restored objects
        // while non-atomic restored tables are still in RESTORE state, before logging FINISHED and releasing them to
        // NORMAL. Otherwise a concurrent load or DDL could commit between NORMAL and FINISHED, get logged ahead of
        // FINISHED, and cause follower FINISHED replay to roll visibleVersion backwards via updateVersionForRestore
        // or overwrite post-restore state tokens.
        for (long tblId : restoredVersionInfo.rowKeySet()) {
            Table tbl = db.getTableNullable(tblId);
            if (tbl == null) {
                continue;
            }
            OlapTable olapTbl = (OlapTable) tbl;
            if (!tbl.writeLockIfExist()) {
                continue;
            }
            try {
                Map<Long, Long> map = restoredVersionInfo.rowMap().get(tblId);
                // The binlogs written before the versions are reset carry the versions of the sequence before it,
                // see Partition#getVersionResetCommitSeq. The master takes the monotonic in-memory last known
                // journal id under the table write lock (avoiding BDBJE IO and getMaxJournalId() fallbacks): it is
                // not smaller than the journal id of any earlier binlog of the table, and any binlog written after
                // the reset gets a larger one. The replay takes the last journal replayed, which is not smaller
                // than the master's: binlogs written between the table unlock and the job journal are taken as
                // written before it (never deleted by mistake; recycled with a later UPSERT binlog).
                long versionResetCommitSeq = isReplay ? env.getReplayedJournalId() : env.getLastKnownJournalId();
                for (Map.Entry<Long, Long> entry : map.entrySet()) {
                    long partId = entry.getKey();
                    Partition part = olapTbl.getPartition(partId);
                    if (part == null) {
                        continue;
                    }

                    // update partition visible version
                    part.updateVersionForRestore(entry.getValue());
                    // Non-atomic incremental append keeps the existing tablet and appends higher versions on top of
                    // it, so earlier binlogs still belong to the current version sequence and must remain eligible
                    // for GC (preserving any earlier reset boundary/epoch if present).
                    if (!isIncrementalPartition(tblId, partId)) {
                        part.setVersionResetCommitSeq(versionResetCommitSeq);
                        part.setRestoreEpoch(jobId);
                    }
                    long visibleVersion = part.getVisibleVersion();

                    // we also need to update the replica version of these overwritten restored partitions
                    for (MaterializedIndex idx : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
                        for (Tablet tablet : idx.getTablets()) {
                            for (Replica replica : tablet.getReplicas()) {
                                replica.updateVersionForRestore(visibleVersion);
                            }
                        }
                    }

                    if (LOG.isDebugEnabled()) {
                        LOG.debug("restore set partition {} version in table {}, version: {}",
                                partId, tblId, entry.getValue());
                    }
                }
            } finally {
                tbl.writeUnlock();
            }
        }

        settleLocalSourceReplicaVersions(db);

        // Use the same time on replay, it is persisted as the finished time of the job.
        long commitTime = isReplay ? finishedTime : System.currentTimeMillis();
        if (!isReplay) {
            // persisted with the job finished, see stampStateToken and stampRestoreLineage
            stampStateTokens = Config.restore_state_token_track;
            skipAliasedUnpartitionedLineage = findFrontendWithoutCancelByIdCapability() != null;
        }
        stampRestoreLineage(db, commitTime);

        // Drop the exists but non-restored table/partitions.
        if (isCleanTables || isCleanPartitions) {
            Status st = dropAllNonRestoredTableAndPartitions(db);
            if (!st.ok()) {
                return st;
            }
        }

        if (!isReplay) {
            restoredPartitions.clear();
            restoredTbls.clear();
            restoredResources.clear();

            com.google.common.collect.Table<Long, Long, SnapshotInfo> savedSnapshotInfos = snapshotInfos;
            snapshotInfos = HashBasedTable.create();

            snapshotInfos.clear();
            fileMapping.clear();
            jobInfo.releaseSnapshotInfo();
            releaseManifestCheckReplicas();

            // All tasks of the batch tasks are finished, release them.
            submittedBatchTasks.clear();

            finishedTime = commitTime;
            clearLocalSourceStagingPartitions();
            env.getEditLog().logRestoreJob(finishedJobForEditLog());

            // Release restored tables/partitions to NORMAL only after FINISHED is durable in the edit log, so any
            // subsequent load or DDL is strictly ordered after FINISHED on every follower. Advance this job's
            // in-memory state to FINISHED only after tables are released, so callers polling isDone() (e.g.
            // BackupHandler accepting the next job or dropping a repository) never observe a finished job while its
            // tables are still in RESTORE state.
            setTableStateToNormalAndUpdateProperties(db, true, false);
            state = RestoreJobState.FINISHED;
            loggedRestoredTableIds = Collections.emptySet();

            // Only send release snapshot tasks after the job is finished.
            releaseSnapshots(savedSnapshotInfos, true);
        }
        if (isReplay) {
            setTableStateToNormalAndUpdateProperties(db, true, true);
            clearLocalSourceStagingPartitions();
            loggedRestoredTableIds = Collections.emptySet();
        }

        LOG.info("job is finished. is replay: {}. {}", isReplay, this);
        return Status.OK;
    }

    /**
     * Returns the job snapshot to persist for the FINISHED edit log. Always clones the job with state set to FINISHED
     * so this in-memory job can stay non-done until both the FINISHED journal is durable and
     * {@link #setTableStateToNormalAndUpdateProperties} has released restored tables to NORMAL. When clean_tables or
     * clean_partitions was enabled, the master has already logged independent OP_DROP_TABLE / OP_DROP_PARTITION
     * journals for every dropped object; clearing both clean flags in the FINISHED journal copy prevents old and new
     * followers from re-scanning the catalog during FINISHED replay (avoiding extra drops on mixed-version clusters or
     * concurrent DDLs), while keeping this in-memory job's properties intact for display and intermediate-state/legacy
     * replays.
     */
    @VisibleForTesting
    RestoreJob finishedJobForEditLog() {
        RestoreJob copy = terminalJobForEditLog(RestoreJobState.FINISHED);
        boolean cleanTablesProp = Boolean.parseBoolean(properties.get(PROP_CLEAN_TABLES));
        boolean cleanPartitionsProp = Boolean.parseBoolean(properties.get(PROP_CLEAN_PARTITIONS));
        if (isCleanTables || isCleanPartitions || cleanTablesProp || cleanPartitionsProp) {
            copy.properties = Maps.newHashMap(properties);
            copy.properties.put(PROP_CLEAN_TABLES, String.valueOf(false));
            copy.properties.put(PROP_CLEAN_PARTITIONS, String.valueOf(false));
            copy.isCleanTables = false;
            copy.isCleanPartitions = false;
        }
        return copy;
    }

    private RestoreJob terminalJobForEditLog(RestoreJobState terminalState) {
        try {
            RestoreJob copy = (RestoreJob) super.clone();
            copy.state = terminalState;
            copy.taskErrMsg = Maps.newHashMap(taskErrMsg);
            return copy;
        } catch (CloneNotSupportedException e) {
            throw new IllegalStateException("RestoreJob must be Cloneable", e);
        }
    }

    /**
     * The tablets of the atomic local source partitions (kept or incremental) are loaded from the local source, and the
     * backend may have reported a lower version than the visible version of the staging partition while the job ran, so
     * the replica carries a last failed version. All their loads and move tasks succeeded when the job gets here, so
     * the replicas are at the visible version: set them there and clear the failed version, or the tablet scheduler
     * repairs them (a clone) as soon as the protection of the job is gone. Done on replay as well, to keep the
     * followers the same. The staging tables are the formal tables now, they are found by the recorded ids.
     * The partitions to download and the non-atomic restore are not touched.
     */
    @VisibleForTesting
    int settleLocalSourceReplicaVersions(Database db) {
        if (reuseResult == null) {
            return 0;
        }
        Map<Long, Set<Long>> partitionsByTable = Maps.newHashMap();
        for (RestoreReuseResult.Decision decision : reuseResult.getDecisions()) {
            if (decision.atomic && (decision.kept || decision.incremental)) {
                partitionsByTable.computeIfAbsent(decision.stagingTableId, k -> Sets.newHashSet())
                        .add(decision.stagingPartitionId);
            }
        }
        int fixed = 0;
        for (Map.Entry<Long, Set<Long>> entry : partitionsByTable.entrySet()) {
            Table tbl = db.getTableNullable(entry.getKey());
            if (!(tbl instanceof OlapTable) || !tbl.writeLockIfExist()) {
                continue;
            }
            try {
                OlapTable olapTbl = (OlapTable) tbl;
                for (long partId : entry.getValue()) {
                    Partition part = olapTbl.getPartition(partId);
                    if (part == null) {
                        continue;
                    }
                    long visibleVersion = part.getVisibleVersion();
                    for (MaterializedIndex idx : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
                        for (Tablet tablet : idx.getTablets()) {
                            for (Replica replica : tablet.getReplicas()) {
                                if (replica.getVersion() < visibleVersion || replica.getLastFailedVersion() > 0) {
                                    replica.updateVersionWithFailed(visibleVersion, -1L, visibleVersion);
                                    fixed++;
                                }
                            }
                        }
                    }
                }
            } finally {
                tbl.writeUnlock();
            }
        }
        LOG.info("restore reuse: settled the version of {} replicas of the local source partitions, job: {}",
                fixed, jobId);
        return fixed;
    }

    private Status dropAllNonRestoredTableAndPartitions(Database db) {
        Map<Long, String> backupTableNameByRestoredId = buildBackupTableNameByRestoredTableId();
        boolean legacyMatching = backupTableNameByRestoredId == null;
        // A job prepared by a frontend without restoredOlapTables matched both views and OLAP tables by exact
        // backup name (without alias or case-folding); replay must do the same so master and follower drop the
        // same objects during a rolling upgrade.
        Set<String> restoredViews = jobInfo.newBackupObjects.views.stream()
                .map(view -> legacyMatching ? view.name
                        : tableNameMatchKey(jobInfo.getAliasByOriginNameIfSet(view.name)))
                .collect(Collectors.toSet());
        Map<String, String> backupTableNameByRestoredName = Maps.newHashMapWithExpectedSize(
                jobInfo.backupOlapTableObjects.size());
        for (String backupTableName : jobInfo.backupOlapTableObjects.keySet()) {
            String key = legacyMatching ? backupTableName
                    : tableNameMatchKey(jobInfo.getAliasByOriginNameIfSet(backupTableName));
            backupTableNameByRestoredName.put(key, backupTableName);
        }

        try {
            for (Table table : db.getTables()) {
                long tableId = table.getId();
                String tableName = table.getName();
                String tableNameKey = legacyMatching ? tableName : tableNameMatchKey(tableName);
                TableType tableType = table.getType();
                if (tableType == TableType.OLAP) {
                    // The table that this job restored is found by its id, not by its name: it is not under the name
                    // of the table in the backup if the table is restored as an alias. A job prepared by a frontend
                    // without restoredOlapTables falls back to exact backup table name matching.
                    String backupTableName = legacyMatching
                            ? backupTableNameByRestoredName.get(tableName)
                            : backupTableNameByRestoredId.get(tableId);
                    if (!legacyMatching && backupTableName == null
                            && backupTableNameByRestoredName.containsKey(tableNameKey)) {
                        // The tables are released before this step, and a DDL has put another table under the name of
                        // a table that this job restored since the job fixed the tables (a follower replays the
                        // journal of that DDL before the job). That table is neither one that this job restored nor
                        // one that is not in the backup: its partitions are not this job's to clean.
                        LOG.info("skip cleaning table {}, table id: {}, which is not the table that this job restored. "
                                + "{}", tableName, tableId, this);
                    } else if (backupTableName != null) {
                        // drop the non restored partitions.
                        RestoredOlapTable restored = restoredOlapTables == null
                                ? null : restoredOlapTables.get(backupTableName);
                        dropNonRestoredPartitions(db, (OlapTable) table,
                                jobInfo.backupOlapTableObjects.get(backupTableName), restored);
                    } else if (isCleanTables) {
                        // otherwise drop the entire table.
                        LOG.info("drop non restored table {}, table id: {}. {}", tableName, tableId, this);
                        boolean isView = false;
                        boolean isForceDrop = false; // move this table into recyclebin.
                        env.getInternalCatalog().dropTableWithoutCheck(db, table, isView, isForceDrop);
                    }
                } else if (tableType == TableType.VIEW && isCleanTables && !restoredViews.contains(tableNameKey)) {
                    LOG.info("drop non restored view {}, table id: {}. {}", tableName, tableId, this);
                    boolean isView = false;
                    boolean isForceDrop = false; // move this view into recyclebin.
                    env.getInternalCatalog().dropTableWithoutCheck(db, table, isView, isForceDrop);
                }
            }
            return Status.OK;
        } catch (Exception e) {
            LOG.warn("drop all non restored table and partitions failed. {}", this, e);
            return new Status(ErrCode.COMMON_ERROR, e.getMessage());
        }
    }

    private void dropNonRestoredPartitions(
            Database db, OlapTable table, BackupOlapTableInfo backupTableInfo,
            RestoredOlapTable restored) throws DdlException {
        // An unpartitioned table has only its single partition, which is renamed together with the table when
        // restored as an alias (or lower-cased): it never has excess partitions to clean.
        if (!isCleanPartitions || !table.isPartitionedTable() || !table.writeLockIfExist()) {
            return;
        }

        try {
            long tableId = table.getId();
            String tableName = table.getQualifiedName();
            Set<Long> restoredPartitionIds = restored == null
                    ? Collections.emptySet() : Sets.newHashSet(restored.getPartitionIds().values());
            InternalCatalog catalog = env.getInternalCatalog();
            for (Partition partition : Lists.newArrayList(table.getPartitions())) {
                String partitionName = partition.getName();
                if (backupTableInfo.containsPart(partitionName)
                        || restoredPartitionIds.contains(partition.getId())) {
                    continue;
                }

                LOG.info("drop non restored partition {} of table {}({}). {}",
                        partitionName, tableName, tableId, this);
                boolean isTempPartition = false;
                boolean isForceDrop = false; // move this partition into recyclebin.
                catalog.dropPartitionWithoutCheck(db, table, partitionName, isTempPartition, isForceDrop);
            }
        } finally {
            table.writeUnlock();
        }
    }

    private void releaseSnapshots(com.google.common.collect.Table<Long, Long, SnapshotInfo> snapshotInfos,
                                  boolean isJobCompleted) {
        if (snapshotInfos.isEmpty()) {
            return;
        }
        // we do not care about the release snapshot tasks' success or failure,
        // the GC thread on BE will sweep the snapshot, finally.
        AgentBatchTask batchTask = new AgentBatchTask(Config.backup_restore_batch_task_num_per_rpc);
        for (SnapshotInfo info : snapshotInfos.values()) {
            ReleaseSnapshotTask releaseTask = new ReleaseSnapshotTask(null, info.getBeId(), info.getDbId(),
                    info.getTabletId(), info.getPath(), isJobCompleted);
            batchTask.addTask(releaseTask);
        }
        AgentTaskExecutor.submit(batchTask);
        LOG.info("send {} release snapshot tasks, job: {}", snapshotInfos.size(), this);
    }

    private void replayWaitingAllTabletsCommitted() {
        Status st = allTabletCommitted(true /* is replay */);
        if (!st.ok()) {
            LOG.error("[INCONSISTENT META] replayWaitingAllTabletsCommitted failed, status: {}. {}", st, this);
            status = st;
        }
    }

    public List<String> getBriefInfo() {
        return getInfo(true);
    }

    public List<String> getFullInfo() {
        return getInfo(false);
    }

    public synchronized List<String> getInfo(boolean isBrief) {
        String unfinishedTaskIdsStr = unfinishedSignatureToId.entrySet().stream()
                .map(e -> "[" + e.getKey() + "=" + e.getValue() + "]")
                .limit(100)
                .collect(Collectors.joining(", "));

        List<String> info = Lists.newArrayList();
        info.add(String.valueOf(jobId));
        info.add(label);
        info.add(backupTimestamp);
        info.add(dbName);
        info.add(state.name());
        info.add(String.valueOf(allowLoad));
        info.add(String.valueOf(replicaAlloc.getTotalReplicaNum()));
        info.add(replicaAlloc.toCreateStmt());
        info.add(String.valueOf(reserveReplica));
        info.add(String.valueOf(reserveDynamicPartitionEnable));
        if (!isBrief) {
            info.add(getRestoreObjs());
        }
        info.add(TimeUtils.longToTimeString(createTime));
        info.add(TimeUtils.longToTimeString(metaPreparedTime));
        info.add(TimeUtils.longToTimeString(snapshotFinishedTime));
        info.add(TimeUtils.longToTimeString(downloadFinishedTime));
        info.add(TimeUtils.longToTimeString(finishedTime));
        info.add(unfinishedTaskIdsStr);
        if (!isBrief) {
            String taskProgressStr = taskProgress.entrySet().stream()
                    .map(e -> "[" + e.getKey() + ": " + e.getValue().first + "/" + e.getValue().second + "]")
                    .limit(100)
                    .collect(Collectors.joining(", "));
            String taskErrMsgStr = taskErrMsg.entrySet().stream()
                    .map(n -> "[" + n.getKey() + ": " + n.getValue() + "]")
                    .limit(100)
                    .collect(Collectors.joining(", "));
            info.add(taskProgressStr);
            info.add(taskErrMsgStr);
        }
        info.add(status.toString());
        info.add(String.valueOf(timeoutMs / 1000));
        if (!isBrief) {
            info.add(reuseShadowStats == null ? FeConstants.null_string : reuseShadowStats.toJson(reuseResult));
            RestoreManifestCheck check = getManifestCheck();
            info.add(check == null ? FeConstants.null_string : check.toString());
            long keptBytes = reuseResult == null ? 0 : reuseResult.getKeptBytesAllReplicas();
            long keptAtomicBytes = reuseResult == null ? 0 : reuseResult.getKeptAtomicBytesAllReplicas();
            long incrementalLocalBytes = reuseResult == null ? 0 : reuseResult.getIncrementalLocalBytesAllReplicas();
            if (downloadStats != null) {
                info.add(downloadStats.toJson(countSnapshotsToDownload(), keptBytes, keptAtomicBytes,
                        incrementalLocalBytes, reuseLevelSummary()));
            } else if (keptBytes > 0 || incrementalLocalBytes > 0) {
                // everything was kept, nothing was downloaded
                info.add(new RestoreDownloadStats().toJson(countSnapshotsToDownload(), keptBytes, keptAtomicBytes,
                        incrementalLocalBytes, reuseLevelSummary()));
            } else {
                info.add(FeConstants.null_string);
            }
        }
        return info;
    }

    // The requested and the effective check levels, and the kept partitions not proved, null if reuse did not decide.
    private Map<String, Object> reuseLevelSummary() {
        return reuseResult == null || reuseResult.isEmpty() ? null : reuseResult.levelSummary();
    }

    public RestoreReuseShadowStats getReuseShadowStats() {
        return reuseShadowStats;
    }

    static long getSrcCommitSeq(BackupJobInfo jobInfo, long srcTableId) {
        if (jobInfo.tableCommitSeqMap == null) {
            return RestoreLineage.UNKNOWN_COMMIT_SEQ;
        }
        Long commitSeq = jobInfo.tableCommitSeqMap.get(srcTableId);
        return commitSeq == null ? RestoreLineage.UNKNOWN_COMMIT_SEQ : commitSeq;
    }

    static RestoreLineage buildRestoreLineage(BackupJobInfo jobInfo, BackupOlapTableInfo tblInfo,
            BackupPartitionInfo partInfo, long restoreTime) {
        return new RestoreLineage(jobInfo.dbId, tblInfo.id, partInfo.id, partInfo.version,
                getSrcCommitSeq(jobInfo, tblInfo.id), jobInfo.backupTime, restoreTime,
                jobInfo.getSrcClusterIdOrUnknown());
    }

    /**
     * The number of tablets of the backup if it is more than restore_reuse_max_tablets, otherwise 0 (also if there
     * is no limit).
     */
    @VisibleForTesting
    long tabletNumOverReuseLimit() {
        long limit = Config.restore_reuse_max_tablets;
        if (limit <= 0 || jobInfo == null) {
            return 0;
        }
        long num = jobInfo.getTabletNum();
        return num > limit ? num : 0;
    }

    public RestoreReuseResult getReuseResult() {
        return reuseResult;
    }

    /**
     * The logical digests and the decomposed digest roots of the job info are only needed to decide the reuse
     * (VERIFYING), release them (and their share of the edit logs of the following states). The exception is the
     * logical digest of the tablets of the partitions restored by the incremental append: it is sent with the move
     * task in COMMIT, and the job may be redone from the edit log.
     */
    @VisibleForTesting
    void releaseDigestsOfJobInfo() {
        Set<Long> keep = Sets.newHashSet();
        if (reuseResult != null && reuseResult.getIncrementalPartitions() > 0) {
            for (Map.Entry<IdChain, IdChain> entry : fileMapping.getMapping().entrySet()) {
                if (getIncrementalDecision(entry.getKey().getTblId(), entry.getKey().getPartId()) != null) {
                    keep.add(entry.getValue().getTabletId());
                }
            }
        }
        releaseJobInfoDigests(keep);
    }

    private void clearReuseWorkingState() {
        reuseCandidates.clear();
        // new collections, the capacity of a cleared hash map is kept
        digestResults = Maps.newHashMap();
        digestSignatureToCandidate = Maps.newHashMap();
        verifyRound = 0;
        digestBatchTask = null;
        atomicTabletBases = Collections.emptyMap();
    }

    /**
     * Whether every node which the reuse of this job depends on understands it: every follower frontend (the master
     * included, the observers excluded: they never take over a job) and every alive backend must report
     * the capability in the heartbeat. A node which has not been heard from since the master started counts as not
     * having it. Nothing is checked if restore_reuse_require_capability is false.
     *
     * @return the first node without the capability, null if there is none
     */
    @VisibleForTesting
    static String findNodeWithoutReuseCapability() {
        return findNodeWithoutReuseCapability(RESTORE_REUSE_CAPABILITY_MIN_REQUIRED, true);
    }

    /** Like {@link #findNodeWithoutReuseCapability()}, for the capability that a reuse proved by the digest needs. */
    @VisibleForTesting
    static String findNodeWithoutDigestCapability() {
        return findNodeWithoutReuseCapability(RESTORE_REUSE_CAPABILITY_DIGEST, true);
    }

    /**
     * @param required the capability that every node must report
     * @param unknownIsIncapable whether the failure to read the nodes is taken as a node without the capability (the
     *         decision of the job), or as none (the estimate, which only records the reason)
     */
    private static String findNodeWithoutReuseCapability(int required, boolean unknownIsIncapable) {
        if (!Config.restore_reuse_require_capability) {
            return null;
        }
        if (DebugPointUtil.isEnable("RestoreJob.restoreReuseCapability.mixedVersions")) {
            // a node of an old version, for the regression test
            return "debug point";
        }
        try {
            Env env = Env.getCurrentEnv();
            SystemInfoService.HostInfo self = env.getSelfNode();
            for (Frontend fe : env.getFrontends(FrontendNodeType.FOLLOWER)) {
                // the host and the port: several frontends may run on a host
                boolean isSelf = self != null && fe.getHost().equals(self.getHost())
                        && fe.getEditLogPort() == self.getPort();
                int capability = isSelf ? RESTORE_REUSE_CAPABILITY_REPORTED : fe.getRestoreReuseCapability();
                if (capability < required) {
                    return "frontend " + fe.getHost() + " (capability " + capability + ")";
                }
            }
            for (Backend be : Env.getCurrentSystemInfo().getAllClusterBackendsNoException().values()) {
                if (!be.isAlive()) {
                    continue;
                }
                if (be.getRestoreReuseCapability() < required) {
                    return "backend " + be.getHost() + " (capability " + be.getRestoreReuseCapability() + ")";
                }
            }
            return null;
        } catch (Exception e) {
            LOG.warn("failed to check the restore reuse capability of the nodes", e);
            return unknownIsIncapable ? "unknown nodes" : null;
        }
    }

    /**
     * Atomic restore: why a replica of the local partition is on a backend that can not make the local source
     * snapshot of it, null if every replica is on one that can. The staging replicas are bound to the local ones, on
     * the same backends, and the snapshot task of the local source is sent to each of them, so each backend must be
     * alive and report the capability of it (RESTORE_REUSE_CAPABILITY_MIN_REQUIRED, unless
     * Config.restore_reuse_require_capability is false). findNodeWithoutReuseCapability checks the backends once when
     * the job starts to decide the reuse, and skips those that are not alive: a backend which was down then may be
     * back since, as an older version, and the partition must not be kept (the download of it is the same job as
     * before). The caller holds the lock of the table.
     *
     * <p>For the partition that is kept this is the capability of the local source. The one that appends the increment
     * needs more of the backends, see {@link #findReplicaBackendReject(Partition, int)}.
     *
     * @return REPLICA_BACKEND_DOWN, MIXED_VERSIONS, or null
     */
    @VisibleForTesting
    static String findReplicaBackendReject(Partition localPart) {
        return findReplicaBackendReject(localPart, RESTORE_REUSE_CAPABILITY_MIN_REQUIRED);
    }

    private boolean isKeptLoadAtSnapshotEnabled() {
        return keptLoadAtSnapshot != null ? keptLoadAtSnapshot : Config.restore_reuse_kept_load_at_snapshot;
    }

    // Required BE capability for an atomic kept partition: capability 1 BEs support restore_local_source with
    // restore_kept_load=true (empty snapshot_files), but when restore_reuse_kept_load_at_snapshot is false they
    // return snapshot_files without download_stats.local_source_tablets (added in capability 3), which
    // isLocalSourceSnapshotReport would treat as an ordinary snapshot and cancel the job.
    private int requiredBackendCapabilityForAtomicKeep() {
        return isKeptLoadAtSnapshotEnabled()
                ? RESTORE_REUSE_CAPABILITY_MIN_REQUIRED : RESTORE_REUSE_CAPABILITY_DIGEST;
    }

    /**
     * Like {@link #findReplicaBackendReject(Partition)}, for the capability that the way the partition is restored
     * needs of the backends of its replicas: RESTORE_REUSE_CAPABILITY_MIN_REQUIRED for a partition that keeps its
     * data (the snapshot task of the local source), RESTORE_REUSE_CAPABILITY_DIGEST for one that appends the
     * increment, which the backend of an older version does not understand, whatever its digest said before.
     *
     * @param requiredCapability the capability that the backend of every replica must report
     */
    @VisibleForTesting
    static String findReplicaBackendReject(Partition localPart, int requiredCapability) {
        SystemInfoService systemInfo = Env.getCurrentSystemInfo();
        for (MaterializedIndex index : localPart.getMaterializedIndices(IndexExtState.VISIBLE)) {
            for (Tablet tablet : index.getTablets()) {
                for (Replica replica : tablet.getReplicas()) {
                    Backend backend = systemInfo.getBackend(replica.getBackendIdWithoutException());
                    if (backend == null || !backend.isAlive()) {
                        return REPLICA_BACKEND_DOWN;
                    }
                    if (Config.restore_reuse_require_capability
                            && backend.getRestoreReuseCapability() < requiredCapability) {
                        return MIXED_VERSIONS;
                    }
                }
            }
        }
        return null;
    }

    /**
     * Select the existing partitions that may keep their local data, by the chain of conditions in
     * {@link RestoreReuseJudge}. Only the partitions of the A1 branch (existing partition, see restoredVersionInfo)
     * are looked at, so it must be called after the meta is prepared and before the lineage of the overwritten
     * partitions is invalidated. The candidates are kept in reuseCandidates, those that need no digest (check level
     * off) are decided here. Never fails the job: any problem selects nothing.
     *
     * @return the (table id, partition id) of the candidates
     */
    @VisibleForTesting
    Set<Pair<Long, Long>> selectReuseCandidates(Database db) {
        return selectReuseCandidates(db, Collections.emptyMap(), Collections.emptyMap());
    }

    /**
     * @param atomicStaging atomic restore: the staging tables bound to the table being replaced, by the name of the
     *         table in the backup. The candidates are the partitions of the table being replaced then.
     * @param tabletBases atomic restore: the staging tablet to the tablet of the table being replaced
     */
    @VisibleForTesting
    Set<Pair<Long, Long>> selectReuseCandidates(Database db, Map<String, OlapTable> atomicStaging,
            Map<Long, TabletRef> tabletBases) {
        reuseCandidates.clear();
        reuseResult = null;
        atomicTabletBases = tabletBases;
        keptLoadAtSnapshot = Config.restore_reuse_kept_load_at_snapshot;
        Set<Pair<Long, Long>> keys = Sets.newHashSet();
        if (!Config.enable_restore_partition_reuse || Config.isCloudMode()
                || (isAtomicRestore && !Config.enable_restore_atomic_reuse)
                || !(jobInfo.content == null || jobInfo.content == BackupContent.ALL)) {
            return keys;
        }
        CheckLevel jobLevel = CheckLevel.parse(properties.get(PROP_REUSE_CHECK_LEVEL),
                Config.restore_reuse_default_check_level);
        if (jobLevel == CheckLevel.DISABLE) {
            LOG.info("partition level reuse is disabled by the property of the job {}", jobId);
            return keys;
        }
        long tooManyTablets = tabletNumOverReuseLimit();
        if (tooManyTablets > 0) {
            // Too many tablets for the job to hold the digests and the results: the check level is disable.
            RestoreReuseResult result = new RestoreReuseResult();
            for (BackupOlapTableInfo tblInfo : jobInfo.backupOlapTableObjects.values()) {
                for (int i = 0; i < tblInfo.partitions.size(); i++) {
                    result.addRejected(TOO_MANY_TABLETS);
                }
            }
            reuseResult = result;
            releaseJobInfoDigests(Collections.emptySet());
            LOG.info("restore reuse: the backup has {} tablets, more than restore_reuse_max_tablets {}, download all. "
                    + "job: {}", tooManyTablets, Config.restore_reuse_max_tablets, jobId);
            return keys;
        }
        CheckLevel effectiveJobLevel = RestoreReuseJudge.levelOfTable(jobLevel, KeysType.DUP_KEYS);
        String incapableNode = findNodeWithoutReuseCapability();
        if (incapableNode != null) {
            // Download all the data as before: no digest task, local source snapshot or increment is sent.
            RestoreReuseResult result = new RestoreReuseResult();
            for (BackupOlapTableInfo tblInfo : jobInfo.backupOlapTableObjects.values()) {
                for (int i = 0; i < tblInfo.partitions.size(); i++) {
                    result.addRejected(MIXED_VERSIONS);
                }
            }
            reuseResult = result;
            LOG.info("restore reuse: {} does not have the capability of it, download all. job: {}", incapableNode,
                    jobId);
            return keys;
        }
        // the digest and the incremental append need more of the nodes, see RESTORE_REUSE_CAPABILITY_DIGEST
        reuseDigestIncapableNode = findNodeWithoutDigestCapability();
        if (reuseDigestIncapableNode != null) {
            LOG.info("restore reuse: {} does not have the capability of the digest, keep partitions by their state "
                    + "token only. job: {}", reuseDigestIncapableNode, jobId);
        }
        try {
            RestoreReuseResult result = new RestoreReuseResult();
            List<ReuseCandidate> candidates = Lists.newArrayList();
            // The partitions that have an inverted index job that is not done, by table, asked once for all the
            // partitions (a partition that the frontend lost the job of by a restart has the id of the job pending
            // in its state token, which is asked for each partition). The tables are held in the RESTORE state or in
            // an atomic restore by now, for which no job is created any more (OlapTable#checkNormalStateForAlter),
            // so a job that is done stays done.
            Map<Long, Set<Long>> indexJobPartitions = env.getSchemaChangeHandler()
                    .getPartitionIdsOfUnfinishedIndexChangeJobs();
            for (Map.Entry<String, BackupOlapTableInfo> tblEntry : jobInfo.backupOlapTableObjects.entrySet()) {
                BackupOlapTableInfo tblInfo = tblEntry.getValue();
                Table localTbl = db.getTableNullable(jobInfo.getAliasByOriginNameIfSet(tblEntry.getKey()));
                if (localTbl == null || localTbl.getType() != TableType.OLAP) {
                    continue;
                }
                OlapTable localOlapTbl = (OlapTable) localTbl;
                CheckLevel level = RestoreReuseJudge.levelOfTable(jobLevel, localOlapTbl.getKeysType());
                OlapTable stagingTbl = isAtomicRestore ? atomicStaging.get(tblEntry.getKey()) : null;
                localOlapTbl.readLock();
                try {
                    for (Map.Entry<String, BackupPartitionInfo> partEntry : tblInfo.partitions.entrySet()) {
                        Partition localPart = localOlapTbl.getPartition(partEntry.getKey(), false);
                        if (localPart == null) {
                            continue;
                        }
                        // Atomic restore: the staging partition of the same name is the one to restore, and its
                        // tablets must be bound to the local ones. Otherwise the partition of the restored
                        // partitions (the A1 branch).
                        Partition stagingPart = null;
                        String atomicReject = null;
                        if (isAtomicRestore) {
                            atomicReject = stagingTbl == null ? "ATOMIC_NOT_BOUND_TABLE"
                                    : checkAtomicBinding(localOlapTbl, localPart, stagingTbl, tabletBases);
                            if (stagingTbl != null) {
                                stagingPart = RestoreReuseJudge.findMatchingPartition(
                                        localOlapTbl, localPart, stagingTbl);
                            }
                        } else if (!restoredVersionInfo.contains(localOlapTbl.getId(), localPart.getId())) {
                            continue;
                        }
                        RestoreReuseJudge.Input in = buildReuseInput(tblEntry.getKey(), tblInfo,
                                partEntry.getKey(), partEntry.getValue(), localOlapTbl, localPart, level);
                        in.atomicReject = atomicReject;
                        in.indexChangeJobUnfinished = RestoreReuseJudge.hasUnfinishedIndexChangeJob(
                                indexJobPartitions, localOlapTbl.getId(), localPart);
                        boolean tokenEqual = RestoreReuseJudge.tokenEqual(in);
                        boolean keptByToken = false;
                        if (Config.restore_reuse_trust_state_token) {
                            String tokenReject = RestoreReuseJudge.firstRejectByToken(in);
                            keptByToken = tokenReject == null;
                            if (!keptByToken && tokenEqual) {
                                LOG.info("restore reuse: partition {}.{} has the state token of the backup but is "
                                        + "not kept by it: {}, job: {}", localOlapTbl.getName(), partEntry.getKey(),
                                        tokenReject, jobId);
                            }
                        }
                        String reject = null;
                        if (!keptByToken) {
                            in.l0Path = null;
                            in.clusterProven = false;
                            reject = RestoreReuseJudge.firstReject(in);
                        }
                        boolean incremental = false;
                        if (reject != null) {
                            // a partition that is behind the backup may download only the rowsets after its version
                            String incrementalReject = in.incrementalEnabled
                                    ? RestoreReuseJudge.firstRejectIncremental(in) : reject;
                            if (incrementalReject != null) {
                                result.addRejected(reject);
                                if (!reject.startsWith("L0_") || (in.incrementalEnabled
                                        && !incrementalReject.startsWith("L0_")
                                        && !incrementalReject.startsWith("INCREMENTAL_SAME_VERSION"))) {
                                    LOG.info("restore reuse: partition {}.{} is not a candidate: {}, incremental: {}, "
                                            + "job: {}", localOlapTbl.getName(), partEntry.getKey(), reject,
                                            incrementalReject, jobId);
                                }
                                continue;
                            }
                            incremental = true;
                        }
                        ReuseCandidate candidate = new ReuseCandidate();
                        candidate.tableId = localOlapTbl.getId();
                        candidate.partitionId = localPart.getId();
                        candidate.tableName = localOlapTbl.getName();
                        candidate.partitionName = partEntry.getKey();
                        candidate.incrementalCandidate = incremental;
                        candidate.backupTableId = tblInfo.id;
                        if (isAtomicRestore) {
                            candidate.atomic = true;
                            candidate.stagingTableId = stagingTbl.getId();
                            candidate.stagingPartitionId = stagingPart.getId();
                        }
                        candidate.version = in.backupPartition.version;
                        // the version the digests are computed at: the local one for the incremental append
                        candidate.digestVersion = incremental ? localPart.getVisibleVersion()
                                : in.backupPartition.version;
                        candidate.bytes = in.getSingleReplicaBytes();
                        candidate.bytesAllReplicas = RestoreReuseShadowStats.getAllReplicasLocalDataSize(localPart);
                        candidate.l0Path = in.l0Path;
                        candidate.requestedLevel = jobLevel;
                        candidate.level = level;
                        candidate.clusterProven = in.clusterProven;
                        candidate.backupPartition = in.backupPartition;
                        if (level == CheckLevel.OFF && !incremental && !candidate.clusterProven) {
                            // (only with restore_reuse_allow_unverified_keep) the lineage stamp is the only proof of
                            // a keep at the level off, and it is no proof if the cluster id of the source was not
                            // compared on both sides (an old stamp or backup): verify it by the digest.
                            candidate.level = CheckLevel.FULL;
                        }
                        if (candidate.level == CheckLevel.OFF && !incremental) {
                            candidate.decide(true, RestoreReuseResult.KEPT_L0_ONLY);
                        }
                        candidate.tokenEqual = tokenEqual;
                        if (keptByToken) {
                            candidate.decide(true, RestoreReuseResult.KEPT_STATE_TOKEN);
                        }
                        candidates.add(candidate);
                    }
                } finally {
                    localOlapTbl.readUnlock();
                }
            }
            reuseResult = result;
            reuseCandidates = candidates;
            for (ReuseCandidate candidate : candidates) {
                keys.add(Pair.of(candidate.tableId, candidate.partitionId));
            }
            LOG.info("restore reuse: {} candidate partitions, check level {} (requested {}, allow unverified keep "
                    + "{}), not candidates: {}, job: {}", candidates.size(), effectiveJobLevel.lower(),
                    jobLevel.lower(), Config.restore_reuse_allow_unverified_keep, result.getRejected(), jobId);
        } catch (Exception e) {
            LOG.warn("failed to select the candidate partitions of restore reuse, download all. job: {}", jobId, e);
            reuseCandidates.clear();
            reuseResult = null;
            keys.clear();
        }
        return keys;
    }

    /**
     * Atomic restore: whether the staging partition of the same name is bound to the local partition, tablet by tablet
     * and replica by replica, as bindLocalAndRemoteOlapTableReplicas does: the staging tablet has its local tablet
     * as the base tablet, and each of its replicas is on the backend of the local replica at the same position.
     * The data of the partition can be made from the local tablets only then. The caller holds the read lock of the
     * local table.
     *
     * @return null if bound, otherwise the reason
     */
    @VisibleForTesting
    static String checkAtomicBinding(OlapTable localTbl, Partition localPart, OlapTable stagingTbl,
            Map<Long, TabletRef> tabletBases) {
        Partition stagingPart = RestoreReuseJudge.findMatchingPartition(localTbl, localPart, stagingTbl);
        if (stagingPart == null) {
            return "ATOMIC_NOT_BOUND_PARTITION";
        }
        for (MaterializedIndex localIdx : localPart.getMaterializedIndices(IndexExtState.VISIBLE)) {
            MaterializedIndex stagingIdx;
            if (localIdx.getId() == localTbl.getBaseIndexId()) {
                // the base index is named by the table, which is renamed to the temp name
                stagingIdx = stagingPart.getBaseIndex();
            } else {
                Long stagingIdxId = stagingTbl.getIndexIdByName(localTbl.getIndexNameById(localIdx.getId()));
                stagingIdx = stagingIdxId == null ? null : stagingPart.getIndex(stagingIdxId);
            }
            if (stagingIdx == null || stagingIdx.getTablets().size() != localIdx.getTablets().size()) {
                return "ATOMIC_NOT_BOUND_INDEX";
            }
            for (int i = 0; i < localIdx.getTablets().size(); i++) {
                Tablet localTablet = localIdx.getTablets().get(i);
                Tablet stagingTablet = stagingIdx.getTablets().get(i);
                TabletRef ref = tabletBases.get(stagingTablet.getId());
                if (ref == null || ref.tabletId != localTablet.getId()) {
                    return "ATOMIC_NOT_BOUND_TABLET";
                }
                List<Replica> localReplicas = localTablet.getReplicas();
                List<Replica> stagingReplicas = stagingTablet.getReplicas();
                if (localReplicas.isEmpty() || localReplicas.size() != stagingReplicas.size()) {
                    return "ATOMIC_NOT_BOUND_REPLICA";
                }
                for (int j = 0; j < localReplicas.size(); j++) {
                    if (localReplicas.get(j).getBackendIdWithoutException()
                            != stagingReplicas.get(j).getBackendIdWithoutException()) {
                        return "ATOMIC_NOT_BOUND_REPLICA";
                    }
                }
            }
        }
        return null;
    }

    /**
     * Start deciding the candidates: send the digest tasks of the sampled partitions (all partitions of the check
     * level full), and enter VERIFYING. Without any digest to compute, decide at once.
     */
    private void startVerifying(Database db) {
        digestResults.clear();
        digestSignatureToCandidate.clear();
        unfinishedSignatureToId.clear();
        taskProgress.clear();
        taskErrMsg.clear();
        List<ReuseCandidate> toDigest = Lists.newArrayList();
        List<ReuseCandidate> samplePool = Lists.newArrayList();
        for (ReuseCandidate candidate : reuseCandidates) {
            if (candidate.decided) {
                continue;
            }
            if (candidate.incrementalCandidate) {
                // the digest is the only proof of the local data, always computed
                toDigest.add(candidate);
            } else if (candidate.level == CheckLevel.FULL || RestoreReuseJudge.needsFullDigest(candidate.l0Path,
                    Config.restore_reuse_force_full_for_relation)) {
                toDigest.add(candidate);
            } else {
                samplePool.add(candidate);
            }
        }
        for (ReuseCandidate candidate : RestoreReuseJudge.pickSample(samplePool,
                Config.restore_reuse_sample_ratio, sampleRandom)) {
            candidate.sampled = true;
            toDigest.add(candidate);
        }
        verifyRound = 1;
        LOG.info("restore reuse: verify {} of {} candidate partitions ({} sampled). {}", toDigest.size(),
                reuseCandidates.size(), (int) toDigest.stream().filter(c -> c.sampled).count(), this);
        if (toDigest.isEmpty()) {
            finishVerifying(db);
            return;
        }
        sendDigestRound(db, toDigest);
    }

    private void sendDigestRound(Database db, List<ReuseCandidate> candidates) {
        AgentBoundedBatchTask batchTask = new AgentBoundedBatchTask(
                Config.backup_restore_batch_task_num_per_rpc, Config.restore_task_concurrency_per_be);
        for (ReuseCandidate candidate : candidates) {
            try {
                prepareDigestTasks(db, candidate, batchTask);
            } catch (Exception e) {
                LOG.warn("failed to prepare the digest tasks of partition {}.{}, download it. {}",
                        candidate.tableName, candidate.partitionName, this, e);
                candidate.decide(false, RestoreReuseResult.DOWNLOAD_VERIFY_ERROR);
            }
            if (!candidate.decided && candidate.tablets != null) {
                // all the replicas may be without a task already (e.g. the backends are down)
                judgeCandidate(candidate, false);
            }
        }
        digestBatchTask = batchTask;
        submitBatchTask(batchTask);
        verifyRoundStartMs = System.currentTimeMillis();
        state = RestoreJobState.VERIFYING;
        // No log here, a restart redoes the job from PENDING
        LOG.info("restore reuse: sent {} digest tasks of round {}. {}", batchTask.getTaskNum(), verifyRound, this);
    }

    // One digest task for each local replica of the partition, at the visible version, which is the version of the
    // backup. All or none of the tasks of the partition are added.
    private void prepareDigestTasks(Database db, ReuseCandidate candidate, AgentBoundedBatchTask batchTask) {
        OlapTable tbl = (OlapTable) db.getTableNullable(candidate.tableId);
        if (tbl == null) {
            candidate.decide(false, RestoreReuseResult.DOWNLOAD_CHANGED);
            return;
        }
        List<ReuseTabletCheck> checks = Lists.newArrayList();
        List<RestoreDigestTask> tasks = Lists.newArrayList();
        Map<Long, LogicalDigestInfo> immediateResults = Maps.newHashMap();
        tbl.readLock();
        try {
            Partition part = tbl.getPartition(candidate.partitionId);
            if (part == null || part.getVisibleVersion() != candidate.digestVersion) {
                candidate.decide(false, RestoreReuseResult.DOWNLOAD_CHANGED);
                return;
            }
            for (MaterializedIndex index : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
                BackupIndexInfo backupIdx = candidate.backupPartition.getIdx(tbl.getIndexNameById(index.getId()));
                if (backupIdx == null || backupIdx.sortedTabletInfoList.size() != index.getTablets().size()) {
                    candidate.decide(false, RestoreReuseResult.DOWNLOAD_VERIFY_ERROR);
                    return;
                }
                int schemaHash = tbl.getSchemaHashByIndexId(index.getId());
                for (int i = 0; i < index.getTablets().size(); i++) {
                    Tablet tablet = index.getTablets().get(i);
                    ReuseTabletCheck check = new ReuseTabletCheck(backupIdx.getLogicalDigestAt(i));
                    for (Replica replica : tablet.getReplicas()) {
                        if (!RestoreReuseJudge.isReplicaHealthyAt(replica, candidate.digestVersion)) {
                            candidate.decide(false, RestoreReuseResult.DOWNLOAD_CHANGED);
                            return;
                        }
                        long signature = env.getNextId();
                        long beId = replica.getBackendIdWithoutException();
                        check.signatures.add(signature);
                        Backend backend = Env.getCurrentSystemInfo().getBackend(beId);
                        if (backend == null || !backend.isAlive()) {
                            immediateResults.put(signature, LogicalDigestInfo.none(LogicalDigestInfo.REASON_ERROR));
                            continue;
                        }
                        RestoreDigestTask task = new RestoreDigestTask(beId, signature, jobId, dbId, tbl.getId(),
                                part.getId(), index.getId(), tablet.getId(), schemaHash, candidate.digestVersion, 0);
                        if (candidate.incrementalCandidate) {
                            TRestoreDigestPrefixSource source = buildPrefixSource(candidate, backupIdx, i, beId);
                            if (source == null) {
                                immediateResults.put(signature, LogicalDigestInfo.none(LogicalDigestInfo.REASON_ERROR));
                                continue;
                            }
                            task.setPrefixSource(source);
                        }
                        tasks.add(task);
                    }
                    checks.add(check);
                }
            }
        } finally {
            tbl.readUnlock();
        }
        candidate.tablets = checks;
        for (ReuseTabletCheck check : checks) {
            for (long signature : check.signatures) {
                digestSignatureToCandidate.put(signature, candidate);
            }
        }
        digestResults.putAll(immediateResults);
        for (RestoreDigestTask task : tasks) {
            batchTask.addTask(task);
            unfinishedSignatureToId.put(task.getSignature(), task.getTabletId());
        }
    }

    /**
     * Where a backend reads the decomposed digest of a tablet of the backup: the repository path, or the remote tablet
     * snapshot kept on a backend. Null if it can not be told, the digest of that replica is then an error and the
     * partition is downloaded.
     */
    private TRestoreDigestPrefixSource buildPrefixSource(ReuseCandidate candidate, BackupIndexInfo backupIdx,
            int pos, long beId) {
        BackupTabletInfo backupTablet = backupIdx.sortedTabletInfoList.get(pos);
        try {
            // A backup which has the decomposed digest in its manifest: the backend locates it by the manifest, and
            // checks it by the SHA-256 there. Otherwise the job info has the SHA-256 of the file.
            boolean inManifest = jobInfo.isPrefixDigestInManifest();
            String root = inManifest ? backupIdx.getManifestRootAt(pos) : backupIdx.getPrefixDigestRootAt(pos);
            if (root == null || root.isEmpty() || (inManifest && !backupIdx.hasPrefixDigestAt(pos))) {
                return null;
            }
            TRestoreDigestPrefixSource source = new TRestoreDigestPrefixSource(backupTablet.id, root,
                    candidate.version);
            if (inManifest) {
                source.setRootIsManifest(true);
            }
            if (isFromLocalSnapshot()) {
                TRemoteTabletSnapshot remote = buildRemoteTabletSnapshot(backupTablet.id,
                        candidate.backupPartition.id, backupIdx);
                if (remote == null) {
                    return null;
                }
                source.setRemoteTabletSnapshot(remote);
                return source;
            }
            List<FsBroker> brokerAddrs = Lists.newArrayList();
            Status st = repo.getBrokerAddress(beId, env, brokerAddrs);
            if (!st.ok() || brokerAddrs.size() != 1) {
                LOG.warn("failed to get the broker of backend {} for the incremental restore: {}", beId, st);
                return null;
            }
            IdChain ids = new IdChain(candidate.backupTableId, candidate.backupPartition.id, backupIdx.id,
                    backupTablet.id, -1L, -1L);
            String src = repo.getRepoPath(label, jobInfo.getFilePath(ids));
            if (src == null) {
                return null;
            }
            source.setBrokerAddr(new TNetworkAddress(brokerAddrs.get(0).host, brokerAddrs.get(0).port));
            source.setBrokerProp(repo.getRemoteFileSystem().getStorageProperties().getBackendConfigProperties());
            source.setStorageBackend(repo.getRemoteFileSystem().getStorageType().toThrift());
            source.setLocation(repo.getLocation());
            source.setRemotePath(src);
            return source;
        } catch (Exception e) {
            LOG.warn("failed to build the prefix digest source of tablet {} of the backup. {}", backupTablet.id,
                    this, e);
            return null;
        }
    }

    /**
     * The remote tablet snapshot of a tablet of a backup kept on a backend (the fields of the local side are not
     * set), null if the job info does not tell where it is. The caller has the index of the backup, which has the
     * schema hash: it is not looked up in the job info (a scan of all its tables and partitions) for each replica.
     */
    private TRemoteTabletSnapshot buildRemoteTabletSnapshot(long remoteTabletId, long remotePartId,
            BackupIndexInfo remoteIdx) {
        Long remoteBeId = jobInfo.getBeId(remoteTabletId);
        String remoteSnapshotPath = jobInfo.getTabletSnapshotPath(remoteTabletId);
        if (remoteBeId == null || remoteSnapshotPath == null) {
            return null;
        }
        TNetworkAddress remoteBeAddr = jobInfo.getBeAddr(remoteBeId);
        if (remoteBeAddr == null) {
            return null;
        }
        TRemoteTabletSnapshot remote = new TRemoteTabletSnapshot();
        remote.setRemoteTabletId(remoteTabletId);
        remote.setRemoteBeId(remoteBeId);
        remote.setRemoteBeAddr(remoteBeAddr);
        remote.setRemoteSnapshotPath(String.format("%s/%d/%d", remoteSnapshotPath, remoteTabletId,
                remoteIdx.schemaHash));
        remote.setRemoteToken(jobInfo.getToken());
        String manifestRoot = getExpectedManifestRoot(remotePartId, remoteIdx.id, remoteTabletId);
        if (manifestRoot != null) {
            remote.setManifestRoot(manifestRoot);
        }
        return remote;
    }

    protected void waitingAllDigestsFinished() {
        Database db = env.getInternalCatalog().getDbNullable(dbId);
        if (db == null) {
            status = new Status(ErrCode.NOT_FOUND, "database " + dbId + " does not exist");
            return;
        }
        if (!unfinishedSignatureToId.isEmpty()) {
            boolean timedOut = System.currentTimeMillis() - verifyRoundStartMs
                    > Config.restore_digest_timeout_s * 1000L;
            if (!timedOut) {
                LOG.info("waiting {} digest tasks to finish. {}", unfinishedSignatureToId.size(), this);
                return;
            }
            LOG.warn("{} digest tasks timed out after {} s, download the partitions of them. {}",
                    unfinishedSignatureToId.size(), Config.restore_digest_timeout_s, this);
            // Stop the batch task of the round first, like cancelInternal(), so that no digest task is registered
            // to AgentTaskQueue after it is cleaned up. A task removed from AgentTaskQueue is never reported, so it
            // never finishes: the batch task, which sends a task of a backend only when a task sent before has
            // finished (restore_task_concurrency_per_be), would wait for it forever and never stop.
            digestBatchTask.cancel();
            for (Long signature : unfinishedSignatureToId.keySet()) {
                AgentTaskQueue.removeTaskOfType(TTaskType.RESTORE_DIGEST, signature);
            }
            unfinishedSignatureToId.clear();
        }

        judgeDigestRound();

        if (verifyRound == 1) {
            // The sample decides the rest: a mismatch means the local partitions are not what the lineage says,
            // so every other candidate is verified too; an uncertain sample (a failed task, a timeout) proves
            // nothing, so the rest is downloaded.
            boolean mismatch = false;
            boolean uncertain = false;
            for (ReuseCandidate candidate : reuseCandidates) {
                if (!candidate.sampled || !candidate.decided || candidate.kept) {
                    continue;
                }
                if (RestoreReuseResult.DOWNLOAD_ROOT_MISMATCH.equals(candidate.reason)
                        || RestoreReuseResult.DOWNLOAD_SCHEMA_MISMATCH.equals(candidate.reason)) {
                    mismatch = true;
                } else {
                    uncertain = true;
                }
            }
            List<ReuseCandidate> rest = Lists.newArrayList();
            for (ReuseCandidate candidate : reuseCandidates) {
                if (!candidate.decided) {
                    rest.add(candidate);
                }
            }
            if (!rest.isEmpty() && (mismatch || uncertain)) {
                if (mismatch) {
                    LOG.info("restore reuse: a sampled partition is not consistent, verify the other {} "
                            + "candidates too. {}", rest.size(), this);
                    verifyRound = 2;
                    for (ReuseCandidate candidate : rest) {
                        candidate.level = CheckLevel.FULL;
                    }
                    sendDigestRound(db, rest);
                    return;
                }
                for (ReuseCandidate candidate : rest) {
                    candidate.decide(false, RestoreReuseResult.DOWNLOAD_SAMPLE_FAILED);
                }
            }
        }
        // The sampled partitions are all consistent: the partitions that were not sampled are kept.
        for (ReuseCandidate candidate : reuseCandidates) {
            if (!candidate.decided) {
                candidate.decide(true, RestoreReuseResult.KEPT_SAMPLE_PASSED);
            }
        }
        finishVerifying(db);
    }

    // Judge the partitions of the round that are not decided: the partitions whose results are all in are decided
    // as they come (see judgeCandidate), those left timed out.
    private void judgeDigestRound() {
        for (ReuseCandidate candidate : reuseCandidates) {
            if (candidate.decided || candidate.tablets == null) {
                continue;
            }
            judgeCandidate(candidate, true);
        }
    }

    /**
     * Decide the partition if the results of all its replicas are in, and drop the results (and the tasks) of the
     * partition, so that the results held are those of the partitions which are not decided, not of all the
     * replicas of the job.
     *
     * @param roundEnded the round is over, the partition is decided as timed out if a result is missing
     * @return whether the partition is decided
     */
    private boolean judgeCandidate(ReuseCandidate candidate, boolean roundEnded) {
        if (candidate.decided || candidate.tablets == null) {
            return candidate.decided;
        }
        String reason = null;
        boolean complete = true;
        for (ReuseTabletCheck check : candidate.tablets) {
            List<LogicalDigestInfo> actual = Lists.newArrayList();
            for (long signature : check.signatures) {
                LogicalDigestInfo digest = digestResults.get(signature);
                if (digest == null) {
                    complete = false;
                    break;
                }
                actual.add(digest);
            }
            if (!complete) {
                break;
            }
            reason = candidate.incrementalCandidate ? RestoreReuseJudge.compareIncrementalTablet(actual)
                    : RestoreReuseJudge.compareTablet(check.expected, actual);
            if (reason != null) {
                break;
            }
        }
        if (!complete && !roundEnded) {
            return false;
        }
        if (!complete) {
            candidate.decide(false, RestoreReuseResult.DOWNLOAD_TIMEOUT);
        } else if (reason == null && candidate.incrementalCandidate) {
            candidate.decideIncremental();
        } else if (reason == null) {
            candidate.decide(true, RestoreReuseResult.KEPT_DIGEST_VERIFIED);
        } else {
            candidate.decide(false, reason);
            if (candidate.tokenEqual && (RestoreReuseResult.DOWNLOAD_ROOT_MISMATCH.equals(reason)
                    || RestoreReuseResult.DOWNLOAD_SCHEMA_MISMATCH.equals(reason))) {
                LOG.warn("restore reuse: partition {}.{} has the state token of the backup but its digest differs: "
                        + "{}, job: {}", candidate.tableName, candidate.partitionName, reason, jobId);
            }
        }
        for (ReuseTabletCheck check : candidate.tablets) {
            for (long signature : check.signatures) {
                digestResults.remove(signature);
                digestSignatureToCandidate.remove(signature);
            }
        }
        return true;
    }

    /**
     * Fix the decisions: the partitions that keep their data are taken out of the restore (no file mapping, no
     * restoredVersionInfo, so no snapshot, download or move task, and the lineage is kept), and the lineage of the
     * other overwritten partitions is invalidated, then go on to SNAPSHOTING.
     */
    @VisibleForTesting
    void finishVerifying(Database db) {
        RestoreReuseResult result = reuseResult != null ? reuseResult : new RestoreReuseResult();
        Set<Pair<Long, Long>> kept = Sets.newHashSet();
        // asked once for all the candidates, as the selection does
        Map<Long, Set<Long>> indexJobPartitions = env.getSchemaChangeHandler()
                .getPartitionIdsOfUnfinishedIndexChangeJobs();
        for (ReuseCandidate candidate : reuseCandidates) {
            if (candidate.kept || candidate.incremental) {
                String changed = findChangeOfCandidate(db, candidate, indexJobPartitions);
                if (changed != null) {
                    candidate.decide(false, changed);
                }
            }
            result.addDecision(candidate.toDecision());
            LOG.info("restore reuse: partition {}, job: {}", candidate.toDecision(), jobId);
            if (candidate.kept && !candidate.atomic) {
                kept.add(Pair.of(candidate.tableId, candidate.partitionId));
                restoredVersionInfo.remove(candidate.tableId, candidate.partitionId);
            }
            // An atomic restore keeps the file mapping of a kept partition: its snapshot task makes the local snapshot
            // of the staging tablets, only the download is skipped.
        }
        fileMapping.removePartitions(kept);
        reuseResult = result;
        // From now on the staging replicas are loaded from the local source, the tablet scheduler leaves them alone
        // until the job is done.
        setLocalSourceStagingPartitions(computeLocalSourceStagingPartitions(result));
        // The data of the partitions to download is about to change.
        invalidateRestoreLineageOfOverwrittenPartitions(db);
        clearReuseWorkingState();
        releaseDigestsOfJobInfo();
        LOG.info("restore reuse: keep {} partitions ({} bytes of a single replica), append the increment to {}, "
                + "download {} of the candidates, job: {}", result.getKeptPartitions(),
                result.getKeptBytesSingleReplica(), result.getIncrementalPartitions(),
                result.getDownloadedPartitions(), jobId);

        prepareAndSendSnapshotTaskForOlapTable(db);
        if (!status.ok()) {
            return;
        }
        state = RestoreJobState.SNAPSHOTING;
    }

    /** The staging partitions whose data is loaded from a local source, see localSourceStagingPartitions. */
    @VisibleForTesting
    static Set<Long> computeLocalSourceStagingPartitions(RestoreReuseResult result) {
        if (result == null) {
            return Collections.emptySet();
        }
        Set<Long> partitions = Sets.newHashSet();
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            if (decision.atomic && (decision.kept || decision.incremental)) {
                partitions.add(decision.stagingPartitionId);
            }
        }
        return partitions.isEmpty() ? Collections.emptySet() : Collections.unmodifiableSet(partitions);
    }

    /** Whether the replicas of the partition are protected from repair by the tablet scheduler. Takes no lock. */
    public boolean isLocalSourceStagingPartition(long partitionId) {
        return localSourceStagingPartitions.contains(partitionId);
    }

    @VisibleForTesting
    Set<Long> getLocalSourceStagingPartitions() {
        return localSourceStagingPartitions;
    }

    /** Replaces the set and tells the backup handler, which keeps the ids of the jobs with a non-empty set. */
    private void setLocalSourceStagingPartitions(Set<Long> partitions) {
        this.localSourceStagingPartitions = partitions;
        BackupHandler handler = env == null ? null : env.getBackupHandler();
        if (handler != null) {
            handler.syncLocalSourceJob(this);
        }
    }

    /** The job is done: the staging partitions are no longer protected. */
    private void clearLocalSourceStagingPartitions() {
        setLocalSourceStagingPartitions(Collections.emptySet());
    }

    /**
     * Why a candidate that keeps its local data, or appends the increment, can not any more, as it was judged
     * (DOWNLOAD_CHANGED, and what changed is logged): the partition is gone, or not at the version it was verified at
     * (a load that is committed and not published yet counts, as it does when an atomic restore replaces the table,
     * see checkAtomicLocalVersions), or a tablet has no replica or a replica is not healthy at the version, or the
     * state token that keeps the partition (KEPT_STATE_TOKEN) is not the one of the backup any more, or an inverted
     * index job of it is not done (indexJobPartitions, see RestoreReuseJudge#checkIndexChangeJob: the selection asked
     * already, and no job is created for a table that is held in the RESTORE state or in an atomic restore, so this
     * is asked again as the replicas are). Atomic restore:
     * the staging replicas are not bound to the replicas of the partition as they were (checkAtomicBinding): the
     * snapshot task of a staging replica reads the local tablet on its backend, which a replica that was deleted,
     * moved or added since the candidates were selected does not leave to it, and its failure would cancel the job.
     * Also atomic restore: a replica is on a backend that can not make the local source snapshot of it, which is sent
     * to the backend next (DOWNLOAD_BACKEND, see findReplicaBackendReject: the backend may have gone down or been
     * started again as another version since the candidates were selected, for the one that appends the increment
     * as a version below the capability of the digest as well).
     *
     * <p>No more is looked at, as no more can make the data of a kept partition wrong or its load fail. A non-atomic
     * restore holds the table and its partitions in the RESTORE state, which the tablet scheduler leaves alone and no
     * load is committed into: no replica is added, repaired or moved, and the loss of one leaves the others as they
     * were proved. For what is not asked again of a partition kept by the digest see checkKeptPartitions.
     *
     * @param indexJobPartitions the partitions that have an inverted index job that is not done, by table
     * @return the reason to download the partition, null if the candidate stands
     */
    private String findChangeOfCandidate(Database db, ReuseCandidate candidate,
            Map<Long, Set<Long>> indexJobPartitions) {
        OlapTable tbl = (OlapTable) db.getTableNullable(candidate.tableId);
        if (tbl == null) {
            return RestoreReuseResult.DOWNLOAD_CHANGED;
        }
        tbl.readLock();
        try {
            Partition part = tbl.getPartition(candidate.partitionId);
            String change = part == null ? "the partition is dropped"
                    : findChangeOfPartition(db, tbl, part, candidate, indexJobPartitions);
            if (change != null) {
                LOG.info("restore reuse: partition {}.{} changed since it was judged ({}), download it. job: {}",
                        candidate.tableName, candidate.partitionName, change, jobId);
                return RestoreReuseResult.DOWNLOAD_CHANGED;
            }
            if (candidate.atomic || candidate.incremental) {
                // Atomic restore or incremental append: the increment is appended by what only the capability of the
                // digest understands, and atomic keep without kept-load-at-snapshot also needs capability 3 stats.
                int requiredCapability = candidate.incremental
                        ? RESTORE_REUSE_CAPABILITY_DIGEST : requiredBackendCapabilityForAtomicKeep();
                String backendReject = findReplicaBackendReject(part, requiredCapability);
                if (backendReject != null) {
                    LOG.warn("restore reuse: a replica of partition {}.{} is on a backend that can not take part in "
                            + "the reuse ({}), download it. job: {}", candidate.tableName, candidate.partitionName,
                            backendReject, jobId);
                    return RestoreReuseResult.DOWNLOAD_BACKEND;
                }
            }
            return null;
        } finally {
            tbl.readUnlock();
        }
    }

    /**
     * What of the partition is not as the candidate was judged, see findChangeOfCandidate, null if all is. The caller
     * holds the read lock of the table (the table being replaced, if the restore is atomic).
     */
    private String findChangeOfPartition(Database db, OlapTable tbl, Partition part, ReuseCandidate candidate,
            Map<Long, Set<Long>> indexJobPartitions) {
        long version = candidate.digestVersion;
        if (part.getVisibleVersion() != version || part.getNextVersion() != version + 1) {
            return "it is at version " + part.getVisibleVersion() + " (next version " + part.getNextVersion()
                    + ") and not at " + version;
        }
        if (RestoreReuseJudge.replicasUnhealthyAt(part, version) != null) {
            return "a tablet has no replica, or a replica is not healthy at version " + version;
        }
        if (RestoreReuseJudge.hasUnfinishedIndexChangeJob(indexJobPartitions, tbl.getId(), part)) {
            return "an inverted index job of it is not done";
        }
        if (candidate.kept && RestoreReuseResult.KEPT_STATE_TOKEN.equals(candidate.reason)
                && !hasStateToken(part, candidate.backupPartition.stateToken)) {
            return "its state token " + PartitionStateToken.effective(part) + " is not the one of the backup, "
                    + candidate.backupPartition.stateToken;
        }
        if (candidate.atomic) {
            OlapTable stagingTbl = (OlapTable) db.getTableNullable(candidate.stagingTableId);
            if (stagingTbl == null) {
                return "the staging table is dropped";
            }
            String notBound = checkAtomicBinding(tbl, part, stagingTbl, atomicTabletBases);
            if (notBound != null) {
                return "it is not bound to the staging partition any more: " + notBound;
            }
        }
        return null;
    }

    /**
     * The partitions that keep their local data must still be at the version of the backup, which no write is
     * allowed to change while the table is in the RESTORE state. A different version means a write that should not
     * have happened, the job fails with the reason rather than commit data that is not the backup.
     *
     * <p>A partition kept by its state token must still have the token as well (stillHasKeptStateToken), as the token
     * is all that proves its data. A partition kept by the digest (KEPT_DIGEST_VERIFIED), or the base of an
     * incremental append (INCREMENTAL_VERIFIED), is not asked for its token, nor for the health of its replicas: what
     * proves it is the data of the replicas as the digests were computed, which an invalidation or a taint of the
     * token afterwards does not change. The taint stays with the partition (stampStateToken and
     * carryTaintToStagingPartitions), so that no name is given to it, and a replica that went wrong afterwards is
     * repaired from the others, which were proved as well, or fails to load the local source, which cancels the job.
     */
    @VisibleForTesting
    Status checkKeptPartitions() {
        if (reuseResult == null || (reuseResult.getKeptPartitions() == 0
                && reuseResult.getIncrementalPartitions() == 0)) {
            return Status.OK;
        }
        Database db = env.getInternalCatalog().getDbNullable(dbId);
        if (db == null) {
            return new Status(ErrCode.NOT_FOUND, "database " + dbId + " does not exist");
        }
        List<RestoreReuseResult.Decision> toCheck = Lists.newArrayList(reuseResult.getKeptDecisions());
        toCheck.addAll(reuseResult.getIncrementalDecisions());
        for (RestoreReuseResult.Decision decision : toCheck) {
            Table tbl = db.getTableNullable(decision.tableId);
            if (!(tbl instanceof OlapTable) || !tbl.writeLockIfExist()) {
                return new Status(ErrCode.NOT_FOUND, "table " + decision.tableName + " of the kept partition "
                        + decision.partitionName + " has been dropped");
            }
            try {
                Partition part = ((OlapTable) tbl).getPartition(decision.partitionId);
                if (part == null) {
                    return new Status(ErrCode.NOT_FOUND, "the kept partition " + decision.tableName + "."
                            + decision.partitionName + " has been dropped");
                }
                if (part.getVisibleVersion() != decision.version) {
                    return new Status(ErrCode.COMMON_ERROR, "the visible version of the partition "
                            + decision.tableName + "." + decision.partitionName + " that "
                            + (decision.incremental ? "is restored by appending the increment" : "keeps its local data")
                            + " changed from " + decision.version + " to " + part.getVisibleVersion()
                            + " during the restore, the local data is not what was verified any more");
                }
                if (!stillHasKeptStateToken(db, decision, part)) {
                    return new Status(ErrCode.COMMON_ERROR, "the state token of the partition "
                            + decision.tableName + "." + decision.partitionName + " that keeps its local data by it"
                            + " changed during the restore (" + PartitionStateToken.effective(part) + ", a change"
                            + " that keeps the version), the local data is not what was verified any more");
                }
            } finally {
                tbl.writeUnlock();
            }
        }
        return Status.OK;
    }

    /**
     * Whether a partition kept by its state token (KEPT_STATE_TOKEN) still has the token of the backup partition, as
     * when it was judged: a change that keeps the version (a schema change or rollup job that finished, an admin
     * operation on a replica) invalidates or taints the token, which the check of the version does not see. True for
     * a decision of another reason. The caller holds the write lock of the table, and the backup table of the
     * decision is found as the candidate was, by the name the restore gives it.
     */
    private boolean stillHasKeptStateToken(Database db, RestoreReuseResult.Decision decision, Partition part) {
        if (!RestoreReuseResult.KEPT_STATE_TOKEN.equals(decision.reason)) {
            return true;
        }
        String backupToken = null;
        for (Map.Entry<String, BackupOlapTableInfo> tblEntry : jobInfo.backupOlapTableObjects.entrySet()) {
            Table tbl = db.getTableNullable(jobInfo.getAliasByOriginNameIfSet(tblEntry.getKey()));
            if (tbl != null && tbl.getId() == decision.tableId) {
                backupToken = tblEntry.getValue().getPartInfo(decision.partitionName).stateToken;
                break;
            }
        }
        return hasStateToken(part, backupToken);
    }

    // The partition has the state token of the backup partition, which is not absent, and the token is in effect.
    private static boolean hasStateToken(Partition part, String backupToken) {
        String localToken = PartitionStateToken.effective(part);
        return localToken != null && localToken.equals(backupToken);
    }

    // The restore source of a table in the backup meta and the restore lineage of its partitions, as the backup
    // meta carried them.
    static class BackupStamps {
        RestoreSource tableSource;
        OlapTable table;
        final Map<String, RestoreLineage> partitionLineage = Maps.newHashMap();
    }

    /**
     * Read the restore source and the restore lineage that the backup meta carries, before they are cleared. They
     * describe the source cluster's own upstream, so they are only used by the reverse L0 checks, and are never
     * written to the local metadata.
     */
    @VisibleForTesting
    void captureBackupStamps() {
        backupStamps = Maps.newHashMap();
        if (backupMeta == null) {
            return;
        }
        for (String tableName : jobInfo.backupOlapTableObjects.keySet()) {
            Table remoteTbl = backupMeta.getTable(tableName);
            if (!(remoteTbl instanceof OlapTable)) {
                continue;
            }
            OlapTable remoteOlap = (OlapTable) remoteTbl;
            BackupStamps stamps = new BackupStamps();
            stamps.tableSource = remoteOlap.getRestoreSource();
            stamps.table = remoteOlap;
            for (Partition remotePart : remoteOlap.getAllPartitions()) {
                if (remotePart.getRestoreLineage() != null) {
                    stamps.partitionLineage.put(remotePart.getName(), remotePart.getRestoreLineage());
                }
            }
            backupStamps.put(tableName, stamps);
        }
    }

    private RestoreReuseJudge.Input buildReuseInput(String backupTableName, BackupOlapTableInfo tblInfo,
            String partitionName, BackupPartitionInfo partInfo, OlapTable localTbl, Partition localPart,
            CheckLevel level) {
        RestoreReuseJudge.Input in = new RestoreReuseJudge.Input();
        in.atomicRestore = isAtomicRestore;
        in.allowLoad = allowLoad;
        in.cloudMode = Config.isCloudMode();
        in.digestIncapableNode = reuseDigestIncapableNode;
        in.minPartitionBytes = Config.restore_reuse_min_partition_bytes;
        in.incrementalEnabled = Config.enable_restore_incremental_append && Config.enable_restore_partition_reuse;
        in.level = level;
        in.jobInfo = jobInfo;
        in.backupTable = tblInfo;
        in.backupPartition = partInfo;
        in.srcCommitSeq = getSrcCommitSeq(jobInfo, tblInfo.id);
        in.localDbId = dbId;
        in.localClusterId = getLocalClusterId();
        in.localTable = localTbl;
        in.localPartition = localPart;
        if (isAtomicRestore) {
            in.replicaBackendReject = findReplicaBackendReject(localPart, requiredBackendCapabilityForAtomicKeep());
        }
        in.localStateToken = PartitionStateToken.effective(localPart);
        in.backupStateToken = partInfo.stateToken;
        BackupStamps stamps = backupStamps.get(backupTableName);
        if (stamps != null) {
            in.backupTableSource = stamps.tableSource;
            in.backupOlapTable = stamps.table;
            in.backupLineage = stamps.partitionLineage.get(partitionName);
        }
        return in;
    }

    // The cluster id of this cluster, UNKNOWN_CLUSTER_ID if it can not be told.
    private static long getLocalClusterId() {
        try {
            return Env.getCurrentEnv().getClusterId();
        } catch (Exception e) {
            return RestoreLineage.UNKNOWN_CLUSTER_ID;
        }
    }

    // A candidate partition of partition level reuse, not persisted.
    @VisibleForTesting
    static class ReuseCandidate {
        long tableId;
        long partitionId;
        String tableName;
        String partitionName;
        // the version of the backup
        long version;
        long bytes;
        long bytesAllReplicas;
        String l0Path;
        // The effective check level (may be raised later), and the one the job requested.
        CheckLevel level;
        CheckLevel requestedLevel;
        // The cluster id of the source was compared on both sides and equal, see RestoreReuseJudge#clusterProven.
        boolean clusterProven = false;
        BackupPartitionInfo backupPartition;
        // The local partition is behind the backup: if the digest tasks pass, it is restored by appending the rowsets
        // of the versions after digestVersion (the local version) up to version (the backup).
        boolean incrementalCandidate = false;
        long digestVersion;
        long backupTableId;
        // atomic restore: the staging table and partition the data goes to
        boolean atomic = false;
        long stagingTableId;
        long stagingPartitionId;
        // the outcome: restored incrementally
        boolean incremental = false;
        // in the sample of the check level sample
        boolean sampled = false;
        // the local partition has the state token of the backup partition (whether or not it was kept by it)
        boolean tokenEqual = false;
        boolean decided = false;
        boolean kept = false;
        String reason;
        // the digest tasks of the partition, null before they are sent
        List<ReuseTabletCheck> tablets;

        void decide(boolean kept, String reason) {
            this.decided = true;
            this.kept = kept;
            this.reason = reason;
            this.incremental = false;
        }

        void decideIncremental() {
            this.decided = true;
            this.kept = false;
            this.incremental = true;
            this.reason = RestoreReuseResult.INCREMENTAL_VERIFIED;
        }

        RestoreReuseResult.Decision toDecision() {
            RestoreReuseResult.Decision decision = new RestoreReuseResult.Decision();
            decision.tableId = tableId;
            decision.partitionId = partitionId;
            decision.tableName = tableName;
            decision.partitionName = partitionName;
            // an incremental partition: the local version, and the backup in targetVersion
            decision.version = incremental ? digestVersion : version;
            decision.targetVersion = incremental ? version : 0;
            decision.bytes = bytes;
            decision.bytesAllReplicas = bytesAllReplicas;
            decision.l0Path = l0Path;
            decision.level = level.lower();
            decision.requestedLevel = (requestedLevel == null ? level : requestedLevel).lower();
            decision.kept = kept;
            decision.incremental = incremental;
            decision.reason = reason;
            decision.atomic = atomic;
            decision.stagingTableId = stagingTableId;
            decision.stagingPartitionId = stagingPartitionId;
            decision.tokenEqual = tokenEqual;
            return decision;
        }
    }

    // The digest of a tablet in the backup, and the signatures of the digest tasks of its local replicas.
    static class ReuseTabletCheck {
        final LogicalDigestInfo expected;
        final List<Long> signatures = Lists.newArrayList();

        ReuseTabletCheck(LogicalDigestInfo expected) {
            this.expected = expected;
        }
    }

    // The check level the estimate is computed with: the level of the job, as for the actual judgement. If the
    // feature is off or disabled for the job, the estimate follows the default level, as if it were enabled.
    // Note: DISABLE is taken as OFF, which levelOfTable raises to FULL unless
    // restore_reuse_allow_unverified_keep, so the estimate counts the L0 paths that need a digest too (reverse, table
    // level), as the actual judgement with the default level does. Before the narrowing the default was SAMPLE, which
    // allowed them as well, but DISABLE as OFF counted the forward path only.
    private CheckLevel estimateLevel(OlapTable localTbl) {
        CheckLevel level = CheckLevel.parse(properties.get(PROP_REUSE_CHECK_LEVEL),
                Config.restore_reuse_default_check_level);
        if (level == CheckLevel.DISABLE) {
            level = CheckLevel.OFF;
        }
        return RestoreReuseJudge.levelOfTable(level, localTbl.getKeysType());
    }

    /**
     * Judge each partition to restore by the lineage check (L0), and count the partitions and bytes that
     * could be kept locally instead of downloading. It only records the result, and never fails the job.
     */
    @VisibleForTesting
    void computeReuseShadowStats(Database db) {
        if (Config.isCloudMode()) {
            // Storage is shared in cloud mode, there is nothing to download or reuse locally. Besides,
            // CloudPartition.getVisibleVersion() may call the meta service, which must not be done for every
            // partition while holding the table lock.
            reuseShadowStats = null;
            return;
        }
        try {
            RestoreReuseShadowStats stats = new RestoreReuseShadowStats();
            // only the reason is recorded, the estimate is of the data, not of the nodes. It is of the reuse proved by
            // the digest, so it is the capability of that.
            boolean mixedVersions = findNodeWithoutReuseCapability(RESTORE_REUSE_CAPABILITY_DIGEST, false) != null;
            boolean tooManyTablets = tabletNumOverReuseLimit() > 0;
            for (Map.Entry<String, BackupOlapTableInfo> tblEntry : jobInfo.backupOlapTableObjects.entrySet()) {
                BackupOlapTableInfo tblInfo = tblEntry.getValue();
                Table localTbl = db.getTableNullable(jobInfo.getAliasByOriginNameIfSet(tblEntry.getKey()));
                if (localTbl == null || localTbl.getType() != TableType.OLAP) {
                    for (int i = 0; i < tblInfo.partitions.size(); i++) {
                        stats.add(RestoreReuseShadowStats.L0Verdict.NO_LOCAL_PARTITION,
                                RestoreReuseShadowStats.Unsupported.NONE, 0);
                    }
                    continue;
                }
                OlapTable localOlapTbl = (OlapTable) localTbl;
                localOlapTbl.readLock();
                try {
                    for (Map.Entry<String, BackupPartitionInfo> partEntry : tblInfo.partitions.entrySet()) {
                        BackupPartitionInfo partInfo = partEntry.getValue();
                        Partition localPart = localOlapTbl.getPartition(partEntry.getKey(), false);
                        RestoreReuseShadowStats.L0Verdict verdict;
                        String l0Path = RestoreReuseJudge.L0_FORWARD;
                        RestoreReuseJudge.Input verdictInput = null;
                        if (localPart == null) {
                            verdict = RestoreReuseShadowStats.L0Verdict.NO_LOCAL_PARTITION;
                        } else {
                            // The estimate follows the L0 checks of the check level of the job, the reverse and
                            // table level checks count only where a digest would be computed.
                            RestoreReuseJudge.Input in = buildReuseInput(tblEntry.getKey(), tblInfo,
                                    partEntry.getKey(), partInfo, localOlapTbl, localPart, estimateLevel(localOlapTbl));
                            RestoreReuseShadowStats.L0Verdict[] first = new RestoreReuseShadowStats.L0Verdict[1];
                            String path = RestoreReuseJudge.passedL0(in, first);
                            verdict = path != null ? RestoreReuseShadowStats.L0Verdict.REUSABLE : first[0];
                            l0Path = path;
                            verdictInput = in;
                        }
                        RestoreReuseShadowStats.Unsupported unsupported = RestoreReuseShadowStats.Unsupported.NONE;
                        long bytes = 0;
                        if (verdict == RestoreReuseShadowStats.L0Verdict.REUSABLE) {
                            unsupported = RestoreReuseShadowStats.checkUnsupported(isAtomicRestore, localOlapTbl,
                                    localPart);
                            bytes = RestoreReuseShadowStats.getSingleReplicaLocalDataSize(localPart);
                            if (unsupported == RestoreReuseShadowStats.Unsupported.NONE && verdictInput != null
                                    && RestoreReuseJudge.hasMowDigestV1(verdictInput)) {
                                unsupported = RestoreReuseShadowStats.Unsupported.HIDDEN_STATE_MOW_DIGEST_V1;
                            }
                            if (mixedVersions && unsupported == RestoreReuseShadowStats.Unsupported.NONE) {
                                unsupported = RestoreReuseShadowStats.Unsupported.MIXED_VERSIONS;
                            }
                            if (tooManyTablets && unsupported == RestoreReuseShadowStats.Unsupported.NONE) {
                                unsupported = RestoreReuseShadowStats.Unsupported.TOO_MANY_TABLETS;
                            }
                        }
                        stats.add(verdict, unsupported, bytes, l0Path);
                    }
                } finally {
                    localOlapTbl.readUnlock();
                }
            }
            reuseShadowStats = stats;
            LOG.info("restore reuse shadow stats: {}, job: {}", stats, jobId);
        } catch (Exception e) {
            reuseShadowStats = null;
            LOG.warn("failed to compute restore reuse shadow stats, ignore it. job: {}", jobId, e);
        }
    }

    /**
     * Clear the restore lineage of the existing partitions that this job overwrites in place (non-atomic
     * restore, see restoredVersionInfo). Partitions and tables created by this job are dropped if the job is
     * cancelled, and atomic restore does not touch the origin table before it is replaced, so they are not
     * cleared here.
     */
    @VisibleForTesting
    void invalidateRestoreLineageOfOverwrittenPartitions(Database db) {
        invalidateRestoreLineageOfOverwrittenPartitions(db, Collections.emptySet());
    }

    /**
     * @param skipped the (table id, partition id) of the partitions whose lineage is kept, because they are
     *         candidates of partition level reuse that are not decided yet
     */
    @VisibleForTesting
    void invalidateRestoreLineageOfOverwrittenPartitions(Database db, Set<Pair<Long, Long>> skipped) {
        for (long tblId : restoredVersionInfo.rowKeySet()) {
            Table tbl = db.getTableNullable(tblId);
            if (!(tbl instanceof OlapTable)) {
                continue;
            }
            OlapTable olapTbl = (OlapTable) tbl;
            if (!olapTbl.writeLockIfExist()) {
                continue;
            }
            try {
                for (long partId : restoredVersionInfo.row(tblId).keySet()) {
                    if (skipped.contains(Pair.of(tblId, partId))) {
                        continue;
                    }
                    Partition part = olapTbl.getPartition(partId);
                    if (part != null) {
                        part.setRestoreLineage(null);
                        // the data of the partition is being replaced: it has no state until the job stamps it.
                        // A taint is kept until the download is logged, see clearTaintOfDownloadedPartitions.
                        PartitionStateToken.invalidate(part);
                    }
                }
            } finally {
                olapTbl.writeUnlock();
            }
        }
    }

    @VisibleForTesting
    void clearRestoreLineageInBackupMeta() {
        for (String tableName : jobInfo.backupOlapTableObjects.keySet()) {
            Table remoteTbl = backupMeta.getTable(tableName);
            if (!(remoteTbl instanceof OlapTable)) {
                continue;
            }
            ((OlapTable) remoteTbl).setRestoreSource(null);
            for (Partition remotePart : ((OlapTable) remoteTbl).getAllPartitions()) {
                remotePart.setRestoreLineage(null);
                remotePart.setStateToken(null);
                // the backup is a copy of the source table, whose partitions may have been reset
                remotePart.setVersionResetCommitSeq(null);
                remotePart.setRestoreEpoch(null);
            }
        }
    }

    /**
     * A table that this job restored, by id: the table, and its partitions by the name that the partition has in the
     * backup. See RestoreJob#restoredOlapTables.
     */
    static class RestoredOlapTable {
        @SerializedName("id")
        private long tableId;
        @SerializedName("p")
        private Map<String, Long> partitionIds = Maps.newHashMap();

        RestoredOlapTable() {
        }

        RestoredOlapTable(long tableId) {
            this.tableId = tableId;
        }

        long getTableId() {
            return tableId;
        }

        Map<String, Long> getPartitionIds() {
            return partitionIds;
        }
    }

    /**
     * Whether the tables and the partitions that were fixed by id when the job was prepared
     * (see RestoreJob#restoredOlapTables) are all still there: found by id, not by name. A table that was force dropped
     * and replaced by another table of the name since the last check of the job (checkIfNeedCancel) has another id,
     * and is neither restored over nor stamped: the job is cancelled, as it is when it finds a restored object dropped
     * at any other time. Called by the master where it commits the job, the replay has the decision of the master in
     * the state of the job it replays.
     *
     * <p>A job that was prepared by a frontend which did not fix them has no record: nothing is checked, and its
     * objects are found by name as that frontend did.
     */
    @VisibleForTesting
    Status checkRestoredOlapTables(Database db) {
        if (restoredOlapTables == null) {
            return Status.OK;
        }
        for (Map.Entry<String, RestoredOlapTable> tblEntry : restoredOlapTables.entrySet()) {
            RestoredOlapTable restored = tblEntry.getValue();
            OlapTable olapTbl = asOlapTable(db.getTableNullable(restored.getTableId()));
            if (olapTbl == null) {
                return new Status(ErrCode.NOT_FOUND, "table " + tblEntry.getKey() + " (id " + restored.getTableId()
                        + ") has been dropped or replaced by another table");
            }
            olapTbl.readLock();
            try {
                for (Map.Entry<String, Long> partEntry : restored.getPartitionIds().entrySet()) {
                    if (olapTbl.getPartition(partEntry.getValue()) == null) {
                        return new Status(ErrCode.NOT_FOUND, "partition " + partEntry.getKey() + " (id "
                                + partEntry.getValue() + ") of table " + tblEntry.getKey()
                                + " has been dropped or replaced");
                    }
                }
            } finally {
                olapTbl.readUnlock();
            }
        }
        return Status.OK;
    }

    // Normalized table name key for matching restored tables/views under lower_case_table_names = 1 or 2.
    private static String tableNameMatchKey(String tableName) {
        return (Env.isStoredTableNamesLowerCase() || Env.isTableNamesCaseInsensitive())
                ? tableName.toLowerCase() : tableName;
    }

    // The OLAP table that the table of the backup is restored as, by name, null if there is none.
    private OlapTable findOlapTableByName(Database db, String backupTableName) {
        return asOlapTable(db.getTableNullable(jobInfo.getAliasByOriginNameIfSet(backupTableName)));
    }

    // The table that this job restored for the table of the backup, null if it is not there (any more) or not an
    // OLAP table. By the id that was fixed when the job was prepared, or by name in a job that has no record.
    private OlapTable findRestoredOlapTable(Database db, String backupTableName) {
        if (restoredOlapTables == null) {
            return findOlapTableByName(db, backupTableName);
        }
        RestoredOlapTable restored = restoredOlapTables.get(backupTableName);
        return restored == null ? null : asOlapTable(db.getTableNullable(restored.getTableId()));
    }

    private static OlapTable asOlapTable(Table tbl) {
        return tbl == null || tbl.getType() != TableType.OLAP ? null : (OlapTable) tbl;
    }

    // Reverse index from the fixed table id to its name in the backup, null if this job has no record.
    private Map<Long, String> buildBackupTableNameByRestoredTableId() {
        if (restoredOlapTables == null) {
            return null;
        }
        Map<Long, String> byId = Maps.newHashMapWithExpectedSize(restoredOlapTables.size());
        for (String backupTableName : jobInfo.backupOlapTableObjects.keySet()) {
            RestoredOlapTable restored = restoredOlapTables.get(backupTableName);
            if (restored != null) {
                byId.put(restored.getTableId(), backupTableName);
            }
        }
        return byId;
    }

    // Reverse index from a fixed restored partition id to its fixed table id, null if this job has no record.
    private Map<Long, Long> buildTableIdByRestoredPartitionId() {
        if (restoredOlapTables == null) {
            return null;
        }
        Map<Long, Long> byPartId = Maps.newHashMap();
        for (RestoredOlapTable restored : restoredOlapTables.values()) {
            for (Long partId : restored.getPartitionIds().values()) {
                byPartId.put(partId, restored.getTableId());
            }
        }
        return byPartId;
    }

    // The partition that this job restored for the partition of the backup, in the table that
    // findRestoredOlapTable found, null if it is not there (any more). The caller holds the lock of the table.
    private Partition findRestoredPartition(OlapTable olapTbl, String backupTableName, String backupPartitionName) {
        if (restoredOlapTables == null) {
            return olapTbl.getPartition(backupPartitionName, false);
        }
        Long partitionId = restoredOlapTables.get(backupTableName).getPartitionIds().get(backupPartitionName);
        return partitionId == null ? null : olapTbl.getPartition(partitionId);
    }

    /**
     * Write the restore lineage of all partitions restored by this job, both the existing partitions that
     * are overwritten and the newly created partitions and tables. The lineage is always rebuilt from the
     * job info of this job, and never inherited from the backup meta. Called on both master and replay.
     *
     * <p>It is written to the tables and partitions that this job restored, found by the ids that the master fixed
     * where it prepared the job (restoredOlapTables), not by name: the tables are released by now, and a
     * table that is not the one restored, which a DDL has put under the name meanwhile, must neither get the lineage
     * nor adopt the state token of the backup, on the master and on a follower alike. A job prepared by a frontend
     * which did not fix them is stamped by name, as that frontend did.
     */
    @VisibleForTesting
    void stampRestoreLineage(Database db, long restoreTime) {
        for (Map.Entry<String, BackupOlapTableInfo> tblEntry : jobInfo.backupOlapTableObjects.entrySet()) {
            OlapTable olapTbl = findRestoredOlapTable(db, tblEntry.getKey());
            if (olapTbl == null) {
                continue;
            }
            if (!olapTbl.writeLockIfExist()) {
                continue;
            }
            try {
                BackupOlapTableInfo tblInfo = tblEntry.getValue();
                olapTbl.setRestoreSource(new RestoreSource(jobInfo.dbId, tblInfo.id,
                        jobInfo.getSrcClusterIdOrUnknown()));
                for (Map.Entry<String, BackupPartitionInfo> partEntry : tblInfo.partitions.entrySet()) {
                    if (skipAliasedUnpartitionedLineage && !olapTbl.isPartitionedTable()
                            && olapTbl.getPartition(partEntry.getKey(), false) == null) {
                        continue;
                    }
                    Partition part = findRestoredPartition(olapTbl, tblEntry.getKey(), partEntry.getKey());
                    if (part == null) {
                        continue;
                    }
                    part.setRestoreLineage(buildRestoreLineage(jobInfo, tblInfo, partEntry.getValue(), restoreTime));
                    stampStateToken(olapTbl, part, partEntry.getValue());
                }
            } finally {
                olapTbl.writeUnlock();
            }
        }
    }

    /**
     * The state token of a partition this job restored, see PartitionStateToken. Called on the master and on replay
     * with the write lock of the table; everything it reads is persisted with the job or replayed before it.
     * <ul>
     * <li>If the master did not track the tokens (restore_state_token_track) when it committed the job, no name
     * is given: the partitions are invalidated. A cluster that does not track the tokens gives no names.</li>
     * <li>A tainted partition stays tainted. The taint of a partition that is downloaded as a whole was cleared when
     * the download was logged (clearTaintOfDownloadedPartitions), so a taint here came later, or is the one of a
     * partition that keeps its local data (kept, or the base of an incremental append), whose replicas the restore
     * did not replace. Taint wins in any order of the taint and of this, so the master, which may run this before
     * the operation that taints and log it after, and a follower, which replays the operation first, agree.</li>
     * <li>A partition kept without a digest (an unverified keep, restore_reuse_allow_unverified_keep) is not proved
     * to be the backup partition: invalidated, no name.</li>
     * <li>A partition that is not at the version of the backup, which is the version the job set (a load made
     * visible in between): invalidated, the name of the backup would be bound to other data.</li>
     * <li>Otherwise it is the backup partition and adopts its token, bound to the version this frontend has for it.
     * A backup partition without a token leaves none, and the partition is EMPTY only if it was restored at the
     * initial version, as the empty partition of the backup.</li>
     * </ul>
     */
    private void stampStateToken(OlapTable olapTbl, Partition part, BackupPartitionInfo partInfo) {
        if (PartitionStateToken.isTaintedOrHasPendingIndexJob(part)) {
            LOG.info("restore: partition {} is tainted or has a pending inverted index job ({}), keeps it, job: {}",
                    part.getId(), part.getStateToken(), jobId);
            return;
        }
        if (!stampStateTokens) {
            // the master did not track the tokens when it committed the job: no name
            PartitionStateToken.invalidate(part);
            return;
        }
        if (!restoresData()) {
            // a restore of the metadata only creates empty replicas at the version of the backup: the token of the
            // source would name data the partition does not have
            PartitionStateToken.invalidate(part);
            return;
        }
        RestoreReuseResult.Decision kept = reuseResult == null ? null
                : reuseResult.getKept(olapTbl.getId(), part.getId());
        if (kept != null && kept.isUnverifiedKeep()) {
            PartitionStateToken.invalidate(part);
            return;
        }
        if (part.getVisibleVersion() != partInfo.version) {
            LOG.info("restore: partition {} is at version {}, not at the version {} of the backup, no state token, "
                    + "job: {}", part.getId(), part.getVisibleVersion(), partInfo.version, jobId);
            PartitionStateToken.invalidate(part);
            return;
        }
        String token = partInfo.stateToken;
        part.setStateToken(token == null ? null : new PartitionStateToken(token, part.getVisibleVersion(),
                part.getVisibleVersionTime()));
    }

    // whether the backup has the data of the tablets, not only the metadata (BackupContent.METADATA_ONLY)
    private boolean restoresData() {
        return jobInfo.content == null || jobInfo.content == BackupContent.ALL;
    }

    /**
     * Non-atomic restore: the partitions in restoredVersionInfo that are downloaded as a whole (not an incremental
     * append, whose base is the local data) get all their replicas from the backup, so their taint is cleared
     * (invalid until stampStateToken), and so are the inverted index jobs that are pending in their state token (what
     * is left of a job that a restart of the frontend lost, see PartitionStateToken, which is why no partition with a
     * pending job is kept or appended to, see RestoreReuseJudge#checkIndexChangeJob). Done on the master where the
     * DOWNLOAD state is logged, and on the replay of that log. If the job is cancelled from then on, the partitions
     * are tainted again (taintOverwrittenPartitions), as their tablets may be in part moved.
     *
     * <p>An operation that taints holds the write lock of the table and logs under it. Where the master logs the
     * DOWNLOAD journal (logDownloadJournalIfUnchanged), it write locks the tables of getTablesToClearTaint() together
     * with the other tables it locks there, in the order of the table ids and after the db read lock. Under these
     * locks it clears the taints and records the partitions in taintClearedPartitionIds right before the journal is
     * logged, and it holds them until the journal has been written, so an operation that taints such a partition is
     * ordered before or after the clear the same way on every frontend. The journal is then the job itself, which
     * is serialized after the clear and so carries taintClearedPartitionIds: a job with a taint to clear does not
     * serialize its journal itself (logDownloadJournal). The replay clears the recorded partitions only
     * (replayClearTaintOfDownloadedPartitions): a partition not tainted when the master looked is cleared on no
     * frontend, also if an operation taints it before the log is written. So a job without a taint to clear holds no
     * table write lock while it logs.
     */
    @VisibleForTesting
    void clearTaintOfDownloadedPartitions(List<Table> writeLockedTables) {
        Map<Long, Set<Long>> unfinishedIndexJobs = null;
        for (Table tbl : writeLockedTables) {
            Preconditions.checkState(tbl.isWriteLockHeldByCurrentThread(), tbl.getName());
            for (long partId : restoredVersionInfo.row(tbl.getId()).keySet()) {
                Partition part = ((OlapTable) tbl).getPartition(partId);
                if (part == null || !PartitionStateToken.isTaintedOrHasPendingIndexJob(part)
                        || isIncrementalPartition(tbl.getId(), partId)) {
                    continue;
                }
                if (unfinishedIndexJobs == null) {
                    unfinishedIndexJobs = env.getSchemaChangeHandler().getPartitionIdsOfUnfinishedIndexChangeJobs();
                }
                if (RestoreReuseJudge.hasUnfinishedIndexChangeJob(unfinishedIndexJobs, tbl.getId(), partId)) {
                    continue;
                }
                part.setStateToken(PartitionStateToken.invalid());
                taintClearedPartitionIds.add(partId);
            }
        }
        if (!taintClearedPartitionIds.isEmpty()) {
            LOG.info("restore job {} downloads the tainted partitions {}, their taint is cleared", jobId,
                    taintClearedPartitionIds);
        }
    }

    /**
     * Returns the tables that have a tainted partition to download, ordered by id, see
     * clearTaintOfDownloadedPartitions(). Empty if the job downloads no data.
     */
    private List<Table> getTablesToClearTaint(Database db) {
        List<Table> tables = Lists.newArrayList();
        if (!restoresData()) {
            // nothing is downloaded: the replicas are not made from the backup
            return tables;
        }
        List<Map<Long, Set<Long>>> unfinishedIndexJobs = Lists.newArrayListWithCapacity(1);
        for (long tblId : Sets.newTreeSet(restoredVersionInfo.rowKeySet())) {
            Table tbl = db.getTableNullable(tblId);
            if (tbl instanceof OlapTable && hasTaintedPartitionToDownload((OlapTable) tbl, unfinishedIndexJobs)) {
                tables.add(tbl);
            }
        }
        return tables;
    }

    // whether a partition of the table in restoredVersionInfo is tainted, or has an orphaned inverted index job
    // pending in its state token (no live unfinished job in SchemaChangeHandler), which a download clears
    // (clearTaintOfDownloadedPartitions), under the read lock of the table
    private boolean hasTaintedPartitionToDownload(OlapTable tbl, List<Map<Long, Set<Long>>> unfinishedIndexJobs) {
        if (!tbl.readLockIfExist()) {
            return false;
        }
        try {
            for (long partId : restoredVersionInfo.row(tbl.getId()).keySet()) {
                Partition part = tbl.getPartition(partId);
                if (part == null || !PartitionStateToken.isTaintedOrHasPendingIndexJob(part)
                        || isIncrementalPartition(tbl.getId(), partId)) {
                    continue;
                }
                if (unfinishedIndexJobs.isEmpty()) {
                    unfinishedIndexJobs.add(
                            env.getSchemaChangeHandler().getPartitionIdsOfUnfinishedIndexChangeJobs());
                }
                if (!RestoreReuseJudge.hasUnfinishedIndexChangeJob(unfinishedIndexJobs.get(0), tbl.getId(), partId)) {
                    return true;
                }
            }
            return false;
        } finally {
            tbl.readUnlock();
        }
    }

    /**
     * The replay of the DOWNLOAD state: clears the taint of the partitions the master cleared, see
     * clearTaintOfDownloadedPartitions. Each of them is tainted here too, as the log is replayed in order.
     */
    @VisibleForTesting
    void replayClearTaintOfDownloadedPartitions(Database db) {
        if (taintClearedPartitionIds.isEmpty()) {
            return;
        }
        for (long tblId : restoredVersionInfo.rowKeySet()) {
            if (Collections.disjoint(restoredVersionInfo.row(tblId).keySet(), taintClearedPartitionIds)) {
                continue;
            }
            Table tbl = db.getTableNullable(tblId);
            if (!(tbl instanceof OlapTable) || !tbl.writeLockIfExist()) {
                continue;
            }
            try {
                for (long partId : restoredVersionInfo.row(tblId).keySet()) {
                    Partition part = ((OlapTable) tbl).getPartition(partId);
                    if (part != null && taintClearedPartitionIds.contains(partId)) {
                        part.setStateToken(PartitionStateToken.invalid());
                    }
                }
            } finally {
                tbl.writeUnlock();
            }
        }
    }

    /**
     * Non-atomic restore cancelled after the DOWNLOAD state was logged: in COMMITTING a part of the tablets of a
     * partition may be moved to the backup data (or appended) and the others not, so the replicas of the partitions
     * the job overwrites do not agree: taint them (see PartitionStateToken). From DOWNLOAD on, the master and the
     * followers have the same restoredVersionInfo, and a follower has the job in DOWNLOAD or COMMIT (COMMITTING is
     * not logged), so both taint the same partitions. An atomic restore does not touch the table it replaces, and
     * its restoredVersionInfo is empty.
     */
    @VisibleForTesting
    void taintOverwrittenPartitions(Database db) {
        for (long tblId : restoredVersionInfo.rowKeySet()) {
            Table tbl = db.getTableNullable(tblId);
            if (!(tbl instanceof OlapTable) || !tbl.writeLockIfExist()) {
                continue;
            }
            try {
                for (long partId : restoredVersionInfo.row(tblId).keySet()) {
                    Partition part = ((OlapTable) tbl).getPartition(partId);
                    if (part != null) {
                        PartitionStateToken.taint(part);
                    }
                }
            } finally {
                tbl.writeUnlock();
            }
        }
        LOG.info("restore job {} is cancelled after the download began, taint the partitions it overwrites: {}",
                jobId, restoredVersionInfo.cellSet().size());
    }

    /**
     * Non-atomic restore cancelled in COMMIT or COMMITTING: some replicas of the overwritten non-incremental
     * partitions may have already finished DirMoveTask and recorded {@code restore_epoch = jobId} on BE while
     * others did not (COMMITTING is not logged, so followers observe COMMIT on replayCancel, and a failover
     * during COMMITTING also resumes in COMMIT). Advance BOTH {@code versionResetCommitSeq} and
     * {@code restoreEpoch = jobId} before returning the table to NORMAL so:
     * 1. Pre-restore UPSERT binlogs (commitSeq <= vrcs) are skipped by BinlogGcer and never sent with the new
     *    restoreEpoch to already-moved replicas.
     * 2. Post-cancel writes (commitSeq > vrcs) carry restoreEpoch = jobId, so already-moved replicas do not
     *    permanently skip subsequent normal GC (and unmoved replicas with lower epoch accept it too).
     * 3. In-flight GC_BINLOG tasks built before the cancel still carry the older epoch and are rejected by
     *    already-moved replicas.
     */
    @VisibleForTesting
    void advanceRestoreBoundaryOnCancel(Database db, boolean isReplay) {
        int updatedPartitions = 0;
        for (long tblId : restoredVersionInfo.rowKeySet()) {
            Table tbl = db.getTableNullable(tblId);
            if (!(tbl instanceof OlapTable) || !tbl.writeLockIfExist()) {
                continue;
            }
            try {
                OlapTable olapTbl = (OlapTable) tbl;
                long versionResetCommitSeq = isReplay ? env.getReplayedJournalId() : env.getLastKnownJournalId();
                for (long partId : restoredVersionInfo.row(tblId).keySet()) {
                    if (isIncrementalPartition(tblId, partId)) {
                        continue;
                    }
                    Partition part = olapTbl.getPartition(partId);
                    if (part == null) {
                        continue;
                    }
                    part.setVersionResetCommitSeq(versionResetCommitSeq);
                    part.setRestoreEpoch(jobId);
                    updatedPartitions++;
                }
            } finally {
                tbl.writeUnlock();
            }
        }
        if (updatedPartitions > 0) {
            LOG.info("restore job {} cancelled in state {}, advanced versionResetCommitSeq and restoreEpoch ({}) "
                    + "for {} overwritten partitions (isReplay={})",
                    jobId, state, jobId, updatedPartitions, isReplay);
        }
    }

    // A DOWNLOAD journal that logDownloadJournal() has skipped has not been logged: nothing has been downloaded, and
    // the followers have the job in an earlier state.
    private boolean isAfterDownloadLogged() {
        return (state == RestoreJobState.DOWNLOAD || state == RestoreJobState.DOWNLOADING
                || state == RestoreJobState.COMMIT || state == RestoreJobState.COMMITTING) && !isDownloadJournalSkipped;
    }

    private String getRestoreObjs() {
        Preconditions.checkState(jobInfo != null);
        return jobInfo.getInfo();
    }

    @Override
    public boolean isDone() {
        if (state == RestoreJobState.FINISHED || state == RestoreJobState.CANCELLED) {
            return true;
        }
        return false;
    }

    // cancel by user
    @Override
    public synchronized Status cancel() {
        if (isDone()) {
            return new Status(ErrCode.COMMON_ERROR,
                    "Job with label " + label + " can not be cancelled. state: " + state);
        }

        status = new Status(ErrCode.COMMON_ERROR, "user cancelled, current state: " + state.name());
        cancelInternal(false);
        return Status.OK;
    }

    private void cancelInternal(boolean isReplay) {
        // We need to clean the residual due to current state
        if (!isReplay) {
            // Stop the batch tasks first, so that no task is registered to AgentTaskQueue after it is cleaned up.
            for (AgentBoundedBatchTask batchTask : submittedBatchTasks) {
                batchTask.cancel();
            }
            submittedBatchTasks.clear();
            // The create replica tasks are not submitted yet if the job is cancelled before doCreateReplicas().
            batchTaskPerTable.clear();
            switch (state) {
                case CREATING:
                    // Remove the create replica tasks which have not finished from AgentTaskQueue. A create
                    // replica task is never resent, it stays in AgentTaskQueue forever if it is registered but
                    // never reported, e.g. its RPC failed. CloudRestoreJob creates tablets via meta service
                    // and has no create replica task.
                    if (createReplicaTasksLatch != null) {
                        for (Map.Entry<Long, Long> mark : createReplicaTasksLatch.getLeftMarks()) {
                            AgentTaskQueue.removeTask(mark.getKey(), TTaskType.CREATE, mark.getValue());
                        }
                    }
                    break;
                case VERIFYING:
                    // remove all digest tasks in AgentTaskQueue. Nothing local was changed, nothing else to undo.
                    for (Long signature : unfinishedSignatureToId.keySet()) {
                        AgentTaskQueue.removeTaskOfType(TTaskType.RESTORE_DIGEST, signature);
                    }
                    break;
                case SNAPSHOTING:
                    // remove all snapshot tasks in AgentTaskQueue
                    for (Long taskId : unfinishedSignatureToId.keySet()) {
                        AgentTaskQueue.removeTaskOfType(TTaskType.MAKE_SNAPSHOT, taskId);
                    }
                    break;
                case DOWNLOADING:
                    // remove all down tasks in AgentTaskQueue
                    for (Long taskId : unfinishedSignatureToId.keySet()) {
                        AgentTaskQueue.removeTaskOfType(TTaskType.DOWNLOAD, taskId);
                    }
                    break;
                case COMMITTING:
                    // remove all dir move tasks in AgentTaskQueue
                    for (Long taskId : unfinishedSignatureToId.keySet()) {
                        AgentTaskQueue.removeTaskOfType(TTaskType.MOVE, taskId);
                    }
                    if (reuseResult != null && reuseResult.getIncrementalPartitions()
                            > reuseResult.getIncrementalAtomicPartitions()) {
                        // The append of a tablet is all or nothing, but the tablets of a partition are not. Say so,
                        // restoring again downloads the partition as a whole, since its replicas differ.
                        LOG.warn("restore job {} is cancelled while appending the increments, the tablets of the "
                                + "incremental partitions {} may be appended in part; restore again to repair them",
                                jobId, reuseResult.getIncrementalDecisions());
                        status = new Status(status.getErrCode(), status.getErrMsg()
                                + " (incremental partitions may be partially appended, restore again to repair)");
                    }
                    break;
                default:
                    break;
            }
        }

        if (isAfterDownloadLogged()) {
            Database db = env.getInternalCatalog().getDbNullable(dbId);
            if (db != null) {
                taintOverwrittenPartitions(db);
                if (!isAtomicRestore && (state == RestoreJobState.COMMIT || state == RestoreJobState.COMMITTING)) {
                    if (!isReplay) {
                        cancelledBeforeMove = beforeFirstMove;
                    }
                    if (!cancelledBeforeMove) {
                        advanceRestoreBoundaryOnCancel(db, isReplay);
                    }
                }
            }
        }

        if (!isReplay) {
            boolean isRestoredObjectsLogged = state.ordinal() >= RestoreJobState.DOWNLOAD.ordinal()
                    && !isDownloadJournalSkipped;
            boolean lockDbForCancel = isRestoredObjectsLogged
                    && (!restoredTbls.isEmpty() || !restoredPartitions.isEmpty());
            List<Table> savedRestoredTbls = Lists.newArrayList(restoredTbls);
            List<Pair<String, Partition>> savedRestoredPartitions = Lists.newArrayList(restoredPartitions);
            Database dbForCancel = lockDbForCancel ? env.getInternalCatalog().getDbNullable(dbId) : null;
            boolean dbWriteLocked = dbForCancel != null && dbForCancel.writeLockIfExist();
            com.google.common.collect.Table<Long, Long, SnapshotInfo> savedSnapshotInfos;
            try {
                // Partition ALTER only needs the table lock. Keep the table in RESTORE until CANCELLED
                // is durable so an old follower cannot drop a business partition reusing the restored name.
                boolean deferTableRelease = dbWriteLocked && !restoredPartitions.isEmpty();
                cleanMetaObjects(false, deferTableRelease);

                restoredPartitions.clear();
                restoredTbls.clear();
                restoredResources.clear();
                clearReuseWorkingState();

                // backupMeta is useless
                backupMeta = null;

                if (state == RestoreJobState.DOWNLOADING && manifestCheck == null) {
                    // keep the partial result of the manifest check for SHOW RESTORE
                    manifestCheck = computeManifestCheck();
                }
                releaseManifestCheckReplicas();
                if (state == RestoreJobState.DOWNLOADING) {
                    fixDownloadStats();
                }
                savedSnapshotInfos = snapshotInfos;
                snapshotInfos = HashBasedTable.create();
                fileMapping.clear();
                jobInfo.releaseSnapshotInfo();
                createReplicasTimeStamp = -1;

                RestoreJobState curState = state;
                finishedTime = System.currentTimeMillis();
                clearLocalSourceStagingPartitions();
                if (deferTableRelease) {
                    // Keep the fixed ids for rollback without persisting them in the cancellation journal.
                    RestoreJob cancelled = terminalJobForEditLog(RestoreJobState.CANCELLED);
                    cancelled.restoredOlapTables = null;
                    env.getEditLog().logRestoreJob(cancelled);
                    setTableStateToNormalAndUpdateProperties(dbForCancel, false, false);
                    restoredOlapTables = null;
                    state = RestoreJobState.CANCELLED;
                } else {
                    restoredOlapTables = null;
                    state = RestoreJobState.CANCELLED;
                    env.getEditLog().logRestoreJob(this);
                }
                loggedRestoredTableIds = Collections.emptySet();

                LOG.info("finished to cancel restore job. current state: {}. is replay: {}. {}",
                        curState.name(), isReplay, this);
            } finally {
                if (dbWriteLocked) {
                    dbForCancel.writeUnlock();
                }
            }

            // External metadata cleanup (e.g., cloud meta-service RPCs) runs outside db.writeLock().
            cleanExternalMetaObjects(savedRestoredTbls, savedRestoredPartitions);

            // Send release snapshot tasks after log restore job, so that the snapshot won't be released
            // before the cancelled restore job is persisted.
            releaseSnapshots(savedSnapshotInfos, false);
            return;
        }

        // replay
        cleanMetaObjects(true, false);
        cleanExternalMetaObjects(restoredTbls, restoredPartitions);
        clearLocalSourceStagingPartitions();
        loggedRestoredTableIds = Collections.emptySet();
        LOG.info("finished to cancel restore job. is replay: {}. {}", isReplay, this);
    }

    @VisibleForTesting
    void refreshLoggedRestoredTableIds() {
        if (state == RestoreJobState.FINISHED || state == RestoreJobState.CANCELLED
                || state.ordinal() < RestoreJobState.DOWNLOAD.ordinal() || isDownloadJournalSkipped) {
            loggedRestoredTableIds = Collections.emptySet();
            return;
        }
        Set<Long> ids = Sets.newHashSet();
        for (Table tbl : restoredTbls) {
            if (tbl.getType() == TableType.OLAP || tbl.getType() == TableType.VIEW) {
                ids.add(tbl.getId());
            }
        }
        if (!restoredPartitions.isEmpty() && restoredOlapTables != null) {
            Map<Long, Long> tableIdByPartId = buildTableIdByRestoredPartitionId();
            for (Pair<String, Partition> entry : restoredPartitions) {
                Long tblId = tableIdByPartId.get(entry.second.getId());
                Preconditions.checkState(tblId != null,
                        "restored partition %s (%s) missing from restoredOlapTables",
                        entry.second.getName(), entry.second.getId());
                ids.add(tblId);
            }
        }
        loggedRestoredTableIds = ids.isEmpty() ? Collections.emptySet() : Collections.unmodifiableSet(ids);
    }

    /**
     * Whether dropping this table must be rejected while the cluster still has older frontends without cancel-by-id
     * capability: an older follower replays CANCELLED by name, so allowing DROP FORCE + RENAME on a table owned by
     * an active DOWNLOAD/COMMIT restore job could make the older follower delete the replacement table. Lock-free.
     */
    public boolean isTableProtectedByMixedVersionCancel(long tableId) {
        return !isDone() && loggedRestoredTableIds.contains(tableId)
                && findFrontendWithoutCancelByIdCapability() != null;
    }

    // The first frontend (observers included, as they replay edit logs too) that may replay a CANCELLED restore
    // job by name instead of by id: one that did not report RESTORE_REUSE_CAPABILITY_CANCEL_BY_ID in its last
    // heartbeat, or is not alive (it may come back as an old version). Null if every other frontend supports it.
    @VisibleForTesting
    String findFrontendWithoutCancelByIdCapability() {
        SystemInfoService.HostInfo self = env.getSelfNode();
        for (Frontend fe : env.getFrontends(null /* all */)) {
            if (self != null && fe.getHost().equals(self.getHost()) && fe.getEditLogPort() == self.getPort()) {
                continue;
            }
            if (!fe.isAlive() || fe.getRestoreReuseCapability() < RESTORE_REUSE_CAPABILITY_CANCEL_BY_ID) {
                return "frontend " + fe.getHost() + ":" + fe.getEditLogPort() + " (alive " + fe.isAlive()
                        + ", capability " + fe.getRestoreReuseCapability() + ")";
            }
        }
        return null;
    }

    protected void cleanExternalMetaObjects(List<Table> savedRestoredTbls,
            List<Pair<String, Partition>> savedRestoredPartitions) {
        // Subclasses (e.g., CloudRestoreJob) override to perform external RPC cleanup outside db.writeLock().
    }

    private void cleanMetaObjects(boolean isReplay, boolean deferTableRelease) {

        // clean restored objs
        Database db = env.getInternalCatalog().getDbNullable(dbId);
        if (db != null) {
            if (!deferTableRelease) {
                setTableStateToNormalAndUpdateProperties(db, false, isReplay);
            }

            // The FEs that replay the journals register the restored objects with the DOWNLOAD journal. Once it has
            // been logged, a legacy job prepared without restoredOlapTables removes them as older FEs do when they
            // replay the cancel (by name, and only OLAP tables and views), so followers upgraded before the master
            // stay consistent with the older master. A job prepared by this build (restoredOlapTables != null), or
            // any job before DOWNLOAD is logged, always removes restored tables and partitions strictly by id so a
            // business replacement table or partition is never deleted. Mixed-version safety with older followers is
            // enforced by rejecting drops on logged restored tables while incapable frontends exist and holding
            // db.writeLock() across cleanup and logging CANCELLED.
            boolean isRestoredObjectsLogged = state.ordinal() >= RestoreJobState.DOWNLOAD.ordinal()
                    && !isDownloadJournalSkipped;
            boolean cleanByNameForLegacyJob = isRestoredObjectsLogged && restoredOlapTables == null;

            // remove restored tbls
            for (Table restoreTbl : restoredTbls) {
                boolean isOlapOrView = restoreTbl.getType() == TableType.OLAP || restoreTbl.getType() == TableType.VIEW;
                if (isAtomicRestore && isOlapOrView && !restoreTbl.getName().startsWith(ATOMIC_RESTORE_TABLE_PREFIX)) {
                    // In atomic restore, a table registered to db must have a name with the prefix,
                    // otherwise, it has not been registered and can be ignored here.
                    continue;
                }
                if (isRestoredObjectsLogged && !isOlapOrView) {
                    continue;
                }
                LOG.info("remove restored table when cancelled: {}", restoreTbl.getName());
                if (db.writeLockIfExist()) {
                    try {
                        restoreTbl.writeLock();
                        try {
                            if (restoreTbl.getType() == TableType.OLAP) {
                                for (Partition part : ((OlapTable) restoreTbl).getPartitions()) {
                                    for (MaterializedIndex idx : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
                                        for (Tablet tablet : idx.getTablets()) {
                                            Env.getCurrentInvertedIndex().deleteTablet(tablet.getId());
                                        }
                                    }
                                }
                            }
                            if (cleanByNameForLegacyJob) {
                                db.unregisterTable(restoreTbl.getName());
                            } else {
                                db.unregisterTable(restoreTbl.getId());
                            }
                        } finally {
                            restoreTbl.writeUnlock();
                        }
                    } finally {
                        db.writeUnlock();
                    }
                }

            }

            // remove restored partitions
            Map<Long, Long> tableIdByRestoredPartId = (!cleanByNameForLegacyJob && !restoredPartitions.isEmpty())
                    ? buildTableIdByRestoredPartitionId() : null;
            for (Pair<String, Partition> entry : restoredPartitions) {
                Table tbl;
                if (tableIdByRestoredPartId != null) {
                    Long fixedTblId = tableIdByRestoredPartId.get(entry.second.getId());
                    tbl = fixedTblId == null ? null : db.getTableNullable(fixedTblId);
                } else {
                    tbl = db.getTableNullable(entry.first);
                }
                if (tbl == null || tbl.getType() != TableType.OLAP) {
                    continue;
                }
                OlapTable restoreTbl = (OlapTable) tbl;
                if (!restoreTbl.writeLockIfExist()) {
                    continue;
                }
                LOG.info("remove restored partition in table {} when cancelled: {}",
                        restoreTbl.getName(), entry.second.getName());
                try {
                    if (cleanByNameForLegacyJob) {
                        restoreTbl.dropPartitionAndReserveTablet(entry.second.getName());
                    } else {
                        Partition currentPart = restoreTbl.getPartition(entry.second.getId());
                        if (currentPart != null) {
                            restoreTbl.dropPartitionAndReserveTablet(currentPart.getName());
                        }
                    }
                    for (MaterializedIndex index : entry.second.getMaterializedIndices(IndexExtState.ALL)) {
                        for (Tablet tablet : index.getTablets()) {
                            Env.getCurrentInvertedIndex().deleteTablet(tablet.getId());
                        }
                    }
                    if (Config.isNotCloudMode()) {
                        env.getInternalCatalog().erasePartitionDropBackendReplicas(Lists.newArrayList(entry.second));
                    }
                } finally {
                    restoreTbl.writeUnlock();
                }
            }

            // remove restored resource
            ResourceMgr resourceMgr = Env.getCurrentEnv().getResourceMgr();
            for (Resource resource : restoredResources) {
                LOG.info("remove restored resource when cancelled: {}", resource.getName());
                if (isRestoredObjectsLogged) {
                    resourceMgr.dropResource(resource);
                } else {
                    resourceMgr.dropResourceIfSame(resource);
                }
            }
        }
    }

    // A decision of an atomic restore to make a staging partition from the local data of the table being replaced
    // (kept, or the base of an incremental append).
    private static boolean isAtomicLocalDecision(RestoreReuseResult.Decision decision) {
        return decision.atomic && (decision.kept || decision.incremental);
    }

    // The decisions of the partitions of the origin table that keep its data (or its base), atomic restore.
    private List<RestoreReuseResult.Decision> getAtomicLocalDecisions(long originTableId) {
        List<RestoreReuseResult.Decision> result = Lists.newArrayList();
        if (reuseResult != null) {
            for (RestoreReuseResult.Decision decision : reuseResult.getDecisions()) {
                if (isAtomicLocalDecision(decision) && decision.tableId == originTableId) {
                    result.add(decision);
                }
            }
        }
        return result;
    }

    private boolean hasAtomicLocalDecision(long originTableId) {
        return !getAtomicLocalDecisions(originTableId).isEmpty();
    }

    // Whether a partition of any table of the restore is made from local data. Without one (the reuse is off, or
    // nothing was proved equal to the backup) the restore does what an atomic restore did before the reuse.
    private boolean hasAnyAtomicLocalDecision() {
        if (reuseResult != null) {
            for (RestoreReuseResult.Decision decision : reuseResult.getDecisions()) {
                if (isAtomicLocalDecision(decision)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Fail if a partition of the origin table that the staging table is made from has been written since it was proved
     * equal to the backup (its version changed, or a load is committed and not published yet). The caller holds the
     * write lock of the origin table.
     */
    @VisibleForTesting
    Status checkAtomicLocalVersions(OlapTable originTbl) {
        Database db = env.getInternalCatalog().getDbNullable(dbId);
        for (RestoreReuseResult.Decision decision : getAtomicLocalDecisions(originTbl.getId())) {
            Partition part = originTbl.getPartition(decision.partitionId);
            if (part == null) {
                return new Status(ErrCode.NOT_FOUND, "the partition " + decision.tableName + "."
                        + decision.partitionName + " that the restored data is made from has been dropped");
            }
            if (part.getVisibleVersion() != decision.version || part.getNextVersion() != decision.version + 1) {
                return new Status(ErrCode.COMMON_ERROR, "the visible version of the partition "
                        + decision.tableName + "." + decision.partitionName + " that the restored data is made from"
                        + " changed from " + decision.version + " to " + part.getVisibleVersion() + " (next version "
                        + part.getNextVersion() + ") during the restore, the local data is not what was verified any"
                        + " more. The table is not replaced, restore again");
            }
            if (!stillHasKeptStateToken(db, decision, part)) {
                return new Status(ErrCode.COMMON_ERROR, "the state token of the partition "
                        + decision.tableName + "." + decision.partitionName + " that the restored data is made from"
                        + " by it changed during the restore (" + PartitionStateToken.effective(part) + ", a change"
                        + " that keeps the version), the local data is not what was verified any more. The table is"
                        + " not replaced, restore again");
            }
        }
        return Status.OK;
    }

    /**
     * If a table keeps local data, lock all the origin tables that are replaced (db lock first, then the tables by
     * ascending id, the order of a query that reads several of them), and check the ones that have a local decision,
     * before any table is replaced: either all of them are at the version they were proved at, or none is touched. The
     * replace locks an origin table again (the lock is reentrant): if only the tables with a local decision were held,
     * the replace of another one with a lower id would wait for it while holding a higher one, against a query that
     * holds the lower one and waits for the higher. The caller holds the write lock of the database, and unlocks the
     * tables added to the locked list.
     */
    private Status lockAndCheckAtomicOriginTables(Database db, List<OlapTable> locked) {
        Map<Long, OlapTable> origins = Maps.newTreeMap();
        boolean anyLocalDecision = false;
        for (String tableName : jobInfo.backupOlapTableObjects.keySet()) {
            String originName = jobInfo.getAliasByOriginNameIfSet(tableName);
            if (Env.isStoredTableNamesLowerCase()) {
                originName = originName.toLowerCase();
            }
            Table originTbl = db.getTableNullable(originName);
            if (originTbl instanceof OlapTable) {
                origins.put(originTbl.getId(), (OlapTable) originTbl);
                anyLocalDecision |= hasAtomicLocalDecision(originTbl.getId());
            }
        }
        if (!anyLocalDecision) {
            // the decisions are of tables that are not the ones being replaced any more: nothing to check, no table
            // is locked here
            return Status.OK;
        }
        for (OlapTable originTbl : origins.values()) {
            originTbl.writeLock();
            locked.add(originTbl);
        }
        for (OlapTable originTbl : origins.values()) {
            if (!hasAtomicLocalDecision(originTbl.getId())) {
                continue;
            }
            Status st = checkAtomicLocalVersions(originTbl);
            if (!st.ok()) {
                return st;
            }
        }
        return Status.OK;
    }

    /**
     * Atomic restore: replaces the tables (and the views) being restored over by their staging ones.
     *
     * <p>No partition makes its staging partition from local data (the default: the reuse is off, or nothing was proved
     * equal to the backup): the tables are replaced one by one, each under the write lock of the database that is
     * taken for it alone, as before the reuse. A statement that needs the lock of the database waits for one table at
     * a time, not for all of them.
     *
     * <p>Some partition does: the write lock of the database is held until the last table is replaced, and so are the
     * write locks of the tables being replaced (lockAndCheckAtomicOriginTables), so that no write is in between the
     * check that the local data is still what was proved and the replace. A replay does not check, so it holds only the
     * write lock of the database to the last table, not the locks of the tables being replaced: the decisions are in
     * the journal of the job, so the master and the replay of a job choose the same way.
     *
     * <p>The locks are taken in the order the FE takes them everywhere: the database first, then its tables, the
     * tables of one holder by ascending id (see MetaLockUtils). Neither way conflicts with another holder:
     * <ul>
     * <li>no local data: the database lock, then one table lock at a time, the staging table, and after it is
     * released the table being replaced. A holder that waits for a lock holds nothing but the database lock, so there
     * is no cycle. The two tables are never held together: carryTaintToStagingPartitions, the only place that nests
     * them, locks nothing for a table without a decision. These are the locks the replace took before the reuse
     * (#161).</li>
     * <li>local data: the database lock, then the tables being replaced by ascending id, the order of a statement that
     * locks several of them: one that holds the lower table and waits for the higher one is served, the replace has
     * not taken the higher one while it waits for the lower. Then, one at a time, the staging table, and the taint is
     * carried to it inside the lock of its table being replaced. Nothing holds the lock of a staging table and waits
     * for the lock of a table being replaced: a statement reaches the staging table only by its temp name, and the
     * job is the only one that writes it (a database runs one backup or restore job at a time).</li>
     * </ul>
     */
    private Status atomicReplaceOlapTables(Database db, boolean isReplay) {
        if (!hasAnyAtomicLocalDecision()) {
            // the database lock is taken for each table by the replace
            return replaceOlapTablesAndViews(db, isReplay);
        }
        // The database lock is held until all the tables are replaced (it is reentrant), and so are the write locks
        // of the origin tables that keep local data: no write is allowed to be in between the check of their
        // versions and the replace.
        if (!db.writeLockIfExist()) {
            return Status.OK;
        }
        List<OlapTable> lockedOrigins = Lists.newArrayList();
        try {
            if (!isReplay) {
                Status st = lockAndCheckAtomicOriginTables(db, lockedOrigins);
                if (!st.ok()) {
                    return st;
                }
            }
            return replaceOlapTablesAndViews(db, isReplay);
        } finally {
            for (int i = lockedOrigins.size() - 1; i >= 0; i--) {
                lockedOrigins.get(i).writeUnlock();
            }
            db.writeUnlock();
        }
    }

    /**
     * Atomic restore: a staging partition made from the local data of the table being replaced (kept, or the base of
     * an incremental append) has the replicas of that data, so it takes over the taint of the local partition (see
     * PartitionStateToken). The local partition may have been tainted after it was judged. Run on the master and on
     * replay, as the tables are replaced; the caller holds the write lock of the origin table.
     */
    private void carryTaintToStagingPartitions(OlapTable originTbl, OlapTable stagingTbl) {
        List<RestoreReuseResult.Decision> decisions = getAtomicLocalDecisions(originTbl.getId());
        if (decisions.isEmpty()) {
            // nothing to carry: the staging table is not locked inside the lock of the table being replaced, as
            // before the reuse
            return;
        }
        stagingTbl.writeLock();
        try {
            for (RestoreReuseResult.Decision decision : decisions) {
                Partition originPart = originTbl.getPartition(decision.partitionId);
                if (originPart != null && PartitionStateToken.isTainted(originPart)) {
                    PartitionStateToken.taint(stagingTbl.getPartition(decision.stagingPartitionId));
                    LOG.info("restore: the staging partition {} takes over the taint of partition {}, job: {}",
                            decision.stagingPartitionId, decision.partitionId, jobId);
                }
            }
        } finally {
            stagingTbl.writeUnlock();
        }
    }

    private Status replaceOlapTablesAndViews(Database db, boolean isReplay) {
        for (String tableName : jobInfo.backupOlapTableObjects.keySet()) {
            String originName = jobInfo.getAliasByOriginNameIfSet(tableName);
            if (Env.isStoredTableNamesLowerCase()) {
                originName = originName.toLowerCase();
            }
            String aliasName = tableAliasWithAtomicRestore(originName);

            if (!db.writeLockIfExist()) {
                return Status.OK;
            }
            try {
                Table newTbl = db.getTableNullable(aliasName);
                if (newTbl == null) {
                    LOG.warn("replace table from {} to {}, but the temp table is not found" + " isAtomicRestore: {}",
                            aliasName, originName, isAtomicRestore);
                    return new Status(ErrCode.COMMON_ERROR, "replace table failed, the temp table "
                            + aliasName + " is not found");
                }
                if (newTbl.getType() != TableType.OLAP) {
                    LOG.warn(
                            "replace table from {} to {}, but the temp table is not OLAP, it type is {}"
                                    + " isAtomicRestore: {}",
                            aliasName, originName, newTbl.getType(), isAtomicRestore);
                    return new Status(ErrCode.COMMON_ERROR, "replace table failed, the temp table " + aliasName
                            + " is not OLAP table, it is " + newTbl.getType());
                }

                OlapTable originOlapTbl = null;
                Table originTbl = db.getTableNullable(originName);
                if (originTbl != null) {
                    if (originTbl.getType() != TableType.OLAP) {
                        LOG.warn(
                                "replace table from {} to {}, but the origin table is not OLAP, it type is {}"
                                        + " isAtomicRestore: {}",
                                aliasName, originName, originTbl.getType(), isAtomicRestore);
                        return new Status(ErrCode.COMMON_ERROR, "replace table failed, the origin table "
                                + originName + " is not OLAP table, it is " + originTbl.getType());
                    }
                    originOlapTbl = (OlapTable) originTbl; // save the origin olap table, then drop it.
                }

                // replace the table.
                OlapTable newOlapTbl = (OlapTable) newTbl;
                newOlapTbl.writeLock();
                try {
                    // rename new table name to origin table name and add the new table to database.
                    db.unregisterTable(aliasName);
                    newOlapTbl.checkAndSetName(originName, false);
                    db.unregisterTable(originName);
                    db.registerTable(newOlapTbl);

                    // Keep DDL blocked on the newly swapped-in table until the FINISHED edit log is durable and
                    // setTableStateToNormalAndUpdateProperties() clears inAtomicRestore, while setting state to
                    // NORMAL immediately so queries remain available during atomic restore.
                    if (!isReplay) {
                        newOlapTbl.setInAtomicRestore();
                    }
                    newOlapTbl.setState(OlapTableState.NORMAL);
                    LOG.info(
                            "restore with replace table {} name to {}, and set state to normal, origin table={}"
                                    + " isAtomicRestore: {}",
                            newOlapTbl.getId(), originName, originOlapTbl == null ? -1L : originOlapTbl.getId(),
                            isAtomicRestore);
                } catch (DdlException e) {
                    LOG.warn("restore with replace table {} name from {} to {}, isAtomicRestore: {}",
                            newOlapTbl.getId(), aliasName, originName, isAtomicRestore, e);
                    return new Status(ErrCode.COMMON_ERROR, "replace table from " + aliasName + " to " + originName
                            + " failed, reason=" + e.getMessage());
                } finally {
                    newOlapTbl.writeUnlock();
                }

                if (originOlapTbl != null) {
                    // The origin table is not used anymore, need to drop all its tablets.
                    originOlapTbl.writeLock();
                    try {
                        carryTaintToStagingPartitions(originOlapTbl, newOlapTbl);
                        LOG.info("drop the origin olap table {}. table={}" + " isAtomicRestore: {}",
                                originOlapTbl.getName(), originOlapTbl.getId(), isAtomicRestore);
                        Env.getCurrentEnv().onEraseOlapTable(originOlapTbl, isReplay);
                    } finally {
                        originOlapTbl.writeUnlock();
                    }
                }
            } finally {
                db.writeUnlock();
            }
        }
        for (BackupJobInfo.BackupViewInfo backupViewInfo : jobInfo.newBackupObjects.views) {
            String originName = jobInfo.getAliasByOriginNameIfSet(backupViewInfo.name);
            if (Env.isStoredTableNamesLowerCase()) {
                originName = originName.toLowerCase();
            }
            String aliasName = tableAliasWithAtomicRestore(originName);

            if (!db.writeLockIfExist()) {
                return Status.OK;
            }
            try {
                Table newTbl = db.getTableNullable(aliasName);
                if (newTbl == null) {
                    LOG.warn("replace view from {} to {}, but the temp view is not found" + " isAtomicRestore: {}",
                            aliasName, originName, isAtomicRestore);
                    return new Status(ErrCode.COMMON_ERROR, "replace view failed, the temp view "
                            + aliasName + " is not found");
                }
                if (newTbl.getType() != TableType.VIEW) {
                    LOG.warn(
                            "replace view from {} to {}, but the temp view is not VIEW, it type is {}"
                                    + " isAtomicRestore: {}",
                            aliasName, originName, newTbl.getType(), isAtomicRestore);
                    return new Status(ErrCode.COMMON_ERROR, "replace view failed, the temp view " + aliasName
                            + " is not OLAP, it is " + newTbl.getType());
                }

                View originViewTbl = null;
                Table originTbl = db.getTableNullable(originName);
                if (originTbl != null) {
                    if (originTbl.getType() != TableType.VIEW) {
                        LOG.warn(
                                "replace view from {} to {}, but the origin view is not VIEW, it type is {}"
                                        + " isAtomicRestore: {}",
                                aliasName, originName, originTbl.getType(), isAtomicRestore);
                        return new Status(ErrCode.COMMON_ERROR, "replace view failed, the origin view "
                                + originName + " is not VIEW, it is " + originTbl.getType());
                    }
                    originViewTbl = (View) originTbl; // save the origin view, then drop it.
                }

                // replace the view.
                View newViewTbl = (View) newTbl;
                newViewTbl.writeLock();
                try {
                    // rename new view name to origin view name and add the new view to database.
                    db.unregisterTable(aliasName);
                    db.unregisterTable(originName);
                    newViewTbl.setName(originName);
                    db.registerTable(newViewTbl);

                    LOG.info(
                            "restore with replace view {} name to {}, origin view={}"
                                    + " isAtomicRestore: {}",
                            newViewTbl.getId(), originName,
                            originViewTbl == null ? -1L : originViewTbl.getId(),
                            isAtomicRestore);
                } finally {
                    newViewTbl.writeUnlock();
                }
            } finally {
                db.writeUnlock();
            }
        }

        return Status.OK;
    }

    protected void setTableStateToNormalAndUpdateProperties(Database db, boolean committed, boolean isReplay) {
        // A committed job, and a non-atomic job being rolled back, find the tables and partitions by the ids fixed
        // in restoredOlapTables (falling back to name when rot is null, e.g. legacy jobs or early checkAndPrepareMeta
        // failures), so an unrelated replacement table under the same name is never touched. An atomic rollback clears
        // inAtomicRestore on the origin table by name because rot holds the staging table ids.
        boolean findById = committed || !isAtomicRestore;
        for (String tableName : jobInfo.backupOlapTableObjects.keySet()) {
            OlapTable olapTbl = findById ? findRestoredOlapTable(db, tableName) : findOlapTableByName(db, tableName);
            if (olapTbl == null) {
                LOG.warn("table {} is not found and skip set state to normal", tableName);
                continue;
            }

            if (!olapTbl.writeLockIfExist()) {
                continue;
            }
            try {
                if (olapTbl.getState() == OlapTableState.RESTORE
                        || olapTbl.getState() == OlapTableState.RESTORE_WITH_LOAD) {
                    LOG.info("table {} set state from {} to normal", tableName, olapTbl.getState());
                    olapTbl.setState(OlapTableState.NORMAL);
                }
                if (olapTbl.isInAtomicRestore()) {
                    olapTbl.clearInAtomicRestore();
                    LOG.info("table {} set state from atomic restore to normal", tableName);
                }

                BackupOlapTableInfo tblInfo = jobInfo.backupOlapTableObjects.get(tableName);
                for (Map.Entry<String, BackupPartitionInfo> partitionEntry : tblInfo.partitions.entrySet()) {
                    String partitionName = partitionEntry.getKey();
                    Partition partition = findById ? findRestoredPartition(olapTbl, tableName, partitionName)
                            : olapTbl.getPartition(partitionName);
                    if (partition == null) {
                        LOG.warn("table {} partition {} is not found and skip set state to normal",
                                tableName, partitionName);
                        continue;
                    }
                    if (partition.getState() == PartitionState.RESTORE) {
                        partition.setState(PartitionState.NORMAL);
                    }
                }
                if (committed && reserveDynamicPartitionEnable) {
                    if (DynamicPartitionUtil.isDynamicPartitionTable(olapTbl)) {
                        DynamicPartitionUtil.registerOrRemoveDynamicPartitionTable(db.getId(), olapTbl, isReplay);
                        Env.getCurrentEnv().getDynamicPartitionScheduler().createOrUpdateRuntimeInfo(olapTbl.getId(),
                                DynamicPartitionScheduler.LAST_UPDATE_TIME, TimeUtils.getCurrentFormatTime());
                    }
                }
                if (committed && isBeingSynced) {
                    olapTbl.setBeingSyncedProperties();
                }
                if (committed) {
                    olapTbl.analyze(db.getName());
                }
            } finally {
                olapTbl.writeUnlock();
            }
        }
    }

    public static RestoreJob read(DataInput in) throws IOException {
        if (Env.getCurrentEnvJournalVersion() < FeMetaVersion.VERSION_136) {
            RestoreJob job = new RestoreJob();
            job.readFields(in);
            return job;
        } else {
            byte[] jsonBytes = GsonUtils.readJsonBytes(in);
            if (AbstractJob.isCompressedJobMarker(jsonBytes)) {
                return GsonUtils.fromJsonCompressed(in, RestoreJob.class);
            } else {
                return GsonUtils.fromJsonBytes(jsonBytes, RestoreJob.class);
            }
        }
    }

    @Deprecated
    @Override
    public void readFields(DataInput in) throws IOException {
        super.readFields(in);
        if (type == JobType.RESTORE_COMPRESSED) {
            type = JobType.RESTORE;

            Text text = new Text();
            text.readFields(in);
            if (LOG.isDebugEnabled() || text.getLength() > (100 << 20)) {
                LOG.info("read restore job compressed size {}", text.getLength());
            }

            ByteArrayInputStream bytesStream = new ByteArrayInputStream(text.getBytes());
            try (GZIPInputStream gzipStream = new GZIPInputStream(bytesStream)) {
                try (DataInputStream stream = new DataInputStream(gzipStream)) {
                    readOthers(stream);
                }
            }
        } else {
            readOthers(in);
        }
    }

    private void readOthers(DataInput in) throws IOException {
        backupTimestamp = Text.readString(in);
        jobInfo = BackupJobInfo.read(in);
        allowLoad = in.readBoolean();

        state = RestoreJobState.valueOf(Text.readString(in));

        if (in.readBoolean()) {
            backupMeta = BackupMeta.read(in);
        }

        fileMapping = RestoreFileMapping.read(in);

        metaPreparedTime = in.readLong();
        snapshotFinishedTime = in.readLong();
        downloadFinishedTime = in.readLong();

        if (Env.getCurrentEnvJournalVersion() < FeMetaVersion.VERSION_105) {
            int restoreReplicationNum = in.readInt();
            replicaAlloc = new ReplicaAllocation((short) restoreReplicationNum);
        } else {
            replicaAlloc = ReplicaAllocation.read(in);
        }

        int size = in.readInt();
        for (int i = 0; i < size; i++) {
            String tblName = Text.readString(in);
            Partition part = Partition.read(in);
            restoredPartitions.add(Pair.of(tblName, part));
        }

        size = in.readInt();
        for (int i = 0; i < size; i++) {
            restoredTbls.add(Table.read(in));
        }

        size = in.readInt();
        for (int i = 0; i < size; i++) {
            long tblId = in.readLong();
            int innerSize = in.readInt();
            for (int j = 0; j < innerSize; j++) {
                long partId = in.readLong();
                long version = in.readLong();
                // Useless but read it to compatible with meta
                long versionHash = in.readLong(); // CHECKSTYLE IGNORE THIS LINE
                restoredVersionInfo.put(tblId, partId, version);
            }
        }

        size = in.readInt();
        for (int i = 0; i < size; i++) {
            long tabletId = in.readLong();
            int innerSize = in.readInt();
            for (int j = 0; j < innerSize; j++) {
                long beId = in.readLong();
                SnapshotInfo info = SnapshotInfo.read(in);
                snapshotInfos.put(tabletId, beId, info);
            }
        }

        // restored resource
        size = in.readInt();
        for (int i = 0; i < size; i++) {
            restoredResources.add(Resource.read(in));
        }

        // read properties
        size = in.readInt();
        for (int i = 0; i < size; i++) {
            String key = Text.readString(in);
            String value = Text.readString(in);
            properties.put(key, value);
        }
        reserveReplica = Boolean.parseBoolean(properties.get(PROP_RESERVE_REPLICA));
        reserveDynamicPartitionEnable = Boolean.parseBoolean(properties.get(PROP_RESERVE_DYNAMIC_PARTITION_ENABLE));
        isBeingSynced = Boolean.parseBoolean(properties.get(PROP_IS_BEING_SYNCED));
        isCleanTables = Boolean.parseBoolean(properties.get(PROP_CLEAN_TABLES));
        isCleanPartitions = Boolean.parseBoolean(properties.get(PROP_CLEAN_PARTITIONS));
        isAtomicRestore = Boolean.parseBoolean(properties.get(PROP_ATOMIC_RESTORE));
        isForceReplace = Boolean.parseBoolean(properties.get(PROP_FORCE_REPLACE));
    }

    @Override
    public void gsonPostProcess() throws IOException {
        reserveReplica = Boolean.parseBoolean(properties.get(PROP_RESERVE_REPLICA));
        reserveDynamicPartitionEnable = Boolean.parseBoolean(properties.get(PROP_RESERVE_DYNAMIC_PARTITION_ENABLE));
        isBeingSynced = Boolean.parseBoolean(properties.get(PROP_IS_BEING_SYNCED));
        isCleanTables = Boolean.parseBoolean(properties.get(PROP_CLEAN_TABLES));
        isCleanPartitions = Boolean.parseBoolean(properties.get(PROP_CLEAN_PARTITIONS));
        isAtomicRestore = Boolean.parseBoolean(properties.get(PROP_ATOMIC_RESTORE));
        isForceReplace = Boolean.parseBoolean(properties.get(PROP_FORCE_REPLACE));
        // The set is not persisted: rebuild it from the persisted decisions of a job which is not done. The backup
        // handler learns about it when it adds the job (BackupHandler.addBackupOrRestoreJob).
        if (state != RestoreJobState.FINISHED && state != RestoreJobState.CANCELLED) {
            localSourceStagingPartitions = computeLocalSourceStagingPartitions(reuseResult);
            refreshLoggedRestoredTableIds();
        }
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder(super.toString());
        sb.append(", backup ts: ").append(backupTimestamp);
        sb.append(", state: ").append(state.name());
        return sb.toString();
    }

    public static String tableAliasWithAtomicRestore(String tableName) {
        return ATOMIC_RESTORE_TABLE_PREFIX + tableName;
    }

    protected static class TabletRef {
        public long tabletId;
        public int schemaHash;

        TabletRef(long tabletId, int schemaHash) {
            this.tabletId = tabletId;
            this.schemaHash = schemaHash;
        }
    }
}
