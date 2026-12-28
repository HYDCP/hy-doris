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

package org.apache.doris.catalog;

import com.google.gson.annotations.SerializedName;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * The state token of a partition: the name of the logical content of the partition at its visible version. Two
 * partitions with the same effective token are the same initial state after the same sequence of writes, so their
 * content is the same as long as the replicas of a tablet agree and CCR applies a version of the source as it is.
 *
 * <p>A local write gives the partition a new token with a random part. A CCR increment adopts the token of the source
 * version when the local token is the token the source had before the write. A RESTORE adopts the token of the backup.
 *
 * <p>The effective token is one of three things, see {@link #effective}: the explicit token while its binding holds,
 * {@link #EMPTY} for a partition that never had a visible transaction and no explicit token, or none (null). A name
 * that is not stored is never made up from the cluster id, the partition id or the version: a cold copy of the
 * metadata has the same cluster id, and a metadata rollback makes a version again with other data.
 *
 * <p>The explicit token is bound to the (visible version, visible version time) of the partition it was set at. A
 * path that changes the version without knowing the token (an older FE as the master, the tracking switched off, a
 * path not registered) breaks the binding, and the partition has no token. So such a path only makes the partition
 * not reused.
 *
 * <p>EMPTY: a partition at {@link Partition#PARTITION_INIT_VERSION} has no visible data (every load and delete is a
 * version after it, a data rowset is never at the initial version), so two such partitions are the same on any two
 * clusters, and the first CCR increment of a partition that both sides created (ADD PARTITION replayed as a DDL)
 * continues the name. Checked: TRUNCATE and a dynamic or auto partition make new partitions at the initial version
 * with no data; INSERT OVERWRITE replaces the partitions by temporary partitions whose loads moved their version
 * past it (a temporary partition left at the initial version is empty); a RESTORE sets the version of the backup on
 * the partitions it restores (one restored at the initial version is the empty partition of the backup) and adopts
 * the token of the backup, also when that is none; ADMIN SET PARTITION VERSION invalidates the token, so a partition
 * set back to the initial version is not EMPTY. A schema change, rollup or finished inverted index job invalidates,
 * also at the initial version.
 *
 * <p>A path that changes the data and keeps the version (a schema change job rewrites the data in the new schema, a
 * rollup job builds the data of a new index, an inverted index job of BUILD INDEX or DROP INDEX that finishes wrote or
 * deleted the index files of the rowsets of its partition, an admin operation sets the version, a restore overwrites
 * the data), or that changes the data an index name stands for (a rollup is renamed), must invalidate the token: the
 * binding still holds there, and nothing else tells that the token no longer names the data. A column type changed and
 * changed back, a materialized view dropped and created again under its name with another WHERE, or two rollups of the
 * same columns that swap their names, leave the same structure and the same version with other data. A change of the
 * metadata that leaves the data files and the names of the indexes as they are (a light schema change) does not
 * invalidate the token: the schemas are compared, and the kept files are read by the metadata of the backup.
 *
 * <p>A partition without a token gets a new one at its next write. A backup also gives it one before it takes the
 * versions (logged as OP_SET_PARTITION_STATE_TOKEN), so that the partition restored from the backup has the token of
 * the source and is kept the next time.
 *
 * <p>A tainted partition (see {@link #taint}) had an operation on one of its replicas outside of the versions (ADMIN
 * SET REPLICA VERSION, ADMIN SET REPLICA STATUS to BAD or OK), a consistency check that failed, a lost replica made
 * empty (Config#recover_with_empty_tablet), a cancelled inverted index job (its tasks may have changed the index files
 * of some of its replicas, in any state of the job), or the recovery from the recycle bin (RECOVER PARTITION: nothing
 * watched its replicas there, and an admin operation on a replica does not find the partition of its tablet in the
 * table): its replicas may not agree any more or lost data, or the files of a backup of it are not the ones that its
 * token names, so no name may be given to it, for another cluster would adopt a name of content this cluster does not
 * have on every replica. A write keeps the taint (and names nothing), a backup names nothing, an invalidation keeps
 * it. Only a restore that adopts the token of the backup for the partition clears it: a restore keeps the local data
 * of a partition by its token or by the digest of every replica (unless Config#restore_reuse_allow_unverified_keep,
 * for experiments only), and a tainted partition has no token, so it is downloaded or proved the same on every
 * replica.
 *
 * <p>An inverted index job of BUILD INDEX or DROP INDEX that is not done does not taint its partition, nor invalidate
 * its token, though its tasks write or delete the index files of the replicas in place, one replica after the other,
 * while the table stays NORMAL: a taint is cleared only by a download, and a DROP INDEX makes a job for every partition
 * of the table, so one would cost the whole table its tokens for good, and a job that finishes invalidates the token
 * and the next write gives a new one. It marks the partition instead: the id of the job is in the pending index jobs of
 * the token ({@link #addPendingIndexJob}), from the creation of the job to its end, which removes it and invalidates
 * the token (finished, {@link #invalidateAfterIndexJob}) or taints the partition (cancelled,
 * {@link #taintAfterIndexJob}). A partition with a pending job has no effective token, a write or a backup gives it
 * none, a backup records none, and a restore does not keep it or append to it, by its token or by its digest
 * (RestoreReuseJudge#checkIndexChangeJob). The jobs are asked as well, by the paths that take the files as they are: a
 * backup records no token of a partition that has a job that ended since the backup was created
 * (BackupJob#omitStateTokenOfTaintedPartitions). The mark is made and removed whether or not the tokens are tracked
 * (Config#restore_state_token_track), as a taint and an invalidation are: that switch is for the names given only.
 *
 * <p>The jobs are in the memory of the frontend, not in the image, and the mark is in the token of the partition, so
 * it is: a job that was created before the last image and is not done when the frontend restarts is not known any
 * more, and its mark stays. It is removed when the log of the end of the job is replayed (a job that ends after the
 * image), or when a restore downloads the partition as a whole, as a taint is. Until then the partition is not kept
 * from a backup, nor named.
 *
 * <p>The object is immutable. The serialized names are part of the persisted metadata and must not be changed.
 */
public class PartitionStateToken {
    private static final SecureRandom RANDOM = new SecureRandom();

    /**
     * The name of a partition that never had a visible transaction, see the class comment. Not a hex string, so no
     * token made by {@link #fresh} equals it.
     */
    public static final String EMPTY = "empty";

    /**
     * Reported in the heartbeat of a frontend (TFrontendPingFrontendResult.partitionStateTokenCapability): 1, it
     * replays OP_SET_PARTITION_STATE_TOKEN. A frontend of an old version reports none (0), and exits when it replays
     * that log.
     */
    public static final int CAPABILITY = 1;

    @SerializedName("tk")
    private String token;
    // the visible version and the visible version time of the partition the token is bound to
    @SerializedName("bv")
    private long boundVersion;
    @SerializedName("bt")
    private long boundVersionTime;
    // the partition was changed outside of the versions (a schema change or rollup job, an admin operation, an
    // overwrite by a restore): no token
    @SerializedName("bad")
    private boolean bad;
    // the replicas of the partition may not agree, see the class comment: no token until a restore downloads it
    @SerializedName("tnt")
    private boolean tainted;
    // the ids of the inverted index jobs of the partition that are not done, see the class comment: no token until
    // they end or a restore downloads the partition. Null if there is none (never an empty set), which is not
    // serialized, so a token of a partition without a pending job is as it was before the field was added, and a
    // frontend that does not know the field ignores it.
    @SerializedName("pij")
    private Set<Long> pendingIndexJobIds;

    private PartitionStateToken() {
    }

    private PartitionStateToken(PartitionStateToken other) {
        this.token = other.token;
        this.boundVersion = other.boundVersion;
        this.boundVersionTime = other.boundVersionTime;
        this.bad = other.bad;
        this.tainted = other.tainted;
        this.pendingIndexJobIds = other.pendingIndexJobIds;
    }

    public PartitionStateToken(String token, long boundVersion, long boundVersionTime) {
        this.token = token;
        this.boundVersion = boundVersion;
        this.boundVersionTime = boundVersionTime;
        this.bad = false;
    }

    /**
     * A token that makes the partition have no effective token, until the next write, restore or backup. It has
     * neither a taint nor a pending index job: a restore that downloads the partition as a whole sets it to clear
     * them.
     */
    public static PartitionStateToken invalid() {
        PartitionStateToken t = new PartitionStateToken();
        t.bad = true;
        return t;
    }

    /**
     * Invalidates the state token of the partition: no token until the next write, restore or backup. A tainted
     * partition stays tainted, and the inverted index jobs of the partition that are not done stay pending. The
     * caller holds the write lock of the table, on the master and on replay.
     */
    public static void invalidate(Partition partition) {
        if (!isTainted(partition)) {
            PartitionStateToken t = invalid();
            t.pendingIndexJobIds = pendingIndexJobIdsOf(partition.getStateToken());
            partition.setStateToken(t);
        }
    }

    /**
     * Taints the partition, see the class comment. The inverted index jobs of the partition that are not done stay
     * pending. The caller holds the write lock of the table, on the master and on replay.
     */
    public static void taint(Partition partition) {
        PartitionStateToken t = new PartitionStateToken();
        t.tainted = true;
        t.pendingIndexJobIds = pendingIndexJobIdsOf(partition.getStateToken());
        partition.setStateToken(t);
    }

    public static boolean isTainted(Partition partition) {
        PartitionStateToken explicit = partition.getStateToken();
        return explicit != null && explicit.tainted;
    }

    /** Whether the partition has an inverted index job that is not done, see the class comment. */
    public static boolean hasPendingIndexJob(Partition partition) {
        PartitionStateToken explicit = partition.getStateToken();
        return explicit != null && explicit.hasPendingIndexJob();
    }

    /**
     * Whether a write and a backup give the partition no token, which only a restore that downloads it as a whole
     * clears (the end of a job clears its own mark, see {@link #invalidateAfterIndexJob}): it is tainted, or it has
     * an inverted index job that is not done, which may be one that a restart lost.
     */
    public static boolean isTaintedOrHasPendingIndexJob(Partition partition) {
        return isTainted(partition) || hasPendingIndexJob(partition);
    }

    /**
     * The ids of the inverted index jobs of the partition that are not done, in the order they were added. Empty if
     * there is none.
     */
    public static Set<Long> getPendingIndexJobIds(Partition partition) {
        PartitionStateToken explicit = partition.getStateToken();
        return explicit == null || !explicit.hasPendingIndexJob() ? Collections.emptySet()
                : Collections.unmodifiableSet(explicit.pendingIndexJobIds);
    }

    /**
     * An inverted index job of the partition is created: its id is pending until the job ends, see the class
     * comment. The token of the partition is kept, it is not effective while a job is pending. Adding an id that is
     * pending changes nothing, as the log of the creation of a job is replayed by a frontend whose image has the id.
     * The caller holds the write lock of the table, on the master and on replay.
     */
    public static void addPendingIndexJob(Partition partition, long jobId) {
        PartitionStateToken old = partition.getStateToken();
        PartitionStateToken t = old == null ? new PartitionStateToken() : new PartitionStateToken(old);
        Set<Long> pending = pendingIndexJobIdsOf(old);
        Set<Long> ids = pending == null ? new LinkedHashSet<>() : new LinkedHashSet<>(pending);
        ids.add(jobId);
        t.pendingIndexJobIds = ids;
        partition.setStateToken(t);
    }

    /**
     * An inverted index job of the partition finished: its tasks wrote or deleted the index files of the replicas at
     * the version of the partition, so the token no longer names the files (as {@link #invalidate}), and the job is
     * no longer pending. The other jobs of the partition that are not done stay pending. The caller holds the write
     * lock of the table, on the master and on replay.
     */
    public static void invalidateAfterIndexJob(Partition partition, long jobId) {
        PartitionStateToken old = partition.getStateToken();
        // one change of the token: a reader that takes no lock never sees the job gone and the token not invalidated
        PartitionStateToken t = isTainted(partition) ? new PartitionStateToken(old) : invalid();
        t.pendingIndexJobIds = withoutPendingIndexJob(old, jobId);
        partition.setStateToken(t);
    }

    /**
     * An inverted index job of the partition was cancelled: its tasks may have changed the files of some replicas, so
     * the partition is tainted (as {@link #taint}), and the job is no longer pending. The other jobs of the partition
     * that are not done stay pending. The caller holds the write lock of the table, on the master and on replay.
     */
    public static void taintAfterIndexJob(Partition partition, long jobId) {
        PartitionStateToken t = new PartitionStateToken();
        t.tainted = true;
        t.pendingIndexJobIds = withoutPendingIndexJob(partition.getStateToken(), jobId);
        partition.setStateToken(t);
    }

    private boolean hasPendingIndexJob() {
        return pendingIndexJobIds != null && !pendingIndexJobIds.isEmpty();
    }

    // The set of the token, null if it has none. A set is never changed once a token has it.
    private static Set<Long> pendingIndexJobIdsOf(PartitionStateToken token) {
        return token == null || !token.hasPendingIndexJob() ? null : token.pendingIndexJobIds;
    }

    // The pending jobs of the token but the job, null if there is none left.
    private static Set<Long> withoutPendingIndexJob(PartitionStateToken token, long jobId) {
        Set<Long> pending = pendingIndexJobIdsOf(token);
        if (pending == null) {
            return null;
        }
        Set<Long> ids = new LinkedHashSet<>(pending);
        ids.remove(jobId);
        return ids.isEmpty() ? null : ids;
    }

    public String getToken() {
        return token;
    }

    public long getBoundVersion() {
        return boundVersion;
    }

    public long getBoundVersionTime() {
        return boundVersionTime;
    }

    public boolean isBad() {
        return bad;
    }

    public boolean isTainted() {
        return tainted;
    }

    /**
     * The token as a follower applies a logged one to its partition (Env#replaySetPartitionStateToken). The master
     * binds a token to the version time of its partition, and the version time of a partition is not the same on
     * every frontend: a restore (Partition#updateVersionForRestore) and ADMIN SET PARTITION VERSION take the current
     * time of each frontend. The log is replayed in order, so a partition at the bound version is the partition the
     * master named: the token is bound to its own version time. At another version it gets none. An invalid or a
     * tainted token is applied as it is.
     *
     * <p>The version time in the binding tells a version written again (after a metadata rollback) from the one that
     * was named, on the frontend that binds it; it is not part of the name, which is random (P1). A follower that
     * rebinds at the same version only makes its binding match its own clock, as the master's matches the master's.
     */
    public PartitionStateToken boundTo(Partition partition) {
        if (bad || tainted) {
            return this;
        }
        if (boundVersion != partition.getVisibleVersion()) {
            return invalid();
        }
        return new PartitionStateToken(token, boundVersion, partition.getVisibleVersionTime());
    }

    /**
     * The effective token of the partition, null if it has none. Null never equals any token: the explicit token
     * while it is bound to the visible version and version time of the partition, EMPTY if the partition has no
     * explicit token and is at the initial version, otherwise null. An invalidated or tainted partition has none, nor
     * has one that has an inverted index job that is not done.
     */
    public static String effective(Partition partition) {
        return hasPendingIndexJob(partition) ? null : effectiveIgnoringPendingIndexJobs(partition);
    }

    /**
     * The effective token of the partition as if it had no inverted index job that is not done: the name that the
     * partition has until the job ends, which the job only keeps from being given out or recorded. For what asks
     * whether the name of the partition is lost by an event of its replicas (Env#taintPartitionOfLostReplica).
     */
    public static String effectiveIgnoringPendingIndexJobs(Partition partition) {
        PartitionStateToken explicit = partition.getStateToken();
        if (explicit == null) {
            return partition.getVisibleVersion() == Partition.PARTITION_INIT_VERSION ? EMPTY : null;
        }
        if (explicit.bad || explicit.tainted) {
            return null;
        }
        if (explicit.boundVersion == partition.getVisibleVersion()
                && explicit.boundVersionTime == partition.getVisibleVersionTime()) {
            return explicit.token;
        }
        return null;
    }

    /** A new token for a local write: never equal to another token. */
    public static String fresh(String prev, long clusterId, long partitionId, long version) {
        byte[] nonce = new byte[16];
        RANDOM.nextBytes(nonce);
        return hash("t|" + prev + "|" + clusterId + "|" + partitionId + "|" + version + "|" + toHex(nonce));
    }

    private static String hash(String s) {
        try {
            byte[] d = MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8));
            byte[] head = new byte[16];
            System.arraycopy(d, 0, head, 0, 16);
            return toHex(head);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String toHex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16)).append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }

    @Override
    public String toString() {
        String state = tainted ? "tainted" : bad ? "invalid" : token + "@" + boundVersion + "/" + boundVersionTime;
        return hasPendingIndexJob() ? state + ", pending index jobs " + pendingIndexJobIds : state;
    }
}
