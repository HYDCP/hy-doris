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

import org.apache.doris.alter.IndexChangeJob;
import org.apache.doris.alter.SchemaChangeHandler;
import org.apache.doris.analysis.AdminSetReplicaStatusStmt;
import org.apache.doris.analysis.BackupStmt.BackupContent;
import org.apache.doris.analysis.RollupRenameClause;
import org.apache.doris.backup.BackupJob;
import org.apache.doris.backup.BackupJobInfo;
import org.apache.doris.backup.BackupMeta;
import org.apache.doris.backup.SnapshotInfo;
import org.apache.doris.catalog.Replica.ReplicaStatus;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeMetaVersion;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.consistency.ConsistencyChecker;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.meta.MetaContext;
import org.apache.doris.persist.ConsistencyCheckInfo;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.PartitionStateTokenLog;
import org.apache.doris.persist.SetReplicaStatusOperationLog;
import org.apache.doris.persist.SetReplicaVersionOperationLog;
import org.apache.doris.persist.TableInfo;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.system.Frontend;
import org.apache.doris.system.SystemInfoService.HostInfo;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.DatabaseTransactionMgr;
import org.apache.doris.transaction.FakeTransactionIDGenerator;
import org.apache.doris.transaction.PartitionCommitInfo;
import org.apache.doris.transaction.TableCommitInfo;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionState.LoadJobSourceType;
import org.apache.doris.transaction.TransactionState.TxnCoordinator;
import org.apache.doris.transaction.TransactionState.TxnSourceType;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** The changes of a table outside of a transaction that invalidate the state tokens, and the backup that names. */
public class PartitionStateTokenInvalidateTest {
    private static final long ROLLUP_ID = 90001L;

    private FakeEnv fakeEnv;
    private FakeEditLog fakeEditLog;
    private FakeTransactionIDGenerator fakeTransactionIDGenerator;
    private Env env;
    private Database db;
    private OlapTable table;
    private Partition partition;

    @BeforeEach
    public void setUp() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        fakeTransactionIDGenerator = new FakeTransactionIDGenerator();
        env = CatalogTestUtil.createTestCatalog();
        // the logs written are verified on a mock (FakeEditLog only makes the edit log of the test catalog)
        env.setEditLog(Mockito.mock(EditLog.class));
        MetaContext metaContext = new MetaContext();
        metaContext.setMetaVersion(FeMetaVersion.VERSION_CURRENT);
        metaContext.setThreadLocalInfo();
        FakeEnv.setEnv(env);
        db = env.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        table = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        partition = table.getPartition(CatalogTestUtil.testPartitionId1);
    }

    @AfterEach
    public void tearDown() {
        Config.restore_state_token_track = false;
    }

    private void name(String token) {
        partition.setStateToken(new PartitionStateToken(token, partition.getVisibleVersion(),
                partition.getVisibleVersionTime()));
        Assertions.assertEquals(token, PartitionStateToken.effective(partition));
    }

    @Test
    public void testRenameRollupInvalidates() throws Exception {
        table.setIndexMeta(ROLLUP_ID, "r1", table.getBaseSchema(), 0, 1, (short) 1, TStorageType.COLUMN,
                table.getKeysType());
        // two rollups of the same columns may swap their names: the name then stands for other data
        name("aaaa");
        env.renameRollup(db, table, new RollupRenameClause("r1", "r2"));
        Assertions.assertEquals(ROLLUP_ID, table.getIndexIdByName("r2").longValue());
        Assertions.assertNull(PartitionStateToken.effective(partition));
        // on replay
        name("bbbb");
        env.replayRenameRollup(TableInfo.createForRollupRename(db.getId(), table.getId(), ROLLUP_ID, "r2", "r3"));
        Assertions.assertEquals(ROLLUP_ID, table.getIndexIdByName("r3").longValue());
        Assertions.assertNull(PartitionStateToken.effective(partition));
    }

    @Test
    public void testBackupNamesThePartitionsWithoutToken() {
        partition.setStateToken(PartitionStateToken.invalid());
        // the tokens are not tracked: nothing is named
        env.namePartitionsWithoutStateToken(db, table);
        Assertions.assertNull(PartitionStateToken.effective(partition));

        Config.restore_state_token_track = true;
        env.namePartitionsWithoutStateToken(db, table);
        String named = PartitionStateToken.effective(partition);
        Assertions.assertNotNull(named);
        Assertions.assertEquals(partition.getVisibleVersion(), partition.getStateToken().getBoundVersion());
        // a partition that has a token keeps it
        env.namePartitionsWithoutStateToken(db, table);
        Assertions.assertEquals(named, PartitionStateToken.effective(partition));
        // a partition that never had a token and has a visible version is named
        partition.setStateToken(null);
        Assertions.assertNull(PartitionStateToken.effective(partition));
        env.namePartitionsWithoutStateToken(db, table);
        Assertions.assertNotNull(PartitionStateToken.effective(partition));
        Assertions.assertNotEquals(named, PartitionStateToken.effective(partition));
        // a partition at the initial version is EMPTY and is not named
        Partition empty = addPartition(80001L);
        env.namePartitionsWithoutStateToken(db, table);
        Assertions.assertNull(empty.getStateToken());
        Assertions.assertEquals(PartitionStateToken.EMPTY, PartitionStateToken.effective(empty));
    }

    @Test
    public void testBackupNamesInLogsOfBoundedSize() {
        Config.restore_state_token_track = true;
        int added = 2 * Env.MAX_PARTITIONS_PER_STATE_TOKEN_LOG + 500;
        for (int i = 0; i < added; i++) {
            addPartition(80001L + i).updateVisibleVersionAndTime(2, 1000);
        }
        env.namePartitionsWithoutStateToken(db, table);
        ArgumentCaptor<PartitionStateTokenLog> logs = ArgumentCaptor.forClass(PartitionStateTokenLog.class);
        Mockito.verify(env.getEditLog(), Mockito.times(3)).logSetPartitionStateToken(logs.capture());
        int named = 0;
        for (PartitionStateTokenLog log : logs.getAllValues()) {
            Assertions.assertTrue(log.getTokens().size() <= Env.MAX_PARTITIONS_PER_STATE_TOKEN_LOG);
            named += log.getTokens().size();
        }
        // the added ones and the partition of the test table, which has a version and no token
        Assertions.assertEquals(added + 1, named);
        for (Partition p : table.getPartitions()) {
            Assertions.assertNotNull(PartitionStateToken.effective(p));
        }
    }

    @Test
    public void testTaintIsKeptUntilARestore() throws Exception {
        name("aaaa");
        PartitionStateToken.taint(partition);
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        Assertions.assertNull(PartitionStateToken.effective(partition));
        // an invalidation keeps it: a schema change or rollup job, ADMIN SET PARTITION VERSION
        table.invalidatePartitionStateTokens();
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        env.setPartitionVersionInternal(db.getFullName(), table.getName(), partition.getId(),
                partition.getVisibleVersion(), true);
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        // a backup does not name it
        Config.restore_state_token_track = true;
        env.namePartitionsWithoutStateToken(db, table);
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        Mockito.verify(env.getEditLog(), Mockito.never()).logSetPartitionStateToken(Mockito.any());
        // persisted
        Partition q = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(partition), Partition.class);
        Assertions.assertTrue(PartitionStateToken.isTainted(q));
        Assertions.assertNull(PartitionStateToken.effective(q));
        // a restore stamps the token of the backup
        partition.setStateToken(new PartitionStateToken("bbbb", partition.getVisibleVersion(),
                partition.getVisibleVersionTime()));
        Assertions.assertFalse(PartitionStateToken.isTainted(partition));
    }

    @Test
    public void testAdminReplicaOperationsTaint() throws Exception {
        long backendId = CatalogTestUtil.testBackendId1;
        long tabletId = CatalogTestUtil.testTabletId1;
        // ADMIN SET REPLICA VERSION, as the follower replays it (the master runs the same code before it logs)
        name("aaaa");
        env.replaySetReplicaVersion(new SetReplicaVersionOperationLog(backendId, tabletId,
                partition.getVisibleVersion(), null, null, 1000L));
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        // ADMIN SET REPLICA STATUS to BAD and back to OK
        name("bbbb");
        env.replaySetReplicaStatus(new SetReplicaStatusOperationLog(backendId, tabletId, ReplicaStatus.BAD, -1L));
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        name("cccc");
        env.replaySetReplicaStatus(new SetReplicaStatusOperationLog(backendId, tabletId, ReplicaStatus.OK, -1L));
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        // DROP only asks the scheduler to drop the replica first, which repairs from the others
        name("dddd");
        env.replaySetReplicaStatus(new SetReplicaStatusOperationLog(backendId, tabletId, ReplicaStatus.DROP,
                2000L));
        Assertions.assertFalse(PartitionStateToken.isTainted(partition));
        Assertions.assertEquals("dddd", PartitionStateToken.effective(partition));
    }

    @Test
    public void testLostReplicaTaintsAndLogsAReplicaStatus() throws Exception {
        // recover_with_empty_tablet: a lost replica is made empty at the same version
        long backendId = CatalogTestUtil.testBackendId1;
        long tabletId = CatalogTestUtil.testTabletId1;
        Replica replica = Env.getCurrentInvertedIndex().getReplica(tabletId, backendId);
        // a partition that never had a name (the tokens were never tracked): nothing is logged
        Partition unnamed = addPartition(80002L);
        unnamed.updateVisibleVersionAndTime(2, 1000);
        env.taintPartitionOfLostReplica(unnamed, tabletId, backendId, replica);
        Assertions.assertNull(unnamed.getStateToken());
        // EMPTY has no data to lose
        Partition empty = addPartition(80001L);
        env.taintPartitionOfLostReplica(empty, tabletId, backendId, replica);
        Assertions.assertEquals(PartitionStateToken.EMPTY, PartitionStateToken.effective(empty));
        Mockito.verify(env.getEditLog(), Mockito.never()).logSetReplicaStatus(Mockito.any());

        // a name given while the tokens were tracked is tainted, also with the tracking off, by a log that a
        // frontend that does not know the state tokens reads
        name("aaaa");
        replica.setBad(true);
        env.taintPartitionOfLostReplica(partition, tabletId, backendId, replica);
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        // the replica keeps its status until the empty one is created
        Assertions.assertTrue(replica.isBad());
        ArgumentCaptor<SetReplicaStatusOperationLog> logs = ArgumentCaptor.forClass(
                SetReplicaStatusOperationLog.class);
        Mockito.verify(env.getEditLog(), Mockito.times(1)).logSetReplicaStatus(logs.capture());
        Assertions.assertEquals(ReplicaStatus.BAD, logs.getValue().getReplicaStatus());
        Assertions.assertEquals(tabletId, logs.getValue().getTabletId());
        Assertions.assertEquals(backendId, logs.getValue().getBackendId());
        Mockito.verify(env.getEditLog(), Mockito.never()).logSetPartitionStateToken(Mockito.any());
        // tainted already: no name to lose, nothing logged
        env.taintPartitionOfLostReplica(partition, tabletId, backendId, replica);
        Mockito.verify(env.getEditLog(), Mockito.times(1)).logSetReplicaStatus(Mockito.any());

        // the follower replays the log on a replica that has the status already, and taints
        name("bbbb");
        env.replaySetReplicaStatus(logs.getValue());
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        Assertions.assertTrue(replica.isBad());

        // a lost replica that is good is logged as good, and the replay taints all the same
        replica.setBad(false);
        name("cccc");
        env.taintPartitionOfLostReplica(partition, tabletId, backendId, replica);
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        Mockito.verify(env.getEditLog(), Mockito.times(2)).logSetReplicaStatus(logs.capture());
        Assertions.assertEquals(ReplicaStatus.OK, logs.getValue().getReplicaStatus());
        name("dddd");
        env.replaySetReplicaStatus(logs.getValue());
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        Assertions.assertFalse(replica.isBad());
    }

    @Test
    public void testAdminReplicaStatusNotChangedOnTheMasterDoesNotTaint() throws Exception {
        // the master logs and taints a change only; the replay taints whatever the replica is, so the master
        // must not log a status that is not a change
        long backendId = CatalogTestUtil.testBackendId1;
        long tabletId = CatalogTestUtil.testTabletId1;
        Replica replica = Env.getCurrentInvertedIndex().getReplica(tabletId, backendId);
        replica.setBad(false);
        AdminSetReplicaStatusStmt command = Mockito.mock(AdminSetReplicaStatusStmt.class);
        Mockito.when(command.getTabletId()).thenReturn(tabletId);
        Mockito.when(command.getBackendId()).thenReturn(backendId);
        Mockito.when(command.getStatus()).thenReturn(ReplicaStatus.OK);
        name("aaaa");
        env.setReplicaStatus(command);
        Assertions.assertEquals("aaaa", PartitionStateToken.effective(partition));
        Mockito.verify(env.getEditLog(), Mockito.never()).logSetReplicaStatus(Mockito.any());
        Mockito.when(command.getStatus()).thenReturn(ReplicaStatus.BAD);
        env.setReplicaStatus(command);
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        Mockito.verify(env.getEditLog(), Mockito.times(1)).logSetReplicaStatus(Mockito.any());
        replica.setBad(false);
    }

    // the partition is dropped from the table into the recycle bin, its tablets stay in the inverted index
    private void recycle(CatalogRecycleBin recycleBin) {
        Assertions.assertSame(partition, table.dropPartitionAndReserveTablet(partition.getName()));
        Assertions.assertTrue(recycleBin.recyclePartition(db.getId(), table.getId(), table.getName(), partition,
                null, null, new DataProperty(DataProperty.DEFAULT_STORAGE_MEDIUM),
                new ReplicaAllocation((short) 3), false, true));
        Assertions.assertNull(table.getPartition(partition.getId()));
    }

    @Test
    public void testRecoverPartitionTaints() throws Exception {
        CatalogRecycleBin recycleBin = new CatalogRecycleBin();
        long backendId = CatalogTestUtil.testBackendId1;
        long tabletId = CatalogTestUtil.testTabletId1;
        // While the partition is in the recycle bin its tablets are in the inverted index and the table is there, so
        // an admin operation on a replica of one of them is allowed, and does not find the partition in the table to
        // taint it
        name("aaaa");
        recycle(recycleBin);
        env.replaySetReplicaStatus(new SetReplicaStatusOperationLog(backendId, tabletId, ReplicaStatus.BAD, -1L));
        Assertions.assertTrue(Env.getCurrentInvertedIndex().getReplica(tabletId, backendId).isBad());
        Assertions.assertEquals("aaaa", PartitionStateToken.effective(partition));
        Assertions.assertFalse(PartitionStateToken.isTainted(partition));

        // RECOVER PARTITION, as the follower replays it: the partition is tainted, as no name may be given to it
        recycleBin.replayRecoverPartition(table, partition.getId(), null);
        Assertions.assertSame(partition, table.getPartition(partition.getId()));
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        Assertions.assertNull(PartitionStateToken.effective(partition));
        // not named by a backup either
        Config.restore_state_token_track = true;
        env.namePartitionsWithoutStateToken(db, table);
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        Mockito.verify(env.getEditLog(), Mockito.never()).logSetPartitionStateToken(Mockito.any());
    }

    @Test
    public void testRecoverPartitionOnTheMasterTaints() throws Exception {
        CatalogRecycleBin recycleBin = new CatalogRecycleBin();
        name("aaaa");
        recycle(recycleBin);
        Mockito.verify(env.getEditLog(), Mockito.never()).logRecoverPartition(Mockito.any());
        recycleBin.recoverPartition(db.getId(), table, partition.getName(), -1L, null);
        Assertions.assertSame(partition, table.getPartition(partition.getId()));
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        Assertions.assertNull(PartitionStateToken.effective(partition));
        Mockito.verify(env.getEditLog(), Mockito.times(1)).logRecoverPartition(Mockito.any());

        // a partition that never had a token is tainted too, and one that is tainted stays tainted
        partition.setStateToken(null);
        recycle(recycleBin);
        recycleBin.recoverPartition(db.getId(), table, partition.getName(), -1L, null);
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        recycle(recycleBin);
        recycleBin.replayRecoverPartition(table, partition.getId(), null);
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        Assertions.assertNull(PartitionStateToken.effective(partition));
    }

    @Test
    public void testInconsistentChecksumTaints() throws Exception {
        // the replay of a finished consistency check (CheckConsistencyJob#tryFinishJob taints the same way)
        ConsistencyChecker checker = new ConsistencyChecker();
        name("aaaa");
        checker.replayFinishConsistencyCheck(new ConsistencyCheckInfo(db.getId(), table.getId(), partition.getId(),
                CatalogTestUtil.testIndexId1, CatalogTestUtil.testTabletId1, 1000L, partition.getVisibleVersion(),
                true), env);
        Assertions.assertEquals("aaaa", PartitionStateToken.effective(partition));
        checker.replayFinishConsistencyCheck(new ConsistencyCheckInfo(db.getId(), table.getId(), partition.getId(),
                CatalogTestUtil.testIndexId1, CatalogTestUtil.testTabletId1, 2000L, partition.getVisibleVersion(),
                false), env);
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
    }

    @Test
    public void testReplayBindsToTheLocalVersionTime() throws Exception {
        // the master named the partition at its version time; this frontend has another one for the same version
        // (a restore and ADMIN SET PARTITION VERSION take the current time of each frontend)
        long version = partition.getVisibleVersion();
        partition.updateVisibleVersionAndTime(version, 7777L);
        Map<Long, PartitionStateToken> tokens = Maps.newHashMap();
        tokens.put(partition.getId(), new PartitionStateToken("dddd", version, 1234L));
        env.replaySetPartitionStateToken(new PartitionStateTokenLog(db.getId(), table.getId(), tokens));
        Assertions.assertEquals("dddd", PartitionStateToken.effective(partition));
        Assertions.assertEquals(7777L, partition.getStateToken().getBoundVersionTime());
        // at another version: no name
        tokens.put(partition.getId(), new PartitionStateToken("eeee", version - 1, 1234L));
        env.replaySetPartitionStateToken(new PartitionStateTokenLog(db.getId(), table.getId(), tokens));
        Assertions.assertNull(PartitionStateToken.effective(partition));
        // an invalid or tainted token as it is
        PartitionStateToken.taint(partition);
        PartitionStateToken tainted = partition.getStateToken();
        name("ffff");
        tokens.put(partition.getId(), tainted);
        env.replaySetPartitionStateToken(new PartitionStateTokenLog(db.getId(), table.getId(), tokens));
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        // a partition that does not exist is skipped, not the others
        partition.setStateToken(PartitionStateToken.invalid());
        tokens.clear();
        tokens.put(99999L, new PartitionStateToken("gggg", version, 1234L));
        tokens.put(partition.getId(), new PartitionStateToken("hhhh", version, 1234L));
        env.replaySetPartitionStateToken(new PartitionStateTokenLog(db.getId(), table.getId(), tokens));
        Assertions.assertEquals("hhhh", PartitionStateToken.effective(partition));
    }

    // The master and an observer: the observer replays the edit log as a follower does.
    private Frontend addFrontends() {
        Deencapsulation.setField(env, "selfNode", new HostInfo("10.0.0.1", 9010));
        ConcurrentHashMap<String, Frontend> frontends = Deencapsulation.getField(env, "frontends");
        // the master itself never had a heartbeat answered: it is skipped
        frontends.put("master", new Frontend(FrontendNodeType.FOLLOWER, "master", "10.0.0.1", 9010));
        Frontend observer = new Frontend(FrontendNodeType.OBSERVER, "observer", "10.0.0.1", 9011);
        frontends.put("observer", observer);
        return observer;
    }

    @Test
    public void testBackupDoesNotNameWhileAFrontendMayNotReplayTheNames() {
        Config.restore_state_token_track = true;
        Frontend observer = addFrontends();
        partition.setStateToken(PartitionStateToken.invalid());

        // an old observer (it reports no capability): no OP_SET_PARTITION_STATE_TOKEN is logged
        Deencapsulation.setField(observer, "isAlive", true);
        Assertions.assertNotNull(env.findFrontendWithoutStateTokenLog());
        env.namePartitionsWithoutStateToken(db, table);
        Assertions.assertNull(PartitionStateToken.effective(partition));
        Mockito.verify(env.getEditLog(), Mockito.never()).logSetPartitionStateToken(Mockito.any());

        // capable but not answering the heartbeat: it may come back as an old version
        observer.setPartitionStateTokenCapability(PartitionStateToken.CAPABILITY);
        Deencapsulation.setField(observer, "isAlive", false);
        env.namePartitionsWithoutStateToken(db, table);
        Assertions.assertNull(PartitionStateToken.effective(partition));
        Mockito.verify(env.getEditLog(), Mockito.never()).logSetPartitionStateToken(Mockito.any());

        // every other frontend is alive and capable
        Deencapsulation.setField(observer, "isAlive", true);
        Assertions.assertNull(env.findFrontendWithoutStateTokenLog());
        env.namePartitionsWithoutStateToken(db, table);
        Assertions.assertNotNull(PartitionStateToken.effective(partition));
        Mockito.verify(env.getEditLog(), Mockito.times(1)).logSetPartitionStateToken(Mockito.any());
    }

    @Test
    public void testBackupOfTheMetadataOnlyRecordsNoToken() {
        Config.restore_state_token_track = true;
        name("dddd");
        BackupMeta meta = new BackupMeta(Lists.newArrayList(table), Lists.newArrayList());
        BackupJobInfo info = BackupJobInfo.fromCatalog(1L, "l", db.getFullName(), db.getId(),
                BackupContent.METADATA_ONLY, meta, Maps.newHashMap(), Maps.newHashMap());
        // the restore of it makes empty replicas at the version: a token would name data they do not have
        Assertions.assertNull(info.getOlapTableInfo(table.getName()).getPartInfo(partition.getName()).stateToken);

        Map<Long, SnapshotInfo> snapshots = Maps.newHashMap();
        for (MaterializedIndex index : partition.getMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE)) {
            for (Tablet tablet : index.getTablets()) {
                snapshots.put(tablet.getId(), new SnapshotInfo(db.getId(), table.getId(), partition.getId(),
                        index.getId(), tablet.getId(), 1L, 0, "/p", Lists.newArrayList()));
            }
        }
        info = BackupJobInfo.fromCatalog(1L, "l", db.getFullName(), db.getId(), BackupContent.ALL, meta, snapshots,
                Maps.newHashMap());
        Assertions.assertEquals("dddd",
                info.getOlapTableInfo(table.getName()).getPartInfo(partition.getName()).stateToken);
    }

    @Test
    public void testBackupRecordsNoTokenOfAPartitionTaintedDuringIt() {
        Config.restore_state_token_track = true;
        name("eeee");
        // the metadata (and the token) is copied before the snapshots are taken
        BackupJobInfo info = backupJobInfoOfTheTestTable();
        BackupJob job = backupJobOf(info);
        BackupJobInfo.BackupPartitionInfo partInfo = info.getOlapTableInfo(table.getName())
                .getPartInfo(partition.getName());

        // not tainted when all snapshots are taken: the token is kept
        job.omitStateTokenOfTaintedPartitions();
        Assertions.assertEquals("eeee", partInfo.stateToken);

        // a replica lost and recovered as an empty one at the same version before its snapshot was taken
        PartitionStateToken.taint(partition);
        job.omitStateTokenOfTaintedPartitions();
        Assertions.assertNull(partInfo.stateToken);
    }

    // The OP_INVERTED_INDEX_JOB log of a job of the partition of the test table, as a follower reads it.
    private IndexChangeJob loggedIndexChangeJob(long jobId, String state, long finishedTimeMs) {
        return GsonUtils.GSON.fromJson(String.format("{\"jobId\":%d,\"jobState\":\"%s\",\"dbId\":%d,"
                + "\"tableId\":%d,\"partitionId\":%d,\"finishedTimeMs\":%d}", jobId, state, db.getId(),
                table.getId(), partition.getId(), finishedTimeMs), IndexChangeJob.class);
    }

    @Test
    public void testAnIndexChangeJobMarksThePartitionUntilItEnds() throws Exception {
        Config.restore_state_token_track = true;
        SchemaChangeHandler schemaChangeHandler = env.getSchemaChangeHandler();
        name("aaaa");

        // created: the id of the job is pending in the token, which is not effective while it is. The partition is
        // not tainted, and the backup and the restore ask the job as well
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(1L, "WAITING_TXN", -1L));
        Assertions.assertEquals(Sets.newHashSet(1L), PartitionStateToken.getPendingIndexJobIds(partition));
        Assertions.assertTrue(PartitionStateToken.hasPendingIndexJob(partition));
        Assertions.assertNull(PartitionStateToken.effective(partition));
        Assertions.assertFalse(PartitionStateToken.isTainted(partition));
        Assertions.assertEquals(Sets.newHashSet(partition.getId()),
                schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs().get(table.getId()));
        // a backup names nothing, it would forget the job
        env.namePartitionsWithoutStateToken(db, table);
        Assertions.assertNull(PartitionStateToken.effective(partition));
        Assertions.assertEquals(Sets.newHashSet(1L), PartitionStateToken.getPendingIndexJobIds(partition));
        Mockito.verify(env.getEditLog(), Mockito.never()).logSetPartitionStateToken(Mockito.any());

        // finished: the token no longer names the files, and the partition is not tainted, so that a backup names it
        // again (and a restore of that backup keeps the partition the next time)
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(1L, "FINISHED", 5000L));
        Assertions.assertTrue(PartitionStateToken.getPendingIndexJobIds(partition).isEmpty());
        Assertions.assertFalse(PartitionStateToken.hasPendingIndexJob(partition));
        Assertions.assertNull(PartitionStateToken.effective(partition));
        Assertions.assertFalse(PartitionStateToken.isTainted(partition));
        Assertions.assertTrue(schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs().isEmpty());
        env.namePartitionsWithoutStateToken(db, table);
        Assertions.assertNotNull(PartitionStateToken.effective(partition));
        Assertions.assertNotEquals("aaaa", PartitionStateToken.effective(partition));
        Mockito.verify(env.getEditLog(), Mockito.times(1)).logSetPartitionStateToken(Mockito.any());

        // cancelled: the replicas may differ, the partition is tainted and a backup does not name it
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(2L, "WAITING_TXN", -1L));
        Assertions.assertNull(PartitionStateToken.effective(partition));
        Assertions.assertEquals(Sets.newHashSet(2L), PartitionStateToken.getPendingIndexJobIds(partition));
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(2L, "CANCELLED", 6000L));
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        Assertions.assertTrue(PartitionStateToken.getPendingIndexJobIds(partition).isEmpty());
        Assertions.assertNull(PartitionStateToken.effective(partition));
        env.namePartitionsWithoutStateToken(db, table);
        Assertions.assertNull(PartitionStateToken.effective(partition));
        Mockito.verify(env.getEditLog(), Mockito.times(1)).logSetPartitionStateToken(Mockito.any());
    }

    @Test
    public void testThePartitionIsMarkedUntilAllItsIndexChangeJobsEnd() throws Exception {
        SchemaChangeHandler schemaChangeHandler = env.getSchemaChangeHandler();
        name("aaaa");
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(1L, "WAITING_TXN", -1L));
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(2L, "WAITING_TXN", -1L));
        Assertions.assertEquals(Sets.newHashSet(1L, 2L), PartitionStateToken.getPendingIndexJobIds(partition));

        // one finishes: the other still marks the partition, which is not named by anything meanwhile
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(1L, "FINISHED", 5000L));
        Assertions.assertEquals(Sets.newHashSet(2L), PartitionStateToken.getPendingIndexJobIds(partition));
        Assertions.assertNull(PartitionStateToken.effective(partition));
        Assertions.assertFalse(PartitionStateToken.isTainted(partition));
        // a change of the token that is not by a job keeps the mark: a schema change, ADMIN SET PARTITION VERSION
        table.invalidatePartitionStateTokens();
        Assertions.assertEquals(Sets.newHashSet(2L), PartitionStateToken.getPendingIndexJobIds(partition));
        // the last one is done: nothing is pending, whichever way each of them ended
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(2L, "FINISHED", 6000L));
        Assertions.assertTrue(PartitionStateToken.getPendingIndexJobIds(partition).isEmpty());
        Assertions.assertFalse(PartitionStateToken.isTainted(partition));

        // the one that is cancelled taints the partition, and the other one that is not done is still pending
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(3L, "WAITING_TXN", -1L));
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(4L, "WAITING_TXN", -1L));
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(3L, "CANCELLED", 7000L));
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        Assertions.assertEquals(Sets.newHashSet(4L), PartitionStateToken.getPendingIndexJobIds(partition));
        // finished while the partition is tainted: it stays tainted
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(4L, "FINISHED", 8000L));
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        Assertions.assertTrue(PartitionStateToken.getPendingIndexJobIds(partition).isEmpty());
        Assertions.assertTrue(schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs().isEmpty());
    }

    @Test
    public void testTheLogOfTheCreationOfAnIndexChangeJobMayBeReplayedTwice() throws Exception {
        SchemaChangeHandler schemaChangeHandler = env.getSchemaChangeHandler();
        name("aaaa");
        // the image has the id already (the job was created before it) and the journal replays the creation
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(1L, "WAITING_TXN", -1L));
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(1L, "WAITING_TXN", -1L));
        Assertions.assertEquals(Sets.newHashSet(1L), PartitionStateToken.getPendingIndexJobIds(partition));
        // so that one end of the job is all it takes
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(1L, "FINISHED", 5000L));
        Assertions.assertFalse(PartitionStateToken.hasPendingIndexJob(partition));
        // and the end of a job that is not pending (the image did not know it) invalidates or taints as it did
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(1L, "FINISHED", 5000L));
        Assertions.assertFalse(PartitionStateToken.hasPendingIndexJob(partition));
        Assertions.assertFalse(PartitionStateToken.isTainted(partition));
        name("bbbb");
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(9L, "FINISHED", 5000L));
        Assertions.assertNull(PartitionStateToken.effective(partition));
        Assertions.assertFalse(PartitionStateToken.isTainted(partition));
        name("cccc");
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(10L, "CANCELLED", 5000L));
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        Assertions.assertFalse(PartitionStateToken.hasPendingIndexJob(partition));
    }

    @Test
    public void testThePendingIndexChangeJobsArePersistedWithTheTokenWhetherOrNotTheTokensAreTracked()
            throws Exception {
        // the mark is made and removed as a taint is, the switch is for the names given only
        Config.restore_state_token_track = false;
        SchemaChangeHandler schemaChangeHandler = env.getSchemaChangeHandler();
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(7L, "WAITING_TXN", -1L));
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(5L, "WAITING_TXN", -1L));
        Assertions.assertEquals(Sets.newHashSet(7L, 5L), PartitionStateToken.getPendingIndexJobIds(partition));
        Assertions.assertTrue(GsonUtils.GSON.toJson(partition.getStateToken()).contains("\"pij\":[7,5]"),
                GsonUtils.GSON.toJson(partition.getStateToken()));

        // the image: the jobs are not in it, the token is
        Partition image = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(partition), Partition.class);
        Assertions.assertEquals(Sets.newHashSet(7L, 5L), PartitionStateToken.getPendingIndexJobIds(image));
        Assertions.assertNull(PartitionStateToken.effective(image));
        Assertions.assertFalse(PartitionStateToken.isTainted(image));
        Assertions.assertTrue(PartitionStateToken.isTaintedOrHasPendingIndexJob(image));
        // that has no name to give or to lose, and is not changed by the ends of the jobs it does not know
        PartitionStateToken.invalidateAfterIndexJob(image, 8L);
        Assertions.assertEquals(Sets.newHashSet(7L, 5L), PartitionStateToken.getPendingIndexJobIds(image));
        // the end of the jobs removes them from the token that was read
        PartitionStateToken.invalidateAfterIndexJob(image, 7L);
        PartitionStateToken.taintAfterIndexJob(image, 5L);
        Assertions.assertFalse(PartitionStateToken.hasPendingIndexJob(image));
        Assertions.assertTrue(PartitionStateToken.isTainted(image));
        // the token of the image is not the one of the partition that was written: it was copied, not changed
        Assertions.assertEquals(Sets.newHashSet(7L, 5L), PartitionStateToken.getPendingIndexJobIds(partition));

        // a token that has no pending job is as it was before the field was added: the field is not there
        name("aaaa");
        Assertions.assertFalse(GsonUtils.GSON.toJson(partition.getStateToken()).contains("pij"));
        PartitionStateToken.addPendingIndexJob(partition, 1L);
        PartitionStateToken.invalidateAfterIndexJob(partition, 1L);
        Assertions.assertFalse(GsonUtils.GSON.toJson(partition.getStateToken()).contains("pij"));
        PartitionStateToken.addPendingIndexJob(partition, 1L);
        PartitionStateToken.taintAfterIndexJob(partition, 1L);
        Assertions.assertFalse(GsonUtils.GSON.toJson(partition.getStateToken()).contains("pij"));
        // and a token that an older frontend wrote has none pending
        PartitionStateToken old = GsonUtils.GSON.fromJson("{\"tk\":\"aaaa\",\"bv\":2,\"bt\":1000}",
                PartitionStateToken.class);
        Partition oldPartition = addPartition(80003L);
        oldPartition.setStateToken(old);
        Assertions.assertFalse(PartitionStateToken.hasPendingIndexJob(oldPartition));
        Assertions.assertTrue(PartitionStateToken.getPendingIndexJobIds(oldPartition).isEmpty());
    }

    @Test
    public void testAnIndexChangeJobOfAPartitionWithoutATokenMarksIt() throws Exception {
        SchemaChangeHandler schemaChangeHandler = env.getSchemaChangeHandler();
        // never named (the tokens were not tracked): the mark is the token, with no name
        partition.setStateToken(null);
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(1L, "WAITING_TXN", -1L));
        Assertions.assertEquals(Sets.newHashSet(1L), PartitionStateToken.getPendingIndexJobIds(partition));
        Assertions.assertNull(PartitionStateToken.effective(partition));
        Assertions.assertFalse(PartitionStateToken.isTainted(partition));
        // finished: it is invalidated, as the end of a job does, and it is not EMPTY at the initial version
        schemaChangeHandler.replayIndexChangeJob(loggedIndexChangeJob(1L, "FINISHED", 5000L));
        Assertions.assertFalse(PartitionStateToken.hasPendingIndexJob(partition));
        Assertions.assertNotNull(partition.getStateToken());
        Assertions.assertTrue(partition.getStateToken().isBad());
        Assertions.assertNull(PartitionStateToken.effective(partition));
    }

    @Test
    public void testAWriteGivesNoTokenToAPartitionWithAnIndexChangeJobThatIsNotDone() throws Exception {
        Config.restore_state_token_track = true;
        name("aaaa");
        DatabaseTransactionMgr databaseTransactionMgr = Deencapsulation.invoke(env.getGlobalTransactionMgr(),
                "getDatabaseTransactionMgr", db.getId());
        long next = partition.getVisibleVersion() + 1;

        // no job: the write gives the partition a new name
        TransactionState named = ccrCommitted(next);
        Deencapsulation.invoke(databaseTransactionMgr, "assignStateTokens", named, db);
        PartitionCommitInfo namedInfo = named.getIdToTableCommitInfos().get(table.getId())
                .getIdToPartitionCommitInfo().get(partition.getId());
        Assertions.assertEquals("aaaa", namedInfo.getPrevStateToken());
        Assertions.assertNotNull(namedInfo.getStateToken());

        // a job that is not done: the write gives none, the token is not replaced and the job stays pending
        PartitionStateToken.addPendingIndexJob(partition, 1L);
        TransactionState unnamed = ccrCommitted(next);
        Deencapsulation.invoke(databaseTransactionMgr, "assignStateTokens", unnamed, db);
        PartitionCommitInfo unnamedInfo = unnamed.getIdToTableCommitInfos().get(table.getId())
                .getIdToPartitionCommitInfo().get(partition.getId());
        Assertions.assertNull(unnamedInfo.getPrevStateToken());
        Assertions.assertNull(unnamedInfo.getStateToken());
        Assertions.assertEquals(Sets.newHashSet(1L), PartitionStateToken.getPendingIndexJobIds(partition));

        // the job is done: the partition has no name, and the next write gives it one
        PartitionStateToken.invalidateAfterIndexJob(partition, 1L);
        TransactionState afterTheJob = ccrCommitted(next);
        Deencapsulation.invoke(databaseTransactionMgr, "assignStateTokens", afterTheJob, db);
        PartitionCommitInfo afterTheJobInfo = afterTheJob.getIdToTableCommitInfos().get(table.getId())
                .getIdToPartitionCommitInfo().get(partition.getId());
        Assertions.assertNull(afterTheJobInfo.getPrevStateToken());
        Assertions.assertNotNull(afterTheJobInfo.getStateToken());
    }

    @Test
    public void testVisibleWriteCommittedBeforeIndexJobKeepsPendingIndexJob() throws Exception {
        // A transaction committed before an inverted index job was created already has a state token assigned
        // (BUILD INDEX waits for prior transactions up to watershedTxnId to become visible). When that transaction
        // becomes visible, updateCatalogAfterVisible must not overwrite the pending index job mark.
        Config.restore_state_token_track = true;
        name("aaaa");
        DatabaseTransactionMgr databaseTransactionMgr = Deencapsulation.invoke(env.getGlobalTransactionMgr(),
                "getDatabaseTransactionMgr", db.getId());
        long next = partition.getVisibleVersion() + 1;

        TransactionState txn = ccrCommitted(next);
        Deencapsulation.invoke(databaseTransactionMgr, "assignStateTokens", txn, db);
        PartitionCommitInfo commitInfo = txn.getIdToTableCommitInfos().get(table.getId())
                .getIdToPartitionCommitInfo().get(partition.getId());
        Assertions.assertNotNull(commitInfo.getStateToken());

        // IndexChangeJob is created before txn publishes and marks the partition with its pending job id.
        PartitionStateToken.addPendingIndexJob(partition, 7L);
        Deencapsulation.invoke(databaseTransactionMgr, "updateCatalogAfterVisible", txn, db,
                Maps.newHashMap(), Maps.newHashMap());

        Assertions.assertEquals(next, partition.getVisibleVersion());
        Assertions.assertEquals(Sets.newHashSet(7L), PartitionStateToken.getPendingIndexJobIds(partition));
        Assertions.assertNull(PartitionStateToken.effective(partition));
    }

    @Test
    public void testALostReplicaTaintsAPartitionWithAnIndexChangeJobThatIsNotDone() {
        // the name that the job keeps from being given out is lost as well, and the job stays pending
        long backendId = CatalogTestUtil.testBackendId1;
        long tabletId = CatalogTestUtil.testTabletId1;
        Replica replica = Env.getCurrentInvertedIndex().getReplica(tabletId, backendId);
        name("aaaa");
        PartitionStateToken.addPendingIndexJob(partition, 1L);
        Assertions.assertNull(PartitionStateToken.effective(partition));
        Assertions.assertEquals("aaaa", PartitionStateToken.effectiveIgnoringPendingIndexJobs(partition));
        env.taintPartitionOfLostReplica(partition, tabletId, backendId, replica);
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        Assertions.assertEquals(Sets.newHashSet(1L), PartitionStateToken.getPendingIndexJobIds(partition));
        Mockito.verify(env.getEditLog(), Mockito.times(1)).logSetReplicaStatus(Mockito.any());

        // the job of a partition that has no name to lose changes nothing: it is not touched
        Partition unnamed = addPartition(80002L);
        unnamed.updateVisibleVersionAndTime(2, 1000);
        PartitionStateToken.addPendingIndexJob(unnamed, 2L);
        env.taintPartitionOfLostReplica(unnamed, tabletId, backendId, replica);
        Assertions.assertFalse(PartitionStateToken.isTainted(unnamed));
        Mockito.verify(env.getEditLog(), Mockito.times(1)).logSetReplicaStatus(Mockito.any());
    }

    @Test
    public void testALostReplicaTaintsAPartitionWithPendingIndexJobAfterWriteInvalidatedToken() throws Exception {
        boolean oldTrack = Config.restore_state_token_track;
        Config.restore_state_token_track = true;
        try {
            long backendId = CatalogTestUtil.testBackendId1;
            long tabletId = CatalogTestUtil.testTabletId1;
            Replica replica = Env.getCurrentInvertedIndex().getReplica(tabletId, backendId);
            name("aaaa");
            PartitionStateToken.addPendingIndexJob(partition, 1L);
            // A normal write advances visibleVersion while the index job is pending: effectiveIgnoringPendingIndexJobs
            // becomes null because boundVersion no longer matches visibleVersion, yet the partition still has data
            // and a pending index job.
            partition.updateVisibleVersionAndTime(partition.getVisibleVersion() + 1, 2000L);
            Assertions.assertNull(PartitionStateToken.effectiveIgnoringPendingIndexJobs(partition));

            env.taintPartitionOfLostReplica(partition, tabletId, backendId, replica);
            Assertions.assertTrue(PartitionStateToken.isTainted(partition));
            Assertions.assertEquals(Sets.newHashSet(1L), PartitionStateToken.getPendingIndexJobIds(partition));
            ArgumentCaptor<SetReplicaStatusOperationLog> logs = ArgumentCaptor.forClass(
                    SetReplicaStatusOperationLog.class);
            Mockito.verify(env.getEditLog(), Mockito.times(1)).logSetReplicaStatus(logs.capture());

            // Calling again while already tainted must not emit a duplicate edit log.
            env.taintPartitionOfLostReplica(partition, tabletId, backendId, replica);
            Mockito.verify(env.getEditLog(), Mockito.times(1)).logSetReplicaStatus(Mockito.any());

            // Follower replay unconditionally taints the partition even if tracking is off on the follower.
            Config.restore_state_token_track = false;
            partition.setStateToken(new PartitionStateToken("aaaa", partition.getVisibleVersion() - 1, 1000L));
            PartitionStateToken.addPendingIndexJob(partition, 1L);
            env.replaySetReplicaStatus(logs.getValue());
            Assertions.assertTrue(PartitionStateToken.isTainted(partition));
            Assertions.assertEquals(Sets.newHashSet(1L), PartitionStateToken.getPendingIndexJobIds(partition));

            // With tracking off, a pending index job whose earlier token is still present also taints on master.
            partition.setStateToken(new PartitionStateToken("aaaa", partition.getVisibleVersion() - 1, 1000L));
            PartitionStateToken.addPendingIndexJob(partition, 1L);
            env.taintPartitionOfLostReplica(partition, tabletId, backendId, replica);
            Assertions.assertTrue(PartitionStateToken.isTainted(partition));
            Mockito.verify(env.getEditLog(), Mockito.times(2)).logSetReplicaStatus(Mockito.any());

            // Once the index job finishes, the taint must remain so the partition cannot be named as clean.
            PartitionStateToken.invalidateAfterIndexJob(partition, 1L);
            Assertions.assertTrue(PartitionStateToken.isTainted(partition));
            Assertions.assertFalse(PartitionStateToken.hasPendingIndexJob(partition));
            Assertions.assertNull(backupJobInfoOfTheTestTable().getOlapTableInfo(table.getName())
                    .getPartInfo(partition.getName()).stateToken);

            // With tracking on, a non-empty partition without pij whose token was invalidated (e.g. rollup) is
            // also tainted on replica loss so subsequent backups cannot name it as clean.
            Config.restore_state_token_track = true;
            partition.setStateToken(PartitionStateToken.invalid());
            env.taintPartitionOfLostReplica(partition, tabletId, backendId, replica);
            Assertions.assertTrue(PartitionStateToken.isTainted(partition));
            Mockito.verify(env.getEditLog(), Mockito.times(3)).logSetReplicaStatus(Mockito.any());
        } finally {
            Config.restore_state_token_track = oldTrack;
        }
    }

    @Test
    public void testBackupRecordsNoTokenOfAPartitionWithAnIndexChangeJobThatIsNotDone() {
        Config.restore_state_token_track = true;
        name("gggg");
        BackupJobInfo info = backupJobInfoOfTheTestTable();
        BackupJob job = backupJobOf(info);
        BackupJobInfo.BackupPartitionInfo partInfo = info.getOlapTableInfo(table.getName())
                .getPartInfo(partition.getName());
        Assertions.assertEquals("gggg", partInfo.stateToken);

        // a job that is created after the token was copied, and before the snapshots are all taken
        PartitionStateToken.addPendingIndexJob(partition, 1L);
        job.omitStateTokenOfTaintedPartitions();
        Assertions.assertNull(partInfo.stateToken);

        // a job that is there when the metadata is copied: no token to copy
        Assertions.assertNull(backupJobInfoOfTheTestTable().getOlapTableInfo(table.getName())
                .getPartInfo(partition.getName()).stateToken);
        // and that is done by then
        PartitionStateToken.invalidateAfterIndexJob(partition, 1L);
        Assertions.assertNull(backupJobInfoOfTheTestTable().getOlapTableInfo(table.getName())
                .getPartInfo(partition.getName()).stateToken);
        name("hhhh");
        Assertions.assertEquals("hhhh", backupJobInfoOfTheTestTable().getOlapTableInfo(table.getName())
                .getPartInfo(partition.getName()).stateToken);
    }

    // the metadata of the test table that a backup copies, and the snapshots of its tablets
    private BackupJobInfo backupJobInfoOfTheTestTable() {
        BackupMeta meta = new BackupMeta(Lists.newArrayList(table), Lists.newArrayList());
        Map<Long, SnapshotInfo> snapshots = Maps.newHashMap();
        for (MaterializedIndex index : partition.getMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE)) {
            for (Tablet tablet : index.getTablets()) {
                snapshots.put(tablet.getId(), new SnapshotInfo(db.getId(), table.getId(), partition.getId(),
                        index.getId(), tablet.getId(), 1L, 0, "/p", Lists.newArrayList()));
            }
        }
        return BackupJobInfo.fromCatalog(1L, "l", db.getFullName(), db.getId(), BackupContent.ALL, meta, snapshots,
                Maps.newHashMap());
    }

    private BackupJob backupJobOf(BackupJobInfo info) {
        BackupJob job = new BackupJob();
        Deencapsulation.setField(job, "env", env);
        Deencapsulation.setField(job, "dbId", db.getId());
        Deencapsulation.setField(job, "jobInfo", info);
        return job;
    }

    // a new partition of the test table, at the initial version
    private Partition addPartition(long id) {
        Partition p = new Partition(id, "p" + id, new MaterializedIndex(id + 100000L,
                MaterializedIndex.IndexState.NORMAL), new RandomDistributionInfo(1));
        table.addPartition(p);
        return p;
    }

    @Test
    public void testReplayOfTheNames() throws Exception {
        Map<Long, PartitionStateToken> tokens = Maps.newHashMap();
        tokens.put(partition.getId(), new PartitionStateToken("cccc", partition.getVisibleVersion(),
                partition.getVisibleVersionTime()));
        // through the serialized form, as a follower reads it
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        new PartitionStateTokenLog(db.getId(), table.getId(), tokens).write(new DataOutputStream(bytes));
        PartitionStateTokenLog log = PartitionStateTokenLog.read(
                new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        Assertions.assertEquals(db.getId(), log.getDbId());
        Assertions.assertEquals(table.getId(), log.getTableId());

        partition.setStateToken(PartitionStateToken.invalid());
        env.replaySetPartitionStateToken(log);
        Assertions.assertEquals("cccc", PartitionStateToken.effective(partition));

        // Item 4 (P2): Replaying OP_SET_PARTITION_STATE_TOKEN from an older master must not overwrite a local taint
        // (e.g. RECOVER PARTITION taints on new follower while old master only invalidated) or a pending index job.
        PartitionStateToken.taint(partition);
        env.replaySetPartitionStateToken(log);
        Assertions.assertTrue(PartitionStateToken.isTainted(partition));
        Assertions.assertNull(PartitionStateToken.effective(partition));

        partition.setStateToken(null);
        PartitionStateToken.addPendingIndexJob(partition, 17L);
        env.replaySetPartitionStateToken(log);
        Assertions.assertEquals(Sets.newHashSet(17L), PartitionStateToken.getPendingIndexJobIds(partition));
        Assertions.assertNull(PartitionStateToken.effective(partition));
    }

    @Test
    public void testCcrNotContinuousIsToldBeforeTheTransactionIsVisible() {
        // ccr-syncer commits with only_commit: the commit returns before the transaction is visible
        name("src4");
        long next = partition.getVisibleVersion() + 1;
        TransactionState transactionState = ccrCommitted(next);
        // not a CCR increment
        Assertions.assertTrue(transactionState.getCcrNotContinuousPartitionIdsBeforeVisible(db).isEmpty());
        // the partition has the token the source had before the write: it will adopt
        Map<Long, TransactionState.CcrPartitionSource> sources = Maps.newHashMap();
        sources.put(partition.getId(), new TransactionState.CcrPartitionSource(101L, next, "src4", "src5"));
        transactionState.setCcrPartitionSources(sources);
        Assertions.assertTrue(transactionState.getCcrNotContinuousPartitionIdsBeforeVisible(db).isEmpty());
        // it has another one
        name("local4");
        Assertions.assertEquals(Lists.newArrayList(partition.getId()),
                transactionState.getCcrNotContinuousPartitionIdsBeforeVisible(db));
        // a transaction before this one is not visible yet and may change the token: not told this time
        Assertions.assertTrue(ccrCommittedFrom(next + 1, sources).getCcrNotContinuousPartitionIdsBeforeVisible(db)
                .isEmpty());
        // tainted: no token to continue
        name("src4");
        PartitionStateToken.taint(partition);
        Assertions.assertEquals(Lists.newArrayList(partition.getId()),
                transactionState.getCcrNotContinuousPartitionIdsBeforeVisible(db));
    }

    private TransactionState ccrCommittedFrom(long version, Map<Long, TransactionState.CcrPartitionSource> sources) {
        TransactionState transactionState = ccrCommitted(version);
        transactionState.setCcrPartitionSources(sources);
        return transactionState;
    }

    // a committed transaction that writes the version into the partition of the test table
    private TransactionState ccrCommitted(long version) {
        TransactionState transactionState = new TransactionState(db.getId(), Lists.newArrayList(table.getId()),
                3000, "label_ccr", new TUniqueId(1, 2), LoadJobSourceType.BACKEND_STREAMING,
                new TxnCoordinator(TxnSourceType.BE, 0, "127.0.0.1", System.currentTimeMillis()), 50000L,
                60 * 1000L);
        TableCommitInfo tableCommitInfo = new TableCommitInfo(table.getId());
        tableCommitInfo.addPartitionCommitInfo(new PartitionCommitInfo(partition.getId(), "", version, 1000L,
                false));
        transactionState.putIdToTableCommitInfo(table.getId(), tableCommitInfo);
        return transactionState;
    }
}
