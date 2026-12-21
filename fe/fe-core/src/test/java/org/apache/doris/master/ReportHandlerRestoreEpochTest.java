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

package org.apache.doris.master;

import org.apache.doris.backup.BackupHandler;
import org.apache.doris.backup.RestoreJob;
import org.apache.doris.binlog.BinlogGcer;
import org.apache.doris.binlog.BinlogManager;
import org.apache.doris.binlog.BinlogTestUtils;
import org.apache.doris.binlog.BinlogTombstone;
import org.apache.doris.binlog.DBBinlog;
import org.apache.doris.catalog.BinlogConfig;
import org.apache.doris.catalog.CatalogTestUtil;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FakeEditLog;
import org.apache.doris.catalog.FakeEnv;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Partition.PartitionState;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletInvertedIndex;
import org.apache.doris.catalog.TabletMeta;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeMetaVersion;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.meta.MetaContext;
import org.apache.doris.task.BinlogGcTask;
import org.apache.doris.thrift.TBinlog;
import org.apache.doris.thrift.TBinlogType;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TTablet;
import org.apache.doris.thrift.TTabletGcBinlogInfo;
import org.apache.doris.thrift.TTabletInfo;

import com.google.common.collect.LinkedHashMultimap;
import com.google.common.collect.LinkedListMultimap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.transport.TMemoryBuffer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Tests BE tablet report calibration of {@link Partition#getRestoreEpoch()} after an FE-only downgrade
 * that wrote an image without {@code Partition.rse} and a subsequent re-upgrade, as well as the guard
 * against premature calibration while a {@link RestoreJob} is active.
 */
public class ReportHandlerRestoreEpochTest {
    private FakeEnv fakeEnv;
    private FakeEditLog fakeEditLog;
    private Env env;
    private Database db;
    private OlapTable table;
    private Partition partition;
    private Tablet tablet;
    private Replica replica;
    private long backendId;

    @BeforeEach
    public void setUp() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        env = CatalogTestUtil.createTestCatalog();
        MetaContext metaContext = new MetaContext();
        metaContext.setMetaVersion(FeMetaVersion.VERSION_CURRENT);
        metaContext.setThreadLocalInfo();
        FakeEnv.setEnv(env);
        db = env.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        table = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        partition = table.getPartition(CatalogTestUtil.testPartitionId1);
        MaterializedIndex baseIndex = partition.getBaseIndex();
        tablet = baseIndex.getTablets().get(0);
        replica = tablet.getReplicas().get(0);
        backendId = replica.getBackendIdWithoutException();
    }

    private Map<Long, TTablet> buildBackendTablets(Long restoreEpoch) {
        TTabletInfo info = new TTabletInfo();
        info.setTabletId(tablet.getId());
        info.setSchemaHash(table.getSchemaHashByIndexId(partition.getBaseIndex().getId()));
        info.setVersion(replica.getVersion());
        info.setVersionHash(0L);
        info.setRowCount(0L);
        info.setDataSize(0L);
        info.setPartitionId(partition.getId());
        info.setReplicaId(replica.getId());
        info.setUsed(true);
        if (restoreEpoch != null) {
            info.setRestoreEpoch(restoreEpoch);
        }
        TTablet tTablet = new TTablet();
        tTablet.setTabletInfos(Collections.singletonList(info));
        return Collections.singletonMap(tablet.getId(), tTablet);
    }

    private Map<Long, Map<Long, Map<Long, Long>>> collectRestoreEpochsViaInvertedIndex(
            Map<Long, TTablet> backendTablets) {
        TabletInvertedIndex invertedIndex = new TabletInvertedIndex();
        TabletMeta meta = new TabletMeta(db.getId(), table.getId(), partition.getId(),
                partition.getBaseIndex().getId(),
                table.getSchemaHashByIndexId(partition.getBaseIndex().getId()),
                TStorageMedium.HDD);
        invertedIndex.addTablet(tablet.getId(), meta);
        invertedIndex.addReplica(tablet.getId(), replica);

        Map<Long, Map<Long, Map<Long, Long>>> partitionRestoreEpochs = Maps.newHashMap();
        invertedIndex.tabletReport(backendId, backendTablets, Maps.newHashMap(), Maps.newHashMap(),
                LinkedListMultimap.create(), LinkedListMultimap.create(), Sets.newConcurrentHashSet(),
                LinkedListMultimap.create(), Maps.newConcurrentMap(), Maps.newHashMap(),
                LinkedHashMultimap.create(), LinkedListMultimap.create(), Lists.newArrayList(),
                Lists.newArrayList(), Lists.newArrayList(), partitionRestoreEpochs);
        return partitionRestoreEpochs;
    }

    @Test
    public void testRefusesCalibrationDuringActiveRestoreJobOrNonNormalState() {
        partition.setRestoreEpoch(null);
        Map<Long, Map<Long, Map<Long, Long>>> reported =
                collectRestoreEpochsViaInvertedIndex(buildBackendTablets(5000L));
        Assertions.assertEquals(Long.valueOf(5000L),
                reported.get(db.getId()).get(table.getId()).get(partition.getId()));

        // 1. Active (non-done) RestoreJob on db -> must NOT calibrate (prevents COMMITTING race).
        BackupHandler mockBackupHandler = Mockito.mock(BackupHandler.class);
        RestoreJob activeJob = Mockito.mock(RestoreJob.class);
        Mockito.when(activeJob.isDone()).thenReturn(false);
        Mockito.when(mockBackupHandler.getJob(db.getId())).thenReturn(activeJob);
        BackupHandler oldBackupHandler = Deencapsulation.getField(env, "backupHandler");
        Deencapsulation.setField(env, "backupHandler", mockBackupHandler);
        try {
            ReportHandler.calibratePartitionRestoreEpochs(backendId, reported);
            Assertions.assertNull(partition.getRestoreEpoch());

            // 2. RestoreJob done, but table is still RESTORE -> must NOT calibrate.
            Mockito.when(activeJob.isDone()).thenReturn(true);
            table.setState(OlapTableState.RESTORE);
            ReportHandler.calibratePartitionRestoreEpochs(backendId, reported);
            Assertions.assertNull(partition.getRestoreEpoch());

            // 3. Table NORMAL, but partition is still RESTORE -> must NOT calibrate.
            table.setState(OlapTableState.NORMAL);
            partition.setState(PartitionState.RESTORE);
            ReportHandler.calibratePartitionRestoreEpochs(backendId, reported);
            Assertions.assertNull(partition.getRestoreEpoch());

            // 4. Both table and partition NORMAL and job done -> calibrates to 5000.
            partition.setState(PartitionState.NORMAL);
            ReportHandler.calibratePartitionRestoreEpochs(backendId, reported);
            Assertions.assertEquals(Long.valueOf(5000L), partition.getRestoreEpoch());

            // 5. Lower reported epoch must never move Partition.restoreEpoch backwards.
            Map<Long, Map<Long, Map<Long, Long>>> lowerReported =
                    collectRestoreEpochsViaInvertedIndex(buildBackendTablets(4000L));
            ReportHandler.calibratePartitionRestoreEpochs(backendId, lowerReported);
            Assertions.assertEquals(Long.valueOf(5000L), partition.getRestoreEpoch());
        } finally {
            table.setState(OlapTableState.NORMAL);
            partition.setState(PartitionState.NORMAL);
            Deencapsulation.setField(env, "backupHandler", oldBackupHandler);
        }
    }

    @Test
    public void testDowngradeOldImageReupgradeCalibratesEpochAndRecyclesNewWritesOnly() throws Exception {
        boolean oldBinlog = Config.enable_feature_binlog;
        BinlogConfig oldDbBinlog = db.getBinlogConfig();
        try {
            Config.enable_feature_binlog = true;
            Deencapsulation.setField(db, "binlogConfig",
                    new BinlogConfig(true, 1L, Long.MAX_VALUE, Long.MAX_VALUE));
            partition.updateVisibleVersion(20L);
            // Simulate FE-only downgrade writing an old image (strips Partition.rse and Partition.vrcs,
            // and writes db dummy binlog without binlog_gc_untracked_commit_seq).
            partition.setVersionResetCommitSeq(null);
            partition.setRestoreEpoch(null);

            TBinlog dbDummy = new TBinlog();
            dbDummy.setType(TBinlogType.DUMMY);
            dbDummy.setDbId(db.getId());
            dbDummy.setBelong(-1L);
            dbDummy.setCommitSeq(-1L);
            TBinlog preDowngradeUpsert = BinlogTestUtils.newUpsertBinlog(
                    db.getId(), table.getId(), 100L, 100L, partition.getId(), 15L);

            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            try (DataOutputStream dos = new DataOutputStream(baos)) {
                dos.writeInt(2);
                writeTBinlog(dos, dbDummy);
                writeTBinlog(dos, preDowngradeUpsert);
            }

            BinlogManager manager = new BinlogManager();
            manager.read(new DataInputStream(new ByteArrayInputStream(baos.toByteArray())), 0L, 120L);
            DBBinlog dbBinlog = Deencapsulation.invoke(manager, "getDbBinlog", db.getId());
            Assertions.assertNotNull(dbBinlog);
            Assertions.assertEquals(120L, dbBinlog.getUntrackedGcCommitSeq());

            // BE still has restore_epoch=5000 from pre-downgrade overwrite restore and reports it on heartbeat.
            Map<Long, Map<Long, Map<Long, Long>>> reported =
                    collectRestoreEpochsViaInvertedIndex(buildBackendTablets(5000L));
            ReportHandler.calibratePartitionRestoreEpochs(backendId, reported);
            Assertions.assertEquals(Long.valueOf(5000L), partition.getRestoreEpoch());

            // Post-upgrade write arrives at commitSeq=200 > untrackedGcCommitSeq(120), version=20.
            TBinlog postUpgradeUpsert = BinlogTestUtils.newUpsertBinlog(
                    db.getId(), table.getId(), 200L, 200L, partition.getId(), 20L);
            dbBinlog.addBinlog(postUpgradeUpsert, null);

            // Expire pre-downgrade upsert (commitSeq=100 <= 120) -> skipped, never sent to BE.
            BinlogTombstone preTombstone = dbBinlog.gc(1L);
            Assertions.assertNotNull(preTombstone);
            Assertions.assertTrue(preTombstone.getTableVersionMap().isEmpty());

            // Expire post-upgrade upsert (commitSeq=200 > 120) -> sent to BE with calibrated restore_epoch=5000,
            // so BE recycles it instead of permanently skipping.
            BinlogTombstone postTombstone = dbBinlog.gc(10L);
            Assertions.assertNotNull(postTombstone);
            Map<Long, BinlogGcTask> gcTasks = Maps.newHashMap();
            Deencapsulation.invoke(new BinlogGcer(), "sendTableGcInfoToBe",
                    gcTasks, table, postTombstone.getTableVersionMap().get(table.getId()),
                    postTombstone.getPartitionCommitSeqMap());
            Assertions.assertFalse(gcTasks.isEmpty());
            for (BinlogGcTask task : gcTasks.values()) {
                List<TTabletGcBinlogInfo> infos = task.toThrift().getTabletGcBinlogInfos();
                Assertions.assertEquals(1, infos.size());
                Assertions.assertEquals(20L, infos.get(0).getVersion());
                Assertions.assertEquals(5000L, infos.get(0).getRestoreEpoch());
                // A subsequent new overwrite restore (jobId=6000 > 5000) still rejects in-flight tasks with 5000.
                Assertions.assertTrue(6000L > infos.get(0).getRestoreEpoch());
            }
        } finally {
            Deencapsulation.setField(db, "binlogConfig", oldDbBinlog);
            Config.enable_feature_binlog = oldBinlog;
        }
    }

    private static void writeTBinlog(DataOutputStream dos, TBinlog binlog) throws Exception {
        TMemoryBuffer buffer = new TMemoryBuffer(256);
        binlog.write(new TBinaryProtocol(buffer));
        byte[] bytes = buffer.getArray();
        int len = buffer.length();
        dos.writeInt(len);
        dos.write(bytes, 0, len);
    }
}
