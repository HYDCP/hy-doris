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

package org.apache.doris.binlog;

import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexState;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Replica.ReplicaState;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.task.BinlogGcTask;
import org.apache.doris.thrift.TBinlog;
import org.apache.doris.thrift.TTabletGcBinlogInfo;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;

// The partitions of the UPSERT binlogs recycled by the master are told to BE by BinlogGcer, which must not tell BE the
// versions of a partition before the partition was reset to a lower version (by a restore or ADMIN SET PARTITION
// VERSION): the binlogs of the versions after the reset are still retained by FE, and BE must keep them for the
// syncers.
public class BinlogGcerTest {
    private long dbId = 10000;
    private long tableId = 20000;
    private long baseNum = 30000L;

    private long partitionA = 50001L;
    private long partitionB = 50002L;
    private long partitionC = 50003L;
    private long tabletA = 60001L;
    private long tabletB = 60002L;
    // every tablet has a replica on each of the two backends
    private long backend1 = 70001L;
    private long backend2 = 70002L;

    private OlapTable table;
    private Partition a;
    private Partition b;

    @Before
    public void setUp() {
        a = newPartition(partitionA, tabletA);
        b = newPartition(partitionB, tabletB);
        table = new OlapTable();
        table.addPartition(a);
        table.addPartition(b);
    }

    // Case 1 of the review: A is reset to v5 after v100, and its binlogs of v99, v100 and v6 are recycled in the
    // same round while v7 is retained. BE is told v6, not v100, otherwise it deletes the binlogs of v6 and v7.
    @Test
    public void testOldAndNewVersionsOfPartitionRecycledInSameRound() {
        a.updateVisibleVersion(7);
        // the reset is after the binlog of v100
        a.setVersionResetCommitSeq(baseNum + 1);

        assertGcTablets(gc(Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 99),
                newUpsertBinlog(baseNum + 1, partitionA, 100),
                newUpsertBinlog(baseNum + 2, partitionA, 6),
                newUpsertBinlog(baseNum + 3, partitionA, 7)), baseNum + 2),
                tabletA, 6);
    }

    // Case 2 of the review: only the old version of A (v100) and B are recycled while the new version of A (v6) is
    // still retained: BE is told nothing about A, whose binlogs of v6 are not recycled by FE, but B as usual.
    @Test
    public void testOnlyOldVersionOfPartitionRecycledWithOtherPartition() {
        b.updateVisibleVersion(2);
        a.updateVisibleVersion(6);
        // the reset is after the binlog of v100, before or after the binlog of B
        for (long versionResetCommitSeq : new long[] {baseNum, baseNum + 1}) {
            a.setVersionResetCommitSeq(versionResetCommitSeq);

            assertGcTablets("versionResetCommitSeq: " + versionResetCommitSeq, gc(Lists.newArrayList(
                    newUpsertBinlog(baseNum, partitionA, 100),
                    newUpsertBinlog(baseNum + 1, partitionB, 2),
                    newUpsertBinlog(baseNum + 2, partitionA, 6)), baseNum + 1),
                    tabletB, 2);
        }
    }

    // The writes after the reset go past the old version: the old version of A (v100) is recycled while all the
    // versions after the reset (v6 ... v150) are retained, BE is told nothing.
    @Test
    public void testOnlyOldVersionOfPartitionRecycledWithNewVersionsRetained() {
        a.updateVisibleVersion(150);
        a.setVersionResetCommitSeq(baseNum);

        List<TBinlog> binlogs = Lists.newArrayList(newUpsertBinlog(baseNum, partitionA, 100));
        for (int i = 1; i <= 145; ++i) {
            binlogs.add(newUpsertBinlog(baseNum + i, partitionA, 5 + i));
        }

        assertGcTablets(gc(binlogs, baseNum));
    }

    // A is reset twice. Only the last reset is kept as the boundary, which is after all the binlogs before it, so
    // the versions before the first reset are before it too. Only the versions after the last reset are told.
    @Test
    public void testPartitionResetMoreThanOnce() {
        // v50 v51 (reset to v5) v6 v7 (reset to v3) v4 v5
        List<TBinlog> binlogs = Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 50),
                newUpsertBinlog(baseNum + 1, partitionA, 51),
                newUpsertBinlog(baseNum + 2, partitionA, 6),
                newUpsertBinlog(baseNum + 3, partitionA, 7),
                newUpsertBinlog(baseNum + 4, partitionA, 4),
                newUpsertBinlog(baseNum + 5, partitionA, 5));
        a.updateVisibleVersion(5);
        a.setVersionResetCommitSeq(baseNum + 3);

        // up to v51: before the first reset
        assertGcTablets("up to v51", gc(binlogs, baseNum + 1));
        // up to v7: before the last reset
        assertGcTablets("up to v7", gc(binlogs, baseNum + 3));
        // up to v4 and v5: after the last reset
        assertGcTablets("up to v4", gc(binlogs, baseNum + 4), tabletA, 4);
        assertGcTablets("up to v5", gc(binlogs, baseNum + 5), tabletA, 5);
    }

    // The boundary is the largest journal id when the partition is reset, so it is not before the commit seq of any
    // binlog written before the reset, but the first binlogs after the reset may be not after it either. They are
    // skipped as the ones before the reset: nothing is deleted by mistake.
    @Test
    public void testBinlogsNotAfterVersionResetCommitSeqAreSkipped() {
        a.updateVisibleVersion(7);
        a.setVersionResetCommitSeq(baseNum + 1);
        List<TBinlog> binlogs = Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 100),
                newUpsertBinlog(baseNum + 1, partitionA, 6),
                newUpsertBinlog(baseNum + 2, partitionA, 7));

        assertGcTablets("up to v6", gc(binlogs, baseNum + 1));
        assertGcTablets("up to v7", gc(binlogs, baseNum + 2), tabletA, 7);
    }

    // A partition that was never reset has no boundary, the version of the last binlog recycled is told, as before.
    @Test
    public void testPartitionNeverReset() {
        a.updateVisibleVersion(4);
        b.updateVisibleVersion(2);
        Assert.assertNull(a.getVersionResetCommitSeq());
        Assert.assertNull(b.getVersionResetCommitSeq());

        assertGcTablets(gc(Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 2),
                newUpsertBinlog(baseNum + 1, partitionA, 3),
                newUpsertBinlog(baseNum + 2, partitionB, 2),
                newUpsertBinlog(baseNum + 3, partitionA, 4)), baseNum + 3),
                tabletA, 4, tabletB, 2);
    }

    // The partitions that are not reset are told as usual, wherever the reset one is.
    @Test
    public void testOnlyResetPartitionIsSkipped() {
        a.updateVisibleVersion(6);
        a.setVersionResetCommitSeq(baseNum + 2);
        b.updateVisibleVersion(4);

        assertGcTablets(gc(Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionB, 2),
                newUpsertBinlog(baseNum + 1, partitionA, 100),
                newUpsertBinlog(baseNum + 2, partitionB, 3),
                newUpsertBinlog(baseNum + 3, partitionB, 4),
                newUpsertBinlog(baseNum + 4, partitionA, 6)), baseNum + 3),
                tabletB, 4);
    }

    // The version told to BE is not larger than the visible version of the partition, whatever the binlog says, so
    // that BE never deletes the versions that the partition does not have yet.
    @Test
    public void testVersionIsNotLargerThanVisibleVersion() {
        a.updateVisibleVersion(3);
        b.updateVisibleVersion(5);

        assertGcTablets(gc(Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 4),
                newUpsertBinlog(baseNum + 1, partitionB, 5)), baseNum + 1),
                tabletA, 3, tabletB, 5);
    }

    // A dropped partition is not told, the others are.
    @Test
    public void testDroppedPartitionIsSkipped() {
        a.updateVisibleVersion(2);

        assertGcTablets(gc(Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionC, 2),
                newUpsertBinlog(baseNum + 1, partitionA, 2)), baseNum + 1),
                tabletA, 2);
    }

    // A recycled partition always has the commit seq of its version, see TableBinlog, a partition without it is a bug
    // rather than a partition that was not reset.
    @Test
    public void testPartitionWithoutCommitSeqFails() {
        a.updateVisibleVersion(2);
        BinlogTombstone tombstone = newTombstone(
                Lists.newArrayList(newUpsertBinlog(baseNum, partitionA, 2)), baseNum);

        IllegalStateException e = Assert.assertThrows(IllegalStateException.class,
                () -> new BinlogGcer().sendTableGcInfoToBe(Maps.newHashMap(), table,
                        tombstone.getTableVersionMap().get(tableId), Collections.emptyMap()));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("partitionId: " + partitionA));
    }

    // GC tasks carry each partition's overwrite-restore epoch (0 when never overwritten by a non-atomic restore),
    // so BE can reject stale in-flight tasks built before a restore even if post-restore writes reach the same
    // version.
    @Test
    public void testGcTaskCarriesPartitionRestoreEpoch() {
        a.updateVisibleVersion(4);
        a.setRestoreEpoch(5000L);
        a.setVersionResetCommitSeq(baseNum);
        b.updateVisibleVersion(2);
        Assert.assertNull(b.getRestoreEpoch());

        Map<Long, BinlogGcTask> tasks = gc(Lists.newArrayList(
                newUpsertBinlog(baseNum + 1, partitionA, 4),
                newUpsertBinlog(baseNum + 2, partitionB, 2)), baseNum + 2);
        assertGcTablets(tasks, tabletA, 4, tabletB, 2);

        for (BinlogGcTask task : tasks.values()) {
            Map<Long, Long> epochs = Maps.newHashMap();
            for (TTabletGcBinlogInfo info : task.toThrift().getTabletGcBinlogInfos()) {
                Assert.assertTrue(info.isSetRestoreEpoch());
                epochs.put(info.getTabletId(), info.getRestoreEpoch());
            }
            Assert.assertEquals(BinlogTestUtils.longMap(tabletA, 5000L, tabletB, 0L), epochs);
        }
    }

    // Non-atomic incremental append keeps the existing tablet and does not advance vrcs: when an older binlog
    // (A v5) expires after A was incrementally appended to v8 with no further writes, FE still sends A <= 5.
    @Test
    public void testIncrementalAppendWithoutNewWritesStillRecyclesOldBinlog() {
        a.updateVersionForRestore(8);
        Assert.assertNull(a.getVersionResetCommitSeq());

        assertGcTablets(gc(Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 5)), baseNum),
                tabletA, 5);
    }

    // A partition with one tablet, which has a replica on each of the two backends.
    private Partition newPartition(long partitionId, long tabletId) {
        MaterializedIndex index = new MaterializedIndex(partitionId + 1000, IndexState.NORMAL);
        Tablet tablet = new Tablet(tabletId);
        tablet.addReplica(new Replica(tabletId + 1000, backend1, ReplicaState.NORMAL, 1, 0), true);
        tablet.addReplica(new Replica(tabletId + 2000, backend2, ReplicaState.NORMAL, 1, 0), true);
        index.addTablet(tablet, null, true);
        return new Partition(partitionId, "p" + partitionId, index, new RandomDistributionInfo(1));
    }

    // The UPSERT binlog of a transaction that writes the table, its timestamp is its commit seq.
    // partitionVersions: partitionId, version, partitionId, version, ...
    private TBinlog newUpsertBinlog(long commitSeq, long... partitionVersions) {
        return BinlogTestUtils.newUpsertBinlog(dbId, tableId, commitSeq, commitSeq, partitionVersions);
    }

    // The tombstone the master gets by recycling the binlogs not after expiredCommitSeq.
    private BinlogTombstone newTombstone(List<TBinlog> binlogs, long expiredCommitSeq) {
        MockBinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(Maps.newHashMap());
        TableBinlog tableBinlog = new TableBinlog(binlogConfigCache, binlogs.get(0), dbId, tableId);
        for (TBinlog binlog : binlogs) {
            tableBinlog.addBinlog(new TBinlog(binlog));
        }
        BinlogTombstone tombstone = tableBinlog.commitSeqGc(expiredCommitSeq);
        Assert.assertNotNull(tombstone);
        return tombstone;
    }

    // The tasks BinlogGcer sends to BEs after the master recycles the binlogs not after expiredCommitSeq.
    private Map<Long, BinlogGcTask> gc(List<TBinlog> binlogs, long expiredCommitSeq) {
        BinlogTombstone tombstone = newTombstone(binlogs, expiredCommitSeq);
        Map<Long, BinlogGcTask> tasks = Maps.newHashMap();
        new BinlogGcer().sendTableGcInfoToBe(tasks, table, tombstone.getTableVersionMap().get(tableId),
                tombstone.getPartitionCommitSeqMap());
        return tasks;
    }

    private void assertGcTablets(Map<Long, BinlogGcTask> tasks, long... tabletVersions) {
        assertGcTablets("", tasks, tabletVersions);
    }

    // The versions BE is told to recycle the tablets to, they are the same on both of the backends. Nothing is sent
    // to any BE if empty.
    // tabletVersions: tabletId, version, tabletId, version, ...
    private void assertGcTablets(String message, Map<Long, BinlogGcTask> tasks, long... tabletVersions) {
        Map<Long, Map<Long, Long>> expected = Maps.newHashMap();
        if (tabletVersions.length > 0) {
            expected.put(backend1, BinlogTestUtils.longMap(tabletVersions));
            expected.put(backend2, BinlogTestUtils.longMap(tabletVersions));
        }

        Map<Long, Map<Long, Long>> actual = Maps.newHashMap();
        for (Map.Entry<Long, BinlogGcTask> entry : tasks.entrySet()) {
            Map<Long, Long> versions = Maps.newHashMap();
            for (TTabletGcBinlogInfo info : entry.getValue().toThrift().getTabletGcBinlogInfos()) {
                // BE keeps only the first version of a tablet it is told
                Assert.assertNull(message + ": tablet " + info.getTabletId() + " is sent more than once",
                        versions.put(info.getTabletId(), info.getVersion()));
            }
            actual.put(entry.getKey(), versions);
        }
        Assert.assertEquals(message, expected, actual);
    }
}
