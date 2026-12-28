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

import org.apache.doris.thrift.TBinlog;
import org.apache.doris.thrift.TBinlogType;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import mockit.Mock;
import mockit.MockUp;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

public class TableBinlogTest {
    private long dbId = 10000;
    private long tableId = 20000;
    private long otherTableId = 20001;

    private int totalBinlogNum = 10;
    private int expiredBinlogNum = 3;
    private long baseNum = 30000L;

    private long partitionA = 50001L;
    private long partitionB = 50002L;
    private long partitionC = 50003L;

    @Before
    public void setUp() {
        // check args valid
        Assert.assertTrue(expiredBinlogNum <= totalBinlogNum);

        // the ttl of a table is used as the expired timestamp directly
        new MockUp<BinlogUtils>() {
            @Mock
            public long getExpiredMs(long direct) {
                return direct;
            }
        };
    }

    @Test
    public void testTtlGc() {
        // mock BinlogUtils
        new MockUp<BinlogUtils>() {
            @Mock
            public long getExpiredMs(long direct) {
                return direct;
            }
        };

        // init base data
        long expiredTime = baseNum + expiredBinlogNum;
        BinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(dbId, tableId, expiredTime);

        // init & add binlogs
        List<TBinlog> testBinlogs = Lists.newArrayList();
        for (int i = 0; i < totalBinlogNum; ++i) {
            TBinlog binlog = BinlogTestUtils.newBinlog(dbId, tableId, baseNum + i, baseNum + i);
            testBinlogs.add(binlog);
        }

        // init TableBinlog
        TableBinlog tableBinlog = null;

        // insert binlogs
        for (int i = 0; i < totalBinlogNum; ++i) {
            if (tableBinlog == null) {
                tableBinlog = new TableBinlog(binlogConfigCache, testBinlogs.get(i), dbId, tableId);
            }
            tableBinlog.addBinlog(testBinlogs.get(i));
        }

        // trigger ttlGc
        BinlogTombstone tombstone = tableBinlog.gc(BinlogTestUtils.NO_GC_LIMIT);

        // check binlog status
        for (TBinlog binlog : testBinlogs) {
            if (binlog.getTimestamp() <= expiredTime) {
                Assert.assertEquals(0, binlog.getTableRef());
            } else {
                Assert.assertEquals(1, binlog.getTableRef());
            }
        }

        // check tombstone
        Assert.assertFalse(tombstone.isDbBinlogTomstone());
        Assert.assertEquals(expiredTime, tombstone.getCommitSeq());

        // check dummy
        TBinlog dummy = tableBinlog.getDummyBinlog();
        Assert.assertEquals(expiredTime, dummy.getCommitSeq());
    }

    @Test
    public void testCommitSeqGc() {
        // init base data
        BinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(dbId, tableId, 0);

        // init & add binlogs
        List<TBinlog> testBinlogs = Lists.newArrayList();
        for (int i = 0; i < totalBinlogNum; ++i) {
            TBinlog binlog = BinlogTestUtils.newBinlog(dbId, tableId, baseNum + i, baseNum + i);
            testBinlogs.add(binlog);
        }

        // init TableBinlog
        TableBinlog tableBinlog = null;

        // insert binlogs
        for (int i = 0; i < totalBinlogNum; ++i) {
            if (tableBinlog == null) {
                tableBinlog = new TableBinlog(binlogConfigCache, testBinlogs.get(i), dbId, tableId);
            }
            tableBinlog.addBinlog(testBinlogs.get(i));
        }

        // trigger ttlGc
        long expiredCommitSeq = baseNum + expiredBinlogNum;
        BinlogTombstone tombstone = tableBinlog.commitSeqGc(expiredCommitSeq);

        // check binlog status
        for (TBinlog binlog : testBinlogs) {
            if (binlog.getTimestamp() <= expiredCommitSeq) {
                Assert.assertEquals(0, binlog.getTableRef());
            } else {
                Assert.assertEquals(1, binlog.getTableRef());
            }
        }

        // check tombstone
        Assert.assertFalse(tombstone.isDbBinlogTomstone());
        Assert.assertEquals(expiredCommitSeq, tombstone.getCommitSeq());

        // check dummy
        TBinlog dummy = tableBinlog.getDummyBinlog();
        Assert.assertEquals(expiredCommitSeq, dummy.getCommitSeq());
    }

    @Test
    public void testTableGcBinlogWithDisable() {
        // mock BinlogUtils
        new MockUp<BinlogUtils>() {
            @Mock
            public long getExpiredMs(long direct) {
                return direct;
            }
        };
        Map<String, Long> ttlMap = Maps.newHashMap();

        // init base data
        long expiredTime = baseNum + expiredBinlogNum;
        ttlMap.put(String.format("%d_%d", dbId, tableId), expiredTime);

        MockBinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(ttlMap);

        // disable table binlog
        binlogConfigCache.addTableBinlogConfig(dbId, tableId, false, expiredTime);

        // init & add binlogs
        List<TBinlog> testBinlogs = Lists.newArrayList();
        for (int i = 0; i < totalBinlogNum; ++i) {
            TBinlog binlog = BinlogTestUtils.newBinlog(dbId, tableId, baseNum + i, baseNum + i);
            testBinlogs.add(binlog);
        }

        // init TableBinlog
        TableBinlog tableBinlog = null;

        // insert binlogs
        for (int i = 0; i < totalBinlogNum; ++i) {
            if (tableBinlog == null) {
                tableBinlog = new TableBinlog(binlogConfigCache, testBinlogs.get(i), dbId, tableId);
            }
            tableBinlog.addBinlog(testBinlogs.get(i));
        }

        // trigger gc
        BinlogTombstone tombstone = tableBinlog.gc(BinlogTestUtils.NO_GC_LIMIT);

        // check binlog status - all binlogs should be cleared when table binlog is disabled
        for (TBinlog binlog : testBinlogs) {
            Assert.assertEquals(0, binlog.getTableRef());
        }

        // check tombstone
        Assert.assertFalse(tombstone.isDbBinlogTomstone());
        Assert.assertEquals(baseNum + totalBinlogNum - 1, tombstone.getCommitSeq());

        // check dummy - should have the last commitSeq
        TBinlog dummy = tableBinlog.getDummyBinlog();
        Assert.assertEquals(baseNum + totalBinlogNum - 1, dummy.getCommitSeq());
    }

    @Test
    public void testTableGcBinlogWithEnable() {
        // mock BinlogUtils
        new MockUp<BinlogUtils>() {
            @Mock
            public long getExpiredMs(long direct) {
                return direct;
            }
        };
        Map<String, Long> ttlMap = Maps.newHashMap();

        // init base data
        long expiredTime = baseNum + expiredBinlogNum;
        ttlMap.put(String.format("%d_%d", dbId, tableId), expiredTime);

        MockBinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(ttlMap);

        // enable table binlog
        binlogConfigCache.addTableBinlogConfig(dbId, tableId, true, expiredTime);

        // init & add binlogs
        List<TBinlog> testBinlogs = Lists.newArrayList();
        for (int i = 0; i < totalBinlogNum; ++i) {
            TBinlog binlog = BinlogTestUtils.newBinlog(dbId, tableId, baseNum + i, baseNum + i);
            testBinlogs.add(binlog);
        }

        // init TableBinlog
        TableBinlog tableBinlog = null;

        // insert binlogs
        for (int i = 0; i < totalBinlogNum; ++i) {
            if (tableBinlog == null) {
                tableBinlog = new TableBinlog(binlogConfigCache, testBinlogs.get(i), dbId, tableId);
            }
            tableBinlog.addBinlog(testBinlogs.get(i));
        }

        // trigger gc
        BinlogTombstone tombstone = tableBinlog.gc(BinlogTestUtils.NO_GC_LIMIT);

        // check binlog status - only expired binlogs should be cleared
        for (TBinlog binlog : testBinlogs) {
            if (binlog.getTimestamp() <= expiredTime) {
                Assert.assertEquals(0, binlog.getTableRef());
            } else {
                Assert.assertEquals(1, binlog.getTableRef());
            }
        }

        // check tombstone
        Assert.assertFalse(tombstone.isDbBinlogTomstone());
        Assert.assertEquals(expiredTime, tombstone.getCommitSeq());

        // check dummy - should have the expiredTime as commitSeq
        TBinlog dummy = tableBinlog.getDummyBinlog();
        Assert.assertEquals(expiredTime, dummy.getCommitSeq());
    }

    @Test
    public void testTtlGcLimitPerRound() {
        new MockUp<BinlogUtils>() {
            @Mock
            public long getExpiredMs(long direct) {
                return direct;
            }
        };

        // all binlogs are expired by ttl
        long expiredTime = baseNum + totalBinlogNum;
        BinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(dbId, tableId, expiredTime);
        List<TBinlog> testBinlogs = newTestBinlogs();
        TableBinlog tableBinlog = newTableBinlog(binlogConfigCache, testBinlogs);

        // recycled in 3 rounds: 4 + 4 + 2
        long[] expectedCommitSeqs = {baseNum + 3, baseNum + 7, baseNum + totalBinlogNum - 1};
        for (long expectedCommitSeq : expectedCommitSeqs) {
            BinlogTombstone tombstone = tableBinlog.gc(4);
            Assert.assertFalse(tombstone.isDbBinlogTomstone());
            Assert.assertEquals(expectedCommitSeq, tombstone.getCommitSeq());
            Assert.assertEquals(expectedCommitSeq, tableBinlog.getDummyBinlog().getCommitSeq());
            for (TBinlog binlog : testBinlogs) {
                Assert.assertEquals(binlog.getCommitSeq() <= expectedCommitSeq ? 0 : 1, binlog.getTableRef());
            }
        }
        Assert.assertNull(tableBinlog.gc(4));

        // a non-positive limit is a bug of the caller
        TableBinlog invalidLimitTableBinlog = newTableBinlog(binlogConfigCache, newTestBinlogs());
        Assert.assertThrows(IllegalArgumentException.class, () -> invalidLimitTableBinlog.gc(0));

        // the replay is not limited
        List<TBinlog> replayBinlogs = newTestBinlogs();
        TableBinlog replayTableBinlog = newTableBinlog(binlogConfigCache, replayBinlogs);
        replayTableBinlog.replayGc(baseNum + 7);
        Assert.assertEquals(baseNum + 7, replayTableBinlog.getDummyBinlog().getCommitSeq());
        for (TBinlog binlog : replayBinlogs) {
            Assert.assertEquals(binlog.getCommitSeq() <= baseNum + 7 ? 0 : 1, binlog.getTableRef());
        }
    }

    @Test
    public void testRemoveExpiredPrefix() {
        List<Long> list = Lists.newArrayList(1L, 2L, 3L, 1L, 5L);
        // stop at the first element that is not expired, even if a later one is expired
        Assert.assertEquals(2, BinlogUtils.removeExpiredPrefix(list, v -> v <= 2L));
        Assert.assertEquals(Lists.newArrayList(3L, 1L, 5L), list);
        Assert.assertEquals(0, BinlogUtils.removeExpiredPrefix(list, v -> v <= 2L));
        Assert.assertEquals(Lists.newArrayList(3L, 1L, 5L), list);
        Assert.assertEquals(3, BinlogUtils.removeExpiredPrefix(list, v -> true));
        Assert.assertTrue(list.isEmpty());
        Assert.assertEquals(0, BinlogUtils.removeExpiredPrefix(list, v -> true));
    }

    // BE only recycles the binlogs of the tablets it is told, so the gc must tell it the partitions of all the
    // UPSERT binlogs recycled in a round, not only the partitions of the last one.
    @Test
    public void testGcAllPartitionsOfRecycledUpserts() {
        // A -> A -> B, three transactions
        checkGcAllBinlogs(Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 2),
                newUpsertBinlog(baseNum + 1, partitionA, 3),
                newUpsertBinlog(baseNum + 2, partitionB, 2)),
                partitionA, 3, partitionB, 2);
        // B -> B -> A
        checkGcAllBinlogs(Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionB, 2),
                newUpsertBinlog(baseNum + 1, partitionB, 3),
                newUpsertBinlog(baseNum + 2, partitionA, 2)),
                partitionA, 2, partitionB, 3);
        // A -> B -> A -> B -> C, the version of a partition is the one of its last UPSERT binlog, wherever it appears
        checkGcAllBinlogs(Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 2),
                newUpsertBinlog(baseNum + 1, partitionB, 2),
                newUpsertBinlog(baseNum + 2, partitionA, 3),
                newUpsertBinlog(baseNum + 3, partitionB, 3),
                newUpsertBinlog(baseNum + 4, partitionC, 2)),
                partitionA, 3, partitionB, 3, partitionC, 2);
    }

    @Test
    public void testGcPartitionsOfOneTransaction() {
        // a transaction writes two partitions
        checkGcAllBinlogs(Lists.newArrayList(newUpsertBinlog(baseNum, partitionA, 2, partitionB, 2)),
                partitionA, 2, partitionB, 2);

        // the sub transactions of a transaction write the same partition with different versions, the largest
        // one is told to BE whatever the order is, and the partition is told only once
        checkGcAllBinlogs(Lists.newArrayList(
                newSubTxnUpsertBinlog(baseNum, partitionA, 2, partitionB, 2, partitionA, 3)),
                partitionA, 3, partitionB, 2);
        checkGcAllBinlogs(Lists.newArrayList(
                newSubTxnUpsertBinlog(baseNum, partitionA, 3, partitionB, 2, partitionA, 2)),
                partitionA, 3, partitionB, 2);

        // and it is the same when the transactions are merged with the others
        checkGcAllBinlogs(Lists.newArrayList(
                newSubTxnUpsertBinlog(baseNum, partitionA, 2, partitionA, 3),
                newUpsertBinlog(baseNum + 1, partitionB, 2),
                newSubTxnUpsertBinlog(baseNum + 2, partitionB, 3, partitionB, 4)),
                partitionA, 3, partitionB, 4);
    }

    @Test
    public void testGcAllPartitionsWhenLastRecycledBinlogIsNotUpsert() {
        checkGcAllBinlogs(Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 2),
                newUpsertBinlog(baseNum + 1, partitionB, 2),
                newAddPartitionBinlog(baseNum + 2)),
                partitionA, 2, partitionB, 2);
        checkGcAllBinlogs(Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 2),
                newAddPartitionBinlog(baseNum + 1),
                newUpsertBinlog(baseNum + 2, partitionB, 2),
                BinlogTestUtils.newBinlog(dbId, tableId, baseNum + 3, baseNum + 3)),
                partitionA, 2, partitionB, 2);
    }

    // The position of the gc is advanced as usual if no UPSERT binlog is recycled, and there is nothing for BE.
    @Test
    public void testGcWithoutUpsert() {
        checkGcAllBinlogs(Lists.newArrayList(
                BinlogTestUtils.newBinlog(dbId, tableId, baseNum, baseNum),
                newAddPartitionBinlog(baseNum + 1)));
    }

    // A transaction that writes several tables is an UPSERT binlog of each of the tables, and the partitions written
    // to the other tables are not told as the partitions of this table.
    @Test
    public void testGcOnlyPartitionsOfTheTable() {
        Map<Long, UpsertRecord.TableRecord> tableRecords = Maps.newHashMap();
        tableRecords.put(tableId, BinlogTestUtils.newTableRecord(partitionA, 2));
        tableRecords.put(otherTableId, BinlogTestUtils.newTableRecord(partitionC, 5));
        checkGcAllBinlogs(Lists.newArrayList(
                BinlogTestUtils.newUpsertBinlog(dbId, baseNum, baseNum, tableRecords),
                newUpsertBinlog(baseNum + 1, partitionB, 2)),
                partitionA, 2, partitionB, 2);
    }

    // An UPSERT binlog without any partition record tells BE no partition, and the tombstone still has a record
    // of the table, which has no partition, as before.
    @Test
    public void testGcUpsertWithoutPartitionRecords() {
        MockBinlogConfigCache binlogConfigCache = newGcConfigCache();
        TableBinlog tableBinlog = newTableBinlog(binlogConfigCache, Lists.newArrayList(
                BinlogTestUtils.newUpsertBinlog(dbId, tableId, baseNum, baseNum),
                newUpsertBinlog(baseNum + 1, partitionA, 2)));

        BinlogTombstone tombstone = gcTableBinlog(tableBinlog, binlogConfigCache, true, baseNum, 1);
        Assert.assertEquals(baseNum, tombstone.getCommitSeq());
        Assert.assertEquals(Collections.singletonMap(tableId, Collections.emptyMap()),
                BinlogTestUtils.getGcPartitionVersions(tombstone));

        tombstone = gcTableBinlog(tableBinlog, binlogConfigCache, true, baseNum + 1, 1);
        Assert.assertEquals(baseNum + 1, tombstone.getCommitSeq());
        assertGcVersions("round 2", tombstone, partitionA, 2);
    }

    // An UPSERT binlog of a table always has the table in its data (its table ids are the tables of its data), so
    // a binlog without it is broken: fail, rather than recycle it silently with no partition of this table.
    @Test
    public void testGcUpsertWithoutTheTable() {
        MockBinlogConfigCache binlogConfigCache = newGcConfigCache();
        TBinlog binlog = BinlogTestUtils.newUpsertBinlog(dbId, otherTableId, baseNum, baseNum, partitionA, 2);
        binlog.setTableIds(Collections.singletonList(tableId));
        TableBinlog tableBinlog = newTableBinlog(binlogConfigCache, Lists.newArrayList(binlog));

        IllegalStateException e = Assert.assertThrows(IllegalStateException.class,
                () -> gcTableBinlog(tableBinlog, binlogConfigCache, true, baseNum, BinlogTestUtils.NO_GC_LIMIT));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("tableId: " + tableId));
    }

    // The version told to BE is the version of the recycled UPSERT binlogs, not the current version of
    // the partition, otherwise the versions still in the retention period are recycled.
    @Test
    public void testGcOnlyVersionsOfRecycledUpserts() {
        for (boolean ttlGc : new boolean[] {true, false}) {
            String message = "ttlGc: " + ttlGc;
            MockBinlogConfigCache binlogConfigCache = newGcConfigCache();
            TableBinlog tableBinlog = newTableBinlog(binlogConfigCache, Lists.newArrayList(
                    newUpsertBinlog(baseNum, partitionA, 2),
                    newUpsertBinlog(baseNum + 1, partitionA, 3),
                    newUpsertBinlog(baseNum + 2, partitionB, 2)));

            // version 3 of A is not expired
            BinlogTombstone tombstone = gcTableBinlog(
                    tableBinlog, binlogConfigCache, ttlGc, baseNum, BinlogTestUtils.NO_GC_LIMIT);
            Assert.assertEquals(message, baseNum, tombstone.getCommitSeq());
            assertGcVersions(message, tombstone, partitionA, 2);

            // it is told in the round it is expired
            tombstone = gcTableBinlog(
                    tableBinlog, binlogConfigCache, ttlGc, baseNum + 2, BinlogTestUtils.NO_GC_LIMIT);
            Assert.assertEquals(message, baseNum + 2, tombstone.getCommitSeq());
            assertGcVersions(message, tombstone, partitionA, 3, partitionB, 2);

            Assert.assertNull(message, gcTableBinlog(
                    tableBinlog, binlogConfigCache, ttlGc, baseNum + 2, BinlogTestUtils.NO_GC_LIMIT));
        }
    }

    // A round recycles at most maxExpiredNum binlogs, only their partitions are told to BE in the round, and the
    // partitions of the rest are told in the next rounds.
    @Test
    public void testGcPartitionsOfRecycledUpsertsPerRound() {
        MockBinlogConfigCache binlogConfigCache = newGcConfigCache();
        TableBinlog tableBinlog = newTableBinlog(binlogConfigCache, Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 2),
                newUpsertBinlog(baseNum + 1, partitionA, 3),
                newUpsertBinlog(baseNum + 2, partitionB, 2),
                newUpsertBinlog(baseNum + 3, partitionC, 2),
                newUpsertBinlog(baseNum + 4, partitionB, 3)));

        // all are expired, recycled in 3 rounds: 3 + 2 + 0
        BinlogTombstone tombstone = gcTableBinlog(tableBinlog, binlogConfigCache, true, baseNum + 4, 3);
        Assert.assertEquals(baseNum + 2, tombstone.getCommitSeq());
        assertGcVersions("round 1", tombstone, partitionA, 3, partitionB, 2);

        tombstone = gcTableBinlog(tableBinlog, binlogConfigCache, true, baseNum + 4, 3);
        Assert.assertEquals(baseNum + 4, tombstone.getCommitSeq());
        assertGcVersions("round 2", tombstone, partitionB, 3, partitionC, 2);

        Assert.assertNull(gcTableBinlog(tableBinlog, binlogConfigCache, true, baseNum + 4, 3));
    }

    // The version of a partition goes back when the partition is reset (by a restore or ADMIN SET PARTITION VERSION),
    // so the largest version of a partition is not the last one: the versions before the reset are much larger than
    // the ones after it. The version told to BE is the one of the last UPSERT binlog (the largest commit seq) that
    // writes the partition, with the commit seq of the binlog, which BinlogGcer needs to tell if the version is
    // before the reset of the partition. Case 1 of the review of the gc of all partitions.
    @Test
    public void testGcVersionOfTheLastUpsertAfterVersionReset() {
        // A: v99 v100 (reset to v5) v6, all expired, v7 is still retained
        checkGcAllBinlogs(Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 99),
                newUpsertBinlog(baseNum + 1, partitionA, 100),
                newUpsertBinlog(baseNum + 2, partitionA, 6)),
                BinlogTestUtils.partitionVersions(partitionA, 6),
                BinlogTestUtils.partitionCommitSeqs(partitionA, baseNum + 2));
        // with the other partitions
        checkGcAllBinlogs(Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 99),
                newUpsertBinlog(baseNum + 1, partitionB, 2),
                newUpsertBinlog(baseNum + 2, partitionA, 100),
                newUpsertBinlog(baseNum + 3, partitionA, 6),
                newUpsertBinlog(baseNum + 4, partitionB, 3)),
                BinlogTestUtils.partitionVersions(partitionA, 6, partitionB, 3),
                BinlogTestUtils.partitionCommitSeqs(partitionA, baseNum + 3, partitionB, baseNum + 4));
        // reset more than once: the version told is the one after the last reset, as the others are before it
        checkGcAllBinlogs(Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 50),
                newUpsertBinlog(baseNum + 1, partitionA, 51),
                newUpsertBinlog(baseNum + 2, partitionA, 3),
                newUpsertBinlog(baseNum + 3, partitionA, 4),
                newUpsertBinlog(baseNum + 4, partitionA, 2),
                newUpsertBinlog(baseNum + 5, partitionA, 3)),
                BinlogTestUtils.partitionVersions(partitionA, 3),
                BinlogTestUtils.partitionCommitSeqs(partitionA, baseNum + 5));
        // the last binlog of the partition is not the last one recycled
        checkGcAllBinlogs(Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 100),
                newUpsertBinlog(baseNum + 1, partitionA, 6),
                newUpsertBinlog(baseNum + 2, partitionB, 2),
                newAddPartitionBinlog(baseNum + 3)),
                BinlogTestUtils.partitionVersions(partitionA, 6, partitionB, 2),
                BinlogTestUtils.partitionCommitSeqs(partitionA, baseNum + 1, partitionB, baseNum + 2));
    }

    // The sub transactions of an UPSERT binlog write the same partition with the versions in a row, the largest one
    // is the version of the binlog as before, wherever it appears. But only the last binlog of the partition counts.
    @Test
    public void testGcVersionOfSubTransactionsOfTheLastUpsertAfterVersionReset() {
        checkGcAllBinlogs(Lists.newArrayList(
                newSubTxnUpsertBinlog(baseNum, partitionA, 99, partitionA, 100),
                newSubTxnUpsertBinlog(baseNum + 1, partitionA, 6, partitionB, 2, partitionA, 7),
                newSubTxnUpsertBinlog(baseNum + 2, partitionB, 4, partitionB, 3)),
                BinlogTestUtils.partitionVersions(partitionA, 7, partitionB, 4),
                BinlogTestUtils.partitionCommitSeqs(partitionA, baseNum + 1, partitionB, baseNum + 2));
        checkGcAllBinlogs(Lists.newArrayList(
                newSubTxnUpsertBinlog(baseNum, partitionA, 100, partitionA, 99),
                newSubTxnUpsertBinlog(baseNum + 1, partitionA, 7, partitionA, 6)),
                BinlogTestUtils.partitionVersions(partitionA, 7),
                BinlogTestUtils.partitionCommitSeqs(partitionA, baseNum + 1));
    }

    // The commit seqs are the ones of the UPSERT binlogs recycled in the round, as the versions are, and they are
    // only for BinlogGcer: they are cleared with the versions before the tombstone is persisted.
    @Test
    public void testGcPartitionCommitSeqsPerRound() {
        MockBinlogConfigCache binlogConfigCache = newGcConfigCache();
        TableBinlog tableBinlog = newTableBinlog(binlogConfigCache, Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 100),
                newUpsertBinlog(baseNum + 1, partitionB, 2),
                newUpsertBinlog(baseNum + 2, partitionA, 6),
                newUpsertBinlog(baseNum + 3, partitionC, 2),
                newUpsertBinlog(baseNum + 4, partitionB, 3)));

        // all are expired, recycled in 3 rounds: 3 + 2 + 0
        BinlogTombstone tombstone = gcTableBinlog(tableBinlog, binlogConfigCache, true, baseNum + 4, 3);
        assertGcVersions("round 1", tombstone, partitionA, 6, partitionB, 2);
        assertGcCommitSeqs("round 1", tombstone, partitionA, baseNum + 2, partitionB, baseNum + 1);

        tombstone = gcTableBinlog(tableBinlog, binlogConfigCache, true, baseNum + 4, 3);
        assertGcVersions("round 2", tombstone, partitionB, 3, partitionC, 2);
        assertGcCommitSeqs("round 2", tombstone, partitionB, baseNum + 4, partitionC, baseNum + 3);

        tombstone.clearTableVersionMap();
        Assert.assertTrue(tombstone.getTableVersionMap().isEmpty());
        Assert.assertTrue(tombstone.getPartitionCommitSeqMap().isEmpty());
    }

    // Nothing is told to BE, and no commit seq is kept, if no UPSERT binlog is recycled.
    @Test
    public void testGcWithoutUpsertHasNoPartitionCommitSeqs() {
        MockBinlogConfigCache binlogConfigCache = newGcConfigCache();
        TableBinlog tableBinlog = newTableBinlog(binlogConfigCache, Lists.newArrayList(
                newAddPartitionBinlog(baseNum),
                newUpsertBinlog(baseNum + 1, partitionA, 2)));

        BinlogTombstone tombstone = gcTableBinlog(tableBinlog, binlogConfigCache, true, baseNum, 1);
        Assert.assertEquals(baseNum, tombstone.getCommitSeq());
        Assert.assertTrue(tombstone.getTableVersionMap().isEmpty());
        Assert.assertTrue(tombstone.getPartitionCommitSeqMap().isEmpty());
    }

    // The replay only advances the gc position as the master did, it does not parse the UPSERT binlogs and tell BE
    // anything, so the queue of the binlogs is the same as the master's after the gc.
    @Test
    public void testReplayGcAfterAllPartitionsRecycled() {
        List<TBinlog> binlogs = Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 2),
                newUpsertBinlog(baseNum + 1, partitionA, 3),
                newAddPartitionBinlog(baseNum + 2),
                newUpsertBinlog(baseNum + 3, partitionB, 2),
                newUpsertBinlog(baseNum + 4, partitionB, 3));
        MockBinlogConfigCache binlogConfigCache = newGcConfigCache();
        List<TBinlog> masterBinlogs = copyBinlogs(binlogs);
        TableBinlog master = newTableBinlog(binlogConfigCache, masterBinlogs);
        // the data of a binlog can not be parsed, the replay must not parse it
        List<TBinlog> followerBinlogs = copyBinlogs(binlogs);
        for (TBinlog binlog : followerBinlogs) {
            binlog.setData("not a json");
        }
        TableBinlog follower = newTableBinlog(binlogConfigCache, followerBinlogs);

        // the round recycles all the binlogs but the last
        BinlogTombstone tombstone = gcTableBinlog(
                master, binlogConfigCache, true, baseNum + 3, BinlogTestUtils.NO_GC_LIMIT);
        Assert.assertEquals(baseNum + 3, tombstone.getCommitSeq());
        assertGcVersions("master", tombstone, partitionA, 3, partitionB, 2);
        follower.replayGc(tombstone.getCommitSeq());

        Assert.assertEquals(baseNum + 3, master.getDummyBinlog().getCommitSeq());
        Assert.assertEquals(master.getDummyBinlog().getCommitSeq(), follower.getDummyBinlog().getCommitSeq());
        for (int i = 0; i < binlogs.size(); ++i) {
            long expectedTableRef = binlogs.get(i).getCommitSeq() <= baseNum + 3 ? 0 : 1;
            Assert.assertEquals(expectedTableRef, masterBinlogs.get(i).getTableRef());
            Assert.assertEquals(expectedTableRef, followerBinlogs.get(i).getTableRef());
        }
        List<TBinlog> masterRestBinlogs = master.getBinlog(baseNum + 3, 10).second;
        List<TBinlog> followerRestBinlogs = follower.getBinlog(baseNum + 3, 10).second;
        Assert.assertEquals(1, masterRestBinlogs.size());
        Assert.assertEquals(1, followerRestBinlogs.size());
        Assert.assertEquals(baseNum + 4, followerRestBinlogs.get(0).getCommitSeq());
    }

    // Only the master tells BE the partitions of the recycled UPSERT binlogs, so the replay does not collect them (they
    // would be the binlogs of all the rounds the follower replays, as many as the master recycled): it does not even
    // look at the type of the binlogs it recycles, which the master does to find the UPSERT ones.
    @Test
    public void testReplayGcDoesNotCollectUpserts() {
        List<TBinlog> binlogs = Lists.newArrayList(
                newUpsertBinlog(baseNum, partitionA, 2),
                newAddPartitionBinlog(baseNum + 1),
                newUpsertBinlog(baseNum + 2, partitionB, 2),
                newUpsertBinlog(baseNum + 3, partitionB, 3));
        MockBinlogConfigCache binlogConfigCache = newGcConfigCache();
        AtomicInteger masterTypeReads = new AtomicInteger();
        List<TBinlog> masterBinlogs = copyBinlogsCountingTypeReads(binlogs, masterTypeReads);
        TableBinlog master = newTableBinlog(binlogConfigCache, masterBinlogs);
        AtomicInteger followerTypeReads = new AtomicInteger();
        List<TBinlog> followerBinlogs = copyBinlogsCountingTypeReads(binlogs, followerTypeReads);
        TableBinlog follower = newTableBinlog(binlogConfigCache, followerBinlogs);
        masterTypeReads.set(0);
        followerTypeReads.set(0);

        BinlogTombstone tombstone = gcTableBinlog(
                master, binlogConfigCache, false, baseNum + 2, BinlogTestUtils.NO_GC_LIMIT);
        Assert.assertEquals(baseNum + 2, tombstone.getCommitSeq());
        assertGcVersions("master", tombstone, partitionA, 2, partitionB, 2);
        Assert.assertTrue(masterTypeReads.get() > 0);
        follower.replayGc(tombstone.getCommitSeq());
        Assert.assertEquals(0, followerTypeReads.get());

        // but both recycle the same binlogs
        Assert.assertEquals(baseNum + 2, master.getDummyBinlog().getCommitSeq());
        Assert.assertEquals(master.getDummyBinlog().getCommitSeq(), follower.getDummyBinlog().getCommitSeq());
        for (int i = 0; i < binlogs.size(); ++i) {
            Assert.assertEquals(masterBinlogs.get(i).getTableRef(), followerBinlogs.get(i).getTableRef());
        }
    }

    private List<TBinlog> newTestBinlogs() {
        List<TBinlog> binlogs = Lists.newArrayList();
        for (int i = 0; i < totalBinlogNum; ++i) {
            binlogs.add(BinlogTestUtils.newBinlog(dbId, tableId, baseNum + i, baseNum + i));
        }
        return binlogs;
    }

    private TableBinlog newTableBinlog(BinlogConfigCache binlogConfigCache, List<TBinlog> binlogs) {
        TableBinlog tableBinlog = new TableBinlog(binlogConfigCache, binlogs.get(0), dbId, tableId);
        for (TBinlog binlog : binlogs) {
            tableBinlog.addBinlog(binlog);
        }
        return tableBinlog;
    }

    // The UPSERT binlog of a transaction that writes the table, its timestamp is its commit seq.
    // partitionVersions: partitionId, version, partitionId, version, ...
    private TBinlog newUpsertBinlog(long commitSeq, long... partitionVersions) {
        return BinlogTestUtils.newUpsertBinlog(dbId, tableId, commitSeq, commitSeq, partitionVersions);
    }

    // The UPSERT binlog of a transaction with sub transactions, each partition version is written by a sub
    // transaction.
    private TBinlog newSubTxnUpsertBinlog(long commitSeq, long... partitionVersions) {
        UpsertRecord.TableRecord tableRecord = BinlogTestUtils.newTableRecord(partitionVersions);
        for (int i = 0; i < tableRecord.getPartitionRecords().size(); ++i) {
            tableRecord.getPartitionRecords().get(i).subTxnId = 100 + i;
        }
        return BinlogTestUtils.newUpsertBinlog(dbId, commitSeq, commitSeq,
                Collections.singletonMap(tableId, tableRecord));
    }

    private TBinlog newAddPartitionBinlog(long commitSeq) {
        TBinlog binlog = BinlogTestUtils.newBinlog(dbId, tableId, commitSeq, commitSeq);
        binlog.setType(TBinlogType.ADD_PARTITION);
        return binlog;
    }

    // Each table binlog has its own table_ref, which is saved in the binlogs.
    private List<TBinlog> copyBinlogs(List<TBinlog> binlogs) {
        List<TBinlog> copies = Lists.newArrayList();
        for (TBinlog binlog : binlogs) {
            copies.add(new TBinlog(binlog));
        }
        return copies;
    }

    // The copies count how many times their types are read.
    private List<TBinlog> copyBinlogsCountingTypeReads(List<TBinlog> binlogs, AtomicInteger typeReads) {
        List<TBinlog> copies = Lists.newArrayList();
        for (TBinlog binlog : binlogs) {
            copies.add(new TBinlog(binlog) {
                @Override
                public TBinlogType getType() {
                    typeReads.incrementAndGet();
                    return super.getType();
                }
            });
        }
        return copies;
    }

    private MockBinlogConfigCache newGcConfigCache() {
        return BinlogTestUtils.newMockBinlogConfigCache(Maps.newHashMap());
    }

    // Recycle the binlogs not after expiredCommitSeq in one of the two ways a table binlog is recycled:
    // by the ttl if the db binlog is disabled (at most maxExpiredNum binlogs), or by the commit seq decided by
    // the gc of the db if the db binlog is enabled (the db limits the number).
    private BinlogTombstone gcTableBinlog(TableBinlog tableBinlog, MockBinlogConfigCache binlogConfigCache,
            boolean ttlGc, long expiredCommitSeq, long maxExpiredNum) {
        if (!ttlGc) {
            return tableBinlog.commitSeqGc(expiredCommitSeq);
        }
        // the timestamp of a test binlog is its commit seq, and the ttl is the expired timestamp
        binlogConfigCache.addTableBinlogConfig(dbId, tableId, true, expiredCommitSeq);
        return tableBinlog.gc(maxExpiredNum);
    }

    // Recycle all the binlogs in the way of the table level gc, and check it recycled all of them.
    private BinlogTombstone gcAllBinlogs(List<TBinlog> binlogs, boolean ttlGc) {
        String message = "ttlGc: " + ttlGc;
        long lastCommitSeq = binlogs.get(binlogs.size() - 1).getCommitSeq();
        MockBinlogConfigCache binlogConfigCache = newGcConfigCache();
        TableBinlog tableBinlog = newTableBinlog(binlogConfigCache, copyBinlogs(binlogs));

        BinlogTombstone tombstone = gcTableBinlog(
                tableBinlog, binlogConfigCache, ttlGc, lastCommitSeq, BinlogTestUtils.NO_GC_LIMIT);

        Assert.assertEquals(message, lastCommitSeq, tombstone.getCommitSeq());
        Assert.assertEquals(message, lastCommitSeq, tableBinlog.getDummyBinlog().getCommitSeq());
        return tombstone;
    }

    // Recycle all the binlogs in each way of the table level gc, and check the partitions told to BE.
    // expectedPartitionVersions: partitionId, version, ..., nothing is told to BE if empty.
    private void checkGcAllBinlogs(List<TBinlog> binlogs, long... expectedPartitionVersions) {
        for (boolean ttlGc : new boolean[] {true, false}) {
            assertGcVersions("ttlGc: " + ttlGc, gcAllBinlogs(binlogs, ttlGc), expectedPartitionVersions);
        }
    }

    // The same as the above, and also check the commit seqs of the UPSERT binlogs the versions come from.
    private void checkGcAllBinlogs(List<TBinlog> binlogs, Map<Long, Long> expectedPartitionVersions,
            Map<Long, Long> expectedPartitionCommitSeqs) {
        for (boolean ttlGc : new boolean[] {true, false}) {
            String message = "ttlGc: " + ttlGc;
            BinlogTombstone tombstone = gcAllBinlogs(binlogs, ttlGc);
            Assert.assertEquals(message, Collections.singletonMap(tableId, expectedPartitionVersions),
                    BinlogTestUtils.getGcPartitionVersions(tombstone));
            Assert.assertEquals(message, expectedPartitionCommitSeqs, tombstone.getPartitionCommitSeqMap());
        }
    }

    // The partitions told to BE by the tombstone of the table, there is no entry of the table if empty.
    // partitionVersions: partitionId, version, partitionId, version, ...
    private void assertGcVersions(String message, BinlogTombstone tombstone, long... partitionVersions) {
        Map<Long, Map<Long, Long>> expected = Maps.newHashMap();
        if (partitionVersions.length > 0) {
            expected.put(tableId, BinlogTestUtils.partitionVersions(partitionVersions));
        }
        Assert.assertEquals(message, expected, BinlogTestUtils.getGcPartitionVersions(tombstone));
    }

    // The commit seqs of the UPSERT binlogs that the versions told to BE by the tombstone come from.
    // partitionCommitSeqs: partitionId, commitSeq, partitionId, commitSeq, ...
    private void assertGcCommitSeqs(String message, BinlogTombstone tombstone, long... partitionCommitSeqs) {
        Assert.assertEquals(message, BinlogTestUtils.partitionCommitSeqs(partitionCommitSeqs),
                tombstone.getPartitionCommitSeqMap());
    }
}
