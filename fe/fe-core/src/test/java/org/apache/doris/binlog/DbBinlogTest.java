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

import org.apache.doris.common.Pair;
import org.apache.doris.persist.DropPartitionInfo;
import org.apache.doris.persist.RecoverInfo;
import org.apache.doris.persist.ReplacePartitionOperationLog;
import org.apache.doris.persist.ReplaceTableOperationLog;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.thrift.TBinlog;
import org.apache.doris.thrift.TBinlogType;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import mockit.Mock;
import mockit.MockUp;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

public class DbBinlogTest {
    private long dbId = 10000L;
    private long baseTableId = 20000L;
    private int tableNum = 5;
    private int gcTableNum = 2;
    private List<Long> tableIds;

    private int totalBinlogNum = 10;
    private int expiredBinlogNum = 3;
    private long baseNum = 30000L;

    // the partitions of table A (baseTableId) and table B (baseTableId + 1) written by the UPSERT binlogs
    private long partitionA1 = 50001L;
    private long partitionA2 = 50002L;
    private long partitionB1 = 50011L;
    private long partitionB2 = 50012L;

    @Before
    public void setUp() {
        // check args valid
        Assert.assertTrue(totalBinlogNum > 0);
        Assert.assertTrue(gcTableNum <= tableNum);
        Assert.assertTrue(expiredBinlogNum <= totalBinlogNum);

        // gen tableIds
        tableIds = Lists.newArrayList();
        for (int i = 0; i < tableNum; ++i) {
            tableIds.add(baseTableId + i);
        }

        new MockUp<BinlogUtils>() {
            @Mock
            public long getExpiredMs(long direct) {
                return direct;
            }
        };
    }

    @Test
    public void testTableTtlGcCommonCase() {
        // init base data
        long expiredTime = baseNum + expiredBinlogNum;
        Map<String, Long> ttlMap = Maps.newHashMap();
        for (int i = 0; i < tableNum; ++i) {
            String key = String.format("%d_%d", dbId, baseTableId + i);
            if (i <= gcTableNum) {
                ttlMap.put(key, expiredTime);
            } else {
                ttlMap.put(key, 0L);
            }
        }
        MockBinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(ttlMap);
        binlogConfigCache.addDbBinlogConfig(dbId, false, 0L);

        // init & add binlogs
        List<TBinlog> testBinlogs = Lists.newArrayList();
        Long[] tableLastCommitInfo = new Long[tableNum];
        long maxGcTableId = baseTableId + gcTableNum;
        long expiredCommitSeq = -1;
        for (int i = 0; i < totalBinlogNum; ++i) {
            long tableId = baseTableId + (i / tableNum);
            long commitSeq = baseNum + i;
            if (tableId <= maxGcTableId) {
                expiredCommitSeq = commitSeq;
            }
            tableLastCommitInfo[i / tableNum] = commitSeq;
            TBinlog binlog = BinlogTestUtils.newBinlog(dbId, tableId, commitSeq, baseNum);
            testBinlogs.add(binlog);
        }

        // init DbBinlog
        DBBinlog dbBinlog = null;

        // insert binlogs
        for (int i = 0; i < totalBinlogNum; ++i) {
            if (dbBinlog == null) {
                dbBinlog = new DBBinlog(binlogConfigCache, testBinlogs.get(i));
            }
            dbBinlog.addBinlog(testBinlogs.get(i), null);
        }

        // trigger gc
        BinlogTombstone tombstone = dbBinlog.gc(BinlogTestUtils.NO_GC_LIMIT);

        // check binlog status
        for (TBinlog binlog : testBinlogs) {
            if (binlog.getTableIds().get(0) <= baseTableId + gcTableNum) {
                Assert.assertEquals(0, binlog.getTableRef());
            } else {
                Assert.assertEquals(1, binlog.getTableRef());
            }
        }

        // check dummy binlog
        List<TBinlog> allBinlogs = Lists.newArrayList();
        dbBinlog.getAllBinlogs(allBinlogs);
        for (TBinlog binlog : allBinlogs) {
            if (binlog.getType() != TBinlogType.DUMMY) {
                break;
            }
            long belong = binlog.getBelong();
            if (belong < 0) {
                Assert.assertEquals(expiredCommitSeq, binlog.getCommitSeq());
            } else if (belong <= maxGcTableId) {
                int offset = (int) (belong - baseTableId);
                Assert.assertEquals((long) tableLastCommitInfo[offset], binlog.getCommitSeq());
            } else {
                Assert.assertEquals(-1, binlog.getCommitSeq());
            }
        }

        // check tombstone
        Assert.assertFalse(tombstone.isDbBinlogTomstone());
        Assert.assertEquals(expiredCommitSeq, tombstone.getCommitSeq());
    }

    @Test
    public void testTableTtlGcBinlogMultiRefCase() {
        // init base data
        long expiredTime = baseNum + expiredBinlogNum;
        Map<String, Long> ttlMap = Maps.newHashMap();
        for (int i = 0; i < tableNum; ++i) {
            String key = String.format("%d_%d", dbId, baseTableId + i);
            if (i < tableNum - 1) {
                ttlMap.put(key, expiredTime);
            } else {
                ttlMap.put(key, 0L);
            }
        }
        MockBinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(ttlMap);
        binlogConfigCache.addDbBinlogConfig(dbId, false, 0L);

        // init & add binlogs
        List<TBinlog> testBinlogs = Lists.newArrayList();
        for (int i = 0; i < totalBinlogNum; ++i) {
            // generate tableIds
            long tableId = baseTableId + (i / (tableNum - 1));
            long additionalTableId = (long) (Math.random() * tableNum) + baseTableId;
            while (tableId == additionalTableId) {
                additionalTableId = (long) (Math.random() * tableNum) + baseTableId;
            }
            List<Long> tableIds = Lists.newArrayList(tableId, additionalTableId);
            // init commitSeq
            long commitSeq = baseNum + i;

            TBinlog binlog = BinlogTestUtils.newBinlog(dbId, tableIds, commitSeq, baseNum);
            testBinlogs.add(binlog);
        }

        // init dbBinlog
        DBBinlog dbBinlog = null;

        // ad additional ref & add to dbBinlog
        for (int i = 0; i < totalBinlogNum; ++i) {
            TBinlog binlog = testBinlogs.get(i);
            if (dbBinlog == null) {
                dbBinlog = new DBBinlog(binlogConfigCache, binlog);
            }
            dbBinlog.addBinlog(binlog, null);
        }

        // trigger gc
        dbBinlog.gc(BinlogTestUtils.NO_GC_LIMIT);

        // check binlog status
        long unGcTableId = baseTableId + tableNum - 1;
        for (TBinlog binlog : testBinlogs) {
            if (binlog.getTableIds().contains(unGcTableId)) {
                Assert.assertEquals(1, binlog.getTableRef());
            } else {
                Assert.assertEquals(0, binlog.getTableRef());
            }
        }
    }

    @Test
    public void testTableCommitSeqGc() {
        // init base data
        long expiredTime = baseNum + expiredBinlogNum;
        Map<String, Long> ttlMap = Maps.newHashMap();
        MockBinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(ttlMap);
        binlogConfigCache.addDbBinlogConfig(dbId, true, expiredTime);

        // init & add binlogs
        List<TBinlog> testBinlogs = Lists.newArrayList();
        for (int i = 0; i < totalBinlogNum; ++i) {
            // generate tableIds
            long tableId = baseTableId + (i / (tableNum - 1));
            long additionalTableId = (long) (Math.random() * tableNum) + baseTableId;
            while (tableId == additionalTableId) {
                additionalTableId = (long) (Math.random() * tableNum) + baseTableId;
            }
            List<Long> tableIds = Lists.newArrayList(tableId, additionalTableId);
            // init stamp
            long stamp = baseNum + i;

            TBinlog binlog = BinlogTestUtils.newBinlog(dbId, tableIds, stamp, stamp);
            testBinlogs.add(binlog);
        }

        // init dbBinlog
        DBBinlog dbBinlog = null;

        // ad additional ref & add to dbBinlog
        for (int i = 0; i < totalBinlogNum; ++i) {
            TBinlog binlog = testBinlogs.get(i);
            if (dbBinlog == null) {
                dbBinlog = new DBBinlog(binlogConfigCache, binlog);
            }
            dbBinlog.addBinlog(binlog, null);
        }

        // trigger gc
        dbBinlog.gc(BinlogTestUtils.NO_GC_LIMIT);

        // check binlog status
        for (TBinlog binlog : testBinlogs) {
            if (binlog.getTimestamp() <= expiredTime) {
                Assert.assertEquals(0, binlog.getTableRef());
            } else {
                Assert.assertTrue(binlog.getTableRef() != 0);
            }
        }
    }

    @Test
    public void testAddBinlog() throws NoSuchFieldException, IllegalAccessException {
        // set max value num
        int maxValue = 12;

        // mock up
        new MockUp<BinlogConfigCache>() {
            @Mock
            boolean isEnableDB(long dbId) {
                return true;
            }

            @Mock
            boolean isEnableTable(long dbId, long tableId) {
                return true;
            }
        };

        // reflect field
        Field allBinlogsField = DBBinlog.class.getDeclaredField("allBinlogs");
        allBinlogsField.setAccessible(true);
        Field tableBinlogMapField = DBBinlog.class.getDeclaredField("tableBinlogMap");
        tableBinlogMapField.setAccessible(true);


        for (int i = 0; i <= maxValue; ++i) {
            TBinlogType type = TBinlogType.findByValue(i);
            if (type == TBinlogType.DUMMY) {
                continue;
            }
            TBinlog binlog = BinlogTestUtils.newBinlog(dbId, baseTableId, 1, 1);
            binlog.setType(type);
            DBBinlog dbBinlog = new DBBinlog(new BinlogConfigCache(), binlog);

            dbBinlog.addBinlog(binlog, null);

            TreeSet<TBinlog> allbinlogs = (TreeSet<TBinlog>) allBinlogsField.get(dbBinlog);
            Map<Long, TableBinlog> tableBinlogMap = (Map<Long, TableBinlog>) tableBinlogMapField.get(dbBinlog);
            Assert.assertTrue(allbinlogs.contains(binlog));
            switch (type) {
                case CREATE_TABLE:
                case DROP_TABLE: {
                    Assert.assertTrue(tableBinlogMap.isEmpty());
                    break;
                }
                default: {
                    Assert.assertTrue(tableBinlogMap.containsKey(baseTableId));
                    break;
                }
            }
        }
    }

    @Test
    public void testDbAndTableGcWithDisable() {
        // init base data
        long expiredTime = baseNum + expiredBinlogNum;
        Map<String, Long> ttlMap = Maps.newHashMap();
        for (int i = 0; i < tableNum; ++i) {
            String key = String.format("%d_%d", dbId, baseTableId + i);
            ttlMap.put(key, expiredTime);
        }
        MockBinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(ttlMap);
        // disable db binlog
        binlogConfigCache.addDbBinlogConfig(dbId, false, 0L);
        // disable some table binlog
        for (int i = 0; i <= gcTableNum; i++) {
            binlogConfigCache.addTableBinlogConfig(dbId, baseTableId + i, false, expiredTime);
        }

        // init & add binlogs
        List<TBinlog> testBinlogs = Lists.newArrayList();
        Long[] tableLastCommitInfo = new Long[tableNum];
        long maxGcTableId = baseTableId + gcTableNum;
        for (int i = 0; i < totalBinlogNum; ++i) {
            long tableId = baseTableId + (i / tableNum);
            long commitSeq = baseNum + i;
            tableLastCommitInfo[i / tableNum] = commitSeq;
            TBinlog binlog = BinlogTestUtils.newBinlog(dbId, tableId, commitSeq, baseNum);
            testBinlogs.add(binlog);
        }

        // init DbBinlog
        DBBinlog dbBinlog = null;

        // insert binlogs
        for (int i = 0; i < totalBinlogNum; ++i) {
            if (dbBinlog == null) {
                dbBinlog = new DBBinlog(binlogConfigCache, testBinlogs.get(i));
            }
            dbBinlog.addBinlog(testBinlogs.get(i), null);
        }

        // trigger gc
        BinlogTombstone tombstone = dbBinlog.gc(BinlogTestUtils.NO_GC_LIMIT);

        // check binlog status - all binlogs should be cleared for disabled tables
        for (TBinlog binlog : testBinlogs) {
            long tableId = binlog.getTableIds().get(0);
            if (tableId <= maxGcTableId) {
                // For disabled tables, all binlogs should be cleared
                Assert.assertEquals(0, binlog.getTableRef());
            } else {
                // For enabled tables, only expired binlogs should be cleared
                if (binlog.getTimestamp() <= expiredTime) {
                    Assert.assertEquals(0, binlog.getTableRef());
                } else {
                    Assert.assertEquals(1, binlog.getTableRef());
                }
            }
        }

        // check tombstone
        Assert.assertFalse(tombstone.isDbBinlogTomstone());
        Assert.assertEquals(baseNum + totalBinlogNum - 1, tombstone.getCommitSeq());
    }

    @Test
    public void testDbAndTableGcWithEnable() {
        // init base data
        long expiredTime = baseNum + expiredBinlogNum;
        Map<String, Long> ttlMap = Maps.newHashMap();
        for (int i = 0; i < tableNum; ++i) {
            String key = String.format("%d_%d", dbId, baseTableId + i);
            ttlMap.put(key, expiredTime);
        }
        MockBinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(ttlMap);
        // enable db binlog
        binlogConfigCache.addDbBinlogConfig(dbId, true, expiredTime);
        // enable all table binlog
        for (int i = 0; i < tableNum; i++) {
            binlogConfigCache.addTableBinlogConfig(dbId, baseTableId + i, true, expiredTime);
        }

        // init & add binlogs
        List<TBinlog> testBinlogs = Lists.newArrayList();
        for (int i = 0; i < totalBinlogNum; ++i) {
            long tableId = baseTableId + (i / tableNum);
            long commitSeq = baseNum + i;
            TBinlog binlog = BinlogTestUtils.newBinlog(dbId, tableId, commitSeq, baseNum + i);
            testBinlogs.add(binlog);
        }

        // init DbBinlog
        DBBinlog dbBinlog = null;

        // insert binlogs
        for (int i = 0; i < totalBinlogNum; ++i) {
            if (dbBinlog == null) {
                dbBinlog = new DBBinlog(binlogConfigCache, testBinlogs.get(i));
            }
            dbBinlog.addBinlog(testBinlogs.get(i), null);
        }

        // trigger gc
        BinlogTombstone tombstone = dbBinlog.gc(BinlogTestUtils.NO_GC_LIMIT);

        // check binlog status - only expired binlogs should be cleared
        for (TBinlog binlog : testBinlogs) {
            if (binlog.getTimestamp() <= expiredTime) {
                Assert.assertEquals(0, binlog.getTableRef());
            } else {
                Assert.assertEquals(1, binlog.getTableRef());
            }
        }

        // check tombstone
        Assert.assertTrue(tombstone.isDbBinlogTomstone());
        Assert.assertEquals(expiredTime, tombstone.getCommitSeq());
    }

    private DBBinlog newDbBinlogWithEnable(MockBinlogConfigCache binlogConfigCache, List<TBinlog> binlogs) {
        DBBinlog dbBinlog = new DBBinlog(binlogConfigCache, binlogs.get(0));
        for (TBinlog binlog : binlogs) {
            dbBinlog.addBinlog(binlog, null);
        }
        return dbBinlog;
    }

    private List<TBinlog> newTestBinlogs() {
        List<TBinlog> binlogs = Lists.newArrayList();
        for (int i = 0; i < totalBinlogNum; ++i) {
            long tableId = baseTableId + (i / tableNum);
            binlogs.add(BinlogTestUtils.newBinlog(dbId, tableId, baseNum + i, baseNum + i));
        }
        return binlogs;
    }

    private long getDbDummyCommitSeq(DBBinlog dbBinlog) {
        List<TBinlog> allBinlogs = Lists.newArrayList();
        dbBinlog.getAllBinlogs(allBinlogs);
        for (TBinlog binlog : allBinlogs) {
            if (binlog.getType() == TBinlogType.DUMMY && binlog.getBelong() < 0) {
                return binlog.getCommitSeq();
            }
        }
        Assert.fail("db dummy binlog not found");
        return -1;
    }

    // A syncer locks the latest binlog (e.g. before a full sync), so that all the binlogs before it
    // become expired at once. The gc recycles at most max_binlog_gc_num_per_round binlogs in a round.
    @Test
    public void testDbGcLimitPerRoundAfterLockLatestBinlog() {
        // no binlog is expired by ttl, only by the lock
        long expiredTime = 0L;
        Map<String, Long> ttlMap = Maps.newHashMap();
        for (int i = 0; i < tableNum; ++i) {
            ttlMap.put(String.format("%d_%d", dbId, baseTableId + i), expiredTime);
        }
        MockBinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(ttlMap);
        binlogConfigCache.addDbBinlogConfig(dbId, true, expiredTime);
        for (int i = 0; i < tableNum; i++) {
            binlogConfigCache.addTableBinlogConfig(dbId, baseTableId + i, true, expiredTime);
        }

        List<TBinlog> testBinlogs = newTestBinlogs();
        DBBinlog dbBinlog = newDbBinlogWithEnable(binlogConfigCache, testBinlogs);
        long lastCommitSeq = baseNum + totalBinlogNum - 1;
        Assert.assertEquals(lastCommitSeq, (long) dbBinlog.lockBinlog(-1, "job", -1).second);

        // all binlogs before the locked one are expired, they are recycled in 3 rounds: 4 + 4 + 1
        List<BinlogTombstone> tombstones = Lists.newArrayList();
        long[] expectedCommitSeqs = {baseNum + 3, baseNum + 7, lastCommitSeq - 1};
        for (long expectedCommitSeq : expectedCommitSeqs) {
            BinlogTombstone tombstone = dbBinlog.gc(4);
            Assert.assertTrue(tombstone.isDbBinlogTomstone());
            Assert.assertEquals(expectedCommitSeq, tombstone.getCommitSeq());
            Assert.assertEquals(expectedCommitSeq, getDbDummyCommitSeq(dbBinlog));
            for (TBinlog binlog : testBinlogs) {
                Assert.assertEquals(binlog.getCommitSeq() <= expectedCommitSeq ? 0 : 1, binlog.getTableRef());
            }
            tombstones.add(tombstone);
        }
        // the locked binlog is kept
        Assert.assertNull(dbBinlog.gc(4));
        Assert.assertEquals(TStatusCode.OK,
                dbBinlog.getBinlog(-1, lastCommitSeq - 1, 1).first.getStatusCode());

        // the replay is not limited, it recycles exactly the binlogs in the tombstone
        List<TBinlog> replayBinlogs = newTestBinlogs();
        DBBinlog replayDbBinlog = newDbBinlogWithEnable(binlogConfigCache, replayBinlogs);
        replayDbBinlog.replayGc(tombstones.get(1));
        Assert.assertEquals(baseNum + 7, getDbDummyCommitSeq(replayDbBinlog));
        for (TBinlog binlog : replayBinlogs) {
            Assert.assertEquals(binlog.getCommitSeq() <= baseNum + 7 ? 0 : 1, binlog.getTableRef());
        }
    }

    // A round that recycles only db level binlogs (e.g. CREATE_TABLE) still produces a db tombstone, so that
    // the followers replay the gc to the same position as the master.
    @Test
    public void testDbGcOnlyDbLevelBinlogsInRound() {
        long expiredTime = baseNum + totalBinlogNum;
        Map<String, Long> ttlMap = Maps.newHashMap();
        ttlMap.put(String.format("%d_%d", dbId, baseTableId), expiredTime);
        MockBinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(ttlMap);
        binlogConfigCache.addDbBinlogConfig(dbId, true, expiredTime);
        binlogConfigCache.addTableBinlogConfig(dbId, baseTableId, true, expiredTime);

        // 3 CREATE_TABLE binlogs are only in the db binlog, then 1 table binlog, all expired
        List<TBinlog> testBinlogs = Lists.newArrayList();
        for (int i = 0; i < 3; ++i) {
            TBinlog binlog = BinlogTestUtils.newBinlog(dbId, baseTableId + 1 + i, baseNum + i, baseNum + i);
            binlog.setType(TBinlogType.CREATE_TABLE);
            testBinlogs.add(binlog);
        }
        testBinlogs.add(BinlogTestUtils.newBinlog(dbId, baseTableId, baseNum + 3, baseNum + 3));
        DBBinlog dbBinlog = newDbBinlogWithEnable(binlogConfigCache, testBinlogs);

        BinlogTombstone tombstone = dbBinlog.gc(3);
        Assert.assertTrue(tombstone.isDbBinlogTomstone());
        Assert.assertEquals(baseNum + 2, tombstone.getCommitSeq());
        Assert.assertTrue(tombstone.getTableCommitSeqMap().isEmpty());
        Assert.assertEquals(baseNum + 2, getDbDummyCommitSeq(dbBinlog));

        List<TBinlog> replayBinlogs = Lists.newArrayList();
        for (TBinlog binlog : testBinlogs) {
            replayBinlogs.add(binlog.deepCopy());
        }
        DBBinlog replayDbBinlog = newDbBinlogWithEnable(binlogConfigCache, replayBinlogs);
        replayDbBinlog.replayGc(tombstone);
        Assert.assertEquals(baseNum + 2, getDbDummyCommitSeq(replayDbBinlog));
        // the master and the follower give the same answer to the same consumer
        Assert.assertEquals(dbBinlog.getBinlog(-1, baseNum + 1, 1).first.getStatusCode(),
                replayDbBinlog.getBinlog(-1, baseNum + 1, 1).first.getStatusCode());
        Assert.assertEquals(TStatusCode.BINLOG_TOO_OLD_COMMIT_SEQ,
                replayDbBinlog.getBinlog(-1, baseNum + 1, 1).first.getStatusCode());

        // the next round recycles the table binlog
        tombstone = dbBinlog.gc(3);
        Assert.assertEquals(baseNum + 3, tombstone.getCommitSeq());
        Assert.assertEquals(baseNum + 3, (long) tombstone.getTableCommitSeqMap().get(baseTableId));
    }

    private DBBinlog newEnabledDbBinlog(long tableId) {
        new MockUp<BinlogConfigCache>() {
            @Mock
            boolean isEnableDB(long dbId) {
                return true;
            }

            @Mock
            boolean isEnableTable(long dbId, long tableId) {
                return true;
            }
        };

        DBBinlog dbBinlog = new DBBinlog(new BinlogConfigCache(),
                BinlogTestUtils.newBinlog(dbId, tableId, 1, 1));
        // add a normal binlog so that tableBinlogMap contains the table entry
        dbBinlog.addBinlog(BinlogTestUtils.newBinlog(dbId, tableId, 2, 2), null);
        return dbBinlog;
    }

    private void addDropTableBinlog(DBBinlog dbBinlog, long tableId, long commitSeq) {
        TBinlog binlog = BinlogTestUtils.newBinlog(dbId, tableId, commitSeq, commitSeq);
        binlog.setType(TBinlogType.DROP_TABLE);
        DropTableRecord record = DropTableRecord.fromJson("{\"tableId\":" + tableId + "}");
        dbBinlog.addBinlog(binlog, record);
    }

    @Test
    public void testGetBinlogAfterDropTable() {
        DBBinlog dbBinlog = newEnabledDbBinlog(baseTableId);

        // before drop: all table level APIs work
        Assert.assertEquals(TStatusCode.OK,
                dbBinlog.getBinlog(baseTableId, -1, 10).first.getStatusCode());
        Assert.assertEquals(TStatusCode.OK,
                dbBinlog.getBinlogLag(baseTableId, -1).first.getStatusCode());
        Assert.assertEquals(TStatusCode.OK,
                dbBinlog.lockBinlog(baseTableId, "job1", -1).first.getStatusCode());

        addDropTableBinlog(dbBinlog, baseTableId, 3);

        // after drop: the binlogs committed before the drop are still served
        Pair<TStatus, List<TBinlog>> binlogResult = dbBinlog.getBinlog(baseTableId, 1, 10);
        Assert.assertEquals(TStatusCode.OK, binlogResult.first.getStatusCode());
        Assert.assertEquals(2, binlogResult.second.get(0).getCommitSeq());
        Assert.assertEquals(TStatusCode.OK,
                dbBinlog.getBinlogLag(baseTableId, 1).first.getStatusCode());
        Assert.assertEquals(TStatusCode.OK,
                dbBinlog.lockBinlog(baseTableId, "job1", 1).first.getStatusCode());

        // once they are consumed, getBinlog and getBinlogLag return BINLOG_NOT_FOUND_TABLE
        binlogResult = dbBinlog.getBinlog(baseTableId, 2, 10);
        Assert.assertEquals(TStatusCode.BINLOG_NOT_FOUND_TABLE, binlogResult.first.getStatusCode());
        Pair<TStatus, BinlogLagInfo> lagResult = dbBinlog.getBinlogLag(baseTableId, 2);
        Assert.assertEquals(TStatusCode.BINLOG_NOT_FOUND_TABLE, lagResult.first.getStatusCode());
        // lockBinlog is not affected by the dropped state: locking the last consumed position
        // and the latest position (-1) are both valid
        Pair<TStatus, Long> lockResult = dbBinlog.lockBinlog(baseTableId, "job1", 2);
        Assert.assertEquals(TStatusCode.OK, lockResult.first.getStatusCode());
        Assert.assertEquals(2L, (long) lockResult.second);
        lockResult = dbBinlog.lockBinlog(baseTableId, "job3", -1);
        Assert.assertEquals(TStatusCode.OK, lockResult.first.getStatusCode());
        Assert.assertEquals(2L, (long) lockResult.second);

        // db level binlog (tableId = -1) is not affected by dropped tables
        Assert.assertNotEquals(TStatusCode.BINLOG_NOT_FOUND_TABLE,
                dbBinlog.getBinlog(-1, -1, 10).first.getStatusCode());
        Assert.assertNotEquals(TStatusCode.BINLOG_NOT_FOUND_TABLE,
                dbBinlog.getBinlogLag(-1, -1).first.getStatusCode());
        Assert.assertNotEquals(TStatusCode.BINLOG_NOT_FOUND_TABLE,
                dbBinlog.lockBinlog(-1, "job2", -1).first.getStatusCode());
    }

    @Test
    public void testGetBinlogAfterRecoverTable() {
        DBBinlog dbBinlog = newEnabledDbBinlog(baseTableId);
        addDropTableBinlog(dbBinlog, baseTableId, 3);
        Assert.assertEquals(TStatusCode.BINLOG_NOT_FOUND_TABLE,
                dbBinlog.getBinlog(baseTableId, 2, 10).first.getStatusCode());

        // recover the table, the dropped signal should be cleared automatically
        TBinlog binlog = BinlogTestUtils.newBinlog(dbId, baseTableId, 4, 4);
        binlog.setType(TBinlogType.RECOVER_INFO);
        RecoverInfo recoverInfo = RecoverInfo.fromJson("{\"tableId\":" + baseTableId + "}");
        dbBinlog.addBinlog(binlog, recoverInfo);

        Assert.assertEquals(TStatusCode.OK,
                dbBinlog.getBinlog(baseTableId, -1, 10).first.getStatusCode());
        Assert.assertEquals(TStatusCode.OK,
                dbBinlog.getBinlogLag(baseTableId, -1).first.getStatusCode());
        Assert.assertEquals(TStatusCode.OK,
                dbBinlog.lockBinlog(baseTableId, "job1", -1).first.getStatusCode());
    }

    @Test
    public void testDropAndRecreateTableWithSameName() {
        DBBinlog dbBinlog = newEnabledDbBinlog(baseTableId);
        addDropTableBinlog(dbBinlog, baseTableId, 3);

        // recreate a table with the same name, the new table gets a new table id
        long newTableId = baseTableId + 100;
        dbBinlog.addBinlog(BinlogTestUtils.newBinlog(dbId, newTableId, 4, 4), null);

        // the old id keeps reporting BINLOG_NOT_FOUND_TABLE, the new id works
        Assert.assertEquals(TStatusCode.BINLOG_NOT_FOUND_TABLE,
                dbBinlog.getBinlog(baseTableId, 2, 10).first.getStatusCode());
        Assert.assertEquals(TStatusCode.OK,
                dbBinlog.getBinlog(newTableId, -1, 10).first.getStatusCode());
    }

    @Test
    public void testReplaceTableDroppedSignal() {
        DBBinlog dbBinlog = newEnabledDbBinlog(baseTableId);

        // replace table with swap: neither table is treated as dropped
        TBinlog swapBinlog = BinlogTestUtils.newBinlog(dbId, baseTableId, 3, 3);
        swapBinlog.setType(TBinlogType.REPLACE_TABLE);
        ReplaceTableOperationLog swapLog = ReplaceTableOperationLog.fromJson(
                "{\"origTblId\":" + baseTableId + ",\"swapTable\":true}");
        dbBinlog.addBinlog(swapBinlog, swapLog);
        Assert.assertEquals(TStatusCode.OK,
                dbBinlog.getBinlog(baseTableId, -1, 10).first.getStatusCode());

        // replace table without swap: the orig table is treated as dropped
        TBinlog replaceBinlog = BinlogTestUtils.newBinlog(dbId, baseTableId, 4, 4);
        replaceBinlog.setType(TBinlogType.REPLACE_TABLE);
        ReplaceTableOperationLog replaceLog = ReplaceTableOperationLog.fromJson(
                "{\"origTblId\":" + baseTableId + ",\"swapTable\":false}");
        dbBinlog.addBinlog(replaceBinlog, replaceLog);

        // the consumer of the orig table must still get the REPLACE_TABLE binlog itself,
        // otherwise a table sync job can never switch to the new table
        Pair<TStatus, List<TBinlog>> binlogResult = dbBinlog.getBinlog(baseTableId, 3, 10);
        Assert.assertEquals(TStatusCode.OK, binlogResult.first.getStatusCode());
        Assert.assertEquals(1, binlogResult.second.size());
        Assert.assertEquals(4, binlogResult.second.get(0).getCommitSeq());
        Assert.assertEquals(TBinlogType.REPLACE_TABLE, binlogResult.second.get(0).getType());
        Pair<TStatus, BinlogLagInfo> lagResult = dbBinlog.getBinlogLag(baseTableId, 3);
        Assert.assertEquals(TStatusCode.OK, lagResult.first.getStatusCode());
        Assert.assertEquals(1, lagResult.second.getLag());
        Assert.assertEquals(TStatusCode.OK,
                dbBinlog.lockBinlog(baseTableId, "job1", 3).first.getStatusCode());

        // after the REPLACE_TABLE binlog is consumed, the orig table is reported as dropped
        Assert.assertEquals(TStatusCode.BINLOG_NOT_FOUND_TABLE,
                dbBinlog.getBinlog(baseTableId, 4, 10).first.getStatusCode());
        Assert.assertEquals(TStatusCode.BINLOG_NOT_FOUND_TABLE,
                dbBinlog.getBinlogLag(baseTableId, 4).first.getStatusCode());
        // locking the REPLACE_TABLE position, or the latest position at the start of a full
        // sync that still uses the orig table id, is valid
        Pair<TStatus, Long> lockResult = dbBinlog.lockBinlog(baseTableId, "job1", 4);
        Assert.assertEquals(TStatusCode.OK, lockResult.first.getStatusCode());
        Assert.assertEquals(4L, (long) lockResult.second);
        lockResult = dbBinlog.lockBinlog(baseTableId, "job2", -1);
        Assert.assertEquals(TStatusCode.OK, lockResult.first.getStatusCode());
        Assert.assertEquals(4L, (long) lockResult.second);
    }

    @Test
    public void testReplaceTableTooOldAfterGc() {
        // db binlog enabled, all binlogs with timestamp <= expiredTime will be gc'd
        long expiredTime = 10;
        Map<String, Long> ttlMap = Maps.newHashMap();
        MockBinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(ttlMap);
        binlogConfigCache.addDbBinlogConfig(dbId, true, expiredTime);
        binlogConfigCache.addTableBinlogConfig(dbId, baseTableId, true, expiredTime);

        DBBinlog dbBinlog = new DBBinlog(binlogConfigCache,
                BinlogTestUtils.newBinlog(dbId, baseTableId, 1, 1));
        dbBinlog.addBinlog(BinlogTestUtils.newBinlog(dbId, baseTableId, 1, 1), null);
        // non-swap replace at commitSeq 2, not expired
        TBinlog replaceBinlog = BinlogTestUtils.newBinlog(dbId, baseTableId, 2, expiredTime + 10);
        replaceBinlog.setType(TBinlogType.REPLACE_TABLE);
        ReplaceTableOperationLog replaceLog = ReplaceTableOperationLog.fromJson(
                "{\"origTblId\":" + baseTableId + ",\"swapTable\":false}");
        dbBinlog.addBinlog(replaceBinlog, replaceLog);

        // gc the binlog at commitSeq 1, the drop record at commitSeq 2 is kept
        dbBinlog.gc(BinlogTestUtils.NO_GC_LIMIT);
        Assert.assertEquals(1, dbBinlog.getDroppedTables().size());

        // a consumer older than the gc point gets TOO_OLD with the dummy binlog, as for a
        // live table, so that it can recover by a full sync instead of being told the
        // table is not found
        Pair<TStatus, List<TBinlog>> binlogResult = dbBinlog.getBinlog(baseTableId, 0, 10);
        Assert.assertEquals(TStatusCode.BINLOG_TOO_OLD_COMMIT_SEQ, binlogResult.first.getStatusCode());
        Assert.assertEquals(TBinlogType.DUMMY, binlogResult.second.get(0).getType());
        Assert.assertEquals(TStatusCode.OK,
                dbBinlog.getBinlogLag(baseTableId, 0).first.getStatusCode());
        Assert.assertEquals(TStatusCode.OK,
                dbBinlog.lockBinlog(baseTableId, "job1", 0).first.getStatusCode());

        // the REPLACE_TABLE binlog itself is still served
        binlogResult = dbBinlog.getBinlog(baseTableId, 1, 10);
        Assert.assertEquals(TStatusCode.OK, binlogResult.first.getStatusCode());
        Assert.assertEquals(TBinlogType.REPLACE_TABLE, binlogResult.second.get(0).getType());

        // drained
        Assert.assertEquals(TStatusCode.BINLOG_NOT_FOUND_TABLE,
                dbBinlog.getBinlog(baseTableId, 2, 10).first.getStatusCode());
    }

    @Test
    public void testDroppedTableSignalClearedByGc() {
        // db binlog enabled, all binlogs with timestamp <= expiredTime will be gc'd
        long expiredTime = 10;
        Map<String, Long> ttlMap = Maps.newHashMap();
        MockBinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(ttlMap);
        binlogConfigCache.addDbBinlogConfig(dbId, true, expiredTime);
        binlogConfigCache.addTableBinlogConfig(dbId, baseTableId, true, expiredTime);

        DBBinlog dbBinlog = new DBBinlog(binlogConfigCache,
                BinlogTestUtils.newBinlog(dbId, baseTableId, 1, 1));
        dbBinlog.addBinlog(BinlogTestUtils.newBinlog(dbId, baseTableId, 1, 1), null);
        addDropTableBinlog(dbBinlog, baseTableId, 2);
        // one more binlog after the drop, so that gcDroppedResources can expire the drop record
        dbBinlog.addBinlog(BinlogTestUtils.newBinlog(dbId, baseTableId, 3, 3), null);

        Assert.assertEquals(TStatusCode.BINLOG_NOT_FOUND_TABLE,
                dbBinlog.getBinlog(baseTableId, 3, 10).first.getStatusCode());

        // the drop record (commitSeq 2) is expired by gc, the signal is cleared
        dbBinlog.gc(BinlogTestUtils.NO_GC_LIMIT);
        Assert.assertTrue(dbBinlog.getDroppedTables().isEmpty());
        Assert.assertNotEquals(TStatusCode.BINLOG_NOT_FOUND_TABLE,
                dbBinlog.getBinlog(baseTableId, -1, 10).first.getStatusCode());
    }

    // The master and the follower record the partitions replaced by a REPLACE_PARTITIONS binlog from
    // the operation log, an image recovers them from the binlog data. Both must record them.
    @Test
    public void testReplacePartitionsDroppedPartitionsRecovered() {
        MockBinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(Maps.newHashMap());
        binlogConfigCache.addDbBinlogConfig(dbId, true, 1000);
        binlogConfigCache.addTableBinlogConfig(dbId, baseTableId, true, 1000);

        ReplacePartitionOperationLog log = GsonUtils.GSON.fromJson("{\"dbId\":" + dbId + ",\"tblId\":"
                + baseTableId + ",\"partitionIds\":[50003,50004]}", ReplacePartitionOperationLog.class);
        TBinlog binlog = BinlogTestUtils.newBinlog(dbId, baseTableId, 103, 103);
        binlog.setType(TBinlogType.REPLACE_PARTITIONS);
        binlog.setData(log.toJson());
        List<Pair<Long, Long>> expected = Lists.newArrayList(Pair.of(50003L, 103L), Pair.of(50004L, 103L));

        DBBinlog master = new DBBinlog(binlogConfigCache, binlog);
        master.addBinlog(new TBinlog(binlog), log);
        Assert.assertEquals(expected, master.getDroppedPartitions());

        DBBinlog recovered = new DBBinlog(binlogConfigCache, binlog);
        recovered.recoverBinlog(new TBinlog(binlog), true);
        Assert.assertEquals(expected, recovered.getDroppedPartitions());
    }

    // Table level gc (db binlog disabled): table A drops partition P at 103 while its writes to P
    // at 101 and 102 are not all recycled, and table B has recycled past 103. The drop marker of P
    // must be kept while A still serves the writes to P, otherwise a consumer of A sees a write to
    // a partition that is neither in the source meta nor in the dropped partitions.
    @Test
    public void testDroppedPartitionKeptUntilOwnerTableRecycled() {
        long tableA = baseTableId;
        long tableB = baseTableId + 1;
        long partitionId = 50000L;
        MockBinlogConfigCache binlogConfigCache = newTableLevelBinlogConfigCache(tableA, tableB);

        List<TBinlog> binlogs = Lists.newArrayList(
                BinlogTestUtils.newBinlog(dbId, tableA, 101, 101),
                BinlogTestUtils.newBinlog(dbId, tableA, 102, 102),
                newDropPartitionBinlog(tableA, partitionId, 103),
                BinlogTestUtils.newBinlog(dbId, tableB, 104, 104));
        DBBinlog master = newDbBinlog(binlogConfigCache, binlogs);
        DBBinlog follower = newDbBinlog(binlogConfigCache, binlogs);

        // A recycles 101 only, B recycles 104
        BinlogTombstone tombstone = master.gc(1);
        Assert.assertEquals(101L, (long) tombstone.getTableCommitSeqMap().get(tableA));
        Assert.assertEquals(104L, (long) tombstone.getTableCommitSeqMap().get(tableB));
        follower.replayGc(tombstone);

        // A still serves the write to P at 102, so P is still reported as dropped at 103
        Pair<TStatus, List<TBinlog>> result = master.getBinlog(tableA, 101, 10);
        Assert.assertEquals(TStatusCode.OK, result.first.getStatusCode());
        Assert.assertEquals(102, result.second.get(0).getCommitSeq());
        Assert.assertEquals(Lists.newArrayList(Pair.of(partitionId, 103L)), master.getDroppedPartitions());
        assertSameDroppedResources(master, follower, binlogConfigCache);

        // after A recycles 102 and 103, the marker of P is recycled too
        tombstone = master.gc(BinlogTestUtils.NO_GC_LIMIT);
        Assert.assertEquals(103L, (long) tombstone.getTableCommitSeqMap().get(tableA));
        follower.replayGc(tombstone);
        Assert.assertTrue(master.getDroppedPartitions().isEmpty());
        assertSameDroppedResources(master, follower, binlogConfigCache);
    }

    // Same as above for the dropped table marker of a non swap replace: the orig table must be
    // reported as dropped after its REPLACE_TABLE binlog is consumed, even if another table has
    // recycled past the replace.
    @Test
    public void testReplacedTableKeptUntilOwnerTableRecycled() {
        long tableA = baseTableId;
        long tableB = baseTableId + 1;
        MockBinlogConfigCache binlogConfigCache = newTableLevelBinlogConfigCache(tableA, tableB);

        TBinlog replaceBinlog = BinlogTestUtils.newBinlog(dbId, tableA, 102, 102);
        replaceBinlog.setType(TBinlogType.REPLACE_TABLE);
        replaceBinlog.setData("{\"origTblId\":" + tableA + ",\"swapTable\":false}");
        List<TBinlog> binlogs = Lists.newArrayList(
                BinlogTestUtils.newBinlog(dbId, tableA, 101, 101),
                replaceBinlog,
                BinlogTestUtils.newBinlog(dbId, tableB, 103, 103));
        DBBinlog master = newDbBinlog(binlogConfigCache, binlogs);
        DBBinlog follower = newDbBinlog(binlogConfigCache, binlogs);

        BinlogTombstone tombstone = master.gc(1);
        follower.replayGc(tombstone);

        Pair<TStatus, List<TBinlog>> result = master.getBinlog(tableA, 101, 10);
        Assert.assertEquals(TStatusCode.OK, result.first.getStatusCode());
        Assert.assertEquals(TBinlogType.REPLACE_TABLE, result.second.get(0).getType());
        Assert.assertEquals(TStatusCode.BINLOG_NOT_FOUND_TABLE,
                master.getBinlog(tableA, 102, 10).first.getStatusCode());
        assertSameDroppedResources(master, follower, binlogConfigCache);

        tombstone = master.gc(BinlogTestUtils.NO_GC_LIMIT);
        follower.replayGc(tombstone);
        Assert.assertTrue(master.getDroppedTables().isEmpty());
        assertSameDroppedResources(master, follower, binlogConfigCache);
    }

    // A db binlog gc recycles binlogs up to the expired commit seq but keeps the dropped resources at
    // exactly that commit seq. After the db binlog is disabled, the table level gc must remove such a
    // resource whose binlog is already gone, as an image recovered from the kept binlogs would not have it.
    @Test
    public void testDroppedPartitionLeftByDbGcRemovedAfterDbBinlogDisabled() {
        long tableA = baseTableId;
        long tableB = baseTableId + 1;
        long partitionId = 50000L;
        MockBinlogConfigCache binlogConfigCache = newTableLevelBinlogConfigCache(tableA, tableB);
        binlogConfigCache.addDbBinlogConfig(dbId, true, 102);

        List<TBinlog> binlogs = Lists.newArrayList(
                BinlogTestUtils.newBinlog(dbId, tableA, 101, 101),
                newDropPartitionBinlog(tableA, partitionId, 102),
                BinlogTestUtils.newBinlog(dbId, tableA, 103, 2000));
        DBBinlog master = newDbBinlog(binlogConfigCache, binlogs);
        DBBinlog follower = newDbBinlog(binlogConfigCache, binlogs);

        // the db gc recycles 101 and 102, the marker at 102 is left
        BinlogTombstone tombstone = master.gc(BinlogTestUtils.NO_GC_LIMIT);
        Assert.assertEquals(102, tombstone.getCommitSeq());
        follower.replayGc(tombstone);
        Assert.assertEquals(Lists.newArrayList(Pair.of(partitionId, 102L)), master.getDroppedPartitions());

        // disable the db binlog, then a table level gc recycles the binlog of b at 104
        binlogConfigCache.addDbBinlogConfig(dbId, false, 0L);
        for (DBBinlog dbBinlog : Lists.newArrayList(master, follower)) {
            dbBinlog.addBinlog(BinlogTestUtils.newBinlog(dbId, tableB, 104, 104), null);
        }
        tombstone = master.gc(BinlogTestUtils.NO_GC_LIMIT);
        Assert.assertEquals(104L, (long) tombstone.getTableCommitSeqMap().get(tableB));
        follower.replayGc(tombstone);
        Assert.assertTrue(master.getDroppedPartitions().isEmpty());
        assertSameDroppedResources(master, follower, binlogConfigCache);
    }

    // The dropped resources after the largest commit seq recycled in a round are not touched.
    @Test
    public void testDroppedPartitionAfterRecycledBinlogsKept() {
        long tableA = baseTableId;
        long tableB = baseTableId + 1;
        MockBinlogConfigCache binlogConfigCache = newTableLevelBinlogConfigCache(tableA, tableB);

        List<TBinlog> binlogs = Lists.newArrayList(
                BinlogTestUtils.newBinlog(dbId, tableB, 101, 101),
                newDropPartitionBinlog(tableA, 50001L, 102),
                newDropPartitionBinlog(tableA, 50002L, 103));
        // not expired
        binlogs.get(1).setTimestamp(2000);
        binlogs.get(2).setTimestamp(2000);
        DBBinlog master = newDbBinlog(binlogConfigCache, binlogs);
        DBBinlog follower = newDbBinlog(binlogConfigCache, binlogs);

        BinlogTombstone tombstone = master.gc(BinlogTestUtils.NO_GC_LIMIT);
        Assert.assertEquals(101, tombstone.getCommitSeq());
        follower.replayGc(tombstone);
        Assert.assertEquals(Lists.newArrayList(Pair.of(50001L, 102L), Pair.of(50002L, 103L)),
                master.getDroppedPartitions());
        assertSameDroppedResources(master, follower, binlogConfigCache);
    }

    // The drops of different tables may add their records in an order different from their commit
    // seqs, e.g. b's drop at 105 before a's drop at 103. Recycling 103 must still remove its record.
    @Test
    public void testDroppedPartitionsAddedOutOfOrder() {
        long tableA = baseTableId;
        long tableB = baseTableId + 1;
        MockBinlogConfigCache binlogConfigCache = newTableLevelBinlogConfigCache(tableA, tableB);

        TBinlog writeA = BinlogTestUtils.newBinlog(dbId, tableA, 101, 101);
        TBinlog dropA = newDropPartitionBinlog(tableA, 50001L, 103);
        TBinlog dropB = newDropPartitionBinlog(tableB, 50002L, 105);
        // not expired
        dropB.setTimestamp(2000);
        // the master adds b's drop first, the follower replays and an image recovers by commit seq
        DBBinlog master = newDbBinlog(binlogConfigCache, Lists.newArrayList(writeA, dropB, dropA));
        DBBinlog follower = newDbBinlog(binlogConfigCache, Lists.newArrayList(writeA, dropA, dropB));
        Assert.assertEquals(Lists.newArrayList(Pair.of(50002L, 105L), Pair.of(50001L, 103L)),
                master.getDroppedPartitions());

        // a recycles 101 and 103
        BinlogTombstone tombstone = master.gc(BinlogTestUtils.NO_GC_LIMIT);
        Assert.assertEquals(103L, (long) tombstone.getTableCommitSeqMap().get(tableA));
        follower.replayGc(tombstone);
        Assert.assertEquals(Lists.newArrayList(Pair.of(50002L, 105L)), master.getDroppedPartitions());
        assertSameDroppedResources(master, follower, binlogConfigCache);
    }

    // Same as testDroppedPartitionKeptUntilOwnerTableRecycled for the dropped index marker of a
    // DROP_ROLLUP.
    @Test
    public void testDroppedIndexKeptUntilOwnerTableRecycled() {
        long tableA = baseTableId;
        long tableB = baseTableId + 1;
        long indexId = 60000L;
        MockBinlogConfigCache binlogConfigCache = newTableLevelBinlogConfigCache(tableA, tableB);

        TBinlog dropRollup = BinlogTestUtils.newBinlog(dbId, tableA, 103, 103);
        dropRollup.setType(TBinlogType.DROP_ROLLUP);
        dropRollup.setData("{\"tableId\":" + tableA + ",\"indexId\":" + indexId + "}");
        List<TBinlog> binlogs = Lists.newArrayList(
                BinlogTestUtils.newBinlog(dbId, tableA, 101, 101),
                BinlogTestUtils.newBinlog(dbId, tableA, 102, 102),
                dropRollup,
                BinlogTestUtils.newBinlog(dbId, tableB, 104, 104));
        DBBinlog master = newDbBinlog(binlogConfigCache, binlogs);
        DBBinlog follower = newDbBinlog(binlogConfigCache, binlogs);

        // A recycles 101 only, B recycles 104
        BinlogTombstone tombstone = master.gc(1);
        follower.replayGc(tombstone);
        Assert.assertEquals(Lists.newArrayList(Pair.of(indexId, 103L)), master.getDroppedIndexes());
        assertSameDroppedResources(master, follower, binlogConfigCache);

        tombstone = master.gc(BinlogTestUtils.NO_GC_LIMIT);
        follower.replayGc(tombstone);
        Assert.assertTrue(master.getDroppedIndexes().isEmpty());
        assertSameDroppedResources(master, follower, binlogConfigCache);
    }

    // BE only recycles the binlogs of the tablets it is told, so the gc of a table must tell it the partitions of
    // all the UPSERT binlogs the table recycles in a round, not only the partitions of the last one. A table is
    // recycled by the ttl of the table if the db binlog is disabled, or by the commit seq the db recycles to if the
    // db binlog is enabled.
    @Test
    public void testGcAllPartitionsOfRecycledUpserts() {
        long tableA = baseTableId;
        long tableB = baseTableId + 1;
        for (boolean dbBinlogEnable : new boolean[] {false, true}) {
            String message = "dbBinlogEnable: " + dbBinlogEnable;
            DBBinlog dbBinlog = newDbBinlog(newGcConfigCache(dbBinlogEnable, tableA, tableB),
                    newInterleavedUpsertBinlogs(tableA, tableB));

            BinlogTombstone tombstone = dbBinlog.gc(BinlogTestUtils.NO_GC_LIMIT);

            Assert.assertEquals(message, dbBinlogEnable, tombstone.isDbBinlogTomstone());
            Assert.assertEquals(message, 106, tombstone.getCommitSeq());
            Assert.assertEquals(message, ImmutableMap.of(
                    tableA, BinlogTestUtils.partitionVersions(partitionA1, 3, partitionA2, 2),
                    tableB, BinlogTestUtils.partitionVersions(partitionB1, 3, partitionB2, 2)),
                    BinlogTestUtils.getGcPartitionVersions(tombstone));
        }
    }

    // A transaction that writes several tables is an UPSERT binlog of each of the tables, and the partitions of
    // a table are only the partitions written to the table.
    @Test
    public void testGcOnlyPartitionsOfEachTable() {
        long tableA = baseTableId;
        long tableB = baseTableId + 1;
        for (boolean dbBinlogEnable : new boolean[] {false, true}) {
            String message = "dbBinlogEnable: " + dbBinlogEnable;
            DBBinlog dbBinlog = newDbBinlog(newGcConfigCache(dbBinlogEnable, tableA, tableB), Lists.newArrayList(
                    BinlogTestUtils.newUpsertBinlog(dbId, 101, 101, ImmutableMap.of(
                            tableA, BinlogTestUtils.newTableRecord(partitionA1, 2),
                            tableB, BinlogTestUtils.newTableRecord(partitionB1, 2))),
                    newUpsertBinlog(tableA, 102, partitionA1, 3),
                    BinlogTestUtils.newUpsertBinlog(dbId, 103, 103, ImmutableMap.of(
                            tableB, BinlogTestUtils.newTableRecord(partitionB2, 2),
                            tableA, BinlogTestUtils.newTableRecord(partitionA2, 2)))));

            BinlogTombstone tombstone = dbBinlog.gc(BinlogTestUtils.NO_GC_LIMIT);

            Assert.assertEquals(message, 103, tombstone.getCommitSeq());
            Assert.assertEquals(message, ImmutableMap.of(
                    tableA, BinlogTestUtils.partitionVersions(partitionA1, 3, partitionA2, 2),
                    tableB, BinlogTestUtils.partitionVersions(partitionB1, 2, partitionB2, 2)),
                    BinlogTestUtils.getGcPartitionVersions(tombstone));
        }
    }

    // At most maxExpiredNum binlogs are recycled in a round: of the db if the db binlog is enabled, or of each
    // table if it is disabled. Only the partitions of the binlogs recycled in a round are told in the round, and
    // the partitions of the rest are told in the next rounds.
    @Test
    public void testGcPartitionsOfRecycledUpsertsPerRound() {
        long tableA = baseTableId;
        long tableB = baseTableId + 1;
        for (boolean dbBinlogEnable : new boolean[] {false, true}) {
            String message = "dbBinlogEnable: " + dbBinlogEnable;
            DBBinlog dbBinlog = newDbBinlog(newGcConfigCache(dbBinlogEnable, tableA, tableB),
                    newInterleavedUpsertBinlogs(tableA, tableB));
            long maxExpiredNum = dbBinlogEnable ? 4 : 2;

            BinlogTombstone tombstone = dbBinlog.gc(maxExpiredNum);
            Assert.assertEquals(message, 104, tombstone.getCommitSeq());
            Assert.assertEquals(message, ImmutableMap.of(
                    tableA, BinlogTestUtils.partitionVersions(partitionA1, 3),
                    tableB, BinlogTestUtils.partitionVersions(partitionB1, 2, partitionB2, 2)),
                    BinlogTestUtils.getGcPartitionVersions(tombstone));

            tombstone = dbBinlog.gc(maxExpiredNum);
            Assert.assertEquals(message, 106, tombstone.getCommitSeq());
            Assert.assertEquals(message, ImmutableMap.of(
                    tableA, BinlogTestUtils.partitionVersions(partitionA2, 2),
                    tableB, BinlogTestUtils.partitionVersions(partitionB1, 3)),
                    BinlogTestUtils.getGcPartitionVersions(tombstone));

            Assert.assertNull(message, dbBinlog.gc(maxExpiredNum));
        }
    }

    // The version of a partition is the one of its last UPSERT binlog, whatever the largest one is, as the version of
    // a partition goes back when it is reset (by a restore or ADMIN SET PARTITION VERSION), and the tombstone of the
    // db has the commit seqs of these binlogs of the partitions of all the tables, for BinlogGcer to skip the
    // versions before the reset.
    @Test
    public void testGcVersionAndCommitSeqOfLastUpsertOfPartitions() {
        long tableA = baseTableId;
        long tableB = baseTableId + 1;
        for (boolean dbBinlogEnable : new boolean[] {false, true}) {
            String message = "dbBinlogEnable: " + dbBinlogEnable;
            // A1 is reset after 101 and B1 is reset after 102
            DBBinlog dbBinlog = newDbBinlog(newGcConfigCache(dbBinlogEnable, tableA, tableB), Lists.newArrayList(
                    newUpsertBinlog(tableA, 101, partitionA1, 100),
                    newUpsertBinlog(tableB, 102, partitionB1, 50),
                    newUpsertBinlog(tableA, 103, partitionA1, 6),
                    newUpsertBinlog(tableB, 104, partitionB2, 2),
                    newUpsertBinlog(tableA, 105, partitionA2, 2),
                    newUpsertBinlog(tableB, 106, partitionB1, 3)));

            BinlogTombstone tombstone = dbBinlog.gc(BinlogTestUtils.NO_GC_LIMIT);

            Assert.assertEquals(message, 106, tombstone.getCommitSeq());
            Assert.assertEquals(message, ImmutableMap.of(
                    tableA, BinlogTestUtils.partitionVersions(partitionA1, 6, partitionA2, 2),
                    tableB, BinlogTestUtils.partitionVersions(partitionB1, 3, partitionB2, 2)),
                    BinlogTestUtils.getGcPartitionVersions(tombstone));
            Assert.assertEquals(message, BinlogTestUtils.partitionCommitSeqs(
                    partitionA1, 103, partitionA2, 105, partitionB1, 106, partitionB2, 104),
                    tombstone.getPartitionCommitSeqMap());
        }
    }

    // The binlog of a table is disabled, then the whole binlog of the table is recycled, and the partitions of all
    // its UPSERT binlogs are told to BE.
    @Test
    public void testGcAllPartitionsOfDisabledTable() {
        long tableA = baseTableId;
        long tableB = baseTableId + 1;
        MockBinlogConfigCache binlogConfigCache = newTableLevelBinlogConfigCache(tableA, tableB);
        binlogConfigCache.addTableBinlogConfig(dbId, tableA, false, 1000);
        List<TBinlog> binlogs = Lists.newArrayList(
                newUpsertBinlog(tableA, 101, partitionA1, 2),
                newUpsertBinlog(tableA, 102, partitionA1, 3),
                newUpsertBinlog(tableA, 103, partitionA2, 2),
                newUpsertBinlog(tableB, 104, partitionB1, 2));
        // the binlog of B is enabled and not expired
        binlogs.get(3).setTimestamp(2000);

        BinlogTombstone tombstone = newDbBinlog(binlogConfigCache, binlogs).gc(BinlogTestUtils.NO_GC_LIMIT);

        Assert.assertFalse(tombstone.isDbBinlogTomstone());
        Assert.assertEquals(103, tombstone.getCommitSeq());
        Assert.assertEquals(ImmutableMap.of(tableA, 103L), tombstone.getTableCommitSeqMap());
        Assert.assertEquals(ImmutableMap.of(
                tableA, BinlogTestUtils.partitionVersions(partitionA1, 3, partitionA2, 2)),
                BinlogTestUtils.getGcPartitionVersions(tombstone));
    }

    // The UPSERT binlog of a transaction that writes two tables is recycled by each table separately, and the
    // gc of a table leaves it intact for the other table, which parses it later.
    @Test
    public void testGcSharedUpsertRecycledByTablesSeparately() {
        long tableA = baseTableId;
        long tableB = baseTableId + 1;
        MockBinlogConfigCache binlogConfigCache = newTableLevelBinlogConfigCache(tableA, tableB);
        // the binlogs of B are not expired for now
        binlogConfigCache.addTableBinlogConfig(dbId, tableB, true, 100);
        DBBinlog dbBinlog = newDbBinlog(binlogConfigCache, Lists.newArrayList(
                BinlogTestUtils.newUpsertBinlog(dbId, 101, 101, ImmutableMap.of(
                        tableA, BinlogTestUtils.newTableRecord(partitionA1, 2),
                        tableB, BinlogTestUtils.newTableRecord(partitionB1, 2))),
                newUpsertBinlog(tableA, 102, partitionA1, 3),
                newUpsertBinlog(tableB, 103, partitionB2, 2)));

        BinlogTombstone tombstone = dbBinlog.gc(BinlogTestUtils.NO_GC_LIMIT);
        Assert.assertEquals(102, tombstone.getCommitSeq());
        Assert.assertEquals(ImmutableMap.of(tableA, 102L), tombstone.getTableCommitSeqMap());
        Assert.assertEquals(ImmutableMap.of(tableA, BinlogTestUtils.partitionVersions(partitionA1, 3)),
                BinlogTestUtils.getGcPartitionVersions(tombstone));

        // B is expired now
        binlogConfigCache.addTableBinlogConfig(dbId, tableB, true, 1000);
        tombstone = dbBinlog.gc(BinlogTestUtils.NO_GC_LIMIT);
        Assert.assertEquals(103, tombstone.getCommitSeq());
        Assert.assertEquals(ImmutableMap.of(tableB, 103L), tombstone.getTableCommitSeqMap());
        Assert.assertEquals(ImmutableMap.of(tableB, BinlogTestUtils.partitionVersions(partitionB1, 2, partitionB2, 2)),
                BinlogTestUtils.getGcPartitionVersions(tombstone));
    }

    // A round without any UPSERT binlog recycled tells BE nothing but it still advances the position.
    @Test
    public void testGcWithoutUpsert() {
        long tableA = baseTableId;
        long tableB = baseTableId + 1;
        for (boolean dbBinlogEnable : new boolean[] {false, true}) {
            String message = "dbBinlogEnable: " + dbBinlogEnable;
            DBBinlog dbBinlog = newDbBinlog(newGcConfigCache(dbBinlogEnable, tableA, tableB), Lists.newArrayList(
                    BinlogTestUtils.newBinlog(dbId, tableA, 101, 101),
                    BinlogTestUtils.newBinlog(dbId, tableB, 102, 102),
                    newUpsertBinlog(tableA, 103, partitionA1, 2)));
            // the round recycles the first two binlogs of the db, or the first binlog of each table
            long maxExpiredNum = dbBinlogEnable ? 2 : 1;

            BinlogTombstone tombstone = dbBinlog.gc(maxExpiredNum);

            Assert.assertEquals(message, 102, tombstone.getCommitSeq());
            Assert.assertEquals(message, 102, getDbDummyCommitSeq(dbBinlog));
            Assert.assertEquals(message, ImmutableMap.of(), BinlogTestUtils.getGcPartitionVersions(tombstone));
            Assert.assertEquals(message, 101L, (long) tombstone.getTableCommitSeqMap().get(tableA));
            Assert.assertEquals(message, 102L, (long) tombstone.getTableCommitSeqMap().get(tableB));
        }
    }

    // The followers replay the gc only up to the position of the master, without the partitions told to BE: the
    // binlogs of the follower are the same as the master's after the gc, in each round.
    @Test
    public void testReplayGcAfterAllPartitionsRecycled() {
        long tableA = baseTableId;
        long tableB = baseTableId + 1;
        for (boolean dbBinlogEnable : new boolean[] {false, true}) {
            String message = "dbBinlogEnable: " + dbBinlogEnable;
            MockBinlogConfigCache binlogConfigCache = newGcConfigCache(dbBinlogEnable, tableA, tableB);
            DBBinlog master = newDbBinlog(binlogConfigCache, newInterleavedUpsertBinlogs(tableA, tableB));
            // the data of an UPSERT binlog can not be parsed, the replay must not parse it
            List<TBinlog> followerBinlogs = newInterleavedUpsertBinlogs(tableA, tableB);
            for (TBinlog binlog : followerBinlogs) {
                binlog.setData("not a json");
            }
            DBBinlog follower = newDbBinlog(binlogConfigCache, followerBinlogs);
            long maxExpiredNum = dbBinlogEnable ? 4 : 2;

            for (long expectedCommitSeq : new long[] {104, 106}) {
                BinlogTombstone tombstone = master.gc(maxExpiredNum);
                Assert.assertEquals(message, expectedCommitSeq, tombstone.getCommitSeq());
                Assert.assertEquals(message, expectedCommitSeq, getDbDummyCommitSeq(master));
                Assert.assertFalse(message, BinlogTestUtils.getGcPartitionVersions(tombstone).isEmpty());

                // the partitions are not logged, see BinlogGcer
                Assert.assertTrue(message, tombstone.toJson().contains("partitionRecords"));
                tombstone.clearTableVersionMap();
                Assert.assertFalse(message, tombstone.toJson().contains("partitionRecords"));
                follower.replayGc(tombstone);

                Assert.assertEquals(message, expectedCommitSeq, getDbDummyCommitSeq(follower));
                assertSameBinlogs(message, master, follower);
            }
        }
    }

    private MockBinlogConfigCache newTableLevelBinlogConfigCache(long... tableIds) {
        long ttl = 1000;
        Map<String, Long> ttlMap = Maps.newHashMap();
        MockBinlogConfigCache binlogConfigCache = BinlogTestUtils.newMockBinlogConfigCache(ttlMap);
        binlogConfigCache.addDbBinlogConfig(dbId, false, 0L);
        for (long tableId : tableIds) {
            binlogConfigCache.addTableBinlogConfig(dbId, tableId, true, ttl);
        }
        return binlogConfigCache;
    }

    private TBinlog newDropPartitionBinlog(long tableId, long partitionId, long commitSeq) {
        TBinlog binlog = BinlogTestUtils.newBinlog(dbId, tableId, commitSeq, commitSeq);
        binlog.setType(TBinlogType.DROP_PARTITION);
        binlog.setData(new DropPartitionInfo(dbId, tableId, partitionId, "p", false, false, 0, 0, 0).toJson());
        return binlog;
    }

    // Add copies of the binlogs, so that each DBBinlog has its own table_ref.
    private DBBinlog newDbBinlog(MockBinlogConfigCache binlogConfigCache, List<TBinlog> binlogs) {
        DBBinlog dbBinlog = new DBBinlog(binlogConfigCache, new TBinlog(binlogs.get(0)));
        for (TBinlog binlog : binlogs) {
            dbBinlog.addBinlog(new TBinlog(binlog), null);
        }
        return dbBinlog;
    }

    // The follower replaying the gc and an image of the master must have the same dropped
    // resources as the master.
    private void assertSameDroppedResources(DBBinlog master, DBBinlog follower,
            MockBinlogConfigCache binlogConfigCache) {
        // recover from an image of the master, the same order as BinlogManager.read
        List<TBinlog> all = new ArrayList<>();
        master.getAllBinlogs(all);
        List<TBinlog> tableDummies = Lists.newArrayList();
        DBBinlog recovered = null;
        for (TBinlog binlog : all) {
            TBinlog copy = new TBinlog(binlog);
            copy.setTableRef(0);
            if (copy.getType() == TBinlogType.DUMMY) {
                if (copy.getBelong() == -1) {
                    recovered = DBBinlog.recoverDbBinlog(binlogConfigCache, copy, tableDummies, false);
                } else {
                    tableDummies.add(copy);
                }
            } else {
                recovered.recoverBinlog(copy, false);
            }
        }

        for (DBBinlog other : Lists.newArrayList(follower, recovered)) {
            Assert.assertEquals(master.getDroppedPartitions(), other.getDroppedPartitions());
            Assert.assertEquals(master.getDroppedTables(), other.getDroppedTables());
            Assert.assertEquals(master.getDroppedIndexes(), other.getDroppedIndexes());
        }
    }

    // The binlogs (the dummy binlogs included) of the follower are the same as the master's, except the data.
    private void assertSameBinlogs(String message, DBBinlog master, DBBinlog follower) {
        List<TBinlog> masterBinlogs = Lists.newArrayList();
        master.getAllBinlogs(masterBinlogs);
        List<TBinlog> followerBinlogs = Lists.newArrayList();
        follower.getAllBinlogs(followerBinlogs);

        Assert.assertEquals(message, masterBinlogs.size(), followerBinlogs.size());
        for (int i = 0; i < masterBinlogs.size(); ++i) {
            TBinlog expected = masterBinlogs.get(i);
            TBinlog actual = followerBinlogs.get(i);
            Assert.assertEquals(message, expected.getType(), actual.getType());
            Assert.assertEquals(message, expected.getCommitSeq(), actual.getCommitSeq());
            Assert.assertEquals(message, expected.getBelong(), actual.getBelong());
            Assert.assertEquals(message, expected.getTableRef(), actual.getTableRef());
        }
    }

    // The UPSERT binlog of a transaction that writes one table, its timestamp is its commit seq.
    // partitionVersions: partitionId, version, partitionId, version, ...
    private TBinlog newUpsertBinlog(long tableId, long commitSeq, long... partitionVersions) {
        return BinlogTestUtils.newUpsertBinlog(dbId, tableId, commitSeq, commitSeq, partitionVersions);
    }

    // The UPSERT binlogs of the two tables in turn, which write the partitions:
    // table A: A1@2, A1@3, A2@2; table B: B1@2, B2@2, B1@3.
    private List<TBinlog> newInterleavedUpsertBinlogs(long tableA, long tableB) {
        return Lists.newArrayList(
                newUpsertBinlog(tableA, 101, partitionA1, 2),
                newUpsertBinlog(tableB, 102, partitionB1, 2),
                newUpsertBinlog(tableA, 103, partitionA1, 3),
                newUpsertBinlog(tableB, 104, partitionB2, 2),
                newUpsertBinlog(tableA, 105, partitionA2, 2),
                newUpsertBinlog(tableB, 106, partitionB1, 3));
    }

    // The ttl of the tables, and of the db if its binlog is enabled, is 1000, so the binlogs with a timestamp
    // not after it are expired.
    private MockBinlogConfigCache newGcConfigCache(boolean dbBinlogEnable, long... tableIds) {
        MockBinlogConfigCache binlogConfigCache = newTableLevelBinlogConfigCache(tableIds);
        if (dbBinlogEnable) {
            binlogConfigCache.addDbBinlogConfig(dbId, true, 1000);
        }
        return binlogConfigCache;
    }
}
