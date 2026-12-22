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

import org.apache.doris.catalog.BinlogConfig;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.persist.BinlogGcInfo;
import org.apache.doris.task.BinlogGcTask;
import org.apache.doris.thrift.TBinlog;
import org.apache.doris.thrift.TBinlogType;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TTabletGcBinlogInfo;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.apache.thrift.TException;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.transport.TMemoryBuffer;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class BinlogManagerTest {
    private Map<Long, List<Long>> frameWork;

    private int dbNum = 2;
    private int tableNumPerDb = 3;

    private long dbBaseId = 10000;
    private long tableBaseId = 100;
    private long baseNum = 10000;
    private long timeNow = baseNum;
    private long ttl = 3;

    private boolean enableDbBinlog = false;
    private boolean enableTableBinlog = true;

    @BeforeClass
    public static void beforeClass() {
        Config.enable_feature_binlog = true;
    }

    @Before
    public void setUp() {
        Assert.assertTrue(tableNumPerDb < 100);
        enableDbBinlog = false;
        enableTableBinlog = true;
        frameWork = Maps.newHashMap();
        for (int dbOff = 1; dbOff <= dbNum; ++dbOff) {
            long dbId = dbOff * dbBaseId;
            List<Long> tableIds = Lists.newArrayList();
            for (int tblOff = 1; tblOff <= tableNumPerDb; ++tblOff) {
                tableIds.add(tableBaseId * tblOff + dbId);
            }
            frameWork.put(dbId, tableIds);
        }

        new MockUp<BinlogConfigCache>() {
            @Mock
            public BinlogConfig getDBBinlogConfig(long dbId) {
                return new BinlogConfig();
            }

            @Mock
            public BinlogConfig getTableBinlogConfig(long dbId, long tableId) {
                return new BinlogConfig();
            }

            @Mock
            public boolean isEnableTable(long dbId, long tableId) {
                return enableTableBinlog;
            }

            @Mock
            public boolean isEnableDB(long dbId) {
                return enableDbBinlog;
            }
        };

        new MockUp<BinlogConfig>() {
            @Mock
            public long getTtlSeconds() {
                return ttl;
            }

            @Mock
            public boolean isEnable() {
                return enableDbBinlog;
            }
        };

        new MockUp<Env>() {
            @Mock
            public InternalCatalog getCurrentInternalCatalog() {
                return EnvFactory.getInstance().createInternalCatalog();
            }
        };

        new MockUp<InternalCatalog>() {
            @Mock
            public Database getDbNullable(long dbId) {
                return new Database();
            }
        };

        new MockUp<Database>() {
            @Mock
            public BinlogConfig getBinlogConfig() {
                return new BinlogConfig();
            }
        };
    }

    @Test
    public void testAddSingleTableBinlogWhenOnlyDbBinlogEnabled() throws NoSuchMethodException,
            InvocationTargetException, IllegalAccessException, NoSuchFieldException {
        enableDbBinlog = true;
        enableTableBinlog = false;

        Method addBinlog = BinlogManager.class.getDeclaredMethod("addBinlog", long.class, List.class,
                long.class, long.class, TBinlogType.class, String.class, boolean.class, Object.class);
        addBinlog.setAccessible(true);
        Field dbBinlogMapField = BinlogManager.class.getDeclaredField("dbBinlogMap");
        dbBinlogMapField.setAccessible(true);

        BinlogManager manager = new BinlogManager();
        long commitSeq = 1L;
        addBinlog.invoke(manager, dbBaseId, Lists.newArrayList(tableBaseId), commitSeq, timeNow,
                TBinlogType.UPSERT, "", false, null);

        Map<Long, DBBinlog> dbBinlogMap = (Map<Long, DBBinlog>) dbBinlogMapField.get(manager);
        Assert.assertTrue(dbBinlogMap.containsKey(dbBaseId));
        List<TBinlog> binlogs = Lists.newArrayList();
        dbBinlogMap.get(dbBaseId).getAllBinlogs(binlogs);
        boolean found = false;
        for (TBinlog binlog : binlogs) {
            if (binlog.getType() == TBinlogType.UPSERT && binlog.getCommitSeq() == commitSeq) {
                found = true;
                break;
            }
        }
        Assert.assertTrue(found);
    }

    @Test
    public void testGetBinlog()
            throws NoSuchMethodException, InvocationTargetException, IllegalAccessException {
        // reflect BinlogManager
        Method addBinlog = BinlogManager.class.getDeclaredMethod("addBinlog", TBinlog.class, Object.class);
        addBinlog.setAccessible(true);

        // init binlog manager & addBinlog
        BinlogManager manager = new BinlogManager();

        // insert table binlogs
        int binlogNum = 10;
        for (int i = 1; i <= binlogNum; ++i) {
            TBinlog binlog = BinlogTestUtils.newBinlog(dbBaseId, tableBaseId, i, i);
            if (i % 2 == 0) {
                binlog.setType(TBinlogType.CREATE_TABLE);
            }
            addBinlog.invoke(manager, binlog, null);

        }

        // test get
        Pair<TStatus, TBinlog> pair;

        // get too old
        pair = manager.getBinlog(dbBaseId, tableBaseId, -99);
        Assert.assertEquals(TStatusCode.BINLOG_TOO_OLD_COMMIT_SEQ, pair.first.getStatusCode());
        Assert.assertEquals(TBinlogType.DUMMY, pair.second.getType());

        // get odd commit seq in table level ok
        pair = manager.getBinlog(dbBaseId, tableBaseId, 5);
        Assert.assertEquals(TStatusCode.OK, pair.first.getStatusCode());
        Assert.assertEquals(5 + 2, pair.second.getCommitSeq());

        // get even commit seq in table level ok
        pair = manager.getBinlog(dbBaseId, tableBaseId, 6);
        Assert.assertEquals(TStatusCode.OK, pair.first.getStatusCode());
        Assert.assertEquals(6 + 1, pair.second.getCommitSeq());

        // get odd commit seq in db level ok
        pair = manager.getBinlog(dbBaseId, -1, 5);
        Assert.assertEquals(TStatusCode.OK, pair.first.getStatusCode());
        Assert.assertEquals(5 + 1, pair.second.getCommitSeq());

        // get even commit seq in db level ok
        pair = manager.getBinlog(dbBaseId, -1, 6);
        Assert.assertEquals(TStatusCode.OK, pair.first.getStatusCode());
        Assert.assertEquals(6 + 1, pair.second.getCommitSeq());

        // get too new
        pair = manager.getBinlog(dbBaseId, tableBaseId, 999);
        Assert.assertEquals(TStatusCode.BINLOG_TOO_NEW_COMMIT_SEQ, pair.first.getStatusCode());
        Assert.assertNull(pair.second);
    }

    // A reader waiting for a busy DBBinlog (e.g. a long gc holds its write lock) must not hold the lock
    // of BinlogManager. Otherwise a writer of BinlogManager (addBinlog of any db) waits for the reader,
    // and all readers of all dbs queue behind the writer.
    @Test
    public void testReaderWaitingDbBinlogNotHoldManagerLock() throws Exception {
        Method addBinlog = BinlogManager.class.getDeclaredMethod("addBinlog", TBinlog.class, Object.class);
        addBinlog.setAccessible(true);
        Field dbBinlogMapField = BinlogManager.class.getDeclaredField("dbBinlogMap");
        dbBinlogMapField.setAccessible(true);
        Field managerLockField = BinlogManager.class.getDeclaredField("lock");
        managerLockField.setAccessible(true);
        Field dbLockField = DBBinlog.class.getDeclaredField("lock");
        dbLockField.setAccessible(true);

        BinlogManager manager = new BinlogManager();
        addBinlog.invoke(manager, BinlogTestUtils.newBinlog(dbBaseId, tableBaseId, 1, 1), null);
        DBBinlog dbBinlog = ((Map<Long, DBBinlog>) dbBinlogMapField.get(manager)).get(dbBaseId);
        ReentrantReadWriteLock managerLock = (ReentrantReadWriteLock) managerLockField.get(manager);
        ReentrantReadWriteLock dbLock = (ReentrantReadWriteLock) dbLockField.get(dbBinlog);

        List<Runnable> readers = Lists.newArrayList(
                () -> manager.getBinlog(dbBaseId, tableBaseId, 0, 1),
                () -> manager.getBinlogLag(dbBaseId, tableBaseId, 0),
                () -> manager.getDroppedPartitions(dbBaseId),
                () -> manager.getDroppedTables(dbBaseId),
                () -> manager.getDroppedIndexes(dbBaseId),
                () -> manager.getBinlogInfo());
        for (Runnable reader : readers) {
            AtomicReference<Throwable> readerError = new AtomicReference<>();
            Thread readerThread = new Thread(reader);
            readerThread.setUncaughtExceptionHandler((thread, e) -> readerError.set(e));
            dbLock.writeLock().lock();
            try {
                readerThread.start();
                long deadline = System.currentTimeMillis() + 10000;
                while (!dbLock.hasQueuedThread(readerThread)) {
                    Assert.assertNull(readerError.get());
                    Assert.assertTrue("reader does not wait for the db binlog lock",
                            System.currentTimeMillis() < deadline);
                    Thread.sleep(10);
                }
                Assert.assertTrue(managerLock.writeLock().tryLock(5, TimeUnit.SECONDS));
                managerLock.writeLock().unlock();
            } finally {
                dbLock.writeLock().unlock();
            }
            readerThread.join(10000);
            Assert.assertFalse(readerThread.isAlive());
            Assert.assertNull(readerError.get());
        }
    }

    @Test
    public void testPersist() throws NoSuchMethodException, InvocationTargetException, IllegalAccessException,
            IOException, NoSuchFieldException {
        // reflect BinlogManager
        // addBinlog method
        Method addBinlog = BinlogManager.class.getDeclaredMethod("addBinlog", TBinlog.class, Object.class);
        addBinlog.setAccessible(true);
        // dbBinlogMap
        Field dbBinlogMapField = BinlogManager.class.getDeclaredField("dbBinlogMap");
        dbBinlogMapField.setAccessible(true);

        // init binlog manager & addBinlog
        BinlogManager originManager = new BinlogManager();

        // insert binlogs
        long commitSeq = baseNum;
        for (Map.Entry<Long, List<Long>> dbEntry : frameWork.entrySet()) {
            long dbId = dbEntry.getKey();
            for (long tableId : dbEntry.getValue()) {
                addBinlog.invoke(originManager, BinlogTestUtils.newBinlog(dbId, tableId, commitSeq, commitSeq), null);
                ++commitSeq;
            }
        }

        // init output stream
        ByteArrayOutputStream arrayOutputStream = new ByteArrayOutputStream();
        DataOutputStream outputStream = new DataOutputStream(arrayOutputStream);

        // serialize binlogs
        originManager.write(outputStream, 0L);

        // init another binlog manager
        BinlogManager newManager = new BinlogManager();

        // deserialize binlogs
        ByteArrayInputStream arrayInputStream = new ByteArrayInputStream(arrayOutputStream.toByteArray());
        DataInputStream inputStream = new DataInputStream(arrayInputStream);
        newManager.read(inputStream, 0L);

        // get origin & new dbbinlog's allbinlogs
        Map<Long, DBBinlog> originDbBinlogMap = (Map<Long, DBBinlog>) dbBinlogMapField.get(originManager);
        Map<Long, DBBinlog> newDbBinlogMap = (Map<Long, DBBinlog>) dbBinlogMapField.get(newManager);
        Assert.assertEquals(originDbBinlogMap.size(), newDbBinlogMap.size());
        for (long dbId : frameWork.keySet()) {
            List<TBinlog> originBinlogList = Lists.newArrayList();
            List<TBinlog> newBinlogList = Lists.newArrayList();
            originDbBinlogMap.get(dbId).getAllBinlogs(originBinlogList);
            newDbBinlogMap.get(dbId).getAllBinlogs(newBinlogList);
            Assert.assertEquals(originBinlogList.size(), newBinlogList.size());
            for (int i = 0; i < originBinlogList.size(); ++i) {
                Assert.assertEquals(originBinlogList.get(i).getCommitSeq(),
                        newBinlogList.get(i).getCommitSeq());
            }
        }
    }

    @Test
    public void testWriteTBinlogWithActualLength() throws NoSuchMethodException, InvocationTargetException,
            IllegalAccessException, IOException, NoSuchFieldException, TException {
        // reflect BinlogManager
        // addBinlog method
        Method addBinlog = BinlogManager.class.getDeclaredMethod("addBinlog", TBinlog.class, Object.class);
        addBinlog.setAccessible(true);
        // dbBinlogMap
        Field dbBinlogMapField = BinlogManager.class.getDeclaredField("dbBinlogMap");
        dbBinlogMapField.setAccessible(true);

        // init binlog manager & addBinlog
        BinlogManager originManager = new BinlogManager();

        // one small binlog whose serialized size is far less than BUFFER_SIZE(16KB),
        // one large binlog whose serialized size is larger than BUFFER_SIZE
        TBinlog smallBinlog = BinlogTestUtils.newBinlog(dbBaseId, tableBaseId, baseNum + 1, baseNum + 1);
        TBinlog largeBinlog = BinlogTestUtils.newBinlog(dbBaseId, tableBaseId, baseNum + 2, baseNum + 2);
        // CREATE_TABLE binlog data is not parsed as json when recovering
        largeBinlog.setType(TBinlogType.CREATE_TABLE);
        char[] largeData = new char[20 * 1024];
        Arrays.fill(largeData, 'a');
        largeBinlog.setData(new String(largeData));
        addBinlog.invoke(originManager, smallBinlog, null);
        addBinlog.invoke(originManager, largeBinlog, null);

        // serialize binlogs
        ByteArrayOutputStream arrayOutputStream = new ByteArrayOutputStream();
        DataOutputStream outputStream = new DataOutputStream(arrayOutputStream);
        originManager.write(outputStream, 0L);
        byte[] rawData = arrayOutputStream.toByteArray();

        // expected actual thrift serialized length of each binlog
        TMemoryBuffer smallBuffer = new TMemoryBuffer(32);
        smallBinlog.write(new TBinaryProtocol(smallBuffer));
        Assert.assertTrue(smallBuffer.length() < 16 * 1024);
        TMemoryBuffer largeBuffer = new TMemoryBuffer(32);
        largeBinlog.write(new TBinaryProtocol(largeBuffer));
        Assert.assertTrue(largeBuffer.length() > 16 * 1024);

        // the binlogs written to the stream, in stream order (table/db dummies included)
        Map<Long, DBBinlog> originDbBinlogMap = (Map<Long, DBBinlog>) dbBinlogMapField.get(originManager);
        List<TBinlog> expectedBinlogs = Lists.newArrayList();
        for (DBBinlog dbBinlog : originDbBinlogMap.values()) {
            dbBinlog.getAllBinlogs(expectedBinlogs);
        }

        // each record length in the stream must equal the actual serialized length,
        // not the padded TMemoryBuffer capacity
        DataInputStream checkStream = new DataInputStream(new ByteArrayInputStream(rawData));
        int binlogCount = checkStream.readInt();
        Assert.assertEquals(expectedBinlogs.size(), binlogCount);
        int totalRecordBytes = 0;
        for (int i = 0; i < binlogCount; ++i) {
            TMemoryBuffer buffer = new TMemoryBuffer(32);
            TBinlog expected = expectedBinlogs.get(i);
            if (expected.getType() == TBinlogType.DUMMY && expected.getBelong() == -1) {
                expected = new TBinlog(expected);
                expected.setBinlogGcUntrackedCommitSeq(
                        originDbBinlogMap.get(expected.getDbId()).getUntrackedGcCommitSeq());
            }
            expected.write(new TBinaryProtocol(buffer));
            int recordLength = checkStream.readInt();
            Assert.assertEquals(buffer.length(), recordLength);
            totalRecordBytes += 4 + recordLength;
            checkStream.skipBytes(recordLength);
        }
        Assert.assertEquals(4 + totalRecordBytes, rawData.length);

        // deserialize binlogs & compare with origin
        BinlogManager newManager = new BinlogManager();
        newManager.read(new DataInputStream(new ByteArrayInputStream(rawData)), 0L);
        Map<Long, DBBinlog> newDbBinlogMap = (Map<Long, DBBinlog>) dbBinlogMapField.get(newManager);
        Assert.assertEquals(originDbBinlogMap.size(), newDbBinlogMap.size());
        List<TBinlog> originBinlogList = Lists.newArrayList();
        List<TBinlog> newBinlogList = Lists.newArrayList();
        originDbBinlogMap.get(dbBaseId).getAllBinlogs(originBinlogList);
        newDbBinlogMap.get(dbBaseId).getAllBinlogs(newBinlogList);
        Assert.assertEquals(originBinlogList.size(), newBinlogList.size());
        for (int i = 0; i < originBinlogList.size(); ++i) {
            Assert.assertEquals(originBinlogList.get(i).getCommitSeq(), newBinlogList.get(i).getCommitSeq());
            Assert.assertEquals(originBinlogList.get(i).getData(), newBinlogList.get(i).getData());
        }
    }

    @Test
    public void testReplayGcFromTableLevel() throws NoSuchMethodException, InvocationTargetException,
            IllegalAccessException, NoSuchFieldException {
        // MockUp
        new MockUp<BinlogUtils>() {
            @Mock
            public long getExpiredMs(long ttl) {
                return timeNow - ttl;
            }
        };

        // reflect BinlogManager
        // addBinlog method
        Method addBinlog = BinlogManager.class.getDeclaredMethod("addBinlog", TBinlog.class, Object.class);
        addBinlog.setAccessible(true);
        // dbBinlogMap
        Field dbBinlogMapField = BinlogManager.class.getDeclaredField("dbBinlogMap");
        dbBinlogMapField.setAccessible(true);

        // init binlog origin & new manager
        BinlogManager originManager = new BinlogManager();
        BinlogManager newManager = new BinlogManager();

        // insert binlogs
        long commitSeq = 0;
        for (Map.Entry<Long, List<Long>> dbEntry : frameWork.entrySet()) {
            long dbId = dbEntry.getKey();
            for (long tableId : dbEntry.getValue()) {
                addBinlog.invoke(originManager, BinlogTestUtils.newBinlog(dbId, tableId, commitSeq, timeNow), null);
                addBinlog.invoke(newManager, BinlogTestUtils.newBinlog(dbId, tableId, commitSeq, timeNow), null);
                ++commitSeq;
            }
        }

        // origin manager gc & get BinlogGcInfo
        BinlogGcInfo info = new BinlogGcInfo(originManager.gc());

        // new manager replay gc
        newManager.replayGc(info);

        // get origin & new dbbinlog's allbinlogs
        Map<Long, DBBinlog> originDbBinlogMap = (Map<Long, DBBinlog>) dbBinlogMapField.get(originManager);
        Map<Long, DBBinlog> newDbBinlogMap = (Map<Long, DBBinlog>) dbBinlogMapField.get(newManager);
        Assert.assertEquals(originDbBinlogMap.size(), newDbBinlogMap.size());
        for (long dbId : frameWork.keySet()) {
            List<TBinlog> originBinlogList = Lists.newArrayList();
            List<TBinlog> newBinlogList = Lists.newArrayList();
            originDbBinlogMap.get(dbId).getAllBinlogs(originBinlogList);
            newDbBinlogMap.get(dbId).getAllBinlogs(newBinlogList);
            Assert.assertEquals(originBinlogList.size(), newBinlogList.size());
            for (int i = 0; i < originBinlogList.size(); ++i) {
                TBinlog originBinlog = originBinlogList.get(i);
                TBinlog newBinlog = newBinlogList.get(i);
                Assert.assertEquals(originBinlog.getCommitSeq(), newBinlog.getCommitSeq());
                if (newBinlog.getType() != TBinlogType.DUMMY) {
                    Assert.assertTrue(newBinlog.getTimestamp() > timeNow - ttl);
                }
            }
        }
    }

    @Test
    public void testReplayGcFromDbLevel() throws NoSuchMethodException, InvocationTargetException,
            IllegalAccessException, NoSuchFieldException {
        // MockUp
        new MockUp<BinlogUtils>() {
            @Mock
            public long getExpiredMs(long ttl) {
                return timeNow - ttl;
            }
        };

        // set dbBinlogEnable
        enableDbBinlog = true;

        // reflect BinlogManager
        // addBinlog method
        Method addBinlog = BinlogManager.class.getDeclaredMethod("addBinlog", TBinlog.class, Object.class);
        addBinlog.setAccessible(true);
        // dbBinlogMap
        Field dbBinlogMapField = BinlogManager.class.getDeclaredField("dbBinlogMap");
        dbBinlogMapField.setAccessible(true);

        // init binlog origin & new manager
        BinlogManager originManager = new BinlogManager();
        BinlogManager newManager = new BinlogManager();

        // insert binlogs
        long commitSeq = baseNum;
        for (Map.Entry<Long, List<Long>> dbEntry : frameWork.entrySet()) {
            long dbId = dbEntry.getKey();
            for (long tableId : dbEntry.getValue()) {
                ++commitSeq;
                addBinlog.invoke(originManager, BinlogTestUtils.newBinlog(dbId, tableId, commitSeq, commitSeq), null);
                addBinlog.invoke(newManager, BinlogTestUtils.newBinlog(dbId, tableId, commitSeq, commitSeq), null);
            }
        }
        timeNow = commitSeq;

        // origin manager gc & get BinlogGcInfo
        BinlogGcInfo info = new BinlogGcInfo(originManager.gc());

        // new manager replay gc
        newManager.replayGc(info);

        // get origin & new dbbinlog's allbinlogs
        Map<Long, DBBinlog> originDbBinlogMap = (Map<Long, DBBinlog>) dbBinlogMapField.get(originManager);
        Map<Long, DBBinlog> newDbBinlogMap = (Map<Long, DBBinlog>) dbBinlogMapField.get(newManager);
        Assert.assertEquals(originDbBinlogMap.size(), newDbBinlogMap.size());
        for (Map.Entry<Long, List<Long>> dbEntry : frameWork.entrySet()) {
            long dbId = dbEntry.getKey();
            List<TBinlog> originBinlogList = Lists.newArrayList();
            List<TBinlog> newBinlogList = Lists.newArrayList();
            originDbBinlogMap.get(dbId).getAllBinlogs(originBinlogList);
            newDbBinlogMap.get(dbId).getAllBinlogs(newBinlogList);
            Assert.assertEquals(originBinlogList.size(), newBinlogList.size());
            for (int i = 0; i < originBinlogList.size(); ++i) {
                TBinlog originBinlog = originBinlogList.get(i);
                TBinlog newBinlog = newBinlogList.get(i);
                Assert.assertEquals(originBinlog.getCommitSeq(), newBinlog.getCommitSeq());
                if (newBinlog.getType() != TBinlogType.DUMMY) {
                    Assert.assertTrue(newBinlog.getCommitSeq() > timeNow - ttl);
                }
            }
        }
    }

    // Write binlogs in the legacy FE image format: dbDummy has no binlog_gc_untracked_commit_seq.
    private byte[] writeLegacyImage(BinlogManager manager) throws Exception {
        Field dbBinlogMapField = BinlogManager.class.getDeclaredField("dbBinlogMap");
        dbBinlogMapField.setAccessible(true);
        Map<Long, DBBinlog> dbBinlogMap = (Map<Long, DBBinlog>) dbBinlogMapField.get(manager);
        List<TBinlog> binlogs = Lists.newArrayList();
        for (DBBinlog dbBinlog : dbBinlogMap.values()) {
            dbBinlog.getAllBinlogs(binlogs);
        }
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(baos)) {
            dos.writeInt(binlogs.size());
            BinlogManager.BinlogWriter writer = new BinlogManager.BinlogWriter();
            for (TBinlog binlog : binlogs) {
                TBinlog legacy = new TBinlog(binlog);
                legacy.unsetBinlogGcUntrackedCommitSeq();
                writer.write(dos, legacy);
            }
        }
        return baos.toByteArray();
    }

    private byte[] writeCurrentImage(BinlogManager manager) throws Exception {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(baos)) {
            manager.write(dos, 0L);
        }
        return baos.toByteArray();
    }

    private Map<Long, Long> sendGcTasks(List<BinlogTombstone> tombstones, long tableId, OlapTable table) {
        Map<Long, BinlogGcTask> tasks = Maps.newHashMap();
        BinlogGcer gcer = new BinlogGcer();
        for (BinlogTombstone tombstone : tombstones) {
            UpsertRecord.TableRecord record = tombstone.getTableVersionMap().get(tableId);
            if (record != null) {
                gcer.sendTableGcInfoToBe(tasks, table, record, tombstone.getPartitionCommitSeqMap());
            }
        }
        Map<Long, Long> tabletVersions = Maps.newHashMap();
        for (BinlogGcTask task : tasks.values()) {
            for (TTabletGcBinlogInfo info : task.toThrift().getTabletGcBinlogInfos()) {
                tabletVersions.put(info.getTabletId(), info.getVersion());
            }
        }
        return tabletVersions;
    }

    // Cross-version upgrade regression: an older FE writes A v100 and B v2, resets A to v5 in place
    // (without Partition#vrcs) and takes a checkpoint image. After upgrading to the new FE, A receives
    // v6 (and later up to v101). Recycling the pre-upgrade records must NOT send A <= v6 or A <= v100
    // to BE, while records written after the upgrade are recycled normally. Covered for both db-level
    // and table-level binlog GC.
    @Test
    public void testLegacyImageSetsConservativeGcStartBoundary() throws Exception {
        new MockUp<BinlogUtils>() {
            @Mock
            public long getExpiredMs(long ttl) {
                return timeNow - ttl;
            }
        };
        for (boolean dbLevel : new boolean[] {true, false}) {
            enableDbBinlog = dbLevel;
            enableTableBinlog = true;
            BinlogConfig dbCfg = new BinlogConfig(dbLevel, ttl, Long.MAX_VALUE, Long.MAX_VALUE);
            BinlogConfig tblCfg = new BinlogConfig(true, ttl, Long.MAX_VALUE, Long.MAX_VALUE);
            new MockUp<BinlogConfigCache>() {
                @Mock
                public BinlogConfig getDBBinlogConfig(long dbId) {
                    return dbCfg;
                }

                @Mock
                public BinlogConfig getTableBinlogConfig(long dbId, long tableId) {
                    return tblCfg;
                }

                @Mock
                public boolean isEnableTable(long dbId, long tableId) {
                    return true;
                }

                @Mock
                public boolean isEnableDB(long dbId) {
                    return dbLevel;
                }
            };
            new MockUp<BinlogConfig>() {
                @Mock
                public long getTtlSeconds() {
                    return ttl;
                }

                @Mock
                public boolean isEnable(Invocation inv) {
                    return inv.getInvokedInstance() == dbCfg ? dbLevel : true;
                }
            };
            new MockUp<Database>() {
                @Mock
                public BinlogConfig getBinlogConfig() {
                    return dbCfg;
                }
            };

            long dbId = dbBaseId;
            long tableId = dbBaseId + tableBaseId;
            long partAId = 50001L;
            long partBId = 50002L;
            long tabletAId = 60001L;
            long tabletBId = 60002L;

            MaterializedIndex idxA = new MaterializedIndex(1L, MaterializedIndex.IndexState.NORMAL);
            Tablet tA = new Tablet(tabletAId);
            tA.addReplica(new Replica(11L, 70001L, Replica.ReplicaState.NORMAL, 1, 0), true);
            idxA.addTablet(tA, null, true);
            Partition partA = new Partition(partAId, "pA", idxA, new RandomDistributionInfo(1));
            // Old FE restored A to v5 without vrcs before checkpointing.
            partA.updateVersionForRestore(5);
            Assert.assertNull(partA.getVersionResetCommitSeq());

            MaterializedIndex idxB = new MaterializedIndex(2L, MaterializedIndex.IndexState.NORMAL);
            Tablet tB = new Tablet(tabletBId);
            tB.addReplica(new Replica(12L, 70001L, Replica.ReplicaState.NORMAL, 1, 0), true);
            idxB.addTablet(tB, null, true);
            Partition partB = new Partition(partBId, "pB", idxB, new RandomDistributionInfo(1));
            partB.updateVisibleVersion(2);

            OlapTable table = new OlapTable();
            table.addPartition(partA);
            table.addPartition(partB);

            Method addBinlog = BinlogManager.class.getDeclaredMethod("addBinlog", TBinlog.class, Object.class);
            addBinlog.setAccessible(true);

            // Step 1: Old FE writes A v100 (seq 10) and B v2 (seq 20), restores A to v5, and checkpoints at seq 35.
            BinlogManager oldFeManager = new BinlogManager();
            addBinlog.invoke(oldFeManager, BinlogTestUtils.newUpsertBinlog(dbId, tableId, 10L, 10L, partAId, 100L),
                    null);
            addBinlog.invoke(oldFeManager, BinlogTestUtils.newUpsertBinlog(dbId, tableId, 20L, 20L, partBId, 2L),
                    null);
            byte[] legacyImage = writeLegacyImage(oldFeManager);

            // Step 2: Upgraded FE loads the legacy image at imageSeq = 35, then writes A v6 (seq 50).
            BinlogManager upgradedManager = new BinlogManager();
            try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(legacyImage))) {
                upgradedManager.read(dis, 0L, 35L);
            }
            partA.updateVisibleVersion(6);
            addBinlog.invoke(upgradedManager, BinlogTestUtils.newUpsertBinlog(dbId, tableId, 50L, 50L, partAId, 6L),
                    null);

            // Step 3: Recycle up to B v2 (seq 20) while A v6 (seq 50) is still retained.
            timeNow = 20L + ttl;
            List<BinlogTombstone> round1 = upgradedManager.gc();
            Assert.assertEquals("dbLevel=" + dbLevel, 1, round1.size());
            Assert.assertEquals("dbLevel=" + dbLevel,
                    Maps.newHashMap(), sendGcTasks(round1, tableId, table));

            // Step 4: Even if A is written up to v101 after upgrade and an older image record of A v100
            // expires while v6..v101 are retained, the legacy record must still NOT send A <= v100.
            BinlogManager upgradedManager2 = new BinlogManager();
            try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(legacyImage))) {
                upgradedManager2.read(dis, 0L, 35L);
            }
            partA.updateVisibleVersion(101);
            addBinlog.invoke(upgradedManager2,
                    BinlogTestUtils.newUpsertBinlog(dbId, tableId, 200L, 200L, partAId, 101L), null);
            timeNow = 20L + ttl;
            List<BinlogTombstone> round2 = upgradedManager2.gc();
            Assert.assertEquals("dbLevel=" + dbLevel, 1, round2.size());
            Assert.assertEquals("dbLevel=" + dbLevel,
                    Maps.newHashMap(), sendGcTasks(round2, tableId, table));

            // Step 5: Once the post-upgrade write A v6 (seq 50) expires, BE is told A <= 6 as usual.
            partA.updateVisibleVersion(6);
            timeNow = 50L + ttl;
            List<BinlogTombstone> round3 = upgradedManager.gc();
            Assert.assertEquals("dbLevel=" + dbLevel, 1, round3.size());
            Assert.assertEquals("dbLevel=" + dbLevel,
                    BinlogTestUtils.longMap(tabletAId, 6L), sendGcTasks(round3, tableId, table));
        }
    }

    // Verify checkpoint persistence and downgrade/re-upgrade compatibility of the conservative GC boundary:
    // 1. A new FE writing a new image persists its boundary (35), so restarting from the new image at seq 60
    //    does NOT push the boundary to 60 and post-upgrade binlogs (seq 50) are still recycled normally.
    // 2. If downgraded to an old FE that writes a legacy image at seq 100 (without the optional field),
    //    upgrading again detects the legacy image and advances the conservative boundary to 100.
    @Test
    public void testConservativeGcBoundarySurvivesNewImageAndReDetectsDowngrade() throws Exception {
        new MockUp<BinlogUtils>() {
            @Mock
            public long getExpiredMs(long ttl) {
                return timeNow - ttl;
            }
        };
        enableDbBinlog = true;
        enableTableBinlog = true;
        long dbId = dbBaseId;
        long tableId = dbBaseId + tableBaseId;
        long partAId = 50001L;

        Method addBinlog = BinlogManager.class.getDeclaredMethod("addBinlog", TBinlog.class, Object.class);
        addBinlog.setAccessible(true);
        Field dbBinlogMapField = BinlogManager.class.getDeclaredField("dbBinlogMap");
        dbBinlogMapField.setAccessible(true);

        // Old FE creates legacy image at seq 35 with seq 10.
        BinlogManager oldFeManager = new BinlogManager();
        addBinlog.invoke(oldFeManager, BinlogTestUtils.newUpsertBinlog(dbId, tableId, 10L, 10L, partAId, 100L), null);
        byte[] legacyImage35 = writeLegacyImage(oldFeManager);

        // New FE loads legacy image at seq 35, receives seq 50, then checkpoints a new image at seq 60.
        BinlogManager newFeManager = new BinlogManager();
        try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(legacyImage35))) {
            newFeManager.read(dis, 0L, 35L);
        }
        addBinlog.invoke(newFeManager, BinlogTestUtils.newUpsertBinlog(dbId, tableId, 50L, 50L, partAId, 6L), null);
        byte[] newImage60 = writeCurrentImage(newFeManager);

        // New FE restarts from newImage60 (imageSeq = 60): boundary must remain 35, not 60.
        BinlogManager restartedManager = new BinlogManager();
        try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(newImage60))) {
            restartedManager.read(dis, 0L, 60L);
        }
        Map<Long, DBBinlog> restartedDbMap = (Map<Long, DBBinlog>) dbBinlogMapField.get(restartedManager);
        Assert.assertEquals(35L, restartedDbMap.get(dbId).getUntrackedGcCommitSeq());

        // seq 10 is still skipped, while seq 50 is recycled normally to BE.
        timeNow = 50L + ttl;
        List<BinlogTombstone> tombstones = restartedManager.gc();
        Assert.assertEquals(1, tombstones.size());
        UpsertRecord.TableRecord record = tombstones.get(0).getTableVersionMap().get(tableId);
        Assert.assertNotNull(record);
        Assert.assertEquals(1, record.getPartitionRecords().size());
        Assert.assertEquals(6L, record.getPartitionRecords().get(0).version);
        Assert.assertEquals(Long.valueOf(50L), tombstones.get(0).getPartitionCommitSeqMap().get(partAId));

        // Simulate downgrade: old FE writes an image at seq 100 (omitting the unknown optional field) containing
        // a record at seq 80. Re-upgrading must detect the legacy image and advance the boundary to 100.
        addBinlog.invoke(newFeManager, BinlogTestUtils.newUpsertBinlog(dbId, tableId, 80L, 80L, partAId, 99L), null);
        byte[] downgradedLegacyImage100 = writeLegacyImage(newFeManager);

        BinlogManager reUpgradedManager = new BinlogManager();
        try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(downgradedLegacyImage100))) {
            reUpgradedManager.read(dis, 0L, 100L);
        }
        Map<Long, DBBinlog> reUpgradedDbMap = (Map<Long, DBBinlog>) dbBinlogMapField.get(reUpgradedManager);
        Assert.assertEquals(100L, reUpgradedDbMap.get(dbId).getUntrackedGcCommitSeq());

        timeNow = 80L + ttl;
        List<BinlogTombstone> reUpgradedTombstones = reUpgradedManager.gc();
        Assert.assertEquals(1, reUpgradedTombstones.size());
        Assert.assertTrue(reUpgradedTombstones.get(0).getTableVersionMap().isEmpty());
    }
}
