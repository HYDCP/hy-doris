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

import org.apache.doris.persist.BinlogGcInfo;
import org.apache.doris.persist.gson.GsonUtils;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Collections;

public class BinlogTombstoneTest {
    private long tableId = 20000;
    private long otherTableId = 20001;
    private long commitSeq = 30010L;

    private long partitionA = 50001L;
    private long partitionB = 50002L;
    private long partitionC = 50003L;

    @Test
    public void testAddTableRecordWithPartitionCommitSeqs() {
        BinlogTombstone tombstone = new BinlogTombstone(tableId, commitSeq);
        Assert.assertTrue(tombstone.getTableVersionMap().isEmpty());
        Assert.assertTrue(tombstone.getPartitionCommitSeqMap().isEmpty());

        UpsertRecord.TableRecord tableRecord = BinlogTestUtils.newTableRecord(partitionA, 6, partitionB, 3);
        tombstone.addTableRecord(tableId, tableRecord,
                BinlogTestUtils.partitionCommitSeqs(partitionA, 30003, partitionB, 30008));

        Assert.assertEquals(ImmutableMap.of(tableId, tableRecord), tombstone.getTableVersionMap());
        Assert.assertEquals(BinlogTestUtils.partitionCommitSeqs(partitionA, 30003, partitionB, 30008),
                tombstone.getPartitionCommitSeqMap());
    }

    // The tombstone of a db merges the ones of its tables, with the commit seqs of their partitions.
    @Test
    public void testMergeTableRecords() {
        BinlogTombstone tombstone = new BinlogTombstone(10000, true);
        UpsertRecord.TableRecord tableRecord = BinlogTestUtils.newTableRecord(partitionA, 6);
        UpsertRecord.TableRecord otherTableRecord = BinlogTestUtils.newTableRecord(partitionB, 3, partitionC, 2);

        tombstone.addTableRecord(ImmutableMap.of(tableId, tableRecord),
                BinlogTestUtils.partitionCommitSeqs(partitionA, 30003));
        tombstone.addTableRecord(ImmutableMap.of(otherTableId, otherTableRecord),
                BinlogTestUtils.partitionCommitSeqs(partitionB, 30008, partitionC, 30005));

        Assert.assertEquals(ImmutableMap.of(tableId, tableRecord, otherTableId, otherTableRecord),
                tombstone.getTableVersionMap());
        Assert.assertEquals(
                BinlogTestUtils.partitionCommitSeqs(partitionA, 30003, partitionB, 30008, partitionC, 30005),
                tombstone.getPartitionCommitSeqMap());
    }

    // The versions of the partitions and their commit seqs are only for the master to tell BE, they are cleared
    // together before the tombstone is logged.
    @Test
    public void testClearTableVersionMapClearsPartitionCommitSeqs() {
        BinlogTombstone tombstone = new BinlogTombstone(tableId, commitSeq);
        tombstone.addTableRecord(tableId, BinlogTestUtils.newTableRecord(partitionA, 6),
                BinlogTestUtils.partitionCommitSeqs(partitionA, 30003));

        tombstone.clearTableVersionMap();

        Assert.assertTrue(tombstone.getTableVersionMap().isEmpty());
        Assert.assertTrue(tombstone.getPartitionCommitSeqMap().isEmpty());
    }

    // The commit seqs are never part of the log of the gc (OP_GC_BINLOG), whose format must not change: neither
    // before nor after the versions are cleared, the log of the tombstone is the same with or without them, and the
    // followers read what they did.
    @Test
    public void testPartitionCommitSeqsAreNotLogged() throws IOException {
        UpsertRecord.TableRecord tableRecord = BinlogTestUtils.newTableRecord(partitionA, 6, partitionB, 3);
        BinlogTombstone tombstone = new BinlogTombstone(tableId, commitSeq);
        tombstone.addTableRecord(tableId, tableRecord,
                BinlogTestUtils.partitionCommitSeqs(partitionA, 30003, partitionB, 30008));
        BinlogTombstone withoutCommitSeqs = new BinlogTombstone(tableId, commitSeq);
        withoutCommitSeqs.addTableRecord(tableId, tableRecord, Collections.emptyMap());

        Assert.assertEquals(withoutCommitSeqs.toJson(), tombstone.toJson());

        // what BinlogGcer logs
        tombstone.clearTableVersionMap();
        withoutCommitSeqs.clearTableVersionMap();
        BinlogTombstone untouched = new BinlogTombstone(tableId, commitSeq);
        byte[] log = write(new BinlogGcInfo(Lists.newArrayList(tombstone)));
        Assert.assertArrayEquals(write(new BinlogGcInfo(Lists.newArrayList(withoutCommitSeqs))), log);
        Assert.assertArrayEquals(write(new BinlogGcInfo(Lists.newArrayList(untouched))), log);

        // what the followers replay
        BinlogGcInfo replayed = BinlogGcInfo.read(new DataInputStream(new ByteArrayInputStream(log)));
        Assert.assertEquals(1, replayed.getTombstones().size());
        BinlogTombstone replayedTombstone = replayed.getTombstones().get(0);
        Assert.assertEquals(commitSeq, replayedTombstone.getCommitSeq());
        Assert.assertEquals(ImmutableMap.of(tableId, commitSeq), replayedTombstone.getTableCommitSeqMap());
        Assert.assertEquals(untouched.toJson(), replayedTombstone.toJson());
    }

    @Test
    public void testGsonDeserializedTombstoneSafeOnTransientMap() {
        BinlogTombstone original = new BinlogTombstone(tableId, commitSeq);
        original.addTableRecord(tableId, BinlogTestUtils.newTableRecord(partitionA, 6),
                BinlogTestUtils.partitionCommitSeqs(partitionA, 30003));
        String json = original.toJson();

        BinlogTombstone deserialized = GsonUtils.GSON.fromJson(json, BinlogTombstone.class);
        Assert.assertNotNull(deserialized.getPartitionCommitSeqMap());
        Assert.assertTrue(deserialized.getPartitionCommitSeqMap().isEmpty());
        deserialized.clearTableVersionMap();
        Assert.assertTrue(deserialized.getTableVersionMap().isEmpty());
        Assert.assertTrue(deserialized.getPartitionCommitSeqMap().isEmpty());
    }

    private static byte[] write(BinlogGcInfo info) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            info.write(out);
        }
        return bytes.toByteArray();
    }
}
