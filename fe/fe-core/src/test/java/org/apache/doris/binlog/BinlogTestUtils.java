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
import org.apache.doris.thrift.TBinlog;
import org.apache.doris.thrift.TBinlogType;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.junit.Assert;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class BinlogTestUtils {

    public static final long MAX_BYTES = 0x7fffffffffffffffL;
    public static final long MAX_HISTORY_NUMS = 0x7fffffffffffffffL;
    // no limit of the number of binlogs recycled in a gc round
    public static final long NO_GC_LIMIT = Long.MAX_VALUE;

    public static BinlogConfig newTestBinlogConfig(boolean enableBinlog, long expiredTime) {
        return new BinlogConfig(enableBinlog, expiredTime, MAX_BYTES, MAX_HISTORY_NUMS);
    }

    public static BinlogConfigCache newMockBinlogConfigCache(long dbId, long tableId, long expiredTime) {
        BinlogConfig binlogConfig = newTestBinlogConfig(true, expiredTime);
        return new MockBinlogConfigCache(
                Collections.singletonMap(String.format("%d_%d", dbId, tableId), binlogConfig));
    }

    public static MockBinlogConfigCache newMockBinlogConfigCache(Map<String, Long> ttlMap) {
        Map<String, BinlogConfig> configMap = Maps.newHashMap();
        for (Map.Entry<String, Long> entry : ttlMap.entrySet()) {
            configMap.put(entry.getKey(), newTestBinlogConfig(true, entry.getValue()));
        }
        return new MockBinlogConfigCache(configMap);
    }

    public static TBinlog newBinlog(long dbId, long tableId, long commitSeq, long timestamp) {
        TBinlog binlog = new TBinlog();
        binlog.setDbId(dbId);
        binlog.setTableIds(Collections.singletonList(tableId));
        binlog.setType(TBinlogType.ALTER_JOB);
        binlog.setCommitSeq(commitSeq);
        binlog.setTimestamp(timestamp);
        binlog.setTableRef(0);
        binlog.setBelong(-1);
        return binlog;
    }

    public static TBinlog newBinlog(long dbId, List<Long> tableIds, long commitSeq, long timestamp) {
        TBinlog binlog = new TBinlog();
        binlog.setDbId(dbId);
        binlog.setTableIds(tableIds);
        binlog.setType(TBinlogType.ALTER_JOB);
        binlog.setCommitSeq(commitSeq);
        binlog.setTimestamp(timestamp);
        binlog.setTableRef(0);
        binlog.setBelong(-1);
        return binlog;
    }

    // The UPSERT binlog of a transaction, whose data is the UpsertRecord of the tables written by it.
    // tableRecords: tableId => the partitions written to the table.
    public static TBinlog newUpsertBinlog(long dbId, long commitSeq, long timestamp,
            Map<Long, UpsertRecord.TableRecord> tableRecords) {
        UpsertRecord upsertRecord = UpsertRecord.fromJson(String.format(
                "{\"commitSeq\":%d,\"timeStamp\":%d,\"dbId\":%d,\"tableRecords\":{}}", commitSeq, timestamp, dbId));
        upsertRecord.getTableRecords().putAll(tableRecords);

        TBinlog binlog = newBinlog(dbId, Lists.newArrayList(tableRecords.keySet()), commitSeq, timestamp);
        binlog.setType(TBinlogType.UPSERT);
        binlog.setData(upsertRecord.toJson());
        return binlog;
    }

    // The UPSERT binlog of a transaction that only writes one table.
    // partitionVersions: partitionId, version, partitionId, version, ...
    public static TBinlog newUpsertBinlog(long dbId, long tableId, long commitSeq, long timestamp,
            long... partitionVersions) {
        return newUpsertBinlog(dbId, commitSeq, timestamp,
                Collections.singletonMap(tableId, newTableRecord(partitionVersions)));
    }

    // The partitions written to a table by a transaction, in the order given.
    // partitionVersions: partitionId, version, partitionId, version, ...
    public static UpsertRecord.TableRecord newTableRecord(long... partitionVersions) {
        Assert.assertEquals(0, partitionVersions.length % 2);
        UpsertRecord.TableRecord tableRecord = new UpsertRecord.TableRecord(null, null);
        for (int i = 0; i < partitionVersions.length; i += 2) {
            UpsertRecord.TableRecord.PartitionRecord partitionRecord = new UpsertRecord.TableRecord.PartitionRecord();
            partitionRecord.partitionId = partitionVersions[i];
            partitionRecord.version = partitionVersions[i + 1];
            partitionRecord.subTxnId = -1;
            tableRecord.getPartitionRecords().add(partitionRecord);
        }
        return tableRecord;
    }

    // keyValues: key, value, key, value, ...
    public static Map<Long, Long> longMap(long... keyValues) {
        Assert.assertEquals(0, keyValues.length % 2);
        Map<Long, Long> map = Maps.newHashMap();
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put(keyValues[i], keyValues[i + 1]);
        }
        return map;
    }

    // partitionVersions: partitionId, version, partitionId, version, ...
    public static Map<Long, Long> partitionVersions(long... partitionVersions) {
        return longMap(partitionVersions);
    }

    // The commit seqs of the UPSERT binlogs the versions of the partitions told to BE come from, see
    // BinlogTombstone#getPartitionCommitSeqMap.
    // partitionCommitSeqs: partitionId, commitSeq, partitionId, commitSeq, ...
    public static Map<Long, Long> partitionCommitSeqs(long... partitionCommitSeqs) {
        return longMap(partitionCommitSeqs);
    }

    // The partitions that BinlogGcer tells BEs to recycle: tableId => (partitionId => version).
    // BE keeps only the first version of a tablet it is told, so a partition must appear once. Each of them has the
    // commit seq of the UPSERT binlog its version comes from, and only them have.
    public static Map<Long, Map<Long, Long>> getGcPartitionVersions(BinlogTombstone tombstone) {
        Map<Long, Map<Long, Long>> gcVersions = Maps.newHashMap();
        Set<Long> partitionIds = Sets.newHashSet();
        for (Map.Entry<Long, UpsertRecord.TableRecord> entry : tombstone.getTableVersionMap().entrySet()) {
            Map<Long, Long> versions = Maps.newHashMap();
            for (UpsertRecord.TableRecord.PartitionRecord partitionRecord : entry.getValue().getPartitionRecords()) {
                Long previousVersion = versions.put(partitionRecord.partitionId, partitionRecord.version);
                Assert.assertNull("partition " + partitionRecord.partitionId + " of table " + entry.getKey()
                        + " is sent more than once", previousVersion);
                partitionIds.add(partitionRecord.partitionId);
            }
            gcVersions.put(entry.getKey(), versions);
        }
        Assert.assertEquals(partitionIds, tombstone.getPartitionCommitSeqMap().keySet());
        return gcVersions;
    }
}
