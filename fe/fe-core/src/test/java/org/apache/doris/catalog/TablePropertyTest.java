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

import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.common.FeMetaVersion;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.common.util.PropertyAnalyzer.AutoAnalyzeMode;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.meta.MetaContext;
import org.apache.doris.persist.ModifyTablePropertyOperationLog;
import org.apache.doris.persist.OperationType;
import org.apache.doris.thrift.TStorageMedium;

import com.google.common.collect.Maps;
import mockit.Mock;
import mockit.MockUp;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class TablePropertyTest {

    @Test
    public void testAutoAnalyzeModeDefaultsWithMissingProperties() {
        OlapTable table = new OlapTable();
        Assert.assertEquals(AutoAnalyzeMode.DEFAULT, table.getAutoAnalyzeMode());
        table.setTableProperty(new TableProperty(null));
        Assert.assertEquals(AutoAnalyzeMode.DEFAULT, table.getAutoAnalyzeMode());
    }

    @Test
    public void testAutoAnalyzeModeReplayAndImage() throws Exception {
        PartitionInfo partitionInfo = new PartitionInfo(PartitionType.UNPARTITIONED);
        OlapTable table = new OlapTable(2, "t", Collections.emptyList(), KeysType.DUP_KEYS, partitionInfo, null);
        table.addPartition(new Partition(3, "p", null, null));
        Map<String, String> tableProperties = new HashMap<>();
        tableProperties.put(PropertyAnalyzer.PROPERTIES_STORAGE_POLICY, "table_policy");
        table.setTableProperty(new TableProperty(tableProperties).buildStoragePolicy());
        partitionInfo.setStoragePolicy(3, "partition_policy");
        partitionInfo.setDataProperty(3, new DataProperty(TStorageMedium.SSD, Long.MAX_VALUE, "partition_policy"));
        partitionInfo.setIsInMemory(3, true);
        Database db = Mockito.mock(Database.class);
        Mockito.when(db.getTableOrMetaException(2L, TableType.OLAP)).thenReturn(table);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(catalog.getDbOrMetaException(1L)).thenReturn(db);
        new MockUp<Env>() {
            @Mock
            public InternalCatalog getInternalCatalog() {
                return catalog;
            }
        };

        Assert.assertEquals(AutoAnalyzeMode.DEFAULT, table.getAutoAnalyzeMode());
        for (AutoAnalyzeMode mode : new AutoAnalyzeMode[] {
                AutoAnalyzeMode.SAMPLE, AutoAnalyzeMode.FULL, AutoAnalyzeMode.DEFAULT}) {
            Map<String, String> properties = Collections.singletonMap(PropertyAnalyzer.PROPERTIES_AUTO_ANALYZE_MODE,
                    mode.toPropertyValue());
            ModifyTablePropertyOperationLog log = new ModifyTablePropertyOperationLog(1, 2, "t", properties);
            ByteArrayOutputStream logBytes = new ByteArrayOutputStream();
            log.write(new DataOutputStream(logBytes));
            ModifyTablePropertyOperationLog persistedLog = ModifyTablePropertyOperationLog.read(
                    new DataInputStream(new ByteArrayInputStream(logBytes.toByteArray())));
            Env env = Env.getCurrentEnv();
            env.replayModifyTableProperty(OperationType.OP_MODIFY_TABLE_PROPERTIES, persistedLog);
            env.replayModifyTableProperty(OperationType.OP_MODIFY_TABLE_PROPERTIES, persistedLog);

            ByteArrayOutputStream imageBytes = new ByteArrayOutputStream();
            table.getTableProperty().write(new DataOutputStream(imageBytes));
            table.setTableProperty(TableProperty.read(new DataInputStream(
                    new ByteArrayInputStream(imageBytes.toByteArray()))));
            Assert.assertEquals(mode, table.getAutoAnalyzeMode());
            Assert.assertEquals("table_policy", table.getStoragePolicy());
            Assert.assertEquals("partition_policy", partitionInfo.getStoragePolicy(3));
            Assert.assertEquals("partition_policy", partitionInfo.getDataProperty(3).getStoragePolicy());
            Assert.assertTrue(partitionInfo.getIsInMemory(3));
        }
    }

    @Test
    public void testNormal() throws IOException {
        MetaContext metaContext = new MetaContext();
        metaContext.setMetaVersion(FeMetaVersion.VERSION_CURRENT);
        metaContext.setThreadLocalInfo();
        // 1. Write objects to file
        final Path path = Files.createTempFile("TablePropertyTest", "tmp");
        DataOutputStream out = new DataOutputStream(Files.newOutputStream(path));

        HashMap<String, String> properties = new HashMap<>();
        properties.put(DynamicPartitionProperty.ENABLE, "true");
        properties.put(DynamicPartitionProperty.TIME_UNIT, "day");
        properties.put(DynamicPartitionProperty.START, "-3");
        properties.put(DynamicPartitionProperty.END, "3");
        properties.put(DynamicPartitionProperty.PREFIX, "p");
        properties.put(DynamicPartitionProperty.BUCKETS, "30");
        properties.put("otherProperty", "unknownProperty");
        TableProperty tableProperty = new TableProperty(properties);
        tableProperty.setReplicaAlloc(ReplicaAllocation.DEFAULT_ALLOCATION);
        tableProperty.write(out);
        out.flush();
        out.close();

        // 2. Read objects from file
        DataInputStream in = new DataInputStream(Files.newInputStream(path));
        TableProperty readTableProperty = TableProperty.read(in);
        DynamicPartitionProperty readDynamicPartitionProperty = readTableProperty.getDynamicPartitionProperty();
        DynamicPartitionProperty dynamicPartitionProperty = new DynamicPartitionProperty(properties);
        Assert.assertEquals(readTableProperty.getProperties(), properties);
        Assert.assertEquals(readDynamicPartitionProperty.getEnable(), dynamicPartitionProperty.getEnable());
        Assert.assertEquals(readDynamicPartitionProperty.getBuckets(), dynamicPartitionProperty.getBuckets());
        Assert.assertEquals(readDynamicPartitionProperty.getPrefix(), dynamicPartitionProperty.getPrefix());
        Assert.assertEquals(readDynamicPartitionProperty.getStart(), dynamicPartitionProperty.getStart());
        Assert.assertEquals(readDynamicPartitionProperty.getEnd(), dynamicPartitionProperty.getEnd());
        Assert.assertEquals(readDynamicPartitionProperty.getTimeUnit(), dynamicPartitionProperty.getTimeUnit());
        Assert.assertEquals(ReplicaAllocation.DEFAULT_ALLOCATION, readTableProperty.getReplicaAllocation());

        in.close();
        Files.delete(path);
    }

    // A non-whitelisted dynamic_partition.* key is ignored (skipped via continue), so it is not
    // collected at all and the table is neither built as dynamic nor flagged as incomplete.
    @Test
    public void testIgnoreInvalidDynamicPartitionPropertyKey() {
        Map<String, String> properties = Maps.newHashMap();
        properties.put(DynamicPartitionProperty.DYNAMIC_PARTITION_PROPERTY_PREFIX + "not_a_real_key", "1");
        TableProperty tableProperty = new TableProperty(properties).buildDynamicProperty();
        Assert.assertFalse(tableProperty.getDynamicPartitionProperty().isExist());
        Assert.assertFalse(tableProperty.hasInvalidDynamicPartition());
    }

    // Only storage_medium (a leftover from a failed ALTER on a non-dynamic table): incomplete,
    // must be downgraded to a non-dynamic-partition table instead of crashing on parseInt(null).
    @Test
    public void testIncompleteStorageMediumIsDowngraded() {
        Map<String, String> properties = Maps.newHashMap();
        properties.put(DynamicPartitionProperty.STORAGE_MEDIUM, "hdd");
        TableProperty tableProperty = new TableProperty(properties).buildDynamicProperty();
        Assert.assertFalse(tableProperty.getDynamicPartitionProperty().isExist());
        Assert.assertTrue(tableProperty.hasInvalidDynamicPartition());
    }

    // Symmetric to storage_medium: a leftover storage_policy alone is also incomplete.
    @Test
    public void testIncompleteStoragePolicyIsDowngraded() {
        Map<String, String> properties = Maps.newHashMap();
        properties.put(DynamicPartitionProperty.STORAGE_POLICY, "test_policy");
        TableProperty tableProperty = new TableProperty(properties).buildDynamicProperty();
        Assert.assertFalse(tableProperty.getDynamicPartitionProperty().isExist());
        Assert.assertTrue(tableProperty.hasInvalidDynamicPartition());
    }

    // time_unit present but end missing: still incomplete (covers the END required-key branch).
    @Test
    public void testIncompleteMissingEndIsDowngraded() {
        Map<String, String> properties = Maps.newHashMap();
        properties.put(DynamicPartitionProperty.TIME_UNIT, "DAY");
        TableProperty tableProperty = new TableProperty(properties).buildDynamicProperty();
        Assert.assertFalse(tableProperty.getDynamicPartitionProperty().isExist());
        Assert.assertTrue(tableProperty.hasInvalidDynamicPartition());
    }

    // time_unit + end present but prefix missing (covers the PREFIX required-key branch).
    @Test
    public void testIncompleteMissingPrefixIsDowngraded() {
        Map<String, String> properties = Maps.newHashMap();
        properties.put(DynamicPartitionProperty.TIME_UNIT, "DAY");
        properties.put(DynamicPartitionProperty.END, "3");
        TableProperty tableProperty = new TableProperty(properties).buildDynamicProperty();
        Assert.assertFalse(tableProperty.getDynamicPartitionProperty().isExist());
        Assert.assertTrue(tableProperty.hasInvalidDynamicPartition());
    }

    // time_unit + end + prefix present but buckets missing (covers the BUCKETS required-key branch).
    @Test
    public void testIncompleteMissingBucketsIsDowngraded() {
        Map<String, String> properties = Maps.newHashMap();
        properties.put(DynamicPartitionProperty.TIME_UNIT, "DAY");
        properties.put(DynamicPartitionProperty.END, "3");
        properties.put(DynamicPartitionProperty.PREFIX, "p");
        TableProperty tableProperty = new TableProperty(properties).buildDynamicProperty();
        Assert.assertFalse(tableProperty.getDynamicPartitionProperty().isExist());
        Assert.assertTrue(tableProperty.hasInvalidDynamicPartition());
    }

    // All required keys present: a real DynamicPartitionProperty is built, not downgraded.
    @Test
    public void testCompleteDynamicPartitionIsBuilt() {
        Map<String, String> properties = Maps.newHashMap();
        properties.put(DynamicPartitionProperty.ENABLE, "true");
        properties.put(DynamicPartitionProperty.TIME_UNIT, "DAY");
        properties.put(DynamicPartitionProperty.END, "3");
        properties.put(DynamicPartitionProperty.PREFIX, "p");
        properties.put(DynamicPartitionProperty.BUCKETS, "1");
        TableProperty tableProperty = new TableProperty(properties).buildDynamicProperty();
        Assert.assertTrue(tableProperty.getDynamicPartitionProperty().isExist());
        Assert.assertFalse(tableProperty.hasInvalidDynamicPartition());
        Assert.assertEquals(3, tableProperty.getDynamicPartitionProperty().getEnd());
        Assert.assertEquals(1, tableProperty.getDynamicPartitionProperty().getBuckets());
    }
}
