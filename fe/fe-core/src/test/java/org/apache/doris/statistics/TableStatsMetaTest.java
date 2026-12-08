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

package org.apache.doris.statistics;

import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.Pair;
import org.apache.doris.common.io.Text;
import org.apache.doris.statistics.AnalysisInfo.AnalysisMethod;
import org.apache.doris.statistics.AnalysisInfo.JobType;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;

class TableStatsMetaTest {

    @Test
    void update(@Mocked OlapTable table) {
        TableStatsMeta tableStatsMeta = new TableStatsMeta();
        AnalysisInfo jobInfo = new AnalysisInfoBuilder().setRowCount(4)
                .setJobColumns(new HashSet<>()).setColName("col1").build();
        tableStatsMeta.update(jobInfo, table);
        Assertions.assertEquals(4, tableStatsMeta.rowCount);
    }

    @Test
    void testFullPartitionSnapshotTracksJobsThatUpdatePartitionCounters() {
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.isPartitionedTable()).thenReturn(true);
        TableStatsMeta tableMeta = new TableStatsMeta();
        Pair<String, String> column = Pair.of("t", "v");
        AnalysisInfoBuilder builder = new AnalysisInfoBuilder().setJobType(JobType.SYSTEM)
                .setJobColumns(Collections.singleton(column));

        tableMeta.update(builder.setAnalysisMethod(AnalysisMethod.SAMPLE).setEnablePartition(true).build(), table);
        ColStatsMeta columnMeta = tableMeta.findColumnStatsMeta(column.first, column.second);
        Assertions.assertFalse(columnMeta.fullPartitionSnapshot);

        tableMeta.update(builder.setForceFull(true).setAnalysisMethod(AnalysisMethod.FULL).build(), table);
        Assertions.assertTrue(columnMeta.fullPartitionSnapshot);

        builder.setForceFull(false).setAnalysisMethod(AnalysisMethod.SAMPLE);
        tableMeta.update(builder.setEnablePartition(false).build(), table);
        Assertions.assertTrue(columnMeta.fullPartitionSnapshot);
        tableMeta.update(builder.setEnablePartition(true).build(), table);
        Assertions.assertFalse(columnMeta.fullPartitionSnapshot);
    }

    @Test
    void testManualFullPartitionSnapshotRequiresAllPartitions() {
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.isPartitionedTable()).thenReturn(true);
        TableStatsMeta tableMeta = new TableStatsMeta();
        Pair<String, String> column = Pair.of("t", "v");
        AnalysisInfoBuilder builder = new AnalysisInfoBuilder().setJobType(JobType.MANUAL)
                .setJobColumns(Collections.singleton(column)).setAnalysisMethod(AnalysisMethod.FULL)
                .setEnablePartition(true);

        tableMeta.update(builder.setPartitionNames(Collections.singleton("p")).build(), table);
        ColStatsMeta columnMeta = tableMeta.findColumnStatsMeta(column.first, column.second);
        Assertions.assertFalse(columnMeta.fullPartitionSnapshot);

        tableMeta.update(builder.setPartitionNames(Collections.emptySet()).build(), table);
        Assertions.assertTrue(columnMeta.fullPartitionSnapshot);

        tableMeta.update(builder.setPartitionNames(Collections.singleton("p")).build(), table);
        Assertions.assertFalse(columnMeta.fullPartitionSnapshot);
    }

    @Test
    void testSampleRepairSourceRoundTripAndReplacement() throws IOException {
        Pair<String, String> replaced = Pair.of("t", "v");
        Pair<String, String> unaffected = Pair.of("rollup", "v");
        AnalysisInfo job = new AnalysisInfoBuilder().setJobType(JobType.SYSTEM).setAnalysisMethod(AnalysisMethod.SAMPLE)
                .setJobColumns(ImmutableSet.of(replaced, unaffected)).build();
        job.sampleRepairSources = ImmutableMap.of(replaced, "base-source", unaffected, "rollup-source");
        TableStatsMeta meta = new TableStatsMeta();
        meta.update(job, null);

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            meta.write(out);
        }
        TableStatsMeta recovered = readFrom(bytes);
        Assertions.assertEquals("base-source", recovered.findColumnStatsMeta("t", "v").sampleRepairSource);
        Assertions.assertEquals("rollup-source", recovered.findColumnStatsMeta("rollup", "v").sampleRepairSource);

        AnalysisInfo partitionOnly = new AnalysisInfoBuilder().setJobType(JobType.MANUAL)
                .setAnalysisMethod(AnalysisMethod.FULL).setJobColumns(Collections.singleton(replaced))
                .setPartitionNames(Collections.singleton("p")).build();
        partitionOnly.sampleRepairUnchangedColumns = Collections.singleton(replaced);
        recovered.update(partitionOnly, null);
        Assertions.assertEquals("base-source", recovered.findColumnStatsMeta("t", "v").sampleRepairSource);

        AnalysisInfo newerJob = new AnalysisInfoBuilder().setJobType(JobType.MANUAL)
                .setAnalysisMethod(AnalysisMethod.FULL).setJobColumns(Collections.singleton(replaced)).build();
        recovered.update(newerJob, null);
        ColStatsMeta replacedMeta = recovered.findColumnStatsMeta("t", "v");
        Assertions.assertEquals(AnalysisMethod.FULL, replacedMeta.analysisMethod);
        Assertions.assertNull(replacedMeta.sampleRepairSource);
        Assertions.assertEquals("rollup-source", recovered.findColumnStatsMeta("rollup", "v").sampleRepairSource);
    }

    @Test
    void testLegacyMetadataWithoutSampleRepairSource() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            Text.writeString(out, "{\"colToColStatsMeta\":[[{\"first\":\"t\",\"second\":\"v\"},"
                    + "{\"updateTime\":42,\"method\":\"SAMPLE\",\"rowCount\":10}]]}");
        }
        ColStatsMeta column = readFrom(bytes).findColumnStatsMeta("t", "v");
        Assertions.assertEquals(42, column.updatedTime);
        Assertions.assertEquals(10, column.rowCount);
        Assertions.assertEquals(AnalysisMethod.SAMPLE, column.analysisMethod);
        Assertions.assertNull(column.sampleRepairSource);
    }

    private static TableStatsMeta readFrom(ByteArrayOutputStream bytes) throws IOException {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            return TableStatsMeta.read(in);
        }
    }

    @Test
    void testClearStaleIndexRowCount() {
        TableStatsMeta meta = new TableStatsMeta();
        meta.addIndexRowForTest(1, 1);
        meta.addIndexRowForTest(2, 2);
        meta.addIndexRowForTest(3, 3);
        Assertions.assertEquals(1, meta.getRowCount(1));
        Assertions.assertEquals(2, meta.getRowCount(2));
        Assertions.assertEquals(3, meta.getRowCount(3));
        Assertions.assertEquals(-1, meta.getRowCount(4));

        new MockUp<OlapTable>() {
            @Mock
            public List<Long> getIndexIdList() {
                List<Long> result = Lists.newArrayList();
                result.add(1L);
                return result;
            }
        };

        OlapTable table = new OlapTable();

        meta.clearStaleIndexRowCount(table);
        Assertions.assertEquals(1, meta.getRowCount(1));
        Assertions.assertEquals(-1, meta.getRowCount(2));
        Assertions.assertEquals(-1, meta.getRowCount(3));
        Assertions.assertEquals(-1, meta.getRowCount(4));
    }
}
