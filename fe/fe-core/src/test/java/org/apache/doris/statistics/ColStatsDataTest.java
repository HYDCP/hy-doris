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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.util.PropertyAnalyzer.AutoAnalyzeMode;
import org.apache.doris.statistics.util.StatisticsUtil;

import com.google.common.collect.Lists;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class ColStatsDataTest {
    @Test
    public void testInconsistentAllNullSample() {
        List<String> values = Arrays.asList("id", "0", "1", "2", "-1", "c", null,
                "10", "0", "10", "0", "0", "40", "2026-12-04 10:00:00");
        ColStatsData sample = new ColStatsData(new ResultRow(values));
        // Zero is a valid bound and proves that the scan used for MIN/MAX found a non-NULL value.
        Assertions.assertTrue(sample.isInconsistentAllNullSample());
        SampleStatsRepair repair = new SampleStatsRepair(sample, 1, 0, 0);
        Assertions.assertTrue(repair.matches(new ColStatsData(new ResultRow(values))));
        values.set(13, "2026-12-04 10:00:01");
        Assertions.assertFalse(repair.matches(new ColStatsData(new ResultRow(values))));

        values.set(10, null);
        values.set(11, "NULL");
        Assertions.assertTrue(new ColStatsData(new ResultRow(values)).isInconsistentAllNullSample());
        values.set(11, "null");
        Assertions.assertTrue(new ColStatsData(new ResultRow(values)).isInconsistentAllNullSample());
        values.set(11, null);
        Assertions.assertFalse(new ColStatsData(new ResultRow(values)).isInconsistentAllNullSample());
        values.set(10, "0");
        values.set(8, "1");
        values.set(9, "9");
        Assertions.assertFalse(new ColStatsData(new ResultRow(values)).isInconsistentAllNullSample());
        Assertions.assertFalse(new ColStatsData().isInconsistentAllNullSample());
    }

    @Test
    public void testRepairUsesTargetIndexColumnAndReleasesReadLockBeforeLoad() {
        ResultRow row = new ResultRow(Arrays.asList("id", "0", "1", "2", "4", "c", null,
                "10", "0", "10", "0", "0", "40", "2026-12-04 10:00:00"));
        OlapTable table = Mockito.mock(OlapTable.class);
        MaterializedIndexMeta rollup = Mockito.mock(MaterializedIndexMeta.class);
        Column base = Mockito.mock(Column.class);
        Column target = Mockito.mock(Column.class);
        Mockito.when(base.getUniqueId()).thenReturn(5);
        Mockito.when(target.getUniqueId()).thenReturn(9, 9, 9, 10);
        Mockito.when(target.getType()).thenReturn(Type.INT);
        Mockito.when(table.getColumn("c")).thenReturn(base);
        Mockito.when(table.getType()).thenReturn(TableType.OLAP);
        Mockito.when(table.autoAnalyzeEnabled()).thenReturn(true);
        Mockito.when(table.getAutoAnalyzeMode()).thenReturn(AutoAnalyzeMode.DEFAULT);
        Mockito.when(table.getIndexMetaByIndexId(4)).thenReturn(rollup);
        AtomicBoolean locked = new AtomicBoolean();
        Mockito.doAnswer(invocation -> locked.getAndSet(true)).when(table).readLock();
        Mockito.doAnswer(invocation -> locked.getAndSet(false)).when(table).readUnlock();
        Mockito.when(rollup.getColumnByName("c")).thenAnswer(invocation -> {
            Assertions.assertTrue(locked.get());
            return target;
        });
        new MockUp<Env>() {
            @Mock
            public boolean isMaster() {
                return true;
            }
        };
        new MockUp<StatisticsUtil>() {
            @Mock
            public boolean enableAutoAnalyzeSampleRepair() {
                return true;
            }
        };
        AtomicInteger repositoryReads = new AtomicInteger();
        new MockUp<StatisticsRepository>() {
            @Mock
            public List<ResultRow> loadColStatsForRepair(long catalogId, long dbId, long tableId, long indexId,
                    String colName, int timeoutSeconds) {
                Assertions.assertFalse(locked.get());
                Assertions.assertEquals(4, indexId);
                repositoryReads.incrementAndGet();
                return Collections.singletonList(row);
            }
        };
        SampleStatsRepair repair = SampleStatsRepair.forSample(new ColStatsData(row), table);
        Assertions.assertNotNull(repair);
        AnalysisManager manager = Mockito.mock(AnalysisManager.class);
        Assertions.assertTrue(repair.isCurrent(table, manager));
        Assertions.assertFalse(repair.isCurrent(table, manager));
        Assertions.assertEquals(1, repositoryReads.get());
        Mockito.verify(table, Mockito.never()).getColumn("c");
    }

    @Test
    public void testConstructNotNull() {
        List<String> values = Lists.newArrayList();
        values.add("id");
        values.add("10000");
        values.add("20000");
        values.add("30000");
        values.add("0");
        values.add("col");
        values.add(null);
        values.add("100");
        values.add("200");
        values.add("300");
        values.add("min");
        values.add("max");
        values.add("400");
        values.add("500");
        ResultRow row = new ResultRow(values);
        ColStatsData data = new ColStatsData(row);
        Assertions.assertEquals("id", data.statsId.id);
        Assertions.assertEquals(10000, data.statsId.catalogId);
        Assertions.assertEquals(20000, data.statsId.dbId);
        Assertions.assertEquals(30000, data.statsId.tblId);
        Assertions.assertEquals(0, data.statsId.idxId);
        Assertions.assertEquals("col", data.statsId.colId);
        Assertions.assertEquals(null, data.statsId.partId);
        Assertions.assertEquals(100, data.count);
        Assertions.assertEquals(200, data.ndv);
        Assertions.assertEquals(300, data.nullCount);
        Assertions.assertEquals("min", data.minLit);
        Assertions.assertEquals("max", data.maxLit);
        Assertions.assertEquals(400, data.dataSizeInBytes);
        Assertions.assertEquals("500", data.updateTime);
    }

    @Test
    public void testConstructNull() {
        List<String> values = Lists.newArrayList();
        values.add("id");
        values.add("10000");
        values.add("20000");
        values.add("30000");
        values.add("0");
        values.add("col");
        values.add(null);
        values.add(null);
        values.add(null);
        values.add(null);
        values.add(null);
        values.add(null);
        values.add(null);
        values.add(null);
        ResultRow row = new ResultRow(values);
        ColStatsData data = new ColStatsData(row);
        Assertions.assertEquals("id", data.statsId.id);
        Assertions.assertEquals(10000, data.statsId.catalogId);
        Assertions.assertEquals(20000, data.statsId.dbId);
        Assertions.assertEquals(30000, data.statsId.tblId);
        Assertions.assertEquals(0, data.statsId.idxId);
        Assertions.assertEquals("col", data.statsId.colId);
        Assertions.assertEquals(null, data.statsId.partId);
        Assertions.assertEquals(0, data.count);
        Assertions.assertEquals(0, data.ndv);
        Assertions.assertEquals(0, data.nullCount);
        Assertions.assertEquals(null, data.minLit);
        Assertions.assertEquals(null, data.maxLit);
        Assertions.assertEquals(0, data.dataSizeInBytes);
        Assertions.assertEquals(null, data.updateTime);
    }

    @Test
    public void testToColumnStatisticUnknown(@Mocked StatisticsUtil mockedClass) {
        // Test column is null
        new Expectations() {
            {
                mockedClass.findColumn(anyLong, anyLong, anyLong, anyLong, anyString);
                result = null;
            }
        };
        List<String> values = Lists.newArrayList();
        values.add("id");
        values.add("10000");
        values.add("20000");
        values.add("30000");
        values.add("0");
        values.add("col");
        values.add(null);
        values.add("100");
        values.add("200");
        values.add("300");
        values.add("min");
        values.add("max");
        values.add("400");
        values.add("500");
        ResultRow row = new ResultRow(values);
        ColStatsData data = new ColStatsData(row);
        ColumnStatistic columnStatistic = data.toColumnStatistic();
        Assertions.assertEquals(ColumnStatistic.UNKNOWN, columnStatistic);
    }

    @Test
    public void testToColumnStatisticNormal(@Mocked StatisticsUtil mockedClass) {
        new Expectations() {
            {
                mockedClass.findColumn(anyLong, anyLong, anyLong, anyLong, anyString);
                result = new Column("colName", PrimitiveType.STRING);
            }
        };
        List<String> values = Lists.newArrayList();
        values.add("id");
        values.add("10000");
        values.add("20000");
        values.add("30000");
        values.add("0");
        values.add("col");
        values.add(null);
        values.add("100");
        values.add("200");
        values.add("300");
        values.add("null");
        values.add("null");
        values.add("400");
        values.add("500");
        ResultRow row = new ResultRow(values);
        ColStatsData data = new ColStatsData(row);
        ColumnStatistic columnStatistic = data.toColumnStatistic();
        Assertions.assertEquals(100, columnStatistic.count);
        Assertions.assertEquals(200, columnStatistic.ndv);
        Assertions.assertEquals(300, columnStatistic.numNulls);
        Assertions.assertEquals(Double.NEGATIVE_INFINITY, columnStatistic.minValue);
        Assertions.assertEquals(Double.POSITIVE_INFINITY, columnStatistic.maxValue);
        Assertions.assertEquals(400, columnStatistic.dataSize);
        Assertions.assertEquals("500", columnStatistic.updatedTime);
    }

    @Test
    public void testIsNull() {
        ColStatsData stats = new ColStatsData();
        Assertions.assertTrue(stats.isNull(null));
        Assertions.assertTrue(stats.isNull("null"));
        Assertions.assertTrue(stats.isNull("NuLl"));
        Assertions.assertFalse(stats.isNull(""));
        Assertions.assertFalse(stats.isNull(" "));
        Assertions.assertFalse(stats.isNull("123"));
    }

    @Test
    public void testIsValid() {
        List<String> values = Lists.newArrayList();
        values.add("id");
        values.add("10000");
        values.add("20000");
        values.add("30000");
        values.add("0");
        values.add("col");
        values.add(null);
        values.add("100"); // count
        values.add("1100"); // ndv
        values.add("300"); // null
        values.add("min");
        values.add("max");
        values.add("400");
        values.add("500");
        ResultRow row = new ResultRow(values);
        ColStatsData data = new ColStatsData(row);
        Assertions.assertFalse(data.isValid());

        // Set count = 200
        values.set(7, "200");
        row = new ResultRow(values);
        data = new ColStatsData(row);
        Assertions.assertTrue(data.isValid());

        // Set ndv = 0, min/max is not null
        values.set(8, "0");
        row = new ResultRow(values);
        data = new ColStatsData(row);
        Assertions.assertFalse(data.isValid());

        // Set min to null, min/max is not null
        values.set(10, null);
        row = new ResultRow(values);
        data = new ColStatsData(row);
        Assertions.assertFalse(data.isValid());

        // Set max to null, min/max are all null
        values.set(11, null);
        row = new ResultRow(values);
        data = new ColStatsData(row);
        Assertions.assertTrue(data.isValid());

        // Set min to not null, min/max is not null
        values.set(10, "min");
        row = new ResultRow(values);
        data = new ColStatsData(row);
        Assertions.assertFalse(data.isValid());

        // Set min and max to null, nullNum = 0
        values.set(9, "0");
        values.set(10, "nuLl");
        values.set(11, null);
        row = new ResultRow(values);
        data = new ColStatsData(row);
        Assertions.assertFalse(data.isValid());

        // nullNum = 19, count = 200
        values.set(9, "19");
        row = new ResultRow(values);
        data = new ColStatsData(row);
        Assertions.assertFalse(data.isValid());

        // nullNum = 21, count = 200, so count < nullNum * 10
        values.set(9, "21");
        row = new ResultRow(values);
        data = new ColStatsData(row);
        Assertions.assertTrue(data.isValid());

        // Empty table stats is valid.
        data = new ColStatsData();
        Assertions.assertTrue(data.isValid());
    }
}
