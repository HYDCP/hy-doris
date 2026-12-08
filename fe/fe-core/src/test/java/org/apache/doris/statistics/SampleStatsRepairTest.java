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
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.Type;
import org.apache.doris.statistics.SampleStatsRepair.SourceStatus;

import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

class SampleStatsRepairTest {
    @Test
    void checkSourceDistinguishesCurrentReplacedAndAmbiguousRows() {
        OlapTable table = Mockito.mock(OlapTable.class);
        MaterializedIndexMeta index = Mockito.mock(MaterializedIndexMeta.class);
        Column column = Mockito.mock(Column.class);
        Mockito.when(table.getType()).thenReturn(TableType.OLAP);
        Mockito.when(table.tryReadLock(0, TimeUnit.NANOSECONDS)).thenReturn(true);
        Mockito.when(table.getBaseIndexId()).thenReturn(44L);
        Mockito.when(table.getIndexMetaByIndexId(44L)).thenReturn(index);
        Mockito.when(index.getSchemaVersion()).thenReturn(5);
        Mockito.when(index.getColumnByName("sampled")).thenReturn(column);
        Mockito.when(column.getUniqueId()).thenReturn(6);
        Mockito.when(column.getType()).thenReturn(Type.INT);
        ResultRow sample = statRow("0");
        ResultRow newer = statRow("1");
        SampleStatsRepair repair = new SampleStatsRepair(new ColStatsData(sample), 44, 5, 6);
        AtomicReference<List<ResultRow>> rows = new AtomicReference<>(Collections.singletonList(sample));
        new MockUp<StatisticsRepository>() {
            @Mock
            public List<ResultRow> loadColStatsForRepair(long catalogId, long dbId, long tableId, long indexId,
                    String columnName, int timeoutSeconds) {
                return rows.get();
            }
        };

        Assertions.assertEquals(SourceStatus.CURRENT, repair.checkSource(table, 2));
        rows.set(Arrays.asList(sample, newer));
        Assertions.assertEquals(SourceStatus.UNKNOWN, repair.checkSource(table, 2));
        rows.set(Collections.singletonList(newer));
        Assertions.assertEquals(SourceStatus.REPLACED, repair.checkSource(table, 2));
        rows.set(Collections.emptyList());
        Assertions.assertEquals(SourceStatus.REPLACED, repair.checkSource(table, 2));
        Assertions.assertEquals(SourceStatus.REPLACED, repair.checkSource(null, 2));
        Mockito.when(table.tryReadLock(0, TimeUnit.NANOSECONDS)).thenReturn(false);
        Assertions.assertEquals(SourceStatus.UNKNOWN, repair.checkSource(table, 2));
    }

    private ResultRow statRow(String ndv) {
        return new ResultRow(Arrays.asList("3--1-sampled", "1", "2", "3", "-1", "sampled", null,
                "4", ndv, "4", "10", "11", "0", "2026-12-08 10:00:00"));
    }
}
