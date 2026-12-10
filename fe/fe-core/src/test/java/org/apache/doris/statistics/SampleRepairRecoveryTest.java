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
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.PropertyAnalyzer.AutoAnalyzeMode;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.statistics.AnalysisInfo.AnalysisMethod;
import org.apache.doris.statistics.AnalysisInfo.JobType;
import org.apache.doris.statistics.util.StatisticsUtil;

import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

class SampleRepairRecoveryTest {
    private static final long TABLE_ID = 26;
    private static final long INDEX_ID = 27;
    private static final long DB_ID = 1;
    private static final Pair<String, String> COLUMN = Pair.of("base", "c");
    private static final ResultRow PUBLISHED_SAMPLE = sampleAt("2026-01-01 00:00:00");

    @Test
    void rediscoversPublishedNullLiteralSampleAfterEpochChangeWithoutDuplicateReads() {
        RecoverySetup setup = new RecoverySetup();
        setup.recover();
        Assertions.assertEquals(0, setup.lookups.get());
        setup.clock.addAndGet(TimeUnit.MINUTES.toNanos(1));
        setup.recover();
        SampleRepairRecord ready = setup.queue.peekReady();
        Assertions.assertNotNull(ready);
        Assertions.assertTrue(ready.repair.matches(new ColStatsData(PUBLISHED_SAMPLE)));

        setup.recover();
        setup.recover();
        Assertions.assertEquals(1, setup.lookups.get());
        Assertions.assertSame(ready, setup.queue.peekReady());

        setup.epoch.incrementAndGet();
        setup.recover();
        Assertions.assertNull(setup.queue.peekReady());
        Assertions.assertEquals(1, setup.lookups.get());
        setup.clock.addAndGet(TimeUnit.MINUTES.toNanos(1));
        setup.recover();
        Assertions.assertNotNull(setup.queue.peekReady());
        Assertions.assertEquals(2, setup.lookups.get());
    }

    @Test
    void rejectsUnpublishedReplacementAndColumnsWithoutProvenance() {
        RecoverySetup setup = new RecoverySetup();
        setup.currentSample.set(sampleAt("2026-01-01 00:00:01"));
        setup.recover();
        setup.clock.addAndGet(TimeUnit.MINUTES.toNanos(1));
        setup.recover();
        Assertions.assertEquals(1, setup.lookups.get());
        Assertions.assertNull(setup.queue.peekReady());

        setup.metadata.findColumnStatsMeta(COLUMN.first, COLUMN.second).sampleRepairSource = null;
        setup.currentSample.set(PUBLISHED_SAMPLE);
        setup.recover();
        setup.recover();
        Assertions.assertEquals(1, setup.lookups.get());
        Assertions.assertNull(setup.queue.peekReady());
    }

    @Test
    void skipsBusyTableAndRediscoversAfterTheLockIsReleased() {
        RecoverySetup setup = new RecoverySetup();
        setup.canReadTable.set(false);
        setup.recover();
        setup.clock.addAndGet(TimeUnit.MINUTES.toNanos(1));
        setup.recover();
        Assertions.assertEquals(0, setup.lookups.get());
        Assertions.assertNull(setup.queue.peekReady());

        setup.canReadTable.set(true);
        setup.recover();
        Assertions.assertEquals(1, setup.lookups.get());
        Assertions.assertNotNull(setup.queue.peekReady());
    }

    private static ResultRow sampleAt(String time) {
        return new ResultRow(Arrays.asList(TABLE_ID + "--1-c", "0", String.valueOf(DB_ID), String.valueOf(TABLE_ID),
                "-1", COLUMN.second, null, "10", "0", "10", "NULL", "NULL", "40", time));
    }

    private static class RecoverySetup {
        private final AtomicLong clock = new AtomicLong();
        private final AtomicLong epoch = new AtomicLong(1);
        private final AtomicBoolean canReadTable = new AtomicBoolean(true);
        private final AtomicInteger lookups = new AtomicInteger();
        private final AtomicReference<ResultRow> currentSample = new AtomicReference<>(PUBLISHED_SAMPLE);
        private final SampleRepairQueue queue = new SampleRepairQueue(() -> true, epoch::get);
        private final AnalysisManager manager = Mockito.mock(AnalysisManager.class);
        private final SampleRepairRecovery recovery = new SampleRepairRecovery(clock::get);
        private final TableStatsMeta metadata;

        private RecoverySetup() {
            OlapTable table = Mockito.mock(OlapTable.class);
            Database db = Mockito.mock(Database.class);
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            MaterializedIndexMeta index = Mockito.mock(MaterializedIndexMeta.class);
            Column column = Mockito.mock(Column.class);
            Mockito.when(db.getId()).thenReturn(DB_ID);
            Mockito.when(db.getCatalog()).thenReturn(catalog);
            Mockito.when(table.getDatabase()).thenReturn(db);
            Mockito.when(table.getId()).thenReturn(TABLE_ID);
            Mockito.when(table.getType()).thenReturn(TableType.OLAP);
            Mockito.when(table.getBaseIndexId()).thenReturn(INDEX_ID);
            Mockito.when(table.getIndexIdByName(COLUMN.first)).thenReturn(INDEX_ID);
            Mockito.when(table.getIndexMetaByIndexId(INDEX_ID)).thenReturn(index);
            Mockito.when(table.autoAnalyzeEnabled()).thenReturn(true);
            Mockito.when(table.getAutoAnalyzeMode()).thenReturn(AutoAnalyzeMode.DEFAULT);
            Mockito.when(table.tryReadLock(0, TimeUnit.NANOSECONDS)).thenAnswer(invocation -> canReadTable.get());
            Mockito.when(index.getColumnByName(COLUMN.second)).thenReturn(column);
            Mockito.when(column.getType()).thenReturn(Type.STRING);

            AnalysisInfo job = new AnalysisInfoBuilder().setJobType(JobType.SYSTEM)
                    .setAnalysisMethod(AnalysisMethod.SAMPLE).setJobColumns(Collections.singleton(COLUMN)).build();
            SampleStatsRepair repair = SampleStatsRepair.forSample(new ColStatsData(PUBLISHED_SAMPLE), table);
            job.sampleRepairSources = Collections.singletonMap(COLUMN, repair.sourceSignature());
            metadata = new TableStatsMeta(10, job, table);
            Mockito.when(manager.findTableStatsStatus(TABLE_ID)).thenReturn(metadata);
            Mockito.when(manager.getSampleRepairQueue()).thenReturn(queue);
            Mockito.when(manager.getStatisticsPublishLock(TABLE_ID)).thenReturn(new ReentrantLock());

            new MockUp<StatisticsUtil>() {
                @Mock
                public TableIf findTable(long catalogId, long dbId, long tableId) {
                    Assertions.assertEquals(TABLE_ID, tableId);
                    return table;
                }
            };
            new MockUp<StatisticsRepository>() {
                @Mock
                public List<ResultRow> loadColStatsForRepair(long catalogId, long dbId, long tableId, long indexId,
                        String colName, int timeoutSeconds) {
                    Assertions.assertEquals(TABLE_ID, tableId);
                    Assertions.assertEquals(-1, indexId);
                    Assertions.assertEquals(COLUMN.second, colName);
                    Assertions.assertTrue(timeoutSeconds > 0);
                    lookups.incrementAndGet();
                    return Collections.singletonList(currentSample.get());
                }
            };
        }

        private void recover() {
            recovery.recover(manager, Collections.singletonList(metadata), epoch.get());
        }
    }
}
