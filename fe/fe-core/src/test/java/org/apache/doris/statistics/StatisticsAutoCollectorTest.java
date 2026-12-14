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

import org.apache.doris.analysis.TableName;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.PropertyAnalyzer.AutoAnalyzeMode;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.datasource.hive.HMSExternalDatabase;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.datasource.hive.HMSExternalTable.DLAType;
import org.apache.doris.datasource.jdbc.JdbcExternalCatalog;
import org.apache.doris.datasource.jdbc.JdbcExternalDatabase;
import org.apache.doris.datasource.jdbc.JdbcExternalTable;
import org.apache.doris.persist.EditLog;
import org.apache.doris.statistics.AnalysisInfo.AnalysisMethod;
import org.apache.doris.statistics.util.StatisticsUtil;

import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class StatisticsAutoCollectorTest {

    @Test
    public void testFetchJob() {
        AnalysisManager manager = new AnalysisManager();
        TableName high1 = new TableName("catalog", "db", "high1");
        TableName high2 = new TableName("catalog", "db", "high2");
        TableName mid1 = new TableName("catalog", "db", "mid1");
        TableName mid2 = new TableName("catalog", "db", "mid2");
        TableName low1 = new TableName("catalog", "db", "low1");

        manager.highPriorityJobs.put(high1, new HashSet<>());
        manager.highPriorityJobs.get(high1).add(Pair.of("index1", "col1"));
        manager.highPriorityJobs.get(high1).add(Pair.of("index1", "col2"));
        manager.highPriorityJobs.put(high2, new HashSet<>());
        manager.highPriorityJobs.get(high2).add(Pair.of("index1", "col3"));
        manager.midPriorityJobs.put(mid1, new HashSet<>());
        manager.midPriorityJobs.get(mid1).add(Pair.of("index1", "col4"));
        manager.midPriorityJobs.put(mid2, new HashSet<>());
        manager.midPriorityJobs.get(mid2).add(Pair.of("index1", "col5"));
        manager.lowPriorityJobs.put(low1, new HashSet<>());
        manager.lowPriorityJobs.get(low1).add(Pair.of("index1", "col6"));
        manager.lowPriorityJobs.get(low1).add(Pair.of("index1", "col7"));


        new MockUp<Env>() {
            @Mock
            public AnalysisManager getAnalysisManager() {
                return manager;
            }
        };
        StatisticsAutoCollector collector = new StatisticsAutoCollector();
        Pair<Entry<TableName, Set<Pair<String, String>>>, JobPriority> job = collector.getJob();
        Assertions.assertEquals(high1, job.first.getKey());
        Assertions.assertEquals(2, job.first.getValue().size());
        Assertions.assertTrue(job.first.getValue().contains(Pair.of("index1", "col1")));
        Assertions.assertTrue(job.first.getValue().contains(Pair.of("index1", "col2")));
        Assertions.assertEquals(JobPriority.HIGH, job.second);

        job = collector.getJob();
        Assertions.assertEquals(high2, job.first.getKey());
        Assertions.assertEquals(1, job.first.getValue().size());
        Assertions.assertTrue(job.first.getValue().contains(Pair.of("index1", "col3")));
        Assertions.assertEquals(JobPriority.HIGH, job.second);

        job = collector.getJob();
        Assertions.assertEquals(mid1, job.first.getKey());
        Assertions.assertEquals(1, job.first.getValue().size());
        Assertions.assertTrue(job.first.getValue().contains(Pair.of("index1", "col4")));
        Assertions.assertEquals(JobPriority.MID, job.second);

        job = collector.getJob();
        Assertions.assertEquals(mid2, job.first.getKey());
        Assertions.assertEquals(1, job.first.getValue().size());
        Assertions.assertTrue(job.first.getValue().contains(Pair.of("index1", "col5")));
        Assertions.assertEquals(JobPriority.MID, job.second);

        job = collector.getJob();
        Assertions.assertEquals(low1, job.first.getKey());
        Assertions.assertEquals(2, job.first.getValue().size());
        Assertions.assertTrue(job.first.getValue().contains(Pair.of("index1", "col6")));
        Assertions.assertTrue(job.first.getValue().contains(Pair.of("index1", "col7")));
        Assertions.assertEquals(JobPriority.LOW, job.second);

        job = collector.getJob();
        Assertions.assertNull(job);
    }

    @Test
    public void testSupportAutoAnalyze() throws DdlException {
        StatisticsAutoCollector collector = new StatisticsAutoCollector();
        Assertions.assertFalse(collector.supportAutoAnalyze(null));
        Column column1 = new Column("placeholder", PrimitiveType.INT);
        List<Column> schema = new ArrayList<>();
        schema.add(column1);
        OlapTable table1 = new OlapTable(200, "testTable", schema, null, null, null);
        Assertions.assertTrue(collector.supportAutoAnalyze(table1));

        JdbcExternalDatabase jdbcExternalDatabase = new JdbcExternalDatabase(null, 1L, "jdbcdb", "jdbcdb");
        JdbcExternalCatalog jdbcCatalog = new JdbcExternalCatalog(0, "jdbc_ctl", null, Maps.newHashMap(), "");
        ExternalTable externalTable = new JdbcExternalTable(1, "jdbctable", "jdbctable", jdbcCatalog,
                jdbcExternalDatabase);
        Assertions.assertFalse(collector.supportAutoAnalyze(externalTable));

        new MockUp<HMSExternalTable>() {
            @Mock
            public DLAType getDlaType() {
                return DLAType.ICEBERG;
            }
        };
        HMSExternalDatabase hmsExternalDatabase = new HMSExternalDatabase(null, 1L, "hmsDb", "hmsDb");
        HMSExternalCatalog hmsCatalog = new HMSExternalCatalog(0, "jdbc_ctl", null, Maps.newHashMap(), "");
        ExternalTable icebergExternalTable = new HMSExternalTable(1, "hmsTable", "hmsDb", hmsCatalog,
                hmsExternalDatabase);
        Assertions.assertFalse(collector.supportAutoAnalyze(icebergExternalTable));

        new MockUp<HMSExternalTable>() {
            @Mock
            public DLAType getDlaType() {
                return DLAType.HIVE;
            }
        };
        ExternalTable hiveExternalTable = new HMSExternalTable(1, "hmsTable", "hmsDb", hmsCatalog, hmsExternalDatabase);
        Assertions.assertTrue(collector.supportAutoAnalyze(hiveExternalTable));
    }

    @Test
    public void testCreateAnalyzeJobForTbl() throws DdlException {
        StatisticsAutoCollector collector = new StatisticsAutoCollector();
        OlapTable table = Mockito.mock(OlapTable.class);
        Database db = Mockito.mock(Database.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(table.getDatabase()).thenReturn(db);
        Mockito.when(db.getCatalog()).thenReturn(catalog);
        Mockito.when(db.getId()).thenReturn(100L);
        Mockito.when(catalog.getId()).thenReturn(10L);


        Assertions.assertNull(collector.createAnalyzeJobForTbl(table, null, null, AnalysisMethod.SAMPLE, 100, null, 10,
                AutoAnalyzeMode.DEFAULT, true));

        Set<Pair<String, String>> jobColumns = Sets.newHashSet();
        jobColumns.add(Pair.of("a", "b"));
        jobColumns.add(Pair.of("c", "d"));
        AnalysisInfo analyzeJobForTbl = collector.createAnalyzeJobForTbl(table, jobColumns, JobPriority.HIGH,
                AnalysisMethod.SAMPLE, 100, null, 10, AutoAnalyzeMode.SAMPLE, false);
        Assertions.assertEquals("[a:b,c:d]", analyzeJobForTbl.colName);
        Assertions.assertEquals(JobPriority.HIGH, analyzeJobForTbl.priority);
        Assertions.assertEquals(AnalysisMethod.SAMPLE, analyzeJobForTbl.analysisMethod);
        Assertions.assertEquals(100, analyzeJobForTbl.rowCount);
        Assertions.assertEquals(10, analyzeJobForTbl.tableVersion);
        Assertions.assertFalse(analyzeJobForTbl.forceFull);
        Assertions.assertFalse(analyzeJobForTbl.enablePartition);
        Assertions.assertTrue(analyzeJobForTbl.sampleRows > 0);

        AnalysisInfo fullJob = collector.createAnalyzeJobForTbl(table, jobColumns, JobPriority.HIGH,
                AnalysisMethod.FULL, 100, null, 10, AutoAnalyzeMode.FULL, true);
        AnalysisInfo fullTask = new AnalysisInfoBuilder(fullJob).build();
        Assertions.assertEquals(AnalysisMethod.FULL, fullTask.analysisMethod);
        Assertions.assertEquals(-1, fullTask.sampleRows);
        Assertions.assertTrue(fullTask.isForcedFullAutoAnalyze());
        Assertions.assertTrue(fullTask.enablePartition);
    }

    @Test
    public void testReadyToSample() {
        StatisticsAutoCollector collector = new StatisticsAutoCollector();
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getName()).thenReturn("table");
        Mockito.when(table.getRowCountForIndex(Mockito.anyLong(), Mockito.anyBoolean())).thenReturn(TableIf.UNKNOWN_ROW_COUNT);
        // not sample
        Assertions.assertTrue(collector.readyToSample(table, 100, null, null, false));
        // not fully reported.
        Assertions.assertFalse(collector.readyToSample(table, 100, null, null, true));

        Mockito.when(table.getRowCountForIndex(Mockito.anyLong(), Mockito.anyBoolean())).thenReturn(100L);
        // Row count is 0
        Assertions.assertFalse(collector.readyToSample(table, 0, null, null, true));
        // ready to sample
        Assertions.assertTrue(collector.readyToSample(table, 100, null, null, true));

    }

    @Test
    public void testProcessOneJobUsesModeSnapshot() throws DdlException {
        AnalysisManager manager = new AnalysisManager();
        new MockUp<Env>() {
            @Mock
            public AnalysisManager getAnalysisManager() {
                return manager;
            }
        };
        new MockUp<StatisticsUtil>() {
            @Mock
            public boolean enablePartitionAnalyze() {
                return true;
            }
        };
        OlapTable table = Mockito.mock(OlapTable.class);
        Database db = Mockito.mock(Database.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        MaterializedIndexMeta index = Mockito.mock(MaterializedIndexMeta.class);
        Mockito.when(table.getAutoAnalyzeMode()).thenReturn(AutoAnalyzeMode.SAMPLE, AutoAnalyzeMode.FULL,
                AutoAnalyzeMode.DEFAULT);
        Mockito.when(table.autoAnalyzeEnabled()).thenReturn(true);
        Mockito.when(table.isPartitionedTable()).thenReturn(true);
        Mockito.when(table.getDatabase()).thenReturn(db);
        Mockito.when(db.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getRowCount()).thenReturn(100L);
        Mockito.when(table.getIndexIdByName("t")).thenReturn(1L);
        Mockito.when(table.getIndexMetaByIndexId(1L)).thenReturn(index);
        Mockito.when(index.getColumnByName("v")).thenReturn(new Column("v", PrimitiveType.INT));
        Mockito.when(index.getKeysType()).thenReturn(KeysType.DUP_KEYS);
        List<AnalysisInfo> jobs = new ArrayList<>();
        StatisticsAutoCollector collector = new StatisticsAutoCollector() {
            @Override
            protected void executeSystemAnalysisJob(AnalysisInfo jobInfo) {
                jobs.add(jobInfo);
            }
        };
        Set<Pair<String, String>> columns = Sets.newHashSet(Pair.of("t", "v"));
        collector.processOneJob(table, columns, JobPriority.HIGH);
        collector.processOneJob(table, columns, JobPriority.HIGH);
        collector.processOneJob(table, columns, JobPriority.HIGH);

        Assertions.assertEquals(3, jobs.size());
        jobs.forEach(job -> Assertions.assertNotNull(job.statisticsPublication));
        Assertions.assertEquals(AnalysisMethod.SAMPLE, jobs.get(0).analysisMethod);
        Assertions.assertFalse(jobs.get(0).enablePartition);
        Assertions.assertEquals(AnalysisMethod.FULL, jobs.get(1).analysisMethod);
        Assertions.assertTrue(jobs.get(1).isForcedFullAutoAnalyze());
        Assertions.assertTrue(jobs.get(1).enablePartition);
        Assertions.assertEquals(AnalysisMethod.FULL, jobs.get(2).analysisMethod);
        Assertions.assertFalse(jobs.get(2).isForcedFullAutoAnalyze());
        Mockito.verify(table, Mockito.times(3)).getAutoAnalyzeMode();
    }

    @ParameterizedTest
    @EnumSource(value = AutoAnalyzeMode.class, names = {"DEFAULT", "SAMPLE"})
    public void testSampleChecksEligibilityBeforeEmptyTableCleanup(AutoAnalyzeMode mode) throws DdlException {
        AnalysisManager manager = Mockito.mock(AnalysisManager.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        new MockUp<Env>() {
            @Mock
            public AnalysisManager getAnalysisManager() {
                return manager;
            }

            @Mock
            public EditLog getEditLog() {
                return editLog;
            }
        };
        new MockUp<StatisticsUtil>() {
            @Mock
            public boolean enablePartitionAnalyze() {
                return false;
            }

            @Mock
            public long getHugeTableLowerBoundSizeInBytes() {
                return 0;
            }
        };
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getId()).thenReturn(1L);
        Mockito.when(table.getAutoAnalyzeMode()).thenReturn(mode);
        Mockito.when(table.getRowCount()).thenReturn(0L);
        Mockito.when(table.getRowCountForIndex(Mockito.anyLong(), Mockito.eq(true))).thenReturn(0L);
        Set<Pair<String, String>> columns = Collections.singleton(Pair.of("t", "v"));
        TableStatsMeta tableMeta = new TableStatsMeta();
        tableMeta.update(new AnalysisInfoBuilder().setJobColumns(columns).build(), null);
        Mockito.when(manager.findTableStatsStatus(1L)).thenReturn(tableMeta);
        StatisticsAutoCollector collector = new StatisticsAutoCollector();

        collector.processOneJob(table, columns, JobPriority.HIGH);
        Mockito.when(table.autoAnalyzeEnabled()).thenReturn(true);
        tableMeta.userInjected = true;
        collector.processOneJob(table, columns, JobPriority.HIGH);

        Mockito.verify(table, Mockito.never()).getRowCount();
        Mockito.verify(manager, Mockito.never()).removeTableStats(1L);
        Mockito.verify(editLog, Mockito.never()).logDeleteTableStats(Mockito.any());
        Mockito.verify(manager, Mockito.never()).dropStats(table, null);

        tableMeta.userInjected = false;
        collector.processOneJob(table, columns, JobPriority.HIGH);

        Mockito.verify(manager).removeTableStats(1L);
        Mockito.verify(editLog).logDeleteTableStats(Mockito.argThat(log -> log.id == 1L));
        Mockito.verify(manager).dropStats(table, null);
    }

    @Test
    public void testRepairSharesLowPriorityByFirstSeenWithoutBlockingReadyWork() {
        List<String> order = new ArrayList<>();
        AtomicLong nanoTime = new AtomicLong();
        AtomicLong firstSeen = new AtomicLong(100L);
        AtomicBoolean enabled = new AtomicBoolean(true);
        StatisticsJobAppender appender = new StatisticsJobAppender(firstSeen::get);
        SampleRepairQueue queue = new SampleRepairQueue(enabled::get, () -> 1L);
        AnalysisManager manager = useQueue(queue, appender);
        OlapTable table = mockRepairTable(17);
        manager.highPriorityJobs.put(new TableName("internal", "db", "high"),
                Collections.singleton(Pair.of("idx", "high")));
        manager.midPriorityJobs.put(new TableName("internal", "db", "mid"),
                Collections.singleton(Pair.of("idx", "mid")));
        manager.veryLowPriorityJobs.put(new TableName("internal", "db", "veryLow"),
                Collections.singleton(Pair.of("idx", "veryLow")));
        // Legacy LOW work retains its FIFO position. New work remembers its first insertion.
        appender.doAppend(manager.lowPriorityJobs, Pair.of("idx", "legacy"),
                new TableName("internal", "db", "legacy"));
        appender.doAppend(manager.lowPriorityJobs, Pair.of("idx", "older"),
                new TableName("internal", "db", "older"), true);
        firstSeen.set(150L);
        appender.doAppend(manager.lowPriorityJobs, Pair.of("idx", "tie"),
                new TableName("internal", "db", "tie"), true);
        firstSeen.set(200L);
        appender.doAppend(manager.lowPriorityJobs, Pair.of("idx", "newer"),
                new TableName("internal", "db", "newer"), true);
        queue.register(queue.stage(Arrays.asList(repairFor("repair1", 17, 0, 150),
                repairFor("repair2", 17, 0, 151))));
        new MockUp<StatisticsUtil>() {
            @Mock
            public boolean canCollect() {
                return true;
            }

            @Mock
            public boolean enableAutoAnalyzeSampleRepair() {
                return enabled.get();
            }

            @Mock
            public TableIf findTable(String catalog, String db, String name) {
                return table;
            }

            @Mock
            public TableIf findTable(long catalog, long db, long tableId) {
                return table;
            }
        };
        mockCurrentSampleRepairs();
        StatisticsAutoCollector collector = new StatisticsAutoCollector(nanoTime::get) {

            @Override
            protected void processOneJob(TableIf table, Set<Pair<String, String>> columns, JobPriority priority) {
                order.add(columns.iterator().next().second);
            }

            @Override
            protected void executeSystemAnalysisJob(AnalysisInfo jobInfo) {
                Assertions.assertEquals(JobPriority.LOW, jobInfo.priority);
                Assertions.assertEquals(AnalysisMethod.FULL, jobInfo.analysisMethod);
                Assertions.assertFalse(jobInfo.enablePartition);
                Assertions.assertEquals(1, jobInfo.jobColumns.size());
                Assertions.assertNotNull(jobInfo.sampleRepairClaim);
                Assertions.assertNotNull(jobInfo.statisticsPublication);
                order.add(jobInfo.sampleRepair.key.colName);
                jobInfo.state = AnalysisState.FINISHED;
            }
        };
        collector.collect();
        Assertions.assertEquals(Arrays.asList("high", "mid", "legacy", "older", "tie",
                "repair1", "newer", "veryLow"), order);

        enabled.set(false);
        nanoTime.addAndGet(TimeUnit.MINUTES.toNanos(Math.max(1, Config.auto_check_statistics_in_minutes)));
        collector.collect();
        Assertions.assertNull(queue.peekReady());
        Assertions.assertFalse(order.contains("repair2"));

        enabled.set(true);
        collector.collect();
        Assertions.assertEquals("repair2", order.get(order.size() - 1));
        Assertions.assertNull(queue.peekReady());
    }

    @Test
    public void testRepairRetriesAfterMetadataPublicationFailure() {
        OlapTable table = mockRepairTable(17);
        SampleRepairQueue queue = new SampleRepairQueue(() -> true, () -> 1L);
        mockCurrentSampleRepairs();
        new MockUp<StatisticsUtil>() {
            @Mock
            public boolean enableAutoAnalyzeSampleRepair() {
                return true;
            }

            @Mock
            public TableIf findTable(long catalog, long db, long id) {
                return table;
            }
        };
        AnalysisManager manager = new AnalysisManager() {
            @Override
            public void updateTableStats(AnalysisInfo jobInfo) {
                throw new IllegalStateException("catalog unavailable");
            }

            @Override
            public void logCreateAnalysisJob(AnalysisInfo jobInfo) {
                replayCreateAnalysisJob(jobInfo);
            }
        };
        StatisticsAutoCollector collector = new StatisticsAutoCollector() {
            @Override
            protected void executeSystemAnalysisJob(AnalysisInfo jobInfo) {
                OlapAnalysisTask task = new OlapAnalysisTask();
                task.info = new AnalysisInfoBuilder(jobInfo).setTaskId(1L).setColName("c1").build();
                new AnalysisJob(jobInfo, Collections.singleton(task));
                manager.registerSysJob(jobInfo, Collections.singletonMap(1L, task));
                manager.updateTaskStatus(task.info, AnalysisState.FINISHED, "", System.currentTimeMillis());
                Assertions.assertEquals(AnalysisState.FAILED, jobInfo.state);
            }
        };
        queue.register(queue.stage(Collections.singletonList(repairFor("c1", 17, 0))));
        Assertions.assertTrue(collector.tryRunSampleRepair(manager, queue, queue.peekReady()));
        SampleRepairRecord retry = queue.peekReady();
        Assertions.assertNotNull(retry);
        Assertions.assertEquals(SampleRepairRecord.State.RETRY_WAIT, retry.state);
        Assertions.assertEquals(1, retry.attempts);
    }

    @Test
    public void testRepairRetainsWideTableBacklogAndRetriesTransientFailure() {
        long tableId = 17;
        OlapTable table = mockRepairTable(tableId);
        SampleRepairQueue queue = new SampleRepairQueue(() -> true, () -> 1L);
        useQueue(queue, new StatisticsJobAppender());
        new MockUp<StatisticsUtil>() {
            @Mock
            public boolean enableAutoAnalyzeSampleRepair() {
                return true;
            }

            @Mock
            public boolean canCollect() {
                return true;
            }

            @Mock
            public TableIf findTable(long catalog, long db, long id) {
                if (id != tableId) {
                    throw new RuntimeException("Table not exists");
                }
                return table;
            }
        };
        mockCurrentSampleRepairs();
        List<String> dispatched = new ArrayList<>();
        AtomicLong clock = new AtomicLong(System.nanoTime());
        StatisticsAutoCollector collector = new StatisticsAutoCollector(clock::get) {
            @Override
            protected void executeSystemAnalysisJob(AnalysisInfo jobInfo) {
                String column = jobInfo.sampleRepair.key.colName;
                dispatched.add(column);
                jobInfo.state = column.equals("c0") ? AnalysisState.FAILED : AnalysisState.FINISHED;
            }
        };
        long droppedIndexId = 19;
        List<SampleStatsRepair> repairs = new ArrayList<>();
        repairs.add(repairFor("missing", 18, 0));
        repairs.add(repairFor("stale", tableId, 0));
        repairs.add(repairFor("rollup_col", tableId, droppedIndexId));
        for (int i = 0; i < 101; i++) {
            repairs.add(repairFor("c" + i, tableId, 0));
        }
        queue.register(queue.stage(repairs));
        collector.collect();
        collector.collect();
        Assertions.assertEquals(1, dispatched.size());
        for (int i = 0; i < 104; i++) {
            clock.addAndGet(TimeUnit.MINUTES.toNanos(Math.max(1, Config.auto_check_statistics_in_minutes)));
            collector.collect();
        }
        Assertions.assertEquals(103, dispatched.size());
        Assertions.assertEquals("c100", dispatched.get(102));
        Assertions.assertEquals(3, Collections.frequency(dispatched, "c0"));
        Mockito.verify(table).getIndexNameById(droppedIndexId);
    }

    private AnalysisManager useQueue(SampleRepairQueue queue, StatisticsJobAppender appender) {
        AnalysisManager manager = new AnalysisManager() {
            @Override
            SampleRepairQueue getSampleRepairQueue() {
                return queue;
            }
        };
        new MockUp<Env>() {
            @Mock
            public AnalysisManager getAnalysisManager() {
                return manager;
            }

            @Mock
            public StatisticsJobAppender getStatisticsJobAppender() {
                return appender;
            }
        };
        return manager;
    }

    private OlapTable mockRepairTable(long tableId) {
        OlapTable table = Mockito.mock(OlapTable.class);
        Database db = Mockito.mock(Database.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(table.getId()).thenReturn(tableId);
        Mockito.when(table.getIndexNameById(0)).thenReturn("idx");
        Mockito.when(table.getDatabase()).thenReturn(db);
        Mockito.when(db.getCatalog()).thenReturn(catalog);
        return table;
    }

    private void mockCurrentSampleRepairs() {
        new MockUp<SampleStatsRepair>() {
            @Mock
            boolean isCurrent(Invocation invocation, TableIf table, AnalysisManager manager) {
                SampleStatsRepair repair = invocation.getInvokedInstance();
                return !repair.key.colName.equals("stale");
            }
        };
    }

    private SampleStatsRepair repairFor(String column, long tableId, long indexId) {
        return repairFor(column, tableId, indexId, System.currentTimeMillis());
    }

    private SampleStatsRepair repairFor(String column, long tableId, long indexId, long firstSeenMillis) {
        ColStatsData stats = new ColStatsData(new StatsId(column, 0, 1, tableId, indexId, column, null));
        return new SampleStatsRepair(stats, indexId, 0, 0, firstSeenMillis);
    }
}
