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

package org.apache.doris.datasource.paimon;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.ExternalRowCountCache;
import org.apache.doris.datasource.ExternalRowCountCache.RowCountCacheLoader;
import org.apache.doris.datasource.ExternalRowCountCache.RowCountKey;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.mtmv.MTMVCache;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.analysis.PreloadExternalMetadata;
import org.apache.doris.nereids.rules.exploration.mv.AsyncMaterializationContext;
import org.apache.doris.nereids.stats.StatsCalculator;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.nereids.util.RelationUtil;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.ImmutableMap;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class PaimonRowCountPreloadTest {
    private static final String MIXED_QUERY =
            "select p.id from catalog.db.t p left join internal.db.keys_tbl k on k.id = p.id";

    @TempDir
    java.nio.file.Path tempDir;

    private static class CountingFileIO extends LocalFileIO {
        private final List<String> opened = new CopyOnWriteArrayList<>();

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            opened.add(path.getName());
            return super.newInputStream(path);
        }

        private void reset() {
            opened.clear();
        }
    }

    @Test
    public void testColdCacheDelayedLoadDoesNotHoldOlapReadLock() throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable table = createTableWithSnapshot(io, "delayed", 1L, 1234L);
        // Legacy 3-arg PaimonSnapshot without embedded Snapshot forces fallback to ExternalRowCountCache.
        PaimonMvccSnapshot pinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY,
                new PaimonSnapshot(1L, 0L, table.copy(Collections.singletonMap("scan.snapshot-id", "1")))));

        ExecutorService loaderPool = Executors.newFixedThreadPool(2);
        ExecutorService plannerPool = Executors.newSingleThreadExecutor();
        AtomicReference<TableIf> tableRef = new AtomicReference<>();
        ExternalRowCountCache rowCountCache = newRowCountCache(loaderPool, tableRef);
        CountDownLatch loadStarted = new CountDownLatch(1);
        CountDownLatch releaseLoad = new CountDownLatch(1);
        AtomicInteger fetchCalls = new AtomicInteger(0);

        OlapTable olapTable = newOlapTable();
        PaimonExternalTable external = createSpyPaimonTable(table, pinned, rowCountCache);
        tableRef.set(external);
        Mockito.doAnswer(inv -> {
            fetchCalls.incrementAndGet();
            loadStarted.countDown();
            if (!releaseLoad.await(15, TimeUnit.SECONDS)) {
                throw new RuntimeException("Timed out waiting to release delayed fetchRowCount");
            }
            return inv.callRealMethod();
        }).when(external).fetchRowCount();

        try {
            Future<Plan> planFuture = plannerPool.submit(() -> planMixedQuery(MIXED_QUERY,
                    olapTable, external, true, false, true, ExplainLevel.NONE));

            Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS),
                    "Row count load should start before acquiring OLAP table read lock");
            // While planning thread blocks waiting for remote row count, another thread MUST acquire OLAP write lock.
            boolean acquiredWriteLock = olapTable.tryWriteLock(5, TimeUnit.SECONDS);
            Assertions.assertTrue(acquiredWriteLock,
                    "OLAP write lock should succeed while planning thread waits for Paimon row count load");
            olapTable.writeUnlock();

            releaseLoad.countDown();
            PhysicalPlan plan = (PhysicalPlan) planFuture.get(15, TimeUnit.SECONDS);
            Assertions.assertEquals(1, fetchCalls.get());
            Assertions.assertEquals(1234L, rowCountCache.getCachedRowCountIfPresent(100L, 200L, 300L));
            PhysicalFileScan scan = findPaimonScan(plan);
            Assertions.assertEquals(1234.0, scan.getStats().getRowCount(), 0.01);
        } finally {
            releaseLoad.countDown();
            plannerPool.shutdownNow();
            loaderPool.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSnapshotReuseAvoidsExtraIoAndStaysStatementLocal(boolean enableSnapshotPreload) throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable table = createTableWithSnapshot(io, "reuse_" + enableSnapshotPreload, 1L, 5678L);
        table.snapshotManager().commitEarliestHint(1L);
        Snapshot latest = table.latestSnapshot().orElseThrow(AssertionError::new);
        PaimonMvccSnapshot pinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY,
                new PaimonSnapshot(1L, 0L, table.copy(Collections.singletonMap("scan.snapshot-id", "1")), latest)));

        ExecutorService loaderPool = Executors.newFixedThreadPool(2);
        AtomicReference<TableIf> tableRef = new AtomicReference<>();
        ExternalRowCountCache rowCountCache = newRowCountCache(loaderPool, tableRef);
        AtomicInteger fetchCalls = new AtomicInteger(0);

        OlapTable olapTable = newOlapTable();
        PaimonExternalTable external = createSpyPaimonTable(table, pinned, rowCountCache);
        tableRef.set(external);
        Mockito.doAnswer(inv -> {
            fetchCalls.incrementAndGet();
            return inv.callRealMethod();
        }).when(external).fetchRowCount();

        try {
            io.reset();
            PhysicalPlan plan = (PhysicalPlan) planMixedQuery(MIXED_QUERY, olapTable, external,
                    true, enableSnapshotPreload, true, ExplainLevel.NONE);

            Assertions.assertEquals(0, fetchCalls.get(),
                    "Reusing pinned/validated latest snapshot must not trigger RowCountCacheLoader.fetchRowCount");
            Assertions.assertFalse(io.opened.stream().anyMatch(name -> name.startsWith("manifest-")),
                    "Row count estimation must never open manifest files: " + io.opened);
            if (!enableSnapshotPreload) {
                Assertions.assertTrue(io.opened.isEmpty(),
                        "With PaimonSnapshot carrying latest Snapshot, row count reuse must do 0 extra file opens: "
                                + io.opened);
            } else {
                // Only PR #188 snapshot validation opens EARLIEST/LATEST/snapshot-1 once; no extra reads for row count.
                Assertions.assertEquals(1, Collections.frequency(io.opened, "LATEST"), io.opened.toString());
                Assertions.assertEquals(1, Collections.frequency(io.opened, "snapshot-1"), io.opened.toString());
            }
            Assertions.assertFalse(rowCountCache.getCompletedCachedRowCount(100L, 200L, 300L).isPresent());
            PhysicalFileScan scan = findPaimonScan(plan);
            Assertions.assertEquals(5678.0, scan.getStats().getRowCount(), 0.01);
        } finally {
            loaderPool.shutdownNow();
        }
    }

    @Test
    public void testCacheHitConcurrentFirstLoadAndFailureRetryWithoutInLockWait() throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable table = createTableWithSnapshot(io, "lifecycle", 1L, 888L);
        PaimonMvccSnapshot pinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY,
                new PaimonSnapshot(1L, 0L, table.copy(Collections.singletonMap("scan.snapshot-id", "1")))));

        ExecutorService loaderPool = Executors.newFixedThreadPool(2);
        ExecutorService plannerPool = Executors.newFixedThreadPool(2);
        AtomicReference<TableIf> tableRef = new AtomicReference<>();
        ExternalRowCountCache rowCountCache = newRowCountCache(loaderPool, tableRef);
        AtomicInteger fetchCalls = new AtomicInteger(0);
        AtomicBoolean shouldFail = new AtomicBoolean(true);
        AtomicReference<CountDownLatch> startedRef = new AtomicReference<>();
        AtomicReference<CountDownLatch> releaseRef = new AtomicReference<>();

        OlapTable olapTable = newOlapTable();
        PaimonExternalTable external = createSpyPaimonTable(table, pinned, rowCountCache);
        tableRef.set(external);
        Mockito.doAnswer(inv -> {
            fetchCalls.incrementAndGet();
            CountDownLatch started = startedRef.get();
            if (started != null) {
                started.countDown();
            }
            CountDownLatch release = releaseRef.get();
            if (release != null && !release.await(15, TimeUnit.SECONDS)) {
                throw new RuntimeException("Timed out waiting for release");
            }
            if (shouldFail.get()) {
                throw new RuntimeException("simulated remote failure");
            }
            return inv.callRealMethod();
        }).when(external).fetchRowCount();

        try {
            // 1. Load failure: must fail once before lock, NOT retry inside the OLAP read lock.
            PhysicalPlan failedPlan = (PhysicalPlan) planMixedQuery(MIXED_QUERY, olapTable, external,
                    true, false, true, ExplainLevel.NONE);
            Assertions.assertEquals(1, fetchCalls.get(),
                    "Failed row count load must NOT be retried inside OLAP read lock");
            Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT,
                    rowCountCache.getCachedRowCountIfPresent(100L, 200L, 300L));
            Assertions.assertEquals(1.0, findPaimonScan(failedPlan).getStats().getRowCount(), 0.01);

            // 2. Concurrent first load after previous failure: both queries wait before OLAP lock and share 1 load.
            shouldFail.set(false);
            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            startedRef.set(started);
            releaseRef.set(release);

            Future<Plan> f1 = plannerPool.submit(() -> planMixedQuery(MIXED_QUERY,
                    olapTable, external, true, false, true, ExplainLevel.NONE));
            Future<Plan> f2 = plannerPool.submit(() -> planMixedQuery(MIXED_QUERY,
                    olapTable, external, true, false, true, ExplainLevel.NONE));

            Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
            Assertions.assertTrue(olapTable.tryWriteLock(5, TimeUnit.SECONDS),
                    "OLAP write lock must succeed while concurrent queries wait for first row count load");
            olapTable.writeUnlock();

            release.countDown();
            PhysicalPlan p1 = (PhysicalPlan) f1.get(15, TimeUnit.SECONDS);
            PhysicalPlan p2 = (PhysicalPlan) f2.get(15, TimeUnit.SECONDS);
            Assertions.assertEquals(2, fetchCalls.get(),
                    "Concurrent queries should coalesce into a single retry load before locks");
            Assertions.assertEquals(888.0, findPaimonScan(p1).getStats().getRowCount(), 0.01);
            Assertions.assertEquals(888.0, findPaimonScan(p2).getStats().getRowCount(), 0.01);

            // 3. Cache hit: 0 additional fetchRowCount calls.
            startedRef.set(null);
            releaseRef.set(null);
            PhysicalPlan hitPlan = (PhysicalPlan) planMixedQuery(MIXED_QUERY, olapTable, external,
                    true, false, true, ExplainLevel.NONE);
            Assertions.assertEquals(2, fetchCalls.get());
            Assertions.assertEquals(888.0, findPaimonScan(hitPlan).getStats().getRowCount(), 0.01);
        } finally {
            CountDownLatch release = releaseRef.get();
            if (release != null) {
                release.countDown();
            }
            plannerPool.shutdownNow();
            loaderPool.shutdownNow();
        }
    }

    @Test
    public void testAsyncSessionAndSetVarHintsAndExplainAnalyzed() throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable table = createTableWithSnapshot(io, "hints", 1L, 456L);
        PaimonMvccSnapshot pinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY,
                new PaimonSnapshot(1L, 0L, table.copy(Collections.singletonMap("scan.snapshot-id", "1")))));

        ExecutorService loaderPool = Executors.newFixedThreadPool(2);
        AtomicReference<TableIf> tableRef = new AtomicReference<>();
        ExternalRowCountCache rowCountCache = newRowCountCache(loaderPool, tableRef);
        CountDownLatch releaseLoad = new CountDownLatch(1);
        AtomicInteger fetchCalls = new AtomicInteger(0);

        OlapTable olapTable = newOlapTable();
        PaimonExternalTable external = createSpyPaimonTable(table, pinned, rowCountCache);
        tableRef.set(external);
        Mockito.doAnswer(inv -> {
            fetchCalls.incrementAndGet();
            if (!releaseLoad.await(15, TimeUnit.SECONDS)) {
                throw new RuntimeException("Timed out");
            }
            return inv.callRealMethod();
        }).when(external).fetchRowCount();

        try {
            // EXPLAIN ANALYZED PLAN does not optimize, so it skips row count preload entirely.
            Plan analyzed = planMixedQuery(MIXED_QUERY, olapTable, external,
                    true, false, true, ExplainLevel.ANALYZED_PLAN);
            Assertions.assertTrue(analyzed.anyMatch(LogicalFileScan.class::isInstance));
            Assertions.assertEquals(0, fetchCalls.get());

            // Session fetch_hive_row_count_sync=false: must NOT block while load is delayed.
            PhysicalPlan asyncPlan = (PhysicalPlan) planMixedQuery(MIXED_QUERY, olapTable, external,
                    true, false, false, ExplainLevel.NONE);
            Assertions.assertEquals(1.0, findPaimonScan(asyncPlan).getStats().getRowCount(), 0.01);

            // SET_VAR(fetch_hive_row_count_sync=false) overrides session sync=true and must NOT block.
            String hintAsyncSql =
                    "select /*+ SET_VAR(fetch_hive_row_count_sync=false) */ p.id "
                            + "from catalog.db.t p left join internal.db.keys_tbl k on k.id = p.id";
            PhysicalPlan hintAsyncPlan = (PhysicalPlan) planMixedQuery(hintAsyncSql, olapTable, external,
                    true, false, true, ExplainLevel.NONE);
            Assertions.assertEquals(1.0, findPaimonScan(hintAsyncPlan).getStats().getRowCount(), 0.01);

            // Now release the in-flight load and test SET_VAR(fetch_hive_row_count_sync=true) with session sync=false.
            releaseLoad.countDown();
            String hintSyncSql =
                    "select /*+ SET_VAR(fetch_hive_row_count_sync=true) */ p.id "
                            + "from catalog.db.t p left join internal.db.keys_tbl k on k.id = p.id";
            PhysicalPlan hintSyncPlan = (PhysicalPlan) planMixedQuery(hintSyncSql, olapTable, external,
                    true, false, false, ExplainLevel.NONE);
            Assertions.assertEquals(456.0, findPaimonScan(hintSyncPlan).getStats().getRowCount(), 0.01);
        } finally {
            releaseLoad.countDown();
            loaderPool.shutdownNow();
        }
    }

    @Test
    public void testNonLatestRelationDoesNotPolluteGlobalCacheAndPreloadsBeforeLock() throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable table = createTableWithSnapshot(io, "timetravel", 1L, 10L);
        writeSnapshot(table, 2L, 50L, 2000L);
        Snapshot historical = table.snapshot(1L);
        PaimonMvccSnapshot historicalMvcc = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY,
                new PaimonSnapshot(1L, 0L, table.copy(Collections.singletonMap("scan.snapshot-id", "1")), historical)));

        ExecutorService loaderPool = Executors.newFixedThreadPool(2);
        AtomicReference<TableIf> tableRef = new AtomicReference<>();
        ExternalRowCountCache rowCountCache = newRowCountCache(loaderPool, tableRef);
        PaimonExternalTable external = createSpyPaimonTable(table, historicalMvcc, rowCountCache);
        tableRef.set(external);

        try {
            ConnectContext ctx = MemoTestUtils.createConnectContext();
            SessionVariable sv = ctx.getSessionVariable();
            sv.setEnablePreloadExternalMetadata(true);
            sv.fetchHiveRowCountSync = true;
            try (StatementContext stmt = new StatementContext(ctx, null)) {
                ctx.setStatementContext(stmt);
                stmt.setSnapshot(new MvccTableInfo(external), historicalMvcc);
                // latestOnlyRelation=false simulates FOR VERSION AS OF 1 / branch / tag relation.
                external.preloadRowCount(stmt, true, false, false);
                // Global cache must hold latest snapshot count (50), NEVER historical snapshot count (10).
                Assertions.assertEquals(50L, rowCountCache.getCachedRowCountIfPresent(100L, 200L, 300L));
                Assertions.assertEquals(50L, stmt.getPreloadedRowCount(external).orElse(-1L));
            }
            // releasePlannerResources must clear pinned row counts on close.
            Assertions.assertFalse(ctx.getStatementContext().getPreloadedRowCount(external).isPresent());
        } finally {
            loaderPool.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testStaleSnapshotDoesNotPolluteGlobalRowCountCache(boolean preset) throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable table = createTableWithSnapshot(io, "preset_stale", 1L, 10L);
        writeSnapshot(table, 2L, 1000L, 2000L);
        Snapshot staleS1 = table.snapshot(1L);
        Snapshot latestS2 = table.snapshot(2L);

        PaimonMvccSnapshot pinnedS1 = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY,
                new PaimonSnapshot(1L, 0L, table.copy(Collections.singletonMap("scan.snapshot-id", "1")), staleS1)));
        PaimonMvccSnapshot loadedS2 = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY,
                new PaimonSnapshot(2L, 0L, table.copy(Collections.singletonMap("scan.snapshot-id", "2")), latestS2)));

        ExecutorService loaderPool = Executors.newFixedThreadPool(2);
        AtomicReference<TableIf> tableRef = new AtomicReference<>();
        ExternalRowCountCache rowCountCache = newRowCountCache(loaderPool, tableRef);
        OlapTable olapTable = newOlapTable();
        PaimonExternalTable external = createSpyPaimonTable(table, loadedS2, rowCountCache);
        tableRef.set(external);

        ConnectContext previous = ConnectContext.get();
        try {
            // During async metadata refresh even an ordinary query can still receive S1.
            try (StatementContext stmt1 = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                SessionVariable sv1 = stmt1.getConnectContext().getSessionVariable();
                sv1.setEnablePreloadExternalMetadata(true);
                sv1.setEnablePaimonSnapshotPreload(false);
                sv1.fetchHiveRowCountSync = true;
                if (preset) {
                    stmt1.setSnapshot(new MvccTableInfo(external), pinnedS1);
                } else {
                    Mockito.doReturn(pinnedS1).when(external).loadSnapshot(Optional.empty(), Optional.empty());
                }
                stmt1.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), olapTable);
                stmt1.getTables().put(Arrays.asList("catalog", "db", "t"), external);
                PhysicalPlan plan1 = (PhysicalPlan) new NereidsPlanner(stmt1).planWithLock(
                        MemoTestUtils.parse(MIXED_QUERY), PhysicalProperties.ANY, ExplainLevel.NONE);
                Assertions.assertEquals(10.0, findPaimonScan(plan1).getStats().getRowCount(), 0.01);
            }
            // Once the refresh completes, the second query must not reuse the first query's count.
            Mockito.doReturn(loadedS2).when(external).loadSnapshot(Optional.empty(), Optional.empty());
            PhysicalPlan plan2 = (PhysicalPlan) planMixedQuery(MIXED_QUERY, olapTable, external,
                    true, false, true, ExplainLevel.NONE);
            Assertions.assertEquals(1000.0, findPaimonScan(plan2).getStats().getRowCount(), 0.01);
            Assertions.assertFalse(rowCountCache.getCompletedCachedRowCount(100L, 200L, 300L).isPresent());
            Mockito.verify(external, Mockito.never()).fetchRowCount();
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
            loaderPool.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testFallbackBranchCountsBothPartitions(boolean enablePreload) throws Exception {
        CountingFileIO io = new CountingFileIO();
        Path path = new Path(tempDir.resolve("fallback").toUri());
        new SchemaManager(io, path).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT()).column("p", DataTypes.INT())
                .partitionKeys("p").option("file.format", "avro").build());
        FileStoreTable main = FileStoreTableFactory.create(io, path);
        main.createBranch("old");
        writePartition(main.switchToBranch("old"), 600);
        writePartition(main, 999);
        FileStoreTable table = FileStoreTableFactory.create(io,
                Options.fromMap(ImmutableMap.of("path", path.toString(), "scan.fallback-branch", "old")));
        Snapshot latest = table.latestSnapshot().orElseThrow(AssertionError::new);
        Assertions.assertEquals(999L, latest.totalRecordCount());
        PaimonMvccSnapshot pinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY, new PaimonSnapshot(latest.id(), 0L,
                        table.copy(ImmutableMap.of("scan.snapshot-id", String.valueOf(latest.id()))), latest)));

        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            AtomicReference<TableIf> tableRef = new AtomicReference<>();
            ExternalRowCountCache cache = newRowCountCache(pool, tableRef);
            PaimonExternalTable external = createSpyPaimonTable(table, pinned, cache);
            tableRef.set(external);
            PhysicalPlan plan = (PhysicalPlan) planMixedQuery(MIXED_QUERY, newOlapTable(), external,
                    enablePreload, false, true, ExplainLevel.NONE);
            Assertions.assertEquals(1599.0, findPaimonScan(plan).getStats().getRowCount(), 0.01);
            Assertions.assertEquals(1599L, cache.getCachedRowCountIfPresent(100L, 200L, 300L));
            Mockito.verify(external).fetchRowCount();
        } finally {
            pool.shutdownNow();
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    public void testSplitFallbackForCompactedOrMissingCount(boolean compacted, boolean enablePreload) throws Exception {
        CountingFileIO io = new CountingFileIO();
        Path path = new Path(tempDir.resolve("fallback_count").toUri());
        new SchemaManager(io, path).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT()).column("p", DataTypes.INT())
                .partitionKeys("p").option("file.format", "avro").build());
        FileStoreTable table = FileStoreTableFactory.create(io, path);
        writePartition(table, 1000);
        Snapshot latest = table.latestSnapshot().orElseThrow(AssertionError::new);
        String sql = MIXED_QUERY;
        if (compacted) {
            table.createTag("before", latest.id());
            table.createBranch("historic", "before");
            table = table.copy(ImmutableMap.of("scan.mode", "compacted-full"));
            sql = sql.replace("catalog.db.t", "catalog.db.t@branch(historic)");
        } else {
            // Preserve real manifests while simulating a legacy snapshot without a counter.
            JsonObject json = JsonParser.parseString(latest.toJson()).getAsJsonObject();
            json.remove("totalRecordCount");
            io.overwriteFileUtf8(table.snapshotManager().snapshotPath(latest.id()), json.toString());
            latest = table.snapshot(latest.id());
            Assertions.assertNull(latest.totalRecordCount());
        }
        PaimonMvccSnapshot pinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY, new PaimonSnapshot(latest.id(), latest.schemaId(), table, latest)));
        ExecutorService pool = Executors.newSingleThreadExecutor();
        ConnectContext previous = ConnectContext.get();
        try {
            AtomicReference<TableIf> tableRef = new AtomicReference<>();
            ExternalRowCountCache cache = newRowCountCache(pool, tableRef);
            PaimonExternalTable external = createSpyPaimonTable(table, pinned, cache);
            if (compacted) {
                PaimonExternalCatalog catalog = (PaimonExternalCatalog) external.getCatalog();
                Mockito.doReturn(table.switchToBranch("historic")).when(catalog)
                        .getPaimonTable(Mockito.any(), Mockito.eq("historic"), Mockito.isNull());
            }
            tableRef.set(external);
            PhysicalPlan plan = (PhysicalPlan) planMixedQuery(sql, newOlapTable(), external,
                    enablePreload, false, true, ExplainLevel.NONE);
            Assertions.assertEquals(1000.0, findPaimonScan(plan).getStats().getRowCount(), 0.01);
            Assertions.assertEquals(1000L, cache.getCachedRowCountIfPresent(100L, 200L, 300L));
            try (StatementContext stmt = MemoTestUtils.createStatementContext(sql)) {
                LogicalFileScan scan = new LogicalFileScan(new RelationId(0), external,
                        Arrays.asList("catalog", "db"), Optional.empty(), Optional.empty(), Optional.empty());
                Assertions.assertFalse(StatsCalculator.disableJoinReorderIfStatsInvalid(Collections.singletonList(scan),
                        CascadesContext.initContext(stmt, scan, PhysicalProperties.ANY)).isPresent());
            }
            Mockito.verify(external).fetchRowCount();
        } finally {
            pool.shutdownNow();
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    private void writePartition(FileStoreTable table, int count) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite writer = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < count; i++) {
                writer.write(GenericRow.of(i, count));
            }
            commit.commit(writer.prepareCommit());
        }
    }

    @Test
    public void testTopLevelLimitZeroSkipsOnlyRowCountPreload() throws Exception {
        FileStoreTable table = createCompactedPrimaryKeyTable(new CountingFileIO(), "limit_zero",
                ImmutableMap.of("merge-engine", "first-row", "file.format", "avro"), 10);
        Snapshot latest = table.latestSnapshot().orElseThrow(AssertionError::new);
        PaimonMvccSnapshot pinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY, new PaimonSnapshot(latest.id(), 0L, table, latest)));
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            AtomicReference<TableIf> tableRef = new AtomicReference<>();
            ExternalRowCountCache cache = newRowCountCache(pool, tableRef);
            PaimonExternalTable external = createSpyPaimonTable(table, pinned, cache);
            tableRef.set(external);
            OlapTable olapTable = newOlapTable();
            Plan empty = planMixedQuery(MIXED_QUERY + " limit 0", olapTable, external,
                    true, false, true, ExplainLevel.NONE);
            Assertions.assertTrue(empty.collectToList(PhysicalFileScan.class::isInstance).isEmpty());
            Mockito.verify(external, Mockito.atLeastOnce()).loadSnapshot(Optional.empty(), Optional.empty());
            Mockito.verify(external, Mockito.atLeastOnce()).getBaseSchema();
            Mockito.verify(external, Mockito.never()).fetchRowCount();
            Assertions.assertFalse(cache.getCompletedCachedRowCount(100L, 200L, 300L).isPresent());

            PhysicalPlan nonEmpty = (PhysicalPlan) planMixedQuery(MIXED_QUERY + " limit 1", olapTable, external,
                    true, false, true, ExplainLevel.NONE);
            Assertions.assertEquals(10.0, findPaimonScan(nonEmpty).getStats().getRowCount(), 0.01);
            Mockito.verify(external).fetchRowCount();
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void testGlobalLoadAfterPresetSnapshotMissIsInherited() throws Exception {
        FileStoreTable table = createTableWithSnapshot(new CountingFileIO(), "preset_miss", 1L, 321L);
        // The legacy snapshot lacks an embedded count, so the preloader must use the global loader.
        PaimonMvccSnapshot preset = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY, new PaimonSnapshot(1L, 0L, table)));
        ExecutorService pool = Executors.newSingleThreadExecutor();
        ConnectContext previous = ConnectContext.get();
        try (StatementContext parent = MemoTestUtils.createStatementContext(MIXED_QUERY);
                StatementContext child = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
            AtomicReference<TableIf> tableRef = new AtomicReference<>();
            PaimonExternalTable external = createSpyPaimonTable(table, preset, newRowCountCache(pool, tableRef));
            tableRef.set(external);
            parent.setSnapshot(new MvccTableInfo(external), preset);
            external.preloadRowCount(parent, true, true, true);
            Mockito.verify(external).fetchRowCount();
            child.inheritPreloadedRowCounts(parent);
            Assertions.assertEquals(321L, child.getPreloadedRowCount(external).orElse(-1L));
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
            pool.shutdownNow();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "deletion-vectors.enabled, true, false",
            "deletion-vectors.enabled, true, true",
            "merge-engine, first-row, false",
            "merge-engine, first-row, true"
    })
    public void testLevel0SkippingPrimaryKeyTablesPreserveRowCountAndJoinReorder(
            String optionKey, String optionValue, boolean enablePreload) throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable pkTable = createCompactedPrimaryKeyTable(io,
                "pk_" + optionKey + "_" + enablePreload,
                ImmutableMap.of(optionKey, optionValue, "file.format", "avro"),
                1000);
        Snapshot latest = pkTable.latestSnapshot().orElseThrow(AssertionError::new);
        PaimonMvccSnapshot pinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY,
                new PaimonSnapshot(latest.id(), 0L,
                        pkTable.copy(Collections.singletonMap("scan.snapshot-id", String.valueOf(latest.id()))),
                        latest)));

        ExecutorService loaderPool = Executors.newFixedThreadPool(2);
        ExecutorService plannerPool = Executors.newSingleThreadExecutor();
        AtomicReference<TableIf> tableRef = new AtomicReference<>();
        ExternalRowCountCache rowCountCache = newRowCountCache(loaderPool, tableRef);
        AtomicInteger fetchCalls = new AtomicInteger(0);
        CountDownLatch loadStarted = new CountDownLatch(1);
        CountDownLatch releaseLoad = new CountDownLatch(1);

        OlapTable olapTable = newOlapTable();
        PaimonExternalTable external = createSpyPaimonTable(pkTable, pinned, rowCountCache);
        tableRef.set(external);
        Mockito.doAnswer(inv -> {
            fetchCalls.incrementAndGet();
            loadStarted.countDown();
            if (!releaseLoad.await(15, TimeUnit.SECONDS)) {
                throw new RuntimeException("Timed out waiting to release delayed fetchRowCount");
            }
            return inv.callRealMethod();
        }).when(external).fetchRowCount();

        try {
            if (enablePreload) {
                Future<Plan> planFuture = plannerPool.submit(() -> planMixedQuery(MIXED_QUERY,
                        olapTable, external, true, false, true, ExplainLevel.NONE));
                Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS));
                // Split fallback load runs before OLAP read lock is acquired.
                Assertions.assertTrue(olapTable.tryWriteLock(5, TimeUnit.SECONDS),
                        "OLAP write lock must succeed while split fallback row count loads before lock");
                olapTable.writeUnlock();
                releaseLoad.countDown();
                PhysicalPlan plan = (PhysicalPlan) planFuture.get(15, TimeUnit.SECONDS);
                Assertions.assertEquals(1000.0, findPaimonScan(plan).getStats().getRowCount(), 0.01);
            } else {
                releaseLoad.countDown();
                PhysicalPlan plan = (PhysicalPlan) planMixedQuery(MIXED_QUERY,
                        olapTable, external, false, false, true, ExplainLevel.NONE);
                Assertions.assertEquals(1000.0, findPaimonScan(plan).getStats().getRowCount(), 0.01);
            }
            Assertions.assertEquals(1, fetchCalls.get());
            Assertions.assertEquals(1000L, rowCountCache.getCachedRowCountIfPresent(100L, 200L, 300L));
        } finally {
            releaseLoad.countDown();
            plannerPool.shutdownNow();
            loaderPool.shutdownNow();
        }
    }

    @Test
    public void testDisableJoinReorderUsesPreloadedRowCountForValidAndUnknownCases() throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable table = createTableWithSnapshot(io, "join_reorder_check", 1L, 2000L);
        Snapshot latest = table.latestSnapshot().orElseThrow(AssertionError::new);
        PaimonMvccSnapshot pinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY,
                new PaimonSnapshot(1L, 0L, table.copy(Collections.singletonMap("scan.snapshot-id", "1")), latest)));

        ExecutorService loaderPool = Executors.newFixedThreadPool(2);
        AtomicReference<TableIf> tableRef = new AtomicReference<>();
        ExternalRowCountCache rowCountCache = newRowCountCache(loaderPool, tableRef);
        OlapTable olapTable = newOlapTable();
        PaimonExternalTable external = createSpyPaimonTable(table, pinned, rowCountCache);
        tableRef.set(external);

        ConnectContext previous = ConnectContext.get();
        try {
            // Case 1: valid preloaded row count -> join reorder stays enabled.
            try (StatementContext validStmt = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                SessionVariable sv = validStmt.getConnectContext().getSessionVariable();
                sv.setEnablePreloadExternalMetadata(true);
                sv.fetchHiveRowCountSync = true;
                validStmt.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), olapTable);
                validStmt.registerExternalTableForPreload(external, Optional.empty(), Optional.empty());
                new PreloadExternalMetadata().executePreload(validStmt);
                Assertions.assertEquals(2000L, validStmt.getPreloadedRowCount(external).orElse(-1L));

                LogicalFileScan scan = new LogicalFileScan(new RelationId(0), external,
                        Arrays.asList("catalog", "db"), Optional.empty(), Optional.empty(), Optional.empty());
                CascadesContext cascadesContext = CascadesContext.initContext(
                        validStmt, scan, PhysicalProperties.ANY);
                Optional<String> reason = StatsCalculator.disableJoinReorderIfStatsInvalid(
                        Collections.singletonList(scan), cascadesContext);
                Assertions.assertFalse(reason.isPresent());
                Assertions.assertFalse(sv.isDisableJoinReorder());
            }

            // Case 2: failed/unknown preloaded row count -> join reorder is disabled without retrying inside lock.
            ExternalRowCountCache emptyCache = newRowCountCache(loaderPool, tableRef);
            PaimonMvccSnapshot withoutSnapshotObj = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                    PaimonPartitionInfo.EMPTY,
                    new PaimonSnapshot(1L, 0L, table.copy(Collections.singletonMap("scan.snapshot-id", "1")))));
            PaimonExternalTable failingExternal = createSpyPaimonTable(table, withoutSnapshotObj, emptyCache);
            tableRef.set(failingExternal);
            AtomicInteger fetchCalls = new AtomicInteger(0);
            Mockito.doAnswer(inv -> {
                fetchCalls.incrementAndGet();
                throw new RuntimeException("simulated failure");
            }).when(failingExternal).fetchRowCount();

            try (StatementContext failedStmt = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                SessionVariable sv = failedStmt.getConnectContext().getSessionVariable();
                sv.setEnablePreloadExternalMetadata(true);
                sv.fetchHiveRowCountSync = true;
                failedStmt.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), olapTable);
                failedStmt.registerExternalTableForPreload(failingExternal, Optional.empty(), Optional.empty());
                new PreloadExternalMetadata().executePreload(failedStmt);
                Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT,
                        failedStmt.getPreloadedRowCount(failingExternal).orElse(0L));

                LogicalFileScan scan = new LogicalFileScan(new RelationId(1), failingExternal,
                        Arrays.asList("catalog", "db"), Optional.empty(), Optional.empty(), Optional.empty());
                CascadesContext cascadesContext = CascadesContext.initContext(
                        failedStmt, scan, PhysicalProperties.ANY);
                Optional<String> reason = StatsCalculator.disableJoinReorderIfStatsInvalid(
                        Collections.singletonList(scan), cascadesContext);
                Assertions.assertEquals(Optional.of("table[t] row count is invalid"), reason);
                Assertions.assertTrue(sv.isDisableJoinReorder());
                Assertions.assertEquals(1, fetchCalls.get(),
                        "disableJoinReorderIfStatsInvalid must reuse pinned -1 without retrying fetchRowCount");
            }
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
            loaderPool.shutdownNow();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "true, false, true",
            "true, false, false",
            "false, true, true",
            "false, true, false"
    })
    public void testNestedCteOppositeSetVarHintsRespectAnalyzerOrder(
            boolean outerSync, boolean innerSync, boolean initialSessionSync) throws Exception {
        String sql = "SELECT /*+ SET_VAR(fetch_hive_row_count_sync=" + outerSync + ") */ p.id "
                + "FROM ("
                + "    WITH x AS ("
                + "        SELECT /*+ SET_VAR(fetch_hive_row_count_sync=" + innerSync + ") */ p.id "
                + "        FROM catalog.db.t p"
                + "    )"
                + "    SELECT * FROM x"
                + ") p "
                + "LEFT JOIN internal.db.keys_tbl k ON k.id = p.id";
        // AnalyzeCTE processes CTE x first, then EliminateLogicalSelectHint applies outer hint.
        assertHintOrderBehavior(sql, outerSync, initialSessionSync,
                "cte_" + outerSync + "_" + innerSync + "_" + initialSessionSync);
    }

    @ParameterizedTest
    @CsvSource({
            "true, false, true",
            "true, false, false",
            "false, true, true",
            "false, true, false"
    })
    public void testScalarSubqueryAndDerivedTableOppositeSetVarHintsRespectAnalyzerOrder(
            boolean scalarSync, boolean derivedSync, boolean initialSessionSync) throws Exception {
        String sql = "SELECT (SELECT /*+ SET_VAR(fetch_hive_row_count_sync=" + scalarSync + ") */ 1) AS c, p.id "
                + "FROM ("
                + "    SELECT /*+ SET_VAR(fetch_hive_row_count_sync=" + derivedSync + ") */ id "
                + "    FROM catalog.db.t"
                + ") p "
                + "LEFT JOIN internal.db.keys_tbl k ON k.id = p.id";
        // EliminateLogicalSelectHint processes derived table first; BindExpression processes scalar subquery later.
        assertHintOrderBehavior(sql, scalarSync, initialSessionSync,
                "scalar_" + scalarSync + "_" + derivedSync + "_" + initialSessionSync);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHighOrderFunctionOppositeSetVarHintsRespectAnalyzerOrder(boolean lambdaSync) throws Exception {
        String sql = "SELECT array_map("
                + "x -> x + (SELECT /*+ SET_VAR(fetch_hive_row_count_sync=" + lambdaSync + ") */ 1), "
                + "(SELECT /*+ SET_VAR(fetch_hive_row_count_sync=" + !lambdaSync + ") */ [1])) AS xs, p.id "
                + "FROM catalog.db.t p LEFT JOIN internal.db.keys_tbl k ON k.id = p.id";
        // The array is bound first. Make the session default disagree with the final Lambda hint.
        assertHintOrderBehavior(sql, lambdaSync, !lambdaSync, "array_map_" + lambdaSync);
    }

    @ParameterizedTest
    @ValueSource(strings = {"array_map", "array_concat"})
    public void testArrayArgumentsKeepLeftToRightHintOrder(String function) throws Exception {
        String lambda = function.equals("array_map") ? "(x, y) -> x + y, " : "";
        String sql = "SELECT " + function + "(" + lambda
                + "(SELECT /*+ SET_VAR(fetch_hive_row_count_sync=true) */ [1]), "
                + "(SELECT /*+ SET_VAR(fetch_hive_row_count_sync=false) */ [2])) AS xs, p.id "
                + "FROM catalog.db.t p LEFT JOIN internal.db.keys_tbl k ON k.id = p.id";
        assertHintOrderBehavior(sql, false, true, function + "_two_arrays");
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    public void testGroupKeySyncHint(boolean rollup, boolean sync) throws Exception {
        String output = rollup ? ", (SELECT /*+ SET_VAR(fetch_hive_row_count_sync=" + !sync + ") */ 1)" : "";
        String key = "p.id + (SELECT /*+ SET_VAR(fetch_hive_row_count_sync=" + sync + ") */ 1)";
        String sql = "SELECT count(*)" + output
                + " FROM catalog.db.t p LEFT JOIN internal.db.keys_tbl k ON k.id = p.id GROUP BY "
                + (rollup ? "ROLLUP(" + key + ")" : key);
        assertHintOrderBehavior(sql, sync, !sync, "group_key_" + rollup + "_" + sync);
    }

    private void assertHintOrderBehavior(
            String sql, boolean expectedSync, boolean initialSessionSync, String dirName) throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable pkTable = createCompactedPrimaryKeyTable(io, dirName,
                ImmutableMap.of("merge-engine", "first-row", "file.format", "avro"), 1000);
        Snapshot latest = pkTable.latestSnapshot().orElseThrow(AssertionError::new);
        PaimonMvccSnapshot pinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY,
                new PaimonSnapshot(latest.id(), 0L,
                        pkTable.copy(Collections.singletonMap("scan.snapshot-id", String.valueOf(latest.id()))),
                        latest)));

        ExecutorService loaderPool = Executors.newFixedThreadPool(2);
        ExecutorService plannerPool = Executors.newSingleThreadExecutor();
        AtomicReference<TableIf> tableRef = new AtomicReference<>();
        ExternalRowCountCache rowCountCache = newRowCountCache(loaderPool, tableRef);
        AtomicInteger fetchCalls = new AtomicInteger(0);
        CountDownLatch loadStarted = new CountDownLatch(1);
        CountDownLatch releaseLoad = new CountDownLatch(1);

        OlapTable olapTable = newOlapTable();
        PaimonExternalTable external = createSpyPaimonTable(pkTable, pinned, rowCountCache);
        tableRef.set(external);
        Mockito.doAnswer(inv -> {
            fetchCalls.incrementAndGet();
            loadStarted.countDown();
            if (!releaseLoad.await(15, TimeUnit.SECONDS)) {
                throw new RuntimeException("Timed out waiting to release delayed fetchRowCount");
            }
            return inv.callRealMethod();
        }).when(external).fetchRowCount();

        try {
            Future<Plan> planFuture = plannerPool.submit(() -> planMixedQuery(sql,
                    olapTable, external, true, false, initialSessionSync, ExplainLevel.NONE));
            Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS),
                    "Row count load should start before acquiring OLAP table read lock");
            ArgumentCaptor<StatementContext> statement = ArgumentCaptor.forClass(StatementContext.class);
            Mockito.verify(external).preloadRowCount(statement.capture(), Mockito.eq(expectedSync),
                    Mockito.anyBoolean(), Mockito.anyBoolean());
            Assertions.assertTrue(olapTable.tryWriteLock(5, TimeUnit.SECONDS),
                    "OLAP write lock must succeed while waiting for or skipping row count load");
            olapTable.writeUnlock();

            if (expectedSync) {
                // Synchronous effective hint waits before lock, then optimizes with 1,000 rows.
                releaseLoad.countDown();
                PhysicalPlan plan = (PhysicalPlan) planFuture.get(15, TimeUnit.SECONDS);
                Assertions.assertEquals(1000.0, findPaimonScan(plan).getStats().getRowCount(), 0.01);
                Assertions.assertEquals(1, fetchCalls.get());
            } else {
                // Asynchronous effective hint must finish planning WITHOUT waiting for releaseLoad.
                PhysicalPlan plan = (PhysicalPlan) planFuture.get(10, TimeUnit.SECONDS);
                Assertions.assertEquals(1.0, findPaimonScan(plan).getStats().getRowCount(), 0.01);
                Assertions.assertEquals(1, fetchCalls.get());
                releaseLoad.countDown();
            }
            Assertions.assertEquals(expectedSync,
                    statement.getValue().getConnectContext().getSessionVariable().fetchHiveRowCountSync,
                    "Row count preload and expression analysis must agree on the effective hint");
        } finally {
            releaseLoad.countDown();
            plannerPool.shutdownNow();
            loaderPool.shutdownNow();
        }
    }

    @Test
    public void testAsyncPreloadedTableNeverBlocksInsideLockEvenIfSessionBecomesSync() throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable pkTable = createCompactedPrimaryKeyTable(io, "async_guard",
                ImmutableMap.of("merge-engine", "first-row", "file.format", "avro"), 1000);
        Snapshot latest = pkTable.latestSnapshot().orElseThrow(AssertionError::new);
        PaimonMvccSnapshot pinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY,
                new PaimonSnapshot(latest.id(), 0L,
                        pkTable.copy(Collections.singletonMap("scan.snapshot-id", String.valueOf(latest.id()))),
                        latest)));

        ExecutorService loaderPool = Executors.newFixedThreadPool(2);
        AtomicReference<TableIf> tableRef = new AtomicReference<>();
        ExternalRowCountCache rowCountCache = newRowCountCache(loaderPool, tableRef);
        CountDownLatch loadStarted = new CountDownLatch(1);
        CountDownLatch releaseLoad = new CountDownLatch(1);
        AtomicInteger fetchCalls = new AtomicInteger(0);

        PaimonExternalTable external = createSpyPaimonTable(pkTable, pinned, rowCountCache);
        tableRef.set(external);
        Mockito.doAnswer(inv -> {
            fetchCalls.incrementAndGet();
            loadStarted.countDown();
            if (!releaseLoad.await(15, TimeUnit.SECONDS)) {
                throw new RuntimeException("Timed out");
            }
            return inv.callRealMethod();
        }).when(external).fetchRowCount();

        ConnectContext previous = ConnectContext.get();
        try (StatementContext stmt = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
            SessionVariable sv = stmt.getConnectContext().getSessionVariable();
            sv.setEnablePreloadExternalMetadata(true);
            sv.fetchHiveRowCountSync = false;
            external.preloadRowCount(stmt, false, false, false);
            Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS));
            Assertions.assertTrue(stmt.isAsyncPreloadedRowCount(external));

            // Simulate outer analysis flipping fetchHiveRowCountSync back to true after preload.
            sv.fetchHiveRowCountSync = true;
            assertPendingRowCount(stmt, external);

            // Once background load completes, non-blocking reads pick up the completed value with 1 total load.
            releaseLoad.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (rowCountCache.getCachedRowCountIfPresent(100L, 200L, 300L) == TableIf.UNKNOWN_ROW_COUNT
                    && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            Assertions.assertEquals(1000L, external.getRowCount());
            Assertions.assertEquals(1, fetchCalls.get());
        } finally {
            releaseLoad.countDown();
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
            loaderPool.shutdownNow();
        }
    }

    @Test
    public void testCatalogRefreshDuringAsyncRowCountPreload() throws Exception {
        PaimonExternalCatalog catalog = Mockito.spy(new PaimonExternalCatalog(100L, "catalog", null,
                ImmutableMap.of("type", "paimon", "paimon.catalog.type", "filesystem",
                        "warehouse", tempDir.toUri().toString()), ""));
        Mockito.doNothing().when(catalog).initLocalObjectsImpl();
        Mockito.doReturn(Collections.singletonList("db")).when(catalog).listDatabaseNames();
        Mockito.doReturn(Mockito.mock(FileStoreTable.class)).when(catalog)
                .getPaimonTable(Mockito.any(NameMapping.class));
        catalog.setInitializedForTest(true);
        PaimonExternalDatabase db = (PaimonExternalDatabase) catalog.getDbOrAnalysisException("db");
        PaimonExternalTable external = Mockito.spy(new PaimonExternalTable(300L, "t", "t", catalog, db));
        Mockito.doReturn(LogicalFileScan.SelectedPartitions.NOT_PRUNED)
                .when(external).initSelectedPartitions(Mockito.any());
        ExecutorService pool = Executors.newFixedThreadPool(2);
        ExternalRowCountCache cache = newRowCountCache(pool, new AtomicReference<>(external));
        Mockito.doReturn(cache).when(external).getRowCountCache();
        CountDownLatch loadStarted = new CountDownLatch(1);
        CountDownLatch releaseLoad = new CountDownLatch(1);
        Mockito.doAnswer(inv -> {
            loadStarted.countDown();
            Assertions.assertTrue(releaseLoad.await(15, TimeUnit.SECONDS));
            return 1000L;
        }).when(external).fetchRowCount();

        ConnectContext previous = ConnectContext.get();
        try (StatementContext stmt = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
            SessionVariable sv = stmt.getConnectContext().getSessionVariable();
            sv.setEnablePreloadExternalMetadata(true);
            sv.fetchHiveRowCountSync = false;
            external.preloadRowCount(stmt, false, false, false);
            Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS));
            Assertions.assertTrue(stmt.isAsyncPreloadedRowCount(external));
            Assertions.assertTrue(catalog.getDbForReplay("db").isPresent());

            stmt.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), newOlapTable());
            stmt.getTables().put(Arrays.asList("catalog", "db", "t"), external);
            stmt.lock();
            Assertions.assertTrue(stmt.hasAcquiredPlanLocks());
            pool.submit(() -> catalog.onRefreshCache(false)).get(10, TimeUnit.SECONDS);
            // getDbForReplay(String) observes the database cache without populating it.
            Assertions.assertFalse(catalog.getDbForReplay("db").isPresent());
            assertPendingRowCount(stmt, external);
            Assertions.assertFalse(catalog.getDbForReplay("db").isPresent(),
                    "Reading an in-flight row count must not reload the database under the OLAP read lock");

            releaseLoad.countDown();
            Assertions.assertEquals(1000L,
                    cache.getCachedRowCount(catalog.getId(), db.getId(), external.getId(), true));
            Assertions.assertEquals(1000L, external.getRowCount());
            Assertions.assertFalse(catalog.getDbForReplay("db").isPresent());
            Mockito.verify(external, Mockito.times(1)).fetchRowCount();
        } finally {
            releaseLoad.countDown();
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
            pool.shutdownNow();
        }
    }

    @Test
    public void testInitFailureBeforeLockAndRecoveryInsideLockPreservesPinnedUnknown() throws Exception {
        PaimonExternalCatalog catalog = Mockito.spy(new PaimonExternalCatalog(100L, "catalog", null,
                ImmutableMap.of("type", "paimon", "paimon.catalog.type", "filesystem",
                        "warehouse", tempDir.toUri().toString()), ""));
        Mockito.doNothing().when(catalog).initLocalObjectsImpl();
        Mockito.doReturn(Collections.singletonList("db")).when(catalog).listDatabaseNames();
        Mockito.doReturn(Mockito.mock(FileStoreTable.class)).when(catalog)
                .getPaimonTable(Mockito.any(NameMapping.class));
        catalog.setInitializedForTest(true);
        PaimonExternalDatabase db = (PaimonExternalDatabase) catalog.getDbOrAnalysisException("db");

        // Do not stub makeSureInitialized(): table starts uninitialized with dbId == 0 while db.getId() != 0.
        PaimonExternalTable external = Mockito.spy(new PaimonExternalTable(300L, "t", "t", catalog, db));
        Mockito.doReturn(LogicalFileScan.SelectedPartitions.NOT_PRUNED)
                .when(external).initSelectedPartitions(Mockito.any());
        Assertions.assertEquals(0L, external.getDbId());
        Assertions.assertNotEquals(0L, db.getId());

        ExecutorService pool = Executors.newSingleThreadExecutor();
        ExternalRowCountCache cache = newRowCountCache(pool, new AtomicReference<>(external));
        Mockito.doReturn(cache).when(external).getRowCountCache();

        AtomicBoolean failInit = new AtomicBoolean(true);
        Mockito.doAnswer(inv -> {
            if (failInit.get()) {
                throw new AnalysisException("transient metadata failure before lock");
            }
            return inv.callRealMethod();
        }).when(catalog).getDbOrAnalysisException("db");

        ConnectContext previous = ConnectContext.get();
        try (StatementContext stmt = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
            SessionVariable sv = stmt.getConnectContext().getSessionVariable();
            sv.setEnablePreloadExternalMetadata(true);
            sv.fetchHiveRowCountSync = true;

            external.preloadRowCount(stmt, true, false, false);
            Assertions.assertEquals(0L, external.getDbId());
            Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, stmt.getPreloadedRowCount(external).orElse(0L));

            stmt.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), newOlapTable());
            stmt.getTables().put(Arrays.asList("catalog", "db", "t"), external);
            stmt.lock();
            Assertions.assertTrue(stmt.hasAcquiredPlanLocks());

            // Simulate transient failure recovering while holding OLAP locks (e.g. during BindRelation).
            failInit.set(false);
            external.makeSureInitialized();
            Assertions.assertEquals(db.getId(), external.getDbId());

            // Key lookup must remain stable across dbId 0 -> db.getId() and never trigger in-lock fetchRowCount.
            Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, stmt.getPreloadedRowCount(external).orElse(0L));
            assertPendingRowCount(stmt, external);
            Mockito.verify(external, Mockito.never()).fetchRowCount();
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
            pool.shutdownNow();
        }
    }

    @Test
    public void testEmptyTableSnapshotReuseDoesNotPoisonGlobalCacheAfterInsert() throws Exception {
        CountingFileIO io = new CountingFileIO();
        Path path = new Path(tempDir.resolve("empty_then_insert").toUri());
        new SchemaManager(io, path).createTable(Schema.newBuilder().column("id", DataTypes.INT()).build());
        FileStoreTable table = FileStoreTableFactory.create(io, path);

        PaimonMvccSnapshot emptyPinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY,
                new PaimonSnapshot(PaimonSnapshot.INVALID_SNAPSHOT_ID, 0L, table, null)));

        ExecutorService loaderPool = Executors.newSingleThreadExecutor();
        AtomicReference<TableIf> tableRef = new AtomicReference<>();
        ExternalRowCountCache rowCountCache = newRowCountCache(loaderPool, tableRef);
        AtomicInteger fetchCalls = new AtomicInteger(0);

        OlapTable olapTable = newOlapTable();
        PaimonExternalTable external = createSpyPaimonTable(table, emptyPinned, rowCountCache);
        tableRef.set(external);
        Mockito.doAnswer(inv -> {
            fetchCalls.incrementAndGet();
            return inv.callRealMethod();
        }).when(external).fetchRowCount();

        try {
            PhysicalPlan emptyPlan = (PhysicalPlan) planMixedQuery(MIXED_QUERY, olapTable, external,
                    true, false, true, ExplainLevel.NONE);
            Assertions.assertEquals(0, fetchCalls.get());
            Assertions.assertEquals(1.0, findPaimonScan(emptyPlan).getStats().getRowCount(), 0.01);
            Assertions.assertFalse(rowCountCache.getCompletedCachedRowCount(100L, 200L, 300L).isPresent(),
                    "Empty-table -1 must stay statement-local and not poison the global row count cache");

            // Write 777 rows and verify the next query immediately reuses the positive snapshot count.
            writeSnapshot(table, 1L, 777L, 1000L);
            Snapshot latest = table.latestSnapshot().orElseThrow(AssertionError::new);
            PaimonMvccSnapshot populatedPinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                    PaimonPartitionInfo.EMPTY,
                    new PaimonSnapshot(1L, 0L, table.copy(Collections.singletonMap("scan.snapshot-id", "1")), latest)));
            Mockito.doReturn(populatedPinned).when(external).loadSnapshot(Optional.empty(), Optional.empty());

            PhysicalPlan populatedPlan = (PhysicalPlan) planMixedQuery(MIXED_QUERY, olapTable, external,
                    true, false, true, ExplainLevel.NONE);
            Assertions.assertEquals(0, fetchCalls.get());
            Assertions.assertEquals(777.0, findPaimonScan(populatedPlan).getStats().getRowCount(), 0.01);
            Assertions.assertFalse(rowCountCache.getCompletedCachedRowCount(100L, 200L, 300L).isPresent());
        } finally {
            loaderPool.shutdownNow();
        }
    }

    @ParameterizedTest(name = "first preload synchronous = {0}")
    @ValueSource(booleans = {false, true})
    public void testColdMtmvCacheRetriesIncompleteRowCount(boolean sync) throws Exception {
        FileStoreTable table = createCompactedPrimaryKeyTable(new CountingFileIO(), "mtmv_retry",
                ImmutableMap.of("merge-engine", "first-row", "file.format", "avro"), 900);
        Snapshot latest = table.latestSnapshot().orElseThrow(AssertionError::new);
        PaimonMvccSnapshot pinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY,
                new PaimonSnapshot(latest.id(), 0L,
                        table.copy(Collections.singletonMap("scan.snapshot-id", String.valueOf(latest.id()))),
                        latest)));
        ExecutorService loaderPool = Executors.newSingleThreadExecutor();
        AtomicReference<TableIf> tableRef = new AtomicReference<>();
        ExternalRowCountCache rowCountCache = newRowCountCache(loaderPool, tableRef);
        PaimonExternalTable external = createSpyPaimonTable(table, pinned, rowCountCache);
        Mockito.when(external.supportInternalPartitionPruned()).thenReturn(true);
        tableRef.set(external);
        AtomicInteger fetchCalls = new AtomicInteger();
        CountDownLatch loadStarted = new CountDownLatch(1);
        CountDownLatch releaseLoad = new CountDownLatch(1);
        Mockito.doAnswer(inv -> {
            if (fetchCalls.incrementAndGet() == 1) {
                if (sync) {
                    throw new RuntimeException("First synchronous load failed");
                }
                loadStarted.countDown();
                if (!releaseLoad.await(15, TimeUnit.SECONDS)) {
                    throw new RuntimeException("Timed out waiting for releaseLoad");
                }
            }
            return inv.callRealMethod();
        }).when(external).fetchRowCount();

        OlapTable olapTable = newOlapTable();
        MTMV mv = newMixedQueryMv(MIXED_QUERY);
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class)) {
            mockMixedQueryTables(relations, olapTable, external);
            MTMVCache temporary;
            try (StatementContext first = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                preloadAndLock(first, olapTable, sync, external);
                if (sync) {
                    Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT,
                            first.getPreloadedRowCount(external).getAsLong());
                } else {
                    Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS));
                    Assertions.assertTrue(first.isAsyncPreloadedRowCount(external));
                }
                temporary = mv.getOrGenerateCache(first.getConnectContext());
                Assertions.assertEquals(1.0, temporary.getStatistics().getRowCount(), 0.01);
                Assertions.assertSame(temporary, mv.getOrGenerateCache(first.getConnectContext()));
                Assertions.assertEquals(1, fetchCalls.get());
                first.releasePlannerResources();
                Assertions.assertNull(first.getStatementOnlyMvCache(mv));
            }
            releaseLoad.countDown();

            MTMVCache recovered;
            try (StatementContext second = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                preloadAndLock(second, olapTable, true, external);
                Assertions.assertEquals(900L, second.getPreloadedRowCount(external).getAsLong());
                recovered = mv.getOrGenerateCache(second.getConnectContext());
                Assertions.assertEquals(900.0, recovered.getStatistics().getRowCount(), 0.01);
                Assertions.assertNotSame(temporary, recovered);
            }
            try (StatementContext third = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                preloadAndLock(third, olapTable, true, external);
                Assertions.assertSame(recovered, mv.getOrGenerateCache(third.getConnectContext()));
            }
            Assertions.assertEquals(sync ? 2 : 1, fetchCalls.get());
        } finally {
            releaseLoad.countDown();
            loaderPool.shutdownNow();
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSnapshotRowCountInMtmvCache(boolean refreshDuringBuild) throws Exception {
        FileStoreTable table = createTableWithSnapshot(new CountingFileIO(), "mtmv_snapshot", 1L, 10L);
        writeSnapshot(table, 2L, 1000L, 2000L);
        PaimonMvccSnapshot first = pinnedSnapshot(table, 1L);
        PaimonMvccSnapshot second = pinnedSnapshot(table, 2L);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        AtomicReference<TableIf> tableRef = new AtomicReference<>();
        ExternalRowCountCache cache = newRowCountCache(pool, tableRef);
        PaimonExternalTable external = createSpyPaimonTable(table, first, cache);
        tableRef.set(external);
        OlapTable olapTable = newOlapTable();
        MTMV mv = newMixedQueryMv(MIXED_QUERY);
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class)) {
            mockMixedQueryTables(relations, olapTable, external);
            MTMVCache original;
            try (StatementContext stmt = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                preloadAndLock(stmt, olapTable, true, external);
                if (refreshDuringBuild) {
                    Mockito.doReturn(second).when(external).loadSnapshot(Optional.empty(), Optional.empty());
                }
                original = mv.getOrGenerateCache(stmt.getConnectContext());
                Assertions.assertEquals(10.0, original.getStatistics().getRowCount(), 0.01);
                Assertions.assertEquals(refreshDuringBuild, original.isStatementOnly());
                Assertions.assertSame(original, mv.getOrGenerateCache(stmt.getConnectContext()));
            }
            Mockito.doReturn(second).when(external).loadSnapshot(Optional.empty(), Optional.empty());
            MTMVCache refreshed;
            try (StatementContext stmt = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                preloadAndLock(stmt, olapTable, true, external);
                Assertions.assertEquals(1000L, stmt.getPreloadedRowCount(external).getAsLong());
                refreshed = mv.getOrGenerateCache(stmt.getConnectContext());
                Assertions.assertEquals(1000.0, refreshed.getStatistics().getRowCount(), 0.01);
                Assertions.assertNotSame(original, refreshed);
            }
            // A direct MV lookup has no outer snapshot. Keep its plan without reusing unverified
            // statistics or reloading the external table under the outer locks.
            try (StatementContext direct = MemoTestUtils.createStatementContext("select * from mv")) {
                direct.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), olapTable);
                direct.lock();
                MTMVCache planOnly = mv.getOrGenerateCache(direct.getConnectContext());
                Assertions.assertTrue(planOnly.isStatementOnly());
                Assertions.assertSame(refreshed.getLogicalPlan(), planOnly.getLogicalPlan());
                Assertions.assertNull(planOnly.getStatistics());
                Assertions.assertSame(planOnly, mv.getOrGenerateCache(direct.getConnectContext()));
                CascadesContext context = CascadesContext.initContext(direct, planOnly.getLogicalPlan(),
                        PhysicalProperties.ANY);
                AsyncMaterializationContext rewrite = new AsyncMaterializationContext(mv, planOnly.getLogicalPlan(),
                        planOnly.getOriginalPlan(), Collections.emptyList(), Collections.emptyList(), context,
                        planOnly.getStructInfo());
                Assertions.assertFalse(rewrite.getPlanStatistics(context).isPresent());
            }
            // Simulate the S2 plan being published while an older query is building its S1 plan.
            mv.setCache(null);
            Mockito.doReturn(first).when(external).loadSnapshot(Optional.empty(), Optional.empty());
            try (StatementContext older = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                preloadAndLock(older, olapTable, true, external);
                Mockito.doAnswer(inv -> {
                    mv.setCache(refreshed);
                    return first;
                }).when(external).loadSnapshot(Optional.empty(), Optional.empty());
                MTMVCache olderPlan = mv.getOrGenerateCache(older.getConnectContext());
                Assertions.assertEquals(10.0, olderPlan.getStatistics().getRowCount(), 0.01);
            }
            Mockito.doReturn(second).when(external).loadSnapshot(Optional.empty(), Optional.empty());
            try (StatementContext stmt = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                preloadAndLock(stmt, olapTable, true, external);
                Assertions.assertSame(refreshed, mv.getOrGenerateCache(stmt.getConnectContext()));
            }
            Assertions.assertFalse(cache.getCompletedCachedRowCount(100L, 200L, 300L).isPresent());
            Mockito.verify(external, Mockito.never()).fetchRowCount();
        } finally {
            pool.shutdownNow();
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testWarmMtmvCacheRequiresAllRowCountsForRebuild(boolean inheritGlobalCount) throws Exception {
        FileStoreTable t = createTableWithSnapshot(new CountingFileIO(), "t", 1L, 10L);
        writeSnapshot(t, 2L, 1000L, 2000L);
        FileStoreTable u = createTableWithSnapshot(new CountingFileIO(), "u", 1L, 100L);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        AtomicReference<TableIf> tRef = new AtomicReference<>();
        AtomicReference<TableIf> uRef = new AtomicReference<>();
        ExternalRowCountCache global = newRowCountCache(pool, uRef);
        PaimonExternalTable first = createSpyPaimonTable(t, pinnedSnapshot(t, 1L), newRowCountCache(pool, tRef));
        PaimonExternalTable other = createSpyPaimonTable(u, pinnedSnapshot(u, 1L), global, 301L, "u");
        tRef.set(first);
        uRef.set(other);
        OlapTable olap = newOlapTable();
        String definition = "select p.id, u.id as uid from catalog.db.t p "
                + "left join internal.db.keys_tbl k on k.id = p.id left join catalog.db.u u on u.id = p.id";
        MTMV mv = newMixedQueryMv(definition);
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class)) {
            mockMixedQueryTables(relations, olap, first);
            relations.when(() -> RelationUtil.getTable(Mockito.eq(Arrays.asList("catalog", "db", "u")),
                    Mockito.any())).thenReturn(other);
            // T uses snapshot S1. U's global count is either inherited or read directly by the child planner.
            Assertions.assertEquals(100L, global.getCachedRowCount(100L, 200L, 301L, true));
            MTMVCache original;
            try (StatementContext stmt = MemoTestUtils.createStatementContext(
                    inheritGlobalCount ? definition : MIXED_QUERY)) {
                if (inheritGlobalCount) {
                    preloadAndLock(stmt, olap, true, first, other);
                } else {
                    preloadAndLock(stmt, olap, true, first);
                }
                Assertions.assertEquals(inheritGlobalCount, stmt.getPreloadedRowCount(other).isPresent());
                original = mv.getOrGenerateCache(stmt.getConnectContext());
                Assertions.assertFalse(original.isStatementOnly());
                Assertions.assertNotNull(original.getStatistics());
            }

            // Evict U. A query referencing only T and K can still consider this MV for rewrite.
            Mockito.doReturn(newRowCountCache(pool, uRef)).when(other).getRowCountCache();
            Mockito.clearInvocations(other);
            try (StatementContext stmt = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                preloadAndLock(stmt, olap, true, first);
                Assertions.assertSame(original, mv.getOrGenerateCache(stmt.getConnectContext()));
            }
            Mockito.doReturn(pinnedSnapshot(t, 2L)).when(first).loadSnapshot(Optional.empty(), Optional.empty());
            try (StatementContext stmt = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                preloadAndLock(stmt, olap, true, first);
                Assertions.assertEquals(1000L, stmt.getPreloadedRowCount(first).getAsLong());
                Assertions.assertFalse(stmt.getPreloadedRowCount(other).isPresent());
                MTMVCache planOnly = mv.getOrGenerateCache(stmt.getConnectContext());
                Mockito.verify(other, Mockito.never()).fetchRowCount();
                Assertions.assertTrue(planOnly.isStatementOnly());
                Assertions.assertSame(original.getLogicalPlan(), planOnly.getLogicalPlan());
                Assertions.assertNull(planOnly.getStatistics());
                Assertions.assertSame(planOnly, mv.getOrGenerateCache(stmt.getConnectContext()));
            }

            // The fallback must not replace the shared S1 plan needed by an older query.
            try (StatementContext older = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                older.putSnapshotRowCount(first, 10L, false, 1L);
                Assertions.assertSame(original, mv.getOrGenerateCache(older.getConnectContext()));
            }

            // With both counts available before locking, rebuild and publish the new plan.
            MTMVCache rebuilt;
            try (StatementContext stmt = MemoTestUtils.createStatementContext(definition)) {
                preloadAndLock(stmt, olap, true, first, other);
                rebuilt = mv.getOrGenerateCache(stmt.getConnectContext());
                Assertions.assertNotSame(original, rebuilt);
                Assertions.assertFalse(rebuilt.isStatementOnly());
                Assertions.assertNotNull(rebuilt.getStatistics());
            }
            try (StatementContext stmt = MemoTestUtils.createStatementContext(definition)) {
                preloadAndLock(stmt, olap, true, first, other);
                Assertions.assertSame(rebuilt, mv.getOrGenerateCache(stmt.getConnectContext()));
            }
            Mockito.verify(other, Mockito.never()).fetchRowCount();
        } finally {
            pool.shutdownNow();
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    private PaimonMvccSnapshot pinnedSnapshot(FileStoreTable table, long id) {
        return new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(PaimonPartitionInfo.EMPTY,
                new PaimonSnapshot(id, 0L, table.copy(ImmutableMap.of("scan.snapshot-id", String.valueOf(id))),
                        table.snapshot(id))));
    }

    @Test
    public void testColdMtmvCacheSharesCompletedUnknownRowCount() throws Exception {
        FileStoreTable table = createTableWithSnapshot(new CountingFileIO(), "mtmv_unknown", 1L, 900L);
        PaimonMvccSnapshot pinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY,
                new PaimonSnapshot(1L, 0L, table.copy(Collections.singletonMap("scan.snapshot-id", "1")))));
        ExecutorService loaderPool = Executors.newSingleThreadExecutor();
        AtomicReference<TableIf> tableRef = new AtomicReference<>();
        PaimonExternalTable external = createSpyPaimonTable(table, pinned, newRowCountCache(loaderPool, tableRef));
        tableRef.set(external);
        // A table with no supported estimate returns -1 normally, unlike a failed load.
        Mockito.doReturn(TableIf.UNKNOWN_ROW_COUNT).when(external).fetchRowCount();
        PaimonExternalTable unused = Mockito.mock(PaimonExternalTable.class);
        Mockito.doReturn(external.getCatalog()).when(unused).getCatalog();
        Mockito.when(unused.getId()).thenReturn(301L);
        OlapTable olapTable = newOlapTable();
        MTMV mv = newMixedQueryMv(MIXED_QUERY);
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class)) {
            mockMixedQueryTables(relations, olapTable, external);
            MTMVCache completed;
            try (StatementContext first = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                // An unrelated pending load in the outer query must not prevent sharing this MV.
                first.markAsyncPreloadedRowCount(unused);
                preloadAndLock(first, olapTable, true, external);
                Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, first.getPreloadedRowCount(external).getAsLong());
                completed = mv.getOrGenerateCache(first.getConnectContext());
                Assertions.assertEquals(1.0, completed.getStatistics().getRowCount(), 0.01);
            }
            try (StatementContext second = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                preloadAndLock(second, olapTable, true, external);
                Assertions.assertSame(completed, mv.getOrGenerateCache(second.getConnectContext()));
            }
            Mockito.verify(external).fetchRowCount();
        } finally {
            loaderPool.shutdownNow();
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    private MTMV newMixedQueryMv(String querySql) {
        MTMV mv = new MTMV();
        Deencapsulation.setField(mv, "mvProperties", Collections.emptyMap());
        Deencapsulation.setField(mv, "querySql", querySql);
        return mv;
    }

    private void preloadAndLock(StatementContext stmt, OlapTable olapTable, boolean sync,
            PaimonExternalTable... externalTables) throws Exception {
        SessionVariable session = stmt.getConnectContext().getSessionVariable();
        session.setEnablePreloadExternalMetadata(true);
        session.setEnablePaimonSnapshotPreload(false);
        session.fetchHiveRowCountSync = sync;
        stmt.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), olapTable);
        for (PaimonExternalTable table : externalTables) {
            stmt.getTables().put(Arrays.asList("catalog", "db", table.getName()), table);
            stmt.registerExternalTableForPreload(table, Optional.empty(), Optional.empty());
        }
        new PreloadExternalMetadata().executePreload(stmt);
        stmt.lock();
        Assertions.assertTrue(stmt.hasAcquiredPlanLocks());
    }

    private void mockMixedQueryTables(MockedStatic<RelationUtil> relations, OlapTable olapTable,
            PaimonExternalTable external) {
        relations.when(() -> RelationUtil.getQualifierName(Mockito.any(), Mockito.anyList()))
                .thenCallRealMethod();
        relations.when(() -> RelationUtil.getTable(Mockito.eq(Arrays.asList("internal", "db", "keys_tbl")),
                Mockito.any())).thenReturn(olapTable);
        relations.when(() -> RelationUtil.getTable(Mockito.eq(Arrays.asList("catalog", "db", "t")),
                Mockito.any())).thenReturn(external);
    }

    @Test
    public void testColdMtmvCacheInheritsOuterPreloadedRowCountsWithoutPresetLeak() throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable table = createTableWithSnapshot(io, "mtmv_cold", 1L, 900L);
        PaimonMvccSnapshot pinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY,
                new PaimonSnapshot(1L, 0L, table.copy(Collections.singletonMap("scan.snapshot-id", "1")))));

        ExecutorService loaderPool = Executors.newFixedThreadPool(2);
        AtomicReference<TableIf> tableRef = new AtomicReference<>();
        ExternalRowCountCache rowCountCache = newRowCountCache(loaderPool, tableRef);
        CountDownLatch loadStarted = new CountDownLatch(1);
        CountDownLatch releaseLoad = new CountDownLatch(1);
        AtomicInteger fetchCalls = new AtomicInteger(0);

        OlapTable olapTable = newOlapTable();
        PaimonExternalTable external = createSpyPaimonTable(table, pinned, rowCountCache);
        Mockito.when(external.supportInternalPartitionPruned()).thenReturn(true);
        tableRef.set(external);
        Mockito.doAnswer(inv -> {
            fetchCalls.incrementAndGet();
            loadStarted.countDown();
            if (!releaseLoad.await(15, TimeUnit.SECONDS)) {
                throw new RuntimeException("Timed out waiting for releaseLoad");
            }
            return inv.callRealMethod();
        }).when(external).fetchRowCount();

        ConnectContext previous = ConnectContext.get();
        try (StatementContext outerStmt = MemoTestUtils.createStatementContext(MIXED_QUERY);
                MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class)) {
            ConnectContext outerCtx = outerStmt.getConnectContext();
            outerCtx.getSessionVariable().setEnablePreloadExternalMetadata(true);
            outerCtx.getSessionVariable().fetchHiveRowCountSync = false;
            mockMixedQueryTables(relations, olapTable, external);

            // 1. Pre-lock async preload: cold MTMVCache under outer locks must inherit async state and not block.
            external.preloadRowCount(outerStmt, false, false, false);
            Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS));
            Assertions.assertTrue(outerStmt.isAsyncPreloadedRowCount(external));

            outerStmt.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), olapTable);
            outerStmt.getTables().put(Arrays.asList("catalog", "db", "t"), external);
            outerStmt.lock();
            Assertions.assertTrue(outerStmt.hasAcquiredPlanLocks());

            ConnectContext asyncMvCtx = MTMVPlanUtil.createBasicMvContext(outerCtx);
            asyncMvCtx.getSessionVariable().setEnablePreloadExternalMetadata(true);
            MTMVCache inFlightCache = MTMVCache.from(MIXED_QUERY, asyncMvCtx, true, false, outerCtx);
            Assertions.assertNotNull(inFlightCache);
            Assertions.assertEquals(1, fetchCalls.get());

            // 2. Sync preloaded row count is inherited directly by cold MTMVCache without extra fetchRowCount.
            releaseLoad.countDown();
            Assertions.assertEquals(900L, rowCountCache.getCachedRowCount(100L, 200L, 300L, true));
            outerStmt.putPreloadedRowCount(external, OptionalLong.of(900L), false);
            MTMVCache inheritedCache = MTMVCache.from(MIXED_QUERY,
                    MTMVPlanUtil.createBasicMvContext(outerCtx), true, false, outerCtx);
            Assertions.assertNotNull(inheritedCache);
            Assertions.assertEquals(1, fetchCalls.get());
            Assertions.assertEquals(900.0, inheritedCache.getStatistics().getRowCount(), 0.01);

            // 3. Preset-snapshot count remains statement-local and is NOT leaked into MTMVCache.
            outerStmt.putSnapshotRowCount(external, 10L, true, 1L);
            MTMVCache presetExcludedCache = MTMVCache.from(MIXED_QUERY,
                    MTMVPlanUtil.createBasicMvContext(outerCtx), true, false, outerCtx);
            Assertions.assertNotNull(presetExcludedCache);
            Assertions.assertEquals(900.0, presetExcludedCache.getStatistics().getRowCount(), 0.01);
        } finally {
            releaseLoad.countDown();
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
            loaderPool.shutdownNow();
        }
    }

    private void assertPendingRowCount(StatementContext stmt, PaimonExternalTable external) {
        Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, external.getRowCount());
        LogicalFileScan scan = new LogicalFileScan(new RelationId(0), external,
                Arrays.asList("catalog", "db"), Optional.empty(), Optional.empty(), Optional.empty());
        CascadesContext context = CascadesContext.initContext(stmt, scan, PhysicalProperties.ANY);
        Assertions.assertEquals(Optional.of("table[t] row count is invalid"),
                StatsCalculator.disableJoinReorderIfStatsInvalid(Collections.singletonList(scan), context));
    }

    private ExternalRowCountCache newRowCountCache(ExecutorService executor, AtomicReference<TableIf> tableRef) {
        return new ExternalRowCountCache(executor, new RowCountCacheLoader() {
            @Override
            protected TableIf findTable(RowCountKey rowCountKey) {
                return tableRef.get();
            }
        });
    }

    private Plan planMixedQuery(String sql, OlapTable olapTable, PaimonExternalTable external,
            boolean enablePreload, boolean enableSnapshotPreload, boolean fetchSync, ExplainLevel level) {
        ConnectContext previous = ConnectContext.get();
        try (StatementContext statement = MemoTestUtils.createStatementContext(sql)) {
            SessionVariable variables = statement.getConnectContext().getSessionVariable();
            variables.setEnablePreloadExternalMetadata(enablePreload);
            variables.setEnablePaimonSnapshotPreload(enableSnapshotPreload);
            variables.fetchHiveRowCountSync = fetchSync;
            statement.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), olapTable);
            statement.getTables().put(Arrays.asList("catalog", "db", "t"), external);
            return new NereidsPlanner(statement).planWithLock(
                    MemoTestUtils.parse(sql), PhysicalProperties.ANY, level);
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    private PhysicalFileScan findPaimonScan(PhysicalPlan plan) {
        List<PhysicalFileScan> scans = plan.collectToList(PhysicalFileScan.class::isInstance);
        Assertions.assertEquals(1, scans.size(), "Expected a single PhysicalFileScan in plan: " + plan.treeString());
        return scans.get(0);
    }

    private OlapTable newOlapTable() {
        OlapTable internal = PlanConstructor.newOlapTable(1L, "keys_tbl", 0);
        internal.setQualifiedDbName("db");
        return internal;
    }

    private PaimonExternalTable createSpyPaimonTable(FileStoreTable baseTable, PaimonMvccSnapshot pinned,
            ExternalRowCountCache rowCountCache) {
        return createSpyPaimonTable(baseTable, pinned, rowCountCache, 300L, "t");
    }

    private PaimonExternalTable createSpyPaimonTable(FileStoreTable baseTable, PaimonMvccSnapshot pinned,
            ExternalRowCountCache rowCountCache, long tableId, String tableName) {
        PaimonExternalCatalog catalog = Mockito.mock(PaimonExternalCatalog.class);
        Mockito.when(catalog.getId()).thenReturn(100L);
        Mockito.when(catalog.getName()).thenReturn("catalog");
        Mockito.when(catalog.getUseMetaCache()).thenReturn(Optional.of(true));
        Mockito.when(catalog.getPaimonTable(Mockito.any())).thenReturn(baseTable);

        PaimonExternalDatabase db = Mockito.mock(PaimonExternalDatabase.class);
        Mockito.when(db.getId()).thenReturn(200L);
        Mockito.when(db.getFullName()).thenReturn("db");
        Mockito.doReturn(catalog).when(db).getCatalog();
        Mockito.doReturn(db).when(catalog).getDbNullable("db");

        PaimonExternalTable real = new PaimonExternalTable(tableId, tableName, tableName, catalog, db);
        PaimonExternalTable spy = Mockito.spy(real);
        Mockito.doNothing().when(spy).makeSureInitialized();
        Mockito.doReturn(rowCountCache).when(spy).getRowCountCache();
        Mockito.doReturn(pinned).when(spy).loadSnapshot(Optional.empty(), Optional.empty());
        Mockito.doReturn(Collections.singletonList(new Column("id", Type.INT))).when(spy).getBaseSchema();
        Mockito.doReturn(Collections.singletonList(new Column("id", Type.INT))).when(spy).getFullSchema();
        Mockito.doReturn(LogicalFileScan.SelectedPartitions.NOT_PRUNED)
                .when(spy).initSelectedPartitions(Mockito.any());
        Mockito.doReturn(NameMapping.createForTest("db", tableName)).when(spy).getOrBuildNameMapping();
        return spy;
    }

    private FileStoreTable createCompactedPrimaryKeyTable(CountingFileIO io, String dirName,
            Map<String, String> options, int rowCount) throws Exception {
        Path path = new Path(tempDir.resolve(dirName).toUri());
        Schema.Builder schema = Schema.newBuilder()
                .column("id", DataTypes.INT())
                .primaryKey("id")
                .option("bucket", "1");
        options.forEach(schema::option);
        new SchemaManager(io, path).createTable(schema.build());
        FileStoreTable table = FileStoreTableFactory.create(io, path);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        java.nio.file.Path ioTemp = tempDir.resolve("io_" + System.nanoTime());
        try (IOManager ioManager = IOManager.create(ioTemp.toString());
                BatchTableWrite writer = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            writer.withIOManager(ioManager);
            for (int i = 0; i < rowCount; i++) {
                writer.write(GenericRow.of(i));
            }
            ((TableWriteImpl<?>) writer).compact(BinaryRow.EMPTY_ROW, 0, true);
            commit.commit(writer.prepareCommit());
        }
        return table;
    }

    private FileStoreTable createTableWithSnapshot(CountingFileIO io, String dirName, long snapshotId,
            long rowCount) throws Exception {
        Path path = new Path(tempDir.resolve(dirName).toUri());
        Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).build();
        new SchemaManager(io, path).createTable(schema);
        FileStoreTable table = FileStoreTableFactory.create(io, path);
        writeSnapshot(table, snapshotId, rowCount, snapshotId * 1000L);
        return table;
    }

    private void writeSnapshot(FileStoreTable table, long id, long rowCount, long timeMillis) throws Exception {
        Snapshot snapshot = new Snapshot(id, 0L, "unused-base", null, "unused-delta", null,
                null, null, null, "test", id, Snapshot.CommitKind.APPEND, timeMillis,
                Collections.emptyMap(), rowCount, rowCount, null, null, null);
        table.fileIO().mkdirs(table.snapshotManager().snapshotPath(id).getParent());
        table.fileIO().overwriteFileUtf8(table.snapshotManager().snapshotPath(id), snapshot.toJson());
        table.snapshotManager().commitLatestHint(id);
    }
}
