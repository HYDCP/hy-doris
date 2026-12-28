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

import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.ExternalRowCountCache;
import org.apache.doris.datasource.ExternalRowCountCache.RowCountCacheLoader;
import org.apache.doris.datasource.ExternalRowCountCache.RowCountKey;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.datasource.paimon.source.PaimonSource;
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
import org.apache.doris.nereids.trees.plans.commands.insert.InsertOverwriteTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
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
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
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
        FileStoreTable table = createTableWithSnapshot(io, "delayed", 1234L);
        PaimonMvccSnapshot pinned = pinnedSnapshot(table, 1L);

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
    public void testSnapshotValidationDoesNotChangeSplitEstimate(boolean validate) throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable table = createTableWithSnapshot(io, "validation", 5678L);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            AtomicReference<TableIf> ref = new AtomicReference<>();
            ExternalRowCountCache cache = newRowCountCache(pool, ref);
            PaimonExternalTable external = createSpyPaimonTable(table, pinnedSnapshot(table, 1L), cache);
            ref.set(external);
            io.reset();
            PhysicalPlan plan = (PhysicalPlan) planMixedQuery(MIXED_QUERY, newOlapTable(), external,
                    true, validate, true, ExplainLevel.NONE);
            Assertions.assertEquals(5678.0, findPaimonScan(plan).getStats().getRowCount(), 0.01);
            Assertions.assertEquals(5678L, cache.getCachedRowCountIfPresent(100L, 200L, 300L));
            Assertions.assertTrue(io.opened.stream().anyMatch(name -> name.startsWith("manifest-")),
                    io.opened.toString());
            Mockito.verify(external).fetchRowCount();
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void testDeferredSnapshotFailureDoesNotStartRowCountLoad() throws Exception {
        FileStoreTable table = createTableWithSnapshot(new CountingFileIO(), "invalid_snapshot", 10L);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        ConnectContext previous = ConnectContext.get();
        try (StatementContext stmt = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
            AtomicReference<TableIf> ref = new AtomicReference<>();
            // Snapshot 2 is outside the available range. The scan decides whether to report the error.
            PaimonExternalTable external = createSpyPaimonTable(table, pinnedSnapshot(table, 2L),
                    newRowCountCache(pool, ref));
            ref.set(external);
            SessionVariable vars = stmt.getConnectContext().getSessionVariable();
            vars.setEnablePreloadExternalMetadata(true);
            vars.setEnablePaimonSnapshotPreload(true);
            stmt.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), newOlapTable());
            stmt.registerExternalTableForPreload(external, Optional.empty(), Optional.empty());
            new PreloadExternalMetadata().executePreload(stmt);
            PaimonMvccSnapshot snapshot = (PaimonMvccSnapshot) stmt.getSnapshot(external).get();
            Assertions.assertTrue(snapshot.hasValidationFailure());
            stmt.lock();
            Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, external.getRowCount());
            Mockito.verify(external, Mockito.never()).fetchRowCount();
            Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class,
                    () -> snapshot.getValidatedSnapshot(external));
        } finally {
            pool.shutdownNow();
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testCacheHitConcurrentFirstLoadAndFailureRetryWithoutInLockWait() throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable table = createTableWithSnapshot(io, "lifecycle", 888L);
        PaimonMvccSnapshot pinned = pinnedSnapshot(table, 1L);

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
        FileStoreTable table = createTableWithSnapshot(io, "hints", 456L);
        PaimonMvccSnapshot pinned = pinnedSnapshot(table, 1L);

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

    @ParameterizedTest
    @CsvSource({
            "false, false, false", "false, false, true", "false, true, false", "false, true, true",
            "true, false, false", "true, false, true", "true, true, false", "true, true, true"
    })
    public void testHistoricalSnapshotInGroupKey(boolean preload, boolean validate, boolean sync) throws Exception {
        FileStoreTable table = createTableWithSnapshot(new CountingFileIO(), "group_key", 10L);
        appendRows(table, 990L);
        Assertions.assertEquals(2L, table.latestSnapshot().orElseThrow(AssertionError::new).id());
        String sql = "SELECT count(*) FROM internal.db.keys_tbl k GROUP BY k.id % "
                + "((SELECT id FROM catalog.db.t FOR VERSION AS OF 1 ORDER BY id DESC LIMIT 1) + 1)";
        // Keep the outer scan and its group key subquery in the physical plan.
        OlapTable olap = newOlapTable();
        MaterializedIndex index = new MaterializedIndex(olap.getBaseIndexId(), MaterializedIndex.IndexState.NORMAL);
        Partition partition = new Partition(7L, olap.getName(), index, olap.getDefaultDistributionInfo());
        partition.updateVisibleVersion(2L);
        olap.addPartition(partition);

        ExecutorService pool = Executors.newSingleThreadExecutor();
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class);
                StatementContext stmt = MemoTestUtils.createStatementContext(sql)) {
            AtomicReference<TableIf> ref = new AtomicReference<>();
            PaimonExternalTable external = createSpyPaimonTable(table, pinnedSnapshot(table, 2L),
                    newRowCountCache(pool, ref));
            ref.set(external);
            // Let collection discover both tables. Seeding stmt.getTables() would mask the binding order.
            mockMixedQueryTables(relations, olap, external);
            SessionVariable variables = stmt.getConnectContext().getSessionVariable();
            variables.setEnablePreloadExternalMetadata(preload);
            variables.setEnablePaimonSnapshotPreload(validate);
            variables.fetchHiveRowCountSync = sync;
            PhysicalPlan plan = (PhysicalPlan) new NereidsPlanner(stmt).planWithLock(
                    MemoTestUtils.parse(sql), PhysicalProperties.ANY, ExplainLevel.NONE);
            PhysicalFileScan scan = findPaimonScan(plan);
            Assertions.assertEquals("1", scan.getTableSnapshot().orElseThrow(AssertionError::new).getValue());

            // The plan can retain AS OF 1 even when binding the OLAP table already pinned snapshot 2.
            TupleDescriptor desc = new TupleDescriptor(new TupleId(0));
            desc.setTable(scan.getTable());
            Table source = new PaimonSource(desc).getPaimonTable();
            Assertions.assertEquals("1", source.options().get("scan.snapshot-id"));
            Assertions.assertEquals(10L, source.newReadBuilder().newScan().plan().splits().stream()
                    .mapToLong(Split::rowCount).sum());
        } finally {
            pool.shutdownNow();
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testNonLatestRelationDoesNotPolluteGlobalCacheAndPreloadsBeforeLock() throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable table = createTableWithSnapshot(io, "timetravel", 10L);
        appendRows(table, 40);
        PaimonMvccSnapshot historicalMvcc = pinnedSnapshot(table, 1L);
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
                // The table-level estimate must not be seeded from the historical scan.
                external.preloadRowCount(stmt, true);
                // Global cache must hold latest snapshot count (50), NEVER historical snapshot count (10).
                Assertions.assertEquals(50L, rowCountCache.getCachedRowCountIfPresent(100L, 200L, 300L));
                Assertions.assertEquals(50L, stmt.resolvePreloadedRowCount(external).orElse(-1L));
            }
            // releasePlannerResources must clear pinned row counts on close.
            Assertions.assertFalse(ctx.getStatementContext().resolvePreloadedRowCount(external).isPresent());
        } finally {
            loaderPool.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testStaleSnapshotDoesNotPolluteGlobalRowCountCache(boolean preset) throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable table = createTableWithSnapshot(io, "preset_stale", 10L);
        appendRows(table, 990);
        PaimonMvccSnapshot pinnedS1 = pinnedSnapshot(table, 1L);
        PaimonMvccSnapshot loadedS2 = pinnedSnapshot(table, 2L);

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
                Assertions.assertEquals(1000.0, findPaimonScan(plan1).getStats().getRowCount(), 0.01);
            }
            // The global estimate is independent of the snapshot pinned for either scan.
            Mockito.doReturn(loadedS2).when(external).loadSnapshot(Optional.empty(), Optional.empty());
            PhysicalPlan plan2 = (PhysicalPlan) planMixedQuery(MIXED_QUERY, olapTable, external,
                    true, false, true, ExplainLevel.NONE);
            Assertions.assertEquals(1000.0, findPaimonScan(plan2).getStats().getRowCount(), 0.01);
            Assertions.assertEquals(1000L, rowCountCache.getCachedRowCountIfPresent(100L, 200L, 300L));
            Mockito.verify(external).fetchRowCount();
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
        PaimonMvccSnapshot pinned = pinnedSnapshot(table, latest.id());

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
    public void testSplitEstimateForCompactedOrMissingCount(boolean compacted, boolean enablePreload) throws Exception {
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
                PaimonPartitionInfo.EMPTY, new PaimonSnapshot(latest.id(), latest.schemaId(), table)));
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

    @ParameterizedTest
    @ValueSource(strings = {MIXED_QUERY, "insert overwrite table internal.db.keys_tbl (id) select id from catalog.db.t"})
    public void testTopLevelLimitZeroSkipsOnlyRowCountPreload(String query) throws Exception {
        FileStoreTable table = createCompactedPrimaryKeyTable(new CountingFileIO(), "limit_zero",
                ImmutableMap.of("merge-engine", "first-row", "file.format", "avro"), 10);
        Snapshot latest = table.latestSnapshot().orElseThrow(AssertionError::new);
        PaimonMvccSnapshot pinned = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY, new PaimonSnapshot(latest.id(), 0L, table)));
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class)) {
            AtomicReference<TableIf> tableRef = new AtomicReference<>();
            ExternalRowCountCache cache = newRowCountCache(pool, tableRef);
            PaimonExternalTable external = createSpyPaimonTable(table, pinned, cache);
            tableRef.set(external);
            OlapTable olapTable = newOlapTable();
            mockMixedQueryTables(relations, olapTable, external);
            relations.when(() -> RelationUtil.getDbAndTable(Mockito.eq(Arrays.asList("internal", "db", "keys_tbl")),
                    Mockito.any())).thenReturn(Pair.of(new Database(99L, "db"), olapTable));
            Plan empty = planMixedQuery(query + " limit 0", olapTable, external,
                    true, false, true, ExplainLevel.NONE);
            Assertions.assertTrue(empty.collectToList(PhysicalFileScan.class::isInstance).isEmpty());
            Mockito.verify(external, Mockito.atLeastOnce()).loadSnapshot(Optional.empty(), Optional.empty());
            Mockito.verify(external, Mockito.atLeastOnce()).getBaseSchema();
            Mockito.verify(external, Mockito.never()).preloadRowCount(Mockito.any(), Mockito.anyBoolean());
            Mockito.verify(external, Mockito.never()).fetchRowCount();
            Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, cache.getCachedRowCountIfPresent(100L, 200L, 300L));

            PhysicalPlan nonEmpty = (PhysicalPlan) planMixedQuery(query + " limit 1", olapTable, external,
                    true, false, true, ExplainLevel.NONE);
            Assertions.assertEquals(10.0, findPaimonScan(nonEmpty).getStats().getRowCount(), 0.01);
            Mockito.verify(external).preloadRowCount(Mockito.any(), Mockito.eq(true));
            Mockito.verify(external).fetchRowCount();
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void testGlobalLoadWithPresetSnapshotIsInherited() throws Exception {
        FileStoreTable table = createTableWithSnapshot(new CountingFileIO(), "preset_miss", 321L);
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
            external.preloadRowCount(parent, true);
            Mockito.verify(external).fetchRowCount();
            child.inheritPreloadedRowCounts(parent);
            Assertions.assertEquals(321L, child.resolvePreloadedRowCount(external).orElse(-1L));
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
        PaimonMvccSnapshot pinned = pinnedSnapshot(pkTable, latest.id());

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
                // Split planning runs before OLAP read lock is acquired.
                Assertions.assertTrue(olapTable.tryWriteLock(5, TimeUnit.SECONDS),
                        "OLAP write lock must succeed while loading the split count before lock");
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
        FileStoreTable table = createTableWithSnapshot(io, "join_reorder_check", 2000L);
        PaimonMvccSnapshot pinned = pinnedSnapshot(table, 1L);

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
                Assertions.assertEquals(2000L, validStmt.resolvePreloadedRowCount(external).orElse(-1L));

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
            PaimonExternalTable failingExternal = createSpyPaimonTable(table, pinned, emptyCache);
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
                        failedStmt.resolvePreloadedRowCount(failingExternal).orElse(0L));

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

    private void assertHintOrderBehavior(
            String sql, boolean expectedSync, boolean initialSessionSync, String dirName) throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable pkTable = createCompactedPrimaryKeyTable(io, dirName,
                ImmutableMap.of("merge-engine", "first-row", "file.format", "avro"), 1000);
        Snapshot latest = pkTable.latestSnapshot().orElseThrow(AssertionError::new);
        PaimonMvccSnapshot pinned = pinnedSnapshot(pkTable, latest.id());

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
                    "The normal statistics path should still load the row count");
            Mockito.verify(external, Mockito.never()).preloadRowCount(Mockito.any(), Mockito.anyBoolean());

            if (expectedSync) {
                // Analysis applies the synchronous hint before the normal statistics lookup.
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
        PaimonMvccSnapshot pinned = pinnedSnapshot(pkTable, latest.id());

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
            external.preloadRowCount(stmt, false);
            Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS));
            Assertions.assertTrue(stmt.hasPreloadedRowCount(external));

            // Simulate outer analysis flipping fetchHiveRowCountSync back to true after preload.
            sv.fetchHiveRowCountSync = true;
            assertPendingRowCount(stmt, external);

            // Once background load completes, non-blocking reads pick up the completed value with 1 total load.
            releaseLoad.countDown();
            Assertions.assertEquals(1000L, rowCountCache.getOrLoadRowCount(100L, 200L, 300L, true).getAsLong());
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
            external.preloadRowCount(stmt, false);
            Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS));
            Assertions.assertTrue(stmt.hasPreloadedRowCount(external));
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
                    cache.getOrLoadRowCount(catalog.getId(), db.getId(), external.getId(), true).getAsLong());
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

            external.preloadRowCount(stmt, true);
            Assertions.assertEquals(0L, external.getDbId());
            Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, stmt.resolvePreloadedRowCount(external).orElse(0L));

            stmt.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), newOlapTable());
            stmt.getTables().put(Arrays.asList("catalog", "db", "t"), external);
            stmt.lock();
            Assertions.assertTrue(stmt.hasAcquiredPlanLocks());

            // Simulate transient failure recovering while holding OLAP locks (e.g. during BindRelation).
            failInit.set(false);
            external.makeSureInitialized();
            Assertions.assertEquals(db.getId(), external.getDbId());

            // Key lookup must remain stable across dbId 0 -> db.getId() and never trigger in-lock fetchRowCount.
            Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, stmt.resolvePreloadedRowCount(external).orElse(0L));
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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testEmptyTableEstimateRecoversAfterCacheEviction(boolean preload) throws Exception {
        Path path = new Path(tempDir.resolve("empty_then_insert").toUri());
        CountingFileIO io = new CountingFileIO();
        new SchemaManager(io, path).createTable(Schema.newBuilder().column("id", DataTypes.INT())
                .option("file.format", "avro").build());
        FileStoreTable table = FileStoreTableFactory.create(io, path);
        PaimonMvccSnapshot empty = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY, new PaimonSnapshot(PaimonSnapshot.INVALID_SNAPSHOT_ID, 0L, table)));
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            AtomicReference<TableIf> ref = new AtomicReference<>();
            PaimonExternalTable external = createSpyPaimonTable(table, empty, newRowCountCache(pool, ref));
            ref.set(external);
            OlapTable olap = newOlapTable();
            PhysicalPlan before = (PhysicalPlan) planMixedQuery(MIXED_QUERY, olap, external,
                    preload, false, true, ExplainLevel.NONE);
            Assertions.assertEquals(1.0, findPaimonScan(before).getStats().getRowCount(), 0.01);
            appendRows(table, 777);
            Mockito.doReturn(pinnedSnapshot(table, 1L)).when(external).loadSnapshot(Optional.empty(), Optional.empty());
            Mockito.doReturn(newRowCountCache(pool, ref)).when(external).getRowCountCache();
            PhysicalPlan after = (PhysicalPlan) planMixedQuery(MIXED_QUERY, olap, external,
                    preload, false, true, ExplainLevel.NONE);
            Assertions.assertEquals(777.0, findPaimonScan(after).getStats().getRowCount(), 0.01);
            Mockito.verify(external, Mockito.times(2)).fetchRowCount();
        } finally {
            pool.shutdownNow();
        }
    }

    @ParameterizedTest(name = "first preload synchronous = {0}")
    @ValueSource(booleans = {false, true})
    public void testColdMtmvSharesOnlyStructureAfterIncompleteLoad(boolean sync) throws Exception {
        FileStoreTable table = createCompactedPrimaryKeyTable(new CountingFileIO(), "mtmv_retry",
                ImmutableMap.of("merge-engine", "first-row", "file.format", "avro"), 900);
        Snapshot latest = table.latestSnapshot().orElseThrow(AssertionError::new);
        PaimonMvccSnapshot pinned = pinnedSnapshot(table, latest.id());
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
                            first.resolvePreloadedRowCount(external).getAsLong());
                } else {
                    Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS));
                    Assertions.assertTrue(first.hasPreloadedRowCount(external));
                }
                temporary = mv.getOrGenerateCache(first.getConnectContext());
                Assertions.assertNull(temporary.getStatistics());
                Assertions.assertSame(temporary, mv.getOrGenerateCache(first.getConnectContext()));
                Assertions.assertEquals(1, fetchCalls.get());
                first.releasePlannerResources();
                Assertions.assertFalse(first.hasPreloadedRowCount(external));
            }
            releaseLoad.countDown();

            MTMVCache recovered;
            try (StatementContext second = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                preloadAndLock(second, olapTable, true, external);
                Assertions.assertEquals(900L, second.resolvePreloadedRowCount(external).getAsLong());
                recovered = mv.getOrGenerateCache(second.getConnectContext());
                Assertions.assertSame(temporary, recovered);
                Assertions.assertNull(recovered.getStatistics());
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

    @Test
    public void testDirectMtmvLookupAndConcurrentRefresh() throws Exception {
        FileStoreTable table = createTableWithSnapshot(new CountingFileIO(), "refresh", 10L);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        AtomicReference<TableIf> ref = new AtomicReference<>();
        PaimonExternalTable external = createSpyPaimonTable(table, pinnedSnapshot(table, 1L),
                newRowCountCache(pool, ref));
        ref.set(external);
        OlapTable olap = newOlapTable();
        MTMV mv = newMixedQueryMv(MIXED_QUERY);
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class)) {
            mockMixedQueryTables(relations, olap, external);
            MTMVCache original;
            try (StatementContext stmt = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                preloadAndLock(stmt, olap, true, external);
                original = mv.getOrGenerateCache(stmt.getConnectContext());
            }
            try (StatementContext direct = MemoTestUtils.createStatementContext("select * from mv")) {
                direct.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), olap);
                direct.lock();
                Mockito.clearInvocations(external);
                MTMVCache planOnly = mv.getOrGenerateCache(direct.getConnectContext());
                Assertions.assertSame(original, planOnly);
                Assertions.assertNull(planOnly.getStatistics());
                CascadesContext context = CascadesContext.initContext(direct, planOnly.getLogicalPlan(),
                        PhysicalProperties.ANY);
                AsyncMaterializationContext rewrite = new AsyncMaterializationContext(mv, planOnly.getLogicalPlan(),
                        planOnly.getOriginalPlan(), Collections.emptyList(), Collections.emptyList(), context,
                        planOnly.getStructInfo());
                Assertions.assertFalse(rewrite.getPlanStatistics(context).isPresent());
                Mockito.verify(external, Mockito.never()).loadSnapshot(Mockito.any(), Mockito.any());
            }
            // A regular build without preloading still produces statistics. Publish it during a cold lookup.
            mv.setCache(null);
            try (StatementContext stmt = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                ConnectContext ctx = stmt.getConnectContext();
                // A pending load on an unrelated table cannot invalidate the view's statistics.
                PaimonExternalTable other = Mockito.mock(PaimonExternalTable.class);
                Mockito.doReturn(external.getCatalog()).when(other).getCatalog();
                Mockito.when(other.getId()).thenReturn(301L);
                stmt.putPreloadedRowCount(other, OptionalLong.empty());
                MTMVCache refreshed = MTMVCache.from(MIXED_QUERY, MTMVPlanUtil.createBasicMvContext(ctx),
                        true, false, ctx);
                Assertions.assertEquals(10.0, refreshed.getStatistics().getRowCount(), 0.01);
                preloadAndLock(stmt, olap, true, external);
                Mockito.doAnswer(inv -> {
                    mv.setCache(refreshed);
                    return pinnedSnapshot(table, 1L);
                }).when(external).loadSnapshot(Optional.empty(), Optional.empty());
                Assertions.assertSame(refreshed, mv.getOrGenerateCache(ctx));
                Assertions.assertSame(refreshed, mv.getOrGenerateCache(ctx));
            }
        } finally {
            pool.shutdownNow();
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testLateGlobalLoadDoesNotReplaceWarmMtmv(boolean preloadDuringBuild) throws Exception {
        FileStoreTable table = createTableWithSnapshot(new CountingFileIO(), "late", 10L);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        AtomicReference<TableIf> ref = new AtomicReference<>();
        ExternalRowCountCache delayed = newRowCountCache(pool, ref);
        ExternalRowCountCache current = newRowCountCache(pool, ref);
        PaimonExternalTable external = createSpyPaimonTable(table, pinnedSnapshot(table, 1L), current);
        ref.set(external);
        CountDownLatch read = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Mockito.doAnswer(inv -> {
            long count = (long) inv.callRealMethod();
            if (count == 10L) {
                read.countDown();
                Assertions.assertTrue(release.await(30, TimeUnit.SECONDS));
            }
            return count;
        }).when(external).fetchRowCount();
        OlapTable olap = newOlapTable();
        MTMV mv = newMixedQueryMv(MIXED_QUERY);
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class)) {
            mockMixedQueryTables(relations, olap, external);
            Assertions.assertFalse(delayed.getOrLoadRowCount(100L, 200L, 300L, false).isPresent());
            Assertions.assertTrue(read.await(10, TimeUnit.SECONDS));
            appendRows(table, 990);
            Mockito.doReturn(pinnedSnapshot(table, 2L)).when(external).loadSnapshot(Optional.empty(), Optional.empty());
            MTMVCache original;
            try (StatementContext stmt = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                if (preloadDuringBuild) {
                    preloadAndLock(stmt, olap, true, external);
                    Assertions.assertEquals(1000L, stmt.resolvePreloadedRowCount(external).getAsLong());
                }
                original = mv.getOrGenerateCache(stmt.getConnectContext());
                if (preloadDuringBuild) {
                    Assertions.assertNull(original.getStatistics());
                } else {
                    Assertions.assertEquals(1000.0, original.getStatistics().getRowCount(), 0.01);
                }
            }
            release.countDown();
            Assertions.assertEquals(10L, delayed.getOrLoadRowCount(100L, 200L, 300L, true).getAsLong());
            // Expose the late S1 result, recover S2, then evict the global entry and load it again.
            for (ExternalRowCountCache cache : Arrays.asList(delayed, current, newRowCountCache(pool, ref))) {
                Mockito.doReturn(cache).when(external).getRowCountCache();
                try (StatementContext stmt = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                    preloadAndLock(stmt, olap, true, external);
                    Assertions.assertEquals(cache == delayed ? 10L : 1000L,
                            stmt.resolvePreloadedRowCount(external).getAsLong());
                    Assertions.assertSame(original, mv.getOrGenerateCache(stmt.getConnectContext()));
                    if (!preloadDuringBuild) {
                        Assertions.assertEquals(1000.0, original.getStatistics().getRowCount(), 0.01);
                    }
                }
            }
        } finally {
            release.countDown();
            pool.shutdownNow();
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            MIXED_QUERY + " union all select id from catalog.db.u where 1 = 0",
            "with unused as (select id from catalog.db.u) " + MIXED_QUERY,
            MIXED_QUERY + " left join catalog.db.u u on u.id = p.id"
    })
    public void testWarmMtmvDoesNotRebindExternalTables(String definition) throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable t = createTableWithSnapshot(io, "t", 10L);
        FileStoreTable u = createTableWithSnapshot(io, "u", 100L);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        AtomicReference<TableIf> tRef = new AtomicReference<>();
        AtomicReference<TableIf> uRef = new AtomicReference<>();
        PaimonExternalTable first = createSpyPaimonTable(t, pinnedSnapshot(t, 1L), newRowCountCache(pool, tRef));
        PaimonExternalTable other = createSpyPaimonTable(u, pinnedSnapshot(u, 1L),
                newRowCountCache(pool, uRef), 301L, "u");
        tRef.set(first);
        uRef.set(other);
        OlapTable olap = newOlapTable();
        MTMV mv = newMixedQueryMv(definition);
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class)) {
            mockMixedQueryTables(relations, olap, first);
            relations.when(() -> RelationUtil.getTable(Mockito.eq(Arrays.asList("catalog", "db", "u")),
                    Mockito.any())).thenReturn(other);
            MTMVCache original;
            try (StatementContext stmt = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                preloadAndLock(stmt, olap, true, first);
                original = mv.getOrGenerateCache(stmt.getConnectContext());
                Mockito.verify(other, Mockito.atLeastOnce()).loadSnapshot(Optional.empty(), Optional.empty());
            }

            appendRows(t, 990);
            Mockito.doReturn(pinnedSnapshot(t, 2L)).when(first).loadSnapshot(Optional.empty(), Optional.empty());
            Mockito.doReturn(newRowCountCache(pool, tRef)).when(first).getRowCountCache();
            Mockito.doReturn(newRowCountCache(pool, uRef)).when(other).getRowCountCache();
            // Even supplying every count does not make binding schema, snapshot and partition metadata safe.
            for (boolean includeOther : new boolean[] {false, true}) {
                String sql = includeOther ? definition : MIXED_QUERY;
                try (StatementContext stmt = MemoTestUtils.createStatementContext(sql)) {
                    if (includeOther) {
                        preloadAndLock(stmt, olap, true, first, other);
                    } else {
                        preloadAndLock(stmt, olap, true, first);
                    }
                    Assertions.assertEquals(1000L, stmt.resolvePreloadedRowCount(first).getAsLong());
                    Assertions.assertEquals(includeOther, stmt.resolvePreloadedRowCount(other).isPresent());
                    Mockito.clearInvocations(first, other);
                    io.reset();
                    MTMVCache cached = mv.getOrGenerateCache(stmt.getConnectContext());
                    Mockito.verify(other, Mockito.never()).loadSnapshot(Mockito.any(), Mockito.any());
                    Mockito.verifyNoInteractions(first, other);
                    Assertions.assertTrue(io.opened.isEmpty(), io.opened.toString());
                    Assertions.assertSame(original, cached);
                }
            }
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
                new PaimonSnapshot(id, 0L, table.copy(ImmutableMap.of("scan.snapshot-id", String.valueOf(id))))));
    }

    @Test
    public void testColdMtmvDoesNotPublishUnknownEstimate() throws Exception {
        FileStoreTable table = createTableWithSnapshot(new CountingFileIO(), "mtmv_unknown", 900L);
        PaimonMvccSnapshot pinned = pinnedSnapshot(table, 1L);
        ExecutorService loaderPool = Executors.newSingleThreadExecutor();
        AtomicReference<TableIf> tableRef = new AtomicReference<>();
        PaimonExternalTable external = createSpyPaimonTable(table, pinned, newRowCountCache(loaderPool, tableRef));
        tableRef.set(external);
        // A table with no supported estimate returns -1 normally, unlike a failed load.
        Mockito.doReturn(TableIf.UNKNOWN_ROW_COUNT).when(external).fetchRowCount();
        OlapTable olapTable = newOlapTable();
        MTMV mv = newMixedQueryMv(MIXED_QUERY);
        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class)) {
            mockMixedQueryTables(relations, olapTable, external);
            MTMVCache completed;
            try (StatementContext first = MemoTestUtils.createStatementContext(MIXED_QUERY)) {
                preloadAndLock(first, olapTable, true, external);
                Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT,
                        first.resolvePreloadedRowCount(external).getAsLong());
                completed = mv.getOrGenerateCache(first.getConnectContext());
                Assertions.assertNull(completed.getStatistics());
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
    public void testColdMtmvInheritsAsyncAndCompletedRowCounts() throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable table = createTableWithSnapshot(io, "mtmv_cold", 900L);
        PaimonMvccSnapshot pinned = pinnedSnapshot(table, 1L);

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
            external.preloadRowCount(outerStmt, false);
            Assertions.assertTrue(loadStarted.await(10, TimeUnit.SECONDS));
            Assertions.assertTrue(outerStmt.hasPreloadedRowCount(external));

            outerStmt.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), olapTable);
            outerStmt.getTables().put(Arrays.asList("catalog", "db", "t"), external);
            outerStmt.lock();
            Assertions.assertTrue(outerStmt.hasAcquiredPlanLocks());

            ConnectContext asyncMvCtx = MTMVPlanUtil.createBasicMvContext(outerCtx);
            asyncMvCtx.getSessionVariable().setEnablePreloadExternalMetadata(true);
            MTMVCache inFlightCache = MTMVCache.from(MIXED_QUERY, asyncMvCtx, true, false, outerCtx);
            Assertions.assertNull(inFlightCache.getStatistics());
            Assertions.assertEquals(1, fetchCalls.get());

            // 2. Sync preloaded row count is inherited directly by cold MTMVCache without extra fetchRowCount.
            releaseLoad.countDown();
            Assertions.assertEquals(900L, rowCountCache.getOrLoadRowCount(100L, 200L, 300L, true).getAsLong());
            outerStmt.putPreloadedRowCount(external, OptionalLong.of(900L));
            Mockito.doReturn(newRowCountCache(loaderPool, tableRef)).when(external).getRowCountCache();
            MTMVCache inheritedCache = MTMVCache.from(MIXED_QUERY,
                    MTMVPlanUtil.createBasicMvContext(outerCtx), true, false, outerCtx);
            Assertions.assertNull(inheritedCache.getStatistics());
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
            LogicalPlan plan = MemoTestUtils.parse(sql);
            if (plan instanceof InsertOverwriteTableCommand) {
                plan = ((InsertOverwriteTableCommand) plan).getLogicalQuery();
            } else {
                statement.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), olapTable);
                statement.getTables().put(Arrays.asList("catalog", "db", "t"), external);
            }
            return new NereidsPlanner(statement).planWithLock(plan, PhysicalProperties.ANY, level);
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

    private FileStoreTable createTableWithSnapshot(CountingFileIO io, String dirName, long rowCount) throws Exception {
        Path path = new Path(tempDir.resolve(dirName).toUri());
        Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).option("file.format", "avro").build();
        new SchemaManager(io, path).createTable(schema);
        FileStoreTable table = FileStoreTableFactory.create(io, path);
        appendRows(table, rowCount);
        return table;
    }

    private void appendRows(FileStoreTable table, long count) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite writer = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < count; i++) {
                writer.write(GenericRow.of(i));
            }
            commit.commit(writer.prepareCommit());
        }
    }
}
