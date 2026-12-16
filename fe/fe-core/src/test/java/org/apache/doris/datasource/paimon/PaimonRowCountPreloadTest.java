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
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.FeConstants;
import org.apache.doris.datasource.ExternalRowCountCache;
import org.apache.doris.datasource.ExternalRowCountCache.RowCountCacheLoader;
import org.apache.doris.datasource.ExternalRowCountCache.RowCountKey;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;

import org.apache.paimon.Snapshot;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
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
    public void testSnapshotReuseAvoidsExtraIoAndSeedsCache(boolean enableSnapshotPreload) throws Exception {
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
            Assertions.assertEquals(5678L, rowCountCache.getCachedRowCountIfPresent(100L, 200L, 300L));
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
                external.preloadRowCount(stmt, true, false);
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

    @Test
    public void testJoinReorderNotDisabledWithValidPreloadedRowCount() throws Exception {
        CountingFileIO io = new CountingFileIO();
        FileStoreTable table = createTableWithSnapshot(io, "join_reorder", 1L, 2000L);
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

        boolean prevInternalSchemaDb = FeConstants.enableInternalSchemaDb;
        boolean prevRunningUnitTest = FeConstants.runningUnitTest;
        ConnectContext previous = ConnectContext.get();
        try {
            StatementContext stmt = MemoTestUtils.createStatementContext(MIXED_QUERY);
            SessionVariable sv = stmt.getConnectContext().getSessionVariable();
            sv.setEnablePreloadExternalMetadata(true);
            sv.fetchHiveRowCountSync = true;
            stmt.getTables().put(Arrays.asList("internal", "db", "keys_tbl"), olapTable);
            stmt.getTables().put(Arrays.asList("catalog", "db", "t"), external);

            FeConstants.enableInternalSchemaDb = false;
            FeConstants.runningUnitTest = true;
            Plan plan = new NereidsPlanner(stmt).planWithLock(
                    MemoTestUtils.parse(MIXED_QUERY), PhysicalProperties.ANY, ExplainLevel.NONE);
            Assertions.assertEquals(2000.0, findPaimonScan((PhysicalPlan) plan).getStats().getRowCount(), 0.01);
            Assertions.assertFalse(stmt.getDisableJoinReorderReason().isPresent());
        } finally {
            FeConstants.enableInternalSchemaDb = prevInternalSchemaDb;
            FeConstants.runningUnitTest = prevRunningUnitTest;
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
            loaderPool.shutdownNow();
        }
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

        PaimonExternalTable real = new PaimonExternalTable(300L, "t", "t", catalog, db);
        PaimonExternalTable spy = Mockito.spy(real);
        Mockito.doNothing().when(spy).makeSureInitialized();
        Mockito.doReturn(rowCountCache).when(spy).getRowCountCache();
        Mockito.doReturn(pinned).when(spy).loadSnapshot(Optional.empty(), Optional.empty());
        Mockito.doReturn(Collections.singletonList(new Column("id", Type.INT))).when(spy).getBaseSchema();
        Mockito.doReturn(Collections.singletonList(new Column("id", Type.INT))).when(spy).getFullSchema();
        Mockito.doReturn(LogicalFileScan.SelectedPartitions.NOT_PRUNED)
                .when(spy).initSelectedPartitions(Mockito.any());
        Mockito.doReturn(NameMapping.createForTest("db", "t")).when(spy).getOrBuildNameMapping();
        return spy;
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
