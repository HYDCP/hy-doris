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

import org.apache.doris.analysis.ShowTableStatusStmt;
import org.apache.doris.analysis.TableRef;
import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.datasource.CacheException;
import org.apache.doris.datasource.CatalogLog;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.paimon.source.PaimonScanNode;
import org.apache.doris.datasource.paimon.source.PaimonSource;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.plans.commands.ExecuteCommand;
import org.apache.doris.nereids.trees.plans.commands.PrepareCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.PreparedStatementContext;
import org.apache.doris.qe.ShowExecutor;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.thrift.TGetTablesParams;
import org.apache.doris.thrift.TTableStatus;

import com.github.benmanes.caffeine.cache.LoadingCache;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.MoreExecutors;
import org.apache.paimon.catalog.CachingCatalog;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.privilege.PrivilegeChecker;
import org.apache.paimon.privilege.PrivilegeManager;
import org.apache.paimon.privilege.PrivilegedCatalog;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.apache.thrift.TException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

class PaimonCatalogCacheTest {
    private static final String TABLE_TTL = "meta.cache.paimon.table.ttl-second";
    private static final String SNAPSHOT_TTL = "meta.cache.paimon.snapshot.ttl-second";
    private static final String SCHEMA_TTL = "meta.cache.paimon.schema.ttl-second";
    private static final Identifier ID = Identifier.create("db", "t");
    private static final NameMapping NAME = new NameMapping(10, "local", "mapped", "db", "t");
    private final ExecutorService executor = MoreExecutors.newDirectExecutorService();
    private final ExecutionAuthenticator auth = new ExecutionAuthenticator() {};
    @TempDir
    java.nio.file.Path warehouse;
    private Catalog client;
    private Table writer;
    private CatalogLog registered;
    private long seconds;

    @BeforeEach
    void createTable() throws Exception {
        client = CatalogFactory.createCatalog(CatalogContext.create(new Path(warehouse.toUri())));
        client.createDatabase("db", false);
        client.createTable(ID, Schema.newBuilder().column("id", DataTypes.INT()).column("p", DataTypes.INT())
                .partitionKeys("p").option("file.format", "avro").option("write-only", "true").build(), false);
        writer = client.getTable(ID);
    }

    @AfterEach
    void close() throws Exception {
        if (registered != null) {
            Env.getCurrentEnv().getCatalogMgr().replayDropCatalog(registered);
        }
        executor.shutdownNow();
        client.close();
    }

    private PaimonCatalogCache cache(Map<String, String> properties) {
        return new PaimonCatalogCache(client, PaimonExternalCatalog.PAIMON_FILESYSTEM, auth,
                properties, executor, () -> TimeUnit.SECONDS.toNanos(seconds));
    }

    private void append(int p) throws Exception {
        BatchWriteBuilder builder = writer.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(p, p));
            commit.commit(write.prepareCommit());
        }
    }

    @Test
    void testLatestSnapshotKeepsTableAndSchemaButPinsScansAndPartitions() throws Exception {
        PaimonCatalogCache cache = cache(ImmutableMap.of(SNAPSHOT_TTL, "0"));
        Table base = cache.getTable(NAME);
        PaimonSnapshot empty = cache.getSnapshot(NAME).getSnapshot();
        Assertions.assertTrue(empty.isEmptyAtCapture());
        append(1);
        PaimonSnapshotCacheValue first = cache.getSnapshot(NAME);
        append(2);
        PaimonSnapshotCacheValue second = cache.getSnapshot(NAME);
        Assertions.assertEquals(1, first.getSnapshot().getSnapshotId());
        Assertions.assertEquals(2, second.getSnapshot().getSnapshotId());
        Assertions.assertEquals(ImmutableSet.of("p=1"), first.getPartitionInfo().getNameToPartitionItem().keySet());
        Assertions.assertEquals(ImmutableSet.of("p=1", "p=2"), second.getPartitionInfo().getNameToPartition().keySet());
        Assertions.assertSame(base, cache.getTable(NAME));
        Assertions.assertSame(first.getSnapshot().getOwner().schema(0), second.getSnapshot().getOwner().schema(0));
        Assertions.assertEquals(1, first.getSnapshot().getTable().newReadBuilder().newScan().plan().splits().size());
        DataSplit split = (DataSplit) first.getSnapshot().getTable().newReadBuilder().newScan().plan().splits().get(0);
        Assertions.assertEquals(1, split.snapshotId());
        Assertions.assertTrue(empty.isEmptyAtCapture());
    }

    @Test
    void testRollbackCanReuseSnapshotNumber() throws Exception {
        PaimonCatalogCache cache = cache(ImmutableMap.of(SNAPSHOT_TTL, "0"));
        append(1);
        append(2);
        PaimonSnapshotCacheValue before = cache.getSnapshot(NAME);
        writer.rollbackTo(1);
        append(3);
        PaimonSnapshotCacheValue after = cache.getSnapshot(NAME);
        Assertions.assertEquals(before.getSnapshot().getSnapshotId(), after.getSnapshot().getSnapshotId());
        Assertions.assertEquals(ImmutableSet.of("p=1", "p=2"), before.getPartitionInfo().getNameToPartition().keySet());
        Assertions.assertEquals(ImmutableSet.of("p=1", "p=3"), after.getPartitionInfo().getNameToPartition().keySet());
    }

    @Test
    void testSchemaChangeWithoutCommit() throws Exception {
        PaimonCatalogCache cache = cache(ImmutableMap.of(SNAPSHOT_TTL, "0"));
        append(1);
        PaimonSnapshot before = cache.getSnapshot(NAME).getSnapshot();
        client.alterTable(ID, SchemaChange.addColumn("extra", DataTypes.STRING()), false);
        PaimonSnapshot after = cache.getSnapshot(NAME).getSnapshot();
        Assertions.assertEquals(before.getSnapshotId(), after.getSnapshotId());
        Assertions.assertEquals(2, before.getTable().rowType().getFieldCount());
        Assertions.assertEquals(3, after.getTable().rowType().getFieldCount());
        Assertions.assertEquals(3, after.getOwner().schema(after.getSchemaId()).getSchema().size());
    }

    private void recreateTable() throws Exception {
        client.dropTable(ID, false);
        client.createTable(ID, Schema.newBuilder().column("new_id", DataTypes.INT()).column("p", DataTypes.INT())
                .partitionKeys("p").option("file.format", "avro").option("write-only", "true").build(), false);
        writer = client.getTable(ID);
    }

    @Test
    void testRecreateAndAdvanceSchemaWithNativeFiles() throws Exception {
        append(1);
        PaimonCatalogCache cache = cache(ImmutableMap.of(SNAPSHOT_TTL, "0", SCHEMA_TTL, "-1"));
        PaimonSnapshot before = cache.getSnapshot(NAME).getSnapshot();
        client.dropTable(ID, false);
        client.createTable(ID, Schema.newBuilder().column("new_id", DataTypes.INT()).column("p", DataTypes.INT())
                .partitionKeys("p").option("file.format", "parquet").option("write-only", "true").build(), false);
        writer = client.getTable(ID);
        append(2);
        client.alterTable(ID, SchemaChange.addColumn("extra", DataTypes.STRING()), false);
        PaimonSnapshot after = cache.getSnapshot(NAME).getSnapshot();
        DataSplit split = (DataSplit) after.getTable().newReadBuilder().newScan().plan().splits().get(0);
        long fileId = split.convertToRawFiles().get().get(0).schemaId();
        Assertions.assertEquals(0, fileId);
        Assertions.assertEquals(1, after.getSchemaId());
        PaimonExternalTable table = Mockito.mock(PaimonExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Assertions.assertEquals("new_id", table.getSchemaForSnapshot(after, fileId).getSchema().get(0).getName());
        Assertions.assertNotSame(before.getOwner(), after.getOwner());
        Assertions.assertEquals("new_id", cache.getTable(NAME).rowType().getFieldNames().get(0));
    }

    @Test
    void testHistoryStaysBoundAfterRecreate() throws Exception {
        append(1);
        client.alterTable(ID, SchemaChange.addColumn("extra", DataTypes.STRING()), false);
        PaimonExternalCatalog catalog = localCatalog(215, "-1");
        catalog.modifyCatalogProps(ImmutableMap.of(SCHEMA_TTL, "0"));
        PaimonExternalDatabase db = (PaimonExternalDatabase) catalog.getDbOrAnalysisException("db");
        PaimonExternalTable table = db.getTableNullable("t");
        PaimonSnapshot before = loadStatementSnapshot(table);
        PaimonSnapshot other = loadStatementSnapshot(table);
        Assertions.assertEquals(1, before.getSchemaId());
        Assertions.assertSame(before.getTable(), other.getTable());
        PaimonSchemaCacheValue history = table.getSchemaForSnapshot(before, 0);
        Assertions.assertEquals("id", history.getSchema().get(0).getName());
        Assertions.assertNotSame(history, table.getSchemaForSnapshot(other, 0));
        recreateTable();
        Env.getCurrentEnv().getExtMetaCacheMgr().invalidateTableCache(table);
        Assertions.assertSame(history, table.getSchemaForSnapshot(before, 0));
        Assertions.assertEquals("new_id", table.getFullSchema().get(0).getName());
    }

    private PaimonSnapshot loadStatementSnapshot(PaimonExternalTable table) {
        PaimonMvccSnapshot value = (PaimonMvccSnapshot) table.loadSnapshot(Optional.empty(), Optional.empty());
        return value.getSnapshotCacheValue().getSnapshot();
    }

    @Test
    void testUnseenHistoryFailsAfterRecreate() throws Exception {
        append(1);
        client.alterTable(ID, SchemaChange.addColumn("extra", DataTypes.STRING()), false);
        PaimonCatalogCache cache = cache(ImmutableMap.of(SNAPSHOT_TTL, "0"));
        PaimonSnapshot before = cache.getSnapshot(NAME).getSnapshot();
        recreateTable();
        client.alterTable(ID, SchemaChange.addColumn("other", DataTypes.STRING()), false);
        cache.invalidate(NAME::equals);
        PaimonExternalTable table = Mockito.mock(PaimonExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Assertions.assertThrows(CacheException.class, () -> table.getSchemaForSnapshot(before, 0));
        Assertions.assertEquals("id", table.getSchemaForSnapshot(before, 1).getSchema().get(0).getName());
    }

    @Test
    void testPinnedSchemaIgnoresRepopulatedHistory() throws Exception {
        PaimonCatalogCache cache = cache(ImmutableMap.of(SNAPSHOT_TTL, "0", SCHEMA_TTL, "-1"));
        // An empty table has no partitions to hydrate its schema during capture.
        PaimonSnapshot empty = cache.getSnapshot(NAME).getSnapshot();
        recreateTable();
        Assertions.assertEquals("new_id", cache.getSchema(NAME, 0).getSchema().get(0).getName());
        PaimonExternalTable table = Mockito.mock(PaimonExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Assertions.assertEquals("id", table.getSchemaForSnapshot(empty, 0).getSchema().get(0).getName());
    }

    @Test
    void testRecreatedTableReusesSchemaId() throws Exception {
        append(1);
        PaimonCatalogCache cache = cache(ImmutableMap.of(SNAPSHOT_TTL, "0", SCHEMA_TTL, "-1"));
        PaimonExternalTable table = Mockito.mock(PaimonExternalTable.class, Mockito.CALLS_REAL_METHODS);
        PaimonSnapshot before = cache.getSnapshot(NAME).getSnapshot();
        Assertions.assertEquals("id", table.getSchemaForSnapshot(before, 0).getSchema().get(0).getName());
        recreateTable();
        append(2);
        PaimonSnapshotCacheValue result = cache.getSnapshot(NAME);
        PaimonSnapshot after = result.getSnapshot();
        Assertions.assertEquals(before.getSchemaId(), after.getSchemaId());
        Assertions.assertEquals(before.getSnapshotId(), after.getSnapshotId());
        Assertions.assertEquals("new_id", after.getTable().rowType().getFieldNames().get(0));
        Assertions.assertEquals("new_id", table.getSchemaForSnapshot(after, 0).getSchema().get(0).getName());
        Assertions.assertEquals(ImmutableSet.of("p=2"), result.getPartitionInfo().getNameToPartitionItem().keySet());
        Assertions.assertNotSame(before.getOwner(), after.getOwner());
        Assertions.assertEquals("new_id", cache.getTable(NAME).rowType().getFieldNames().get(0));
        cache.invalidate(NAME::equals);
        Assertions.assertEquals("id", table.getSchemaForSnapshot(before, 0).getSchema().get(0).getName());
        Assertions.assertEquals("new_id", table.getSchemaForSnapshot(after, 0).getSchema().get(0).getName());
    }

    @Test
    void testPinnedSchemaSurvivesInvalidationWithSchemaCacheDisabled() throws Exception {
        append(1);
        PaimonCatalogCache cache = cache(ImmutableMap.of(SNAPSHOT_TTL, "0", SCHEMA_TTL, "0"));
        PaimonSnapshot pinned = cache.getSnapshot(NAME).getSnapshot();
        cache.invalidate(NAME::equals);
        client.dropTable(ID, false);
        PaimonExternalTable table = Mockito.mock(PaimonExternalTable.class, Mockito.CALLS_REAL_METHODS);
        PaimonSchemaCacheValue schema = table.getSchemaForSnapshot(pinned, 0);
        Assertions.assertEquals("id", schema.getSchema().get(0).getName());
        Assertions.assertNotSame(schema, table.getSchemaForSnapshot(pinned, 0));
    }

    private void assertChildCount(PaimonCatalogCache cache, int count) {
        for (String field : Arrays.asList("snapshots", "schemas")) {
            LoadingCache<?, ?> children = Deencapsulation.getField(cache, field);
            children.cleanUp();
            Assertions.assertEquals(count, children.asMap().size(), field);
        }
    }

    @Test
    void testRetireChildrenOnTableExpiryAndRefresh() throws Exception {
        append(1);
        for (String ttl : Arrays.asList("1", "-1")) {
            PaimonCatalogCache cache = cache(ImmutableMap.of(TABLE_TTL, ttl, SNAPSHOT_TTL, "-1", SCHEMA_TTL, "-1"));
            PaimonSnapshot initial = cache.getSnapshot(NAME).getSnapshot();
            for (int i = 0; i < 3; i++) {
                seconds += TimeUnit.MINUTES.toSeconds(Config.external_cache_refresh_time_minutes) + 2;
                // Direct executor completes any refresh before the second lookup.
                cache.getSnapshot(NAME);
                PaimonSnapshot current = cache.getSnapshot(NAME).getSnapshot();
                Assertions.assertNotSame(initial.getOwner(), current.getOwner());
                assertChildCount(cache, 1);
            }
            cache.invalidate(NAME::equals);
            initial.getOwner().schema(0);
            assertChildCount(cache, 0);
        }
    }

    @Test
    void testTableTtlWithPrivilegedCatalog() throws Exception {
        PrivilegeManager manager = Mockito.mock(PrivilegeManager.class);
        PrivilegeChecker checker = Mockito.mock(PrivilegeChecker.class);
        Mockito.when(manager.getPrivilegeChecker()).thenReturn(checker);
        Catalog reader = CatalogFactory.createCatalog(CatalogContext.create(new Path(warehouse.toUri())));
        Catalog cached = reader instanceof CachingCatalog ? reader : new CachingCatalog(reader, new Options());
        try (Catalog privileged = new PrivilegedCatalog(cached, () -> manager)) {
            PaimonCatalogCache cache = new PaimonCatalogCache(privileged, PaimonExternalCatalog.PAIMON_FILESYSTEM,
                    auth, ImmutableMap.of(TABLE_TTL, "0"), executor, null);
            Assertions.assertEquals(2, cache.getTable(NAME).rowType().getFieldCount());
            client.alterTable(ID, SchemaChange.addColumn("extra", DataTypes.STRING()), false);
            FileStoreTable refreshed = (FileStoreTable) cache.getTable(NAME);
            Assertions.assertEquals(3, refreshed.rowType().getFieldCount());
            refreshed.newScan();
            Mockito.verify(checker).assertCanSelect(ID);
        }
    }

    @Test
    void testAccessExpiryAndTableGeneration() throws Exception {
        append(1);
        PaimonCatalogCache cache = cache(ImmutableMap.of(TABLE_TTL, "10", SNAPSHOT_TTL, "3", SCHEMA_TTL, "4"));
        PaimonSnapshotCacheValue first = cache.getSnapshot(NAME);
        PaimonSchemaCacheValue schema = first.getSnapshot().getOwner().schema(0);
        append(2);
        seconds = 2;
        Assertions.assertSame(first, cache.getSnapshot(NAME));
        seconds = 4;
        Assertions.assertSame(first, cache.getSnapshot(NAME));
        Assertions.assertNotSame(schema, first.getSnapshot().getOwner().schema(0));
        seconds = 8;
        PaimonSnapshotCacheValue second = cache.getSnapshot(NAME);
        Assertions.assertEquals(2, second.getSnapshot().getSnapshotId());
        Assertions.assertSame(first.getSnapshot().getOwner(), second.getSnapshot().getOwner());
        seconds = 19;
        Assertions.assertNotSame(second.getSnapshot().getOwner(), cache.getSnapshot(NAME).getSnapshot().getOwner());
    }

    @Test
    void testInheritedSnapshotTtlAndExplicitOverride() throws Exception {
        append(1);
        PaimonCatalogCache inherited = cache(ImmutableMap.of(TABLE_TTL, "3"));
        PaimonCatalogCache explicit = cache(ImmutableMap.of(TABLE_TTL, "3", SNAPSHOT_TTL, "-1"));
        PaimonSnapshotCacheValue first = inherited.getSnapshot(NAME);
        PaimonSnapshotCacheValue other = explicit.getSnapshot(NAME);
        append(2);
        seconds = 2;
        inherited.getTable(NAME);
        explicit.getTable(NAME);
        seconds = 4;
        Assertions.assertNotSame(first, inherited.getSnapshot(NAME));
        Assertions.assertSame(other, explicit.getSnapshot(NAME));
        seconds = 8;
        Assertions.assertNotSame(other, explicit.getSnapshot(NAME));
    }

    @Test
    void testDisabledTableAndSchemaPrecedence() throws Exception {
        append(1);
        PaimonCatalogCache disabled = cache(ImmutableMap.of(TABLE_TTL, "0", SNAPSHOT_TTL, "-1", SCHEMA_TTL, "-1"));
        PaimonSnapshot first = disabled.getSnapshot(NAME).getSnapshot();
        append(2);
        Assertions.assertEquals(2, disabled.getSnapshot(NAME).getSnapshot().getSnapshotId());
        Assertions.assertNotSame(first.getOwner().schema(0), first.getOwner().schema(0));
        PaimonCatalogCache legacy = cache(ImmutableMap.of(TABLE_TTL, "-1", ExternalCatalog.SCHEMA_CACHE_TTL_SECOND, "0"));
        PaimonSnapshot pinned = legacy.getSnapshot(NAME).getSnapshot();
        Assertions.assertNotSame(pinned.getOwner().schema(0), pinned.getOwner().schema(0));
        PaimonCatalogCache explicit = cache(ImmutableMap.of(SCHEMA_TTL, "-1", ExternalCatalog.SCHEMA_CACHE_TTL_SECOND, "0"));
        PaimonSnapshot retained = explicit.getSnapshot(NAME).getSnapshot();
        Assertions.assertSame(retained.getOwner().schema(0), retained.getOwner().schema(0));
    }

    @Test
    void testCatalogAlterRestoreAndInvalidation() throws Exception {
        PaimonExternalCatalog catalog = localCatalog(10, null);
        Assertions.assertNull(catalog.configuredCache());
        Map<String, String> settings = ImmutableMap.of(TABLE_TTL, "-1", SNAPSHOT_TTL, "-1", SCHEMA_TTL, "-1");
        catalog.modifyCatalogProps(settings);
        PaimonExternalCatalog restored = (PaimonExternalCatalog) GsonUtils.GSON.fromJson(
                GsonUtils.GSON.toJson(catalog), ExternalCatalog.class);
        Assertions.assertEquals("-1", restored.cacheProperties().get(SNAPSHOT_TTL));
        catalog.makeSureInitialized();
        PaimonMetadataCache manager = new PaimonMetadataCache(executor);
        append(1);
        PaimonSnapshotCacheValue first = manager.forCatalog(catalog).getSnapshot(NAME);
        append(2);
        manager.invalidateDbCache(10, "db");
        Assertions.assertSame(first, manager.forCatalog(catalog).getSnapshot(NAME));
        manager.invalidateDbCache(10, "local");
        Assertions.assertEquals(2, manager.forCatalog(catalog).getSnapshot(NAME).getSnapshot().getSnapshotId());
        append(3);
        catalog.modifyCatalogProps(ImmutableMap.of(SNAPSHOT_TTL, "0"));
        catalog.makeSureInitialized();
        Assertions.assertEquals(3, manager.forCatalog(catalog).getSnapshot(NAME).getSnapshot().getSnapshotId());
        PaimonCatalogCache current = manager.forCatalog(catalog);
        manager.invalidateCatalogCache(10);
        Assertions.assertNotSame(current, manager.forCatalog(catalog));
    }

    @Test
    void testCatalogRetirementReleasesChildren() throws Exception {
        append(1);
        PaimonExternalCatalog catalog = localCatalog(214, "-1");
        PaimonMetadataCache manager = new PaimonMetadataCache(executor);
        try {
            catalog.makeSureInitialized();
            PaimonCatalogCache first = manager.forCatalog(catalog);
            PaimonSnapshot held = first.getSnapshot(NAME).getSnapshot();
            first.getSnapshot(new NameMapping(10, "local", "another", "db", "t"));
            assertChildCount(first, 2);
            manager.invalidateCatalogCache(catalog.getId());
            assertChildCount(first, 0);
            LoadingCache<?, ?> tables = Deencapsulation.getField(first, "tables");
            Assertions.assertTrue(tables.asMap().isEmpty());
            Assertions.assertEquals("id", held.getOwner().schema(0).getSchema().get(0).getName());
            first.getSnapshot(NAME);
            assertChildCount(first, 0);
            Assertions.assertTrue(tables.asMap().isEmpty());
            PaimonCatalogCache second = manager.forCatalog(catalog);
            second.getSnapshot(NAME);
            catalog.modifyCatalogProps(ImmutableMap.of(SNAPSHOT_TTL, "0"));
            catalog.makeSureInitialized();
            Assertions.assertNotSame(second, manager.forCatalog(catalog));
            assertChildCount(second, 0);
        } finally {
            manager.invalidateCatalogCache(catalog.getId());
        }
    }

    @Test
    void testDropBeforeFirstCatalogAccess() throws Exception {
        append(1);
        Env env = Env.getCurrentEnv();
        PaimonExternalCatalog stale = localCatalog(216, "-1");
        // A reader holds the catalog object, but hasn't initialized the SDK when DROP runs.
        env.getCatalogMgr().replayDropCatalog(registered);
        Assertions.assertNull(env.getCatalogMgr().getCatalog(stale.getId()));
        PaimonMetadataCache manager = env.getExtMetaCacheMgr().getPaimonMetadataCache();
        Map<Long, PaimonCatalogCache> caches = Deencapsulation.getField(manager, "catalogCaches");
        PaimonExternalDatabase db = (PaimonExternalDatabase) stale.getDbOrAnalysisException("db");
        Assertions.assertThrows(CacheException.class, () -> db.getTableNullable("t").getFullSchema());
        Assertions.assertFalse(caches.containsKey(stale.getId()));

        // A delayed request must not replace a different registered object with the same id.
        env.getCatalogMgr().replayCreateCatalog(registered);
        PaimonExternalCatalog replacement = (PaimonExternalCatalog) env.getCatalogMgr().getCatalog(stale.getId());
        PaimonCatalogCache current = replacement.configuredCache();
        Assertions.assertThrows(CacheException.class, stale::configuredCache);
        Assertions.assertSame(current, replacement.configuredCache());
    }

    @Test
    void testCatalogLogReplayAndFailedAlter() throws Exception {
        CatalogMgr mgr = new CatalogMgr();
        CatalogLog create = new CatalogLog();
        create.setCatalogId(10);
        create.setCatalogName("test_ttl");
        create.setProps(new HashMap<>(ImmutableMap.of("type", "paimon", "warehouse", warehouse.toUri().toString(),
                TABLE_TTL, "30")));
        mgr.replayCreateCatalog(create);
        PaimonExternalCatalog catalog = (PaimonExternalCatalog) mgr.getCatalog(10);
        Assertions.assertEquals("30", catalog.cacheProperties().get(TABLE_TTL));
        CatalogLog alter = new CatalogLog();
        alter.setCatalogId(10);
        alter.setNewProps(ImmutableMap.of(SNAPSHOT_TTL, "0", SCHEMA_TTL, "-1"));
        mgr.replayAlterCatalogProps(alter, null, true);
        Assertions.assertEquals("0", catalog.cacheProperties().get(SNAPSHOT_TTL));
        Assertions.assertEquals("-1", catalog.cacheProperties().get(SCHEMA_TTL));
        Map<String, String> before = catalog.getProperties();
        alter.setNewProps(ImmutableMap.of(TABLE_TTL, "0", SNAPSHOT_TTL, "-2"));
        Assertions.assertThrows(DdlException.class, () -> mgr.replayAlterCatalogProps(alter, before, false));
        Assertions.assertEquals(before, catalog.getProperties());
        Assertions.assertEquals("30", catalog.cacheProperties().get(TABLE_TTL));
        Assertions.assertEquals("0", catalog.cacheProperties().get(SNAPSHOT_TTL));
    }

    @Test
    void testConcurrentCommitBetweenCaptureAndEnumeration() throws Exception {
        append(1);
        CountDownLatch captured = new CountDownLatch(1);
        CountDownLatch committed = new CountDownLatch(1);
        Catalog observed = Mockito.spy(client);
        FileStoreTable base = (FileStoreTable) writer;
        FileStoreTable watched = Mockito.spy(base);
        Mockito.doAnswer(invocation -> {
            captured.countDown();
            Assertions.assertTrue(committed.await(15, TimeUnit.SECONDS));
            return base.schemaManager();
        }).when(watched).schemaManager();
        Mockito.doReturn(watched).when(observed).getTable(ID);
        PaimonCatalogCache cache = new PaimonCatalogCache(observed, PaimonExternalCatalog.PAIMON_FILESYSTEM,
                auth, ImmutableMap.of(SNAPSHOT_TTL, "0"), executor, null);
        ExecutorService reader = Executors.newSingleThreadExecutor();
        try {
            Future<PaimonSnapshotCacheValue> first = reader.submit(() -> cache.getSnapshot(NAME));
            Assertions.assertTrue(captured.await(15, TimeUnit.SECONDS));
            append(2);
            committed.countDown();
            PaimonSnapshotCacheValue pinned = first.get(15, TimeUnit.SECONDS);
            Assertions.assertEquals(1, pinned.getSnapshot().getSnapshotId());
            Assertions.assertEquals(ImmutableSet.of("p=1"), pinned.getPartitionInfo().getNameToPartition().keySet());
            Assertions.assertEquals(2, cache.getSnapshot(NAME).getSnapshot().getSnapshotId());
            Mockito.verify(observed, Mockito.never()).listPartitions(ID);
        } finally {
            committed.countDown();
            reader.shutdownNow();
        }
    }

    @Test
    void testPreparedSelectRebindsOnlyBetweenExecutions() throws Exception {
        PaimonCatalogCache cache = cache(ImmutableMap.of(SNAPSHOT_TTL, "0"));
        PaimonExternalTable source = Mockito.mock(PaimonExternalTable.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(source.usesCatalogCacheTtl()).thenReturn(true);
        Mockito.when(source.getName()).thenReturn("t");
        Mockito.when(source.getDatabase().getFullName()).thenReturn("db");
        Mockito.when(source.getDatabase().getCatalog().getName()).thenReturn("test");
        Mockito.when(source.loadSnapshot(Mockito.any(), Mockito.any()))
                .thenAnswer(ignored -> new PaimonMvccSnapshot(cache.getSnapshot(NAME)));
        ConnectContext context = new ConnectContext();
        try (StatementContext statement = new StatementContext(context, null)) {
            context.setStatementContext(statement);
            PrepareCommand prepare = new PrepareCommand("1", Mockito.mock(LogicalPlan.class),
                    Collections.emptyList(), null);
            context.addPreparedStatementContext("1", new PreparedStatementContext(prepare, context, statement, ""));
            StmtExecutor executor = Mockito.mock(StmtExecutor.class);
            Mockito.when(executor.getContext()).thenReturn(context);
            Mockito.doAnswer(ignored -> {
                statement.getTables().put(Arrays.asList("test", "db", "t"), source);
                statement.loadSnapshot(source, Optional.empty(), Optional.empty());
                return null;
            }).when(executor).execute();
            ExecuteCommand execute = new ExecuteCommand("1", prepare, statement);
            append(1);
            execute.run(context, executor);
            PaimonMvccSnapshot first = (PaimonMvccSnapshot) statement.getSnapshot(source).get();
            append(2);
            statement.loadSnapshot(source, Optional.empty(), Optional.empty());
            Assertions.assertSame(first, statement.getSnapshot(source).get());
            execute.run(context, executor);
            PaimonMvccSnapshot second = (PaimonMvccSnapshot) statement.getSnapshot(source).get();
            Assertions.assertEquals(1L, first.getSnapshotCacheValue().getSnapshot().getSnapshotId());
            Assertions.assertEquals(2L, second.getSnapshotCacheValue().getSnapshot().getSnapshotId());
            Mockito.verify(source, Mockito.times(2)).loadSnapshot(Mockito.any(), Mockito.any());
        }
    }

    @Test
    void testSdkFillCannotRaceNewGeneration() throws Exception {
        for (String ttl : Arrays.asList("-1", "0")) {
            client.alterTable(ID, SchemaChange.setOption("reader-label", "old"), false);
            CountDownLatch loaded = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            CountDownLatch started = new CountDownLatch(1);
            AtomicInteger loads = new AtomicInteger();
            Catalog underlying = Mockito.spy(DelegateCatalog.rootCatalog(client));
            Mockito.doAnswer(invocation -> {
                Table result = (Table) invocation.callRealMethod();
                if (loads.incrementAndGet() == 1) {
                    loaded.countDown();
                    Assertions.assertTrue(release.await(15, TimeUnit.SECONDS));
                }
                return result;
            }).when(underlying).getTable(ID);
            CachingCatalog sdk = new CachingCatalog(underlying, new Options());
            PrivilegeManager manager = Mockito.mock(PrivilegeManager.class);
            Mockito.when(manager.getPrivilegeChecker()).thenReturn(Mockito.mock(PrivilegeChecker.class));
            Catalog privileged = new PrivilegedCatalog(sdk, () -> manager);
            PaimonCatalogCache cache = new PaimonCatalogCache(privileged, PaimonExternalCatalog.PAIMON_FILESYSTEM,
                    auth, ImmutableMap.of(TABLE_TTL, ttl), executor, null);
            ExecutorService readers = Executors.newFixedThreadPool(2);
            try {
                Future<Table> old = readers.submit(() -> cache.getTable(NAME));
                Assertions.assertTrue(loaded.await(15, TimeUnit.SECONDS));
                client.alterTable(ID, SchemaChange.setOption("reader-label", "new"), false);
                cache.invalidate(NAME::equals);
                Future<Table> fresh = readers.submit(() -> {
                    started.countDown();
                    return cache.getTable(NAME);
                });
                Assertions.assertTrue(started.await(15, TimeUnit.SECONDS));
                // The new SDK miss must wait for the old getTable + put before invalidating.
                Assertions.assertThrows(TimeoutException.class, () -> fresh.get(300, TimeUnit.MILLISECONDS));
                release.countDown();
                Assertions.assertEquals("old", old.get(15, TimeUnit.SECONDS).options().get("reader-label"));
                Assertions.assertEquals("new", fresh.get(15, TimeUnit.SECONDS).options().get("reader-label"));
                Assertions.assertEquals(2, loads.get());
                Assertions.assertEquals("new", cache.getTable(NAME).options().get("reader-label"));
            } finally {
                release.countDown();
                readers.shutdownNow();
            }
        }
    }

    @Test
    void testAlterBeforeFirstCachePublication() throws Exception {
        PaimonExternalCatalog catalog = localCatalog(228, "-1");
        catalog.makeSureInitialized();
        PaimonMetadataCache manager = new PaimonMetadataCache(executor);
        // Replay ALTER after the reader has initialized the SDK, just before cache registration.
        ConcurrentMap<Long, PaimonCatalogCache> caches = Mockito.spy(new ConcurrentHashMap<>());
        Deencapsulation.setField(manager, "catalogCaches", caches);
        AtomicInteger attempts = new AtomicInteger();
        Mockito.doAnswer(invocation -> {
            Assertions.assertFalse(Thread.holdsLock(catalog));
            if (attempts.getAndIncrement() == 0) {
                catalog.modifyCatalogProps(ImmutableMap.of(SNAPSHOT_TTL, "0"));
            }
            return invocation.callRealMethod();
        }).when(caches).compute(Mockito.eq(catalog.getId()), Mockito.any());
        PaimonCatalogCache active = manager.forCatalog(catalog);
        Assertions.assertSame(active, manager.forCatalog(catalog));
        append(1);
        Assertions.assertEquals(1, active.getSnapshot(NAME).getSnapshot().getSnapshotId());
        append(2);
        Assertions.assertEquals(2, active.getSnapshot(NAME).getSnapshot().getSnapshotId());
    }

    @Test
    void testAlterEnablesTtlBeforeSdkRead() throws Exception {
        client.alterTable(ID, SchemaChange.updateComment("old"), false);
        PaimonExternalCatalog catalog = Mockito.spy(localCatalog(217, null));
        CountDownLatch reset = new CountDownLatch(1);
        CountDownLatch loaded = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Catalog reader = Mockito.spy(DelegateCatalog.rootCatalog(client));
        Mockito.doAnswer(invocation -> {
            Table result = (Table) invocation.callRealMethod();
            if (loaded.getCount() > 0) {
                loaded.countDown();
                Assertions.assertTrue(release.await(15, TimeUnit.SECONDS));
            }
            return result;
        }).when(reader).getTable(ID);
        CachingCatalog sdk = new CachingCatalog(reader, new Options());
        Mockito.doReturn(sdk).when(catalog).createCatalog();
        // Pause ALTER after the catalog monitor is released. A lookup can already use the new SDK.
        Mockito.doAnswer(invocation -> {
            invocation.callRealMethod();
            reset.countDown();
            Assertions.assertTrue(loaded.await(15, TimeUnit.SECONDS));
            return null;
        }).when(catalog).onRefreshCache(false);
        ExecutorService readers = Executors.newFixedThreadPool(2);
        try {
            Future<?> alter = readers.submit(() -> catalog.modifyCatalogProps(ImmutableMap.of(SNAPSHOT_TTL, "0")));
            Assertions.assertTrue(reset.await(15, TimeUnit.SECONDS));
            Future<Boolean> lookup = readers.submit(() -> catalog.tableExist(null, "db", "t"));
            alter.get(15, TimeUnit.SECONDS);
            client.alterTable(ID, SchemaChange.updateComment("new"), false);
            PaimonCatalogCache cache = new PaimonCatalogCache(sdk, PaimonExternalCatalog.PAIMON_FILESYSTEM,
                    auth, catalog.cacheProperties(), executor, null);
            CountDownLatch started = new CountDownLatch(1);
            Future<Table> fresh = readers.submit(() -> {
                started.countDown();
                return cache.getTable(NAME);
            });
            Assertions.assertTrue(started.await(15, TimeUnit.SECONDS));
            Assertions.assertThrows(TimeoutException.class, () -> fresh.get(300, TimeUnit.MILLISECONDS));
            release.countDown();
            Assertions.assertTrue(lookup.get(15, TimeUnit.SECONDS));
            Assertions.assertEquals("new", fresh.get(15, TimeUnit.SECONDS).comment().get());
            Assertions.assertEquals("new", sdk.getTable(ID).comment().get());
        } finally {
            release.countDown();
            readers.shutdownNow();
            catalog.onClose();
        }
    }

    @Test
    void testRefreshRetiresInFlightTableLoad() throws Exception {
        append(1);
        // This case isolates FE invalidation from CachingCatalog's serialized SDK fills.
        Catalog observed = Mockito.spy(DelegateCatalog.rootCatalog(client));
        Table fresh = writer.copy(Collections.singletonMap("reader-label", "new"));
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Mockito.doAnswer(invocation -> {
            loading.countDown();
            Assertions.assertTrue(release.await(15, TimeUnit.SECONDS));
            return writer;
        }).doReturn(fresh).when(observed).getTable(ID);
        PaimonCatalogCache cache = new PaimonCatalogCache(observed, PaimonExternalCatalog.PAIMON_FILESYSTEM,
                auth, ImmutableMap.of(TABLE_TTL, "-1"), executor, null);
        ExecutorService reader = Executors.newSingleThreadExecutor();
        try {
            Future<PaimonSnapshotCacheValue> old = reader.submit(() -> cache.getSnapshot(NAME));
            Assertions.assertTrue(loading.await(15, TimeUnit.SECONDS));
            cache.invalidate(NAME::equals);
            // Publish the replacement table before the old load returns. Two snapshot keys
            // can share a Caffeine hash bin, so never make the latch depend on the second fill.
            Assertions.assertSame(fresh, cache.getTable(NAME));
            release.countDown();
            PaimonSnapshotCacheValue previous = old.get(15, TimeUnit.SECONDS);
            assertChildCount(cache, 0);
            Assertions.assertSame(fresh, cache.getTable(NAME));
            PaimonSnapshotCacheValue current = cache.getSnapshot(NAME);
            Assertions.assertNotSame(current.getSnapshot().getOwner(), previous.getSnapshot().getOwner());
            Assertions.assertSame(current, cache.getSnapshot(NAME));
            assertChildCount(cache, 1);
            Mockito.verify(observed, Mockito.times(2)).getTable(ID);
        } finally {
            release.countDown();
            reader.shutdownNow();
        }
    }

    @Test
    void testDroppedTableDoesNotTruncateTableStatus() throws Exception {
        client.createTable(Identifier.create("db", "u"), Schema.newBuilder().column("v", DataTypes.INT())
                .build(), false);
        Env env = Env.getCurrentEnv();
        CatalogLog log = new CatalogLog();
        log.setCatalogId(12130);
        log.setCatalogName("ttl_status");
        log.setProps(new HashMap<>(ImmutableMap.of("type", "paimon", "warehouse", warehouse.toUri().toString(),
                "use_meta_cache", "true", SNAPSHOT_TTL, "0")));
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.setEnv(env);
        context.setCurrentUserIdentity(UserIdentity.ROOT);
        context.setQualifiedUser("root");
        context.setThreadLocalInfo();
        env.getCatalogMgr().replayCreateCatalog(log);
        try {
            PaimonExternalCatalog catalog = (PaimonExternalCatalog) env.getCatalogMgr().getCatalog(log.getCatalogId());
            PaimonExternalDatabase db = (PaimonExternalDatabase) catalog.getDbOrAnalysisException("db");
            List<PaimonExternalTable> tables = db.getTables();
            Assertions.assertEquals(2, tables.size());
            // Even an already cached comment must not keep a dropped table visible.
            tables.get(0).getComment();
            client.dropTable(Identifier.create("db", tables.get(0).getName()), false);
            String remaining = tables.get(1).getName();
            TGetTablesParams params = new TGetTablesParams();
            params.setCatalog(log.getCatalogName());
            params.setDb("db");
            params.setCurrentUserIdent(UserIdentity.ROOT.toThrift());
            FrontendServiceImpl service = new FrontendServiceImpl(null);
            for (String projection : Arrays.asList("TABLE_NAME", "TABLE_COMMENT", null, "UPDATE_TIME")) {
                params.setRequiredColumns(projection == null ? null : ImmutableSet.of(projection));
                List<TTableStatus> status = service.listTableStatus(params).getTables();
                Assertions.assertEquals(1, status.size(), projection);
                Assertions.assertEquals(remaining, status.get(0).getName());
            }
            ShowTableStatusStmt show = new ShowTableStatusStmt(log.getCatalogName(), "db", null, null);
            List<List<String>> rows = new ShowExecutor(context, show).execute().getResultRows();
            Assertions.assertEquals(1, rows.size());
            Assertions.assertEquals(remaining, rows.get(0).get(0));

            // An unavailable catalog is not a dropped table. Only requests that need the
            // comment should try to load the SDK table and surface the failure.
            Catalog unavailable = Mockito.mock(Catalog.class);
            Mockito.when(unavailable.listTables("db")).thenReturn(Collections.singletonList(remaining));
            Mockito.when(unavailable.getTable(Mockito.any())).thenThrow(new IllegalStateException("unavailable"));
            catalog.catalog = unavailable;
            Assertions.assertTrue(service.listTableStatus(params).getTables().stream()
                    .anyMatch(row -> remaining.equals(row.getName())));
            Mockito.verify(unavailable).listTables("db");
            Mockito.verify(unavailable, Mockito.never()).getTable(Mockito.any());
            params.setRequiredColumns(Collections.singleton("TABLE_COMMENT"));
            Assertions.assertThrows(TException.class, () -> service.listTableStatus(params));
            Assertions.assertThrows(CacheException.class, () -> new ShowExecutor(context, show).execute());
            Mockito.when(unavailable.listTables("db")).thenThrow(new IllegalStateException("list failed"));
            params.setRequiredColumns(Collections.singleton("TABLE_NAME"));
            Assertions.assertThrows(TException.class, () -> service.listTableStatus(params));
            Assertions.assertThrows(CacheException.class, () -> new ShowExecutor(context, show).execute());
        } finally {
            env.getCatalogMgr().replayDropCatalog(log);
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    void testSchemaUpdateTimeTracksLoadsOnly() throws Exception {
        append(1);
        PaimonExternalCatalog catalog = localCatalog(213, "0");
        PaimonExternalDatabase db = (PaimonExternalDatabase) catalog.getDbOrAnalysisException("db");
        PaimonExternalTable table = db.getTableNullable("t");
        long start = System.currentTimeMillis();
        PaimonMvccSnapshot first = (PaimonMvccSnapshot) table.loadSnapshot(Optional.empty(), Optional.empty());
        long loaded = table.getUpdateTime();
        Assertions.assertTrue(loaded >= start);
        Assertions.assertEquals(2, table.getFullSchema().size());
        Assertions.assertEquals(loaded, table.getUpdateTime());
        client.alterTable(ID, SchemaChange.addColumn("extra", DataTypes.STRING()), false);
        long changed = System.currentTimeMillis();
        Assertions.assertEquals(3, table.getFullSchema().size());
        long updated = table.getUpdateTime();
        Assertions.assertTrue(updated >= changed);
        table.getSchemaForSnapshot(first.getSnapshotCacheValue().getSnapshot(), 0);
        Assertions.assertEquals(updated, table.getUpdateTime());
        // A fixed timestamp also catches accidental updates within the same millisecond.
        table.setUpdateTime(1L);
        table.getSchemaForSnapshot(first.getSnapshotCacheValue().getSnapshot(), 0);
        Assertions.assertEquals(1L, table.getUpdateTime());
    }

    private PaimonExternalCatalog localCatalog(long id, String snapshotTtl) throws Exception {
        Map<String, String> props = new HashMap<>();
        props.put("type", "paimon");
        props.put("warehouse", warehouse.toUri().toString());
        props.put("use_meta_cache", "true");
        if (snapshotTtl != null) {
            props.put(TABLE_TTL, "-1");
            props.put(SNAPSHOT_TTL, snapshotTtl);
        }
        registered = new CatalogLog();
        registered.setCatalogId(id);
        registered.setCatalogName("ttl_files_" + id);
        registered.setProps(props);
        CatalogMgr mgr = Env.getCurrentEnv().getCatalogMgr();
        mgr.replayCreateCatalog(registered);
        PaimonExternalCatalog catalog = (PaimonExternalCatalog) mgr.getCatalog(id);
        catalog.checkProperties();
        return catalog;
    }

    @Test
    void testDorisCatalogWithLocalWarehouse() throws Exception {
        PaimonExternalCatalog catalog = localCatalog(212, "-1");
        append(1);
        PaimonExternalDatabase db = (PaimonExternalDatabase) catalog.getDbOrAnalysisException("db");
        PaimonExternalTable table = db.getTableNullable("t");
        Assertions.assertNotNull(table);
        Assertions.assertEquals(2, table.getFullSchema().size());
        PaimonMvccSnapshot first = (PaimonMvccSnapshot) table.loadSnapshot(Optional.empty(), Optional.empty());
        append(2);
        Assertions.assertSame(first.getSnapshotCacheValue(),
                ((PaimonMvccSnapshot) table.loadSnapshot(Optional.empty(), Optional.empty())).getSnapshotCacheValue());
        catalog.modifyCatalogProps(ImmutableMap.of(SNAPSHOT_TTL, "0"));
        PaimonMvccSnapshot second = (PaimonMvccSnapshot) table.loadSnapshot(Optional.empty(), Optional.empty());
        Assertions.assertEquals(1, table.getNameToPartitionItems(Optional.of(first)).size());
        Assertions.assertEquals(2, table.getNameToPartitionItems(Optional.of(second)).size());
        append(3);
        Assertions.assertEquals(3, table.getNameToPartitionItems(Optional.empty()).size());
    }

    @Test
    void testIncrementalReadAfterSchemaChange() throws Exception {
        client.alterTable(ID, SchemaChange.setOption("file.format", "parquet"), false);
        writer = client.getTable(ID);
        append(1);
        PaimonExternalCatalog catalog = localCatalog(218, "30");
        PaimonExternalDatabase db = (PaimonExternalDatabase) catalog.getDbOrAnalysisException("db");
        PaimonExternalTable table = db.getTableNullable("t");
        PaimonSnapshot first = loadStatementSnapshot(table);
        client.alterTable(ID, SchemaChange.addColumn("extra", DataTypes.INT()), false);
        writer = client.getTable(ID);
        BatchWriteBuilder builder = writer.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(2, 2, 3));
            commit.commit(write.prepareCommit());
        }
        Map<String, String> range = ImmutableMap.of("startSnapshotId", "1", "endSnapshotId", "2");
        TableScanParams params = new TableScanParams("incr", range, null);
        PaimonMvccSnapshot mvcc = (PaimonMvccSnapshot) table.loadSnapshot(Optional.empty(), Optional.of(params));
        PaimonSnapshot incremental = mvcc.getSnapshotCacheValue().getSnapshot();
        Table scan = incremental.getTable().copy(PaimonScanNode.validateIncrementalReadParams(range));
        DataSplit split = (DataSplit) scan.newReadBuilder().withProjection(new int[] {0}).newScan()
                .plan().splits().get(0);
        long fileId = split.convertToRawFiles().get().get(0).schemaId();
        Assertions.assertEquals(first.getSchemaId() + 1, fileId);
        Assertions.assertEquals(fileId, incremental.getSchemaId());
        Assertions.assertEquals("extra", table.getSchemaForSnapshot(incremental, fileId).getSchema().get(2).getName());
        // A self-join may already have bound the ordinary scan's older statement snapshot.
        Assertions.assertEquals("extra",
                table.getSchemaForSnapshot(first, fileId, params).getSchema().get(2).getName());
        Assertions.assertThrows(CacheException.class, () -> table.getSchemaForSnapshot(first, fileId));
        Assertions.assertEquals(2, table.getSchemaForSnapshot(first, first.getSchemaId()).getSchema().size());

        // A recreated table may reuse both ids. Never accept its new file under the old capture.
        recreateTable();
        client.alterTable(ID, SchemaChange.addColumn("replaced", DataTypes.STRING()), false);
        client.alterTable(ID, SchemaChange.addColumn("another", DataTypes.STRING()), false);
        Assertions.assertThrows(CacheException.class, () -> table.getSchemaForSnapshot(first, fileId, params));
    }

    @Test
    void testSdkPartitionCacheWithSnapshotTtl() throws Exception {
        append(1);
        PaimonExternalCatalog catalog = localCatalog(219, null);
        catalog.modifyCatalogProps(ImmutableMap.of("paimon.cache.partition.max-num", "100"));
        Assertions.assertEquals("100", catalog.getPaimonOptionsMap().get("cache.partition.max-num"));
        catalog.modifyCatalogProps(ImmutableMap.of(SNAPSHOT_TTL, "0"));
        catalog.makeSureInitialized();
        // Exercise the REST path with a real SDK CachingCatalog and a local partition provider.
        PaimonCatalogCache cache = new PaimonCatalogCache(catalog.catalog, PaimonExternalCatalog.PAIMON_REST,
                auth, catalog.cacheProperties(), executor, null);
        Assertions.assertEquals(1, cache.getSnapshot(NAME).getPartitionInfo().getNameToPartition().size());
        append(2);
        PaimonSnapshotCacheValue current = cache.getSnapshot(NAME);
        Assertions.assertEquals(2, current.getSnapshot().getSnapshotId());
        Assertions.assertEquals(2, current.getSnapshot().getTable().newReadBuilder().newScan().plan().splits().size());
        Assertions.assertEquals(ImmutableSet.of("p=1", "p=2"),
                current.getPartitionInfo().getNameToPartition().keySet());
        Assertions.assertEquals("100", catalog.getProperties().get("paimon.cache.partition.max-num"));
    }

    private PaimonSnapshot loadVersion(PaimonExternalTable table, String version) {
        TableSnapshot spec = new TableSnapshot(version, TableSnapshot.VersionType.VERSION);
        PaimonMvccSnapshot snapshot = (PaimonMvccSnapshot) table.loadSnapshot(Optional.of(spec), Optional.empty());
        return snapshot.getSnapshotCacheValue().getSnapshot();
    }

    @Test
    void testTimeTravelSchemaSurvivesOrdinaryRefresh() throws Exception {
        append(1);
        writer.createTag("before", 1L);
        PaimonExternalCatalog catalog = localCatalog(220, "0");
        PaimonExternalDatabase db = (PaimonExternalDatabase) catalog.getDbOrAnalysisException("db");
        PaimonExternalTable table = db.getTableNullable("t");
        loadStatementSnapshot(table);
        PaimonSnapshot old = loadVersion(table, "1");
        PaimonSnapshot tag = loadVersion(table, "before");
        recreateTable();
        append(2);
        // A new ordinary statement can replace the active cache while a versioned scan plans.
        PaimonSnapshot current = loadStatementSnapshot(table);
        Assertions.assertEquals("new_id", table.getSchemaForSnapshot(current, 0).getSchema().get(0).getName());
        for (PaimonSnapshot pinned : Arrays.asList(old, tag)) {
            Assertions.assertEquals("id", pinned.getTable().rowType().getFieldNames().get(0));
            Assertions.assertEquals("id", table.getSchemaForSnapshot(pinned, 0).getSchema().get(0).getName());
        }
    }

    @Test
    void testTimeTravelWithReusedSnapshotNumber() throws Exception {
        append(1);
        append(2);
        PaimonExternalCatalog catalog = localCatalog(221, "0");
        PaimonExternalDatabase db = (PaimonExternalDatabase) catalog.getDbOrAnalysisException("db");
        PaimonExternalTable table = db.getTableNullable("t");
        Assertions.assertEquals(2L, loadVersion(table, "2").getSnapshotId());
        writer.rollbackTo(1);
        append(3);
        PaimonSnapshot latest = loadVersion(table, "2");
        Assertions.assertEquals(ImmutableSet.of(1, 3), latest.getTable().newReadBuilder().newScan().plan()
                .splits().stream().map(split -> ((DataSplit) split).partition().getInt(0)).collect(Collectors.toSet()));
    }

    @Test
    void testBranchDoesNotShareMainSchemaIds() throws Exception {
        append(1);
        writer.createTag("base", 1L);
        writer.createBranch("exp", "base");
        client.alterTable(new Identifier("db", "t", "exp"), SchemaChange.addColumn("exp_col", DataTypes.INT()), false);
        client.alterTable(ID, SchemaChange.addColumn("main_col", DataTypes.INT()), false);
        PaimonExternalCatalog catalog = localCatalog(222, "0");
        PaimonExternalDatabase db = (PaimonExternalDatabase) catalog.getDbOrAnalysisException("db");
        PaimonExternalTable table = db.getTableNullable("t");
        PaimonSnapshot main = loadStatementSnapshot(table);
        TableScanParams params = new TableScanParams("branch", ImmutableMap.of("name", "exp"), null);
        PaimonMvccSnapshot mvcc = (PaimonMvccSnapshot) table.loadSnapshot(Optional.empty(), Optional.of(params));
        PaimonSnapshot branch = mvcc.getSnapshotCacheValue().getSnapshot();
        Assertions.assertEquals(main.getSchemaId(), branch.getSchemaId());
        Assertions.assertEquals("exp_col", table.getSchemaForSnapshot(branch, 1).getSchema().get(2).getName());
        Assertions.assertEquals("main_col", table.getSchemaForSnapshot(main, 1).getSchema().get(2).getName());

        // An SDK cache hit can predate a branch-only change. Reload the branch, not main.
        client.alterTable(new Identifier("db", "t", "exp"), SchemaChange.addColumn("exp2", DataTypes.INT()), false);
        PaimonMvccSnapshot next = (PaimonMvccSnapshot) table.loadSnapshot(Optional.empty(), Optional.of(params));
        PaimonSnapshot changed = next.getSnapshotCacheValue().getSnapshot();
        Assertions.assertEquals("exp2", table.getSchemaForSnapshot(changed, 2).getSchema().get(3).getName());
        Assertions.assertEquals(3, table.getSchemaForSnapshot(branch, 1).getSchema().size());
        Assertions.assertEquals("main_col", table.getFullSchema().get(2).getName());
    }

    @Test
    void testUnconfiguredStatusPreservesLegacyComment() throws Exception {
        client.alterTable(ID, SchemaChange.updateComment("unchanged"), false);
        PaimonExternalCatalog catalog = localCatalog(223, null);
        TGetTablesParams params = new TGetTablesParams();
        params.setCatalog(catalog.getName());
        params.setDb("db");
        params.setCurrentUserIdent(UserIdentity.ROOT.toThrift());
        params.setRequiredColumns(ImmutableSet.of("TABLE_NAME"));
        List<TTableStatus> status = new FrontendServiceImpl(null).listTableStatus(params).getTables();
        Assertions.assertEquals(1, status.size());
        Assertions.assertEquals("unchanged", status.get(0).getComment());
    }

    @Test
    void testReusedHistoricalFileSchemaAfterRecreate() throws Exception {
        append(1);
        client.alterTable(ID, SchemaChange.addColumn("extra", DataTypes.INT()), false);
        PaimonExternalCatalog catalog = localCatalog(224, "0");
        PaimonExternalDatabase db = (PaimonExternalDatabase) catalog.getDbOrAnalysisException("db");
        PaimonExternalTable table = db.getTableNullable("t");
        PaimonSnapshot before = loadStatementSnapshot(table);
        Assertions.assertEquals("id", table.getSchemaForSnapshot(before, 0).getSchema().get(0).getName());
        recreateTable();
        append(1);
        client.alterTable(ID, SchemaChange.addColumn("extra", DataTypes.INT()), false);
        writer = client.getTable(ID);
        BatchWriteBuilder builder = writer.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(2, 2, 3));
            commit.commit(write.prepareCommit());
        }
        PaimonSnapshot current = loadVersion(table, "2");
        Assertions.assertEquals(1, current.getSchemaId());
        Assertions.assertEquals("new_id", table.getSchemaForSnapshot(current, 0).getSchema().get(0).getName());
    }

    @Test
    void testUncachedTableUpdateTimeTracksCapture() throws Exception {
        append(1);
        PaimonExternalCatalog catalog = localCatalog(225, "0");
        catalog.modifyCatalogProps(ImmutableMap.of(TABLE_TTL, "0"));
        PaimonExternalDatabase db = (PaimonExternalDatabase) catalog.getDbOrAnalysisException("db");
        PaimonExternalTable table = db.getTableNullable("t");
        PaimonSnapshot old = loadStatementSnapshot(table);
        Assertions.assertTrue(table.getUpdateTime() > 0);
        Env.getCurrentEnv().getExtMetaCacheMgr().invalidateTableCache(table);
        table.setUpdateTime(1L);
        table.getSchemaForSnapshot(old, old.getSchemaId());
        Assertions.assertEquals(1L, table.getUpdateTime());
        loadStatementSnapshot(table);
        Assertions.assertTrue(table.getUpdateTime() > 1L);
    }

    @Test
    void testEmptyMainWithFallbackBranch() throws Exception {
        writer.createBranch("archive");
        Table main = writer;
        writer = ((FileStoreTable) main).switchToBranch("archive");
        append(7);
        client.alterTable(ID, SchemaChange.setOption("scan.fallback-branch", "archive"), false);
        PaimonExternalCatalog catalog = localCatalog(226, "0");
        PaimonExternalDatabase db = (PaimonExternalDatabase) catalog.getDbOrAnalysisException("db");
        PaimonExternalTable table = db.getTableNullable("t");
        PaimonSnapshotCacheValue first = ((PaimonMvccSnapshot) table.loadSnapshot(
                Optional.empty(), Optional.empty())).getSnapshotCacheValue();
        PaimonSnapshot pinned = first.getSnapshot();
        Assertions.assertEquals(PaimonSnapshot.INVALID_SNAPSHOT_ID, pinned.getSnapshotId());
        Assertions.assertFalse(pinned.isEmptyAtCapture());
        Assertions.assertEquals(ImmutableSet.of("p=7"), first.getPartitionInfo().getNameToPartition().keySet());
        append(8);
        writer = main;
        append(9);
        Assertions.assertEquals(1, pinned.getTable().newReadBuilder().newScan().plan().splits().size());
        PaimonSnapshotCacheValue combined = ((PaimonMvccSnapshot) table.loadSnapshot(
                Optional.empty(), Optional.empty())).getSnapshotCacheValue();
        Assertions.assertEquals(ImmutableSet.of("p=7", "p=8", "p=9"),
                combined.getPartitionInfo().getNameToPartition().keySet());
        Assertions.assertEquals(3, combined.getSnapshot().getTable().newReadBuilder().newScan().plan().splits().size());
    }

    private void assertPartitions(PaimonSnapshot pinned, Integer... expected) {
        Assertions.assertEquals(Arrays.asList(expected), pinned.getTable().newReadBuilder().newScan().plan()
                .splits().stream().map(split -> ((DataSplit) split).partition().getInt(0))
                .sorted().collect(Collectors.toList()));
    }

    @Test
    void testVersionAndTagReloadChangedFallback() throws Exception {
        append(1);
        PaimonExternalCatalog catalog = localCatalog(229, "0");
        PaimonExternalTable table = ((PaimonExternalDatabase) catalog.getDbOrAnalysisException("db"))
                .getTableNullable("t");
        PaimonSnapshot old = loadStatementSnapshot(table);
        writer.createBranch("archive");
        writer = ((FileStoreTable) writer).switchToBranch("archive");
        append(7);
        client.alterTable(ID, SchemaChange.setOption("scan.fallback-branch", "archive"), false);
        writer = client.getTable(ID);
        append(9);
        writer.createTag("combined", 2L);
        // No ordinary read or REFRESH between the option change and either versioned read.
        assertPartitions(loadVersion(table, "combined"), 1, 7, 9);
        assertPartitions(loadVersion(table, "2"), 1, 7, 9);
        assertPartitions(old, 1);
    }

    @Test
    void testVersionUsesRecreatedTableOptions() throws Exception {
        append(1);
        PaimonExternalCatalog catalog = localCatalog(230, "0");
        PaimonExternalTable table = ((PaimonExternalDatabase) catalog.getDbOrAnalysisException("db"))
                .getTableNullable("t");
        loadStatementSnapshot(table);
        client.dropTable(ID, false);
        client.createTable(ID, Schema.newBuilder().column("id", DataTypes.INT()).column("p", DataTypes.INT())
                .partitionKeys("p").option("file.format", "avro").option("write-only", "true").build(), false);
        writer = client.getTable(ID);
        writer.createBranch("archive");
        writer = ((FileStoreTable) writer).switchToBranch("archive");
        append(7);
        client.alterTable(ID, SchemaChange.setOption("scan.fallback-branch", "archive"), false);
        writer = client.getTable(ID);
        append(9);
        assertPartitions(loadVersion(table, "1"), 7, 9);
    }

    @Test
    void testEmptyFallbackDoesNotHideMain() throws Exception {
        writer.createBranch("archive");
        Table archive = ((FileStoreTable) writer).switchToBranch("archive");
        client.alterTable(ID, SchemaChange.setOption("scan.fallback-branch", "archive"), false);
        writer = client.getTable(ID);
        append(9);
        PaimonExternalCatalog catalog = localCatalog(231, "0");
        PaimonExternalTable table = ((PaimonExternalDatabase) catalog.getDbOrAnalysisException("db"))
                .getTableNullable("t");
        Assertions.assertEquals(2, table.getFullSchema().size());
        Assertions.assertEquals(ImmutableSet.of("p=9"), table.getNameToPartitionItems(Optional.empty()).keySet());
        PaimonSnapshot first = loadStatementSnapshot(table);
        PaimonSnapshot version = loadVersion(table, "1");
        Table main = writer;
        writer = archive;
        append(7);
        writer = main;
        append(10);
        assertPartitions(first, 9);
        assertPartitions(version, 9);
        assertPartitions(loadStatementSnapshot(table), 7, 9, 10);
    }

    @Test
    void testEmptyFallbackRetainsPrivilegeChecks() throws Exception {
        writer.createBranch("archive");
        client.alterTable(ID, SchemaChange.setOption("scan.fallback-branch", "archive"), false);
        writer = client.getTable(ID);
        append(9);
        PrivilegeManager manager = Mockito.mock(PrivilegeManager.class);
        PrivilegeChecker checker = Mockito.mock(PrivilegeChecker.class);
        Mockito.when(manager.getPrivilegeChecker()).thenReturn(checker);
        Catalog reader = CatalogFactory.createCatalog(CatalogContext.create(new Path(warehouse.toUri())));
        try (Catalog privileged = new PrivilegedCatalog(reader, () -> manager)) {
            PaimonCatalogCache cache = new PaimonCatalogCache(privileged, PaimonExternalCatalog.PAIMON_FILESYSTEM,
                    auth, ImmutableMap.of(SNAPSHOT_TTL, "0"), executor, null);
            PaimonSnapshot pinned = cache.getSnapshot(NAME).getSnapshot();
            Mockito.clearInvocations(checker);
            assertPartitions(pinned, 9);
            Mockito.verify(checker, Mockito.atLeastOnce()).assertCanSelect(ID);
            Mockito.doThrow(new IllegalStateException("denied")).when(checker).assertCanSelect(ID);
            Assertions.assertThrows(IllegalStateException.class, () -> pinned.getTable().newReadBuilder().newScan());
        }
    }

    @Test
    void testBranchEmptyBeforeFirstCommit() throws Exception {
        writer.createBranch("pending");
        PaimonExternalCatalog catalog = localCatalog(227, "0");
        PaimonExternalDatabase db = (PaimonExternalDatabase) catalog.getDbOrAnalysisException("db");
        PaimonExternalTable table = db.getTableNullable("t");
        TableScanParams params = new TableScanParams("branch", ImmutableMap.of("name", "pending"), null);
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.setEnv(Env.getCurrentEnv());
        context.setThreadLocalInfo();
        try (StatementContext statement = new StatementContext(context, null)) {
            context.setStatementContext(statement);
            statement.loadSnapshot(table, Optional.empty(), Optional.of(params));
            writer = ((FileStoreTable) writer).switchToBranch("pending");
            append(3);
            TupleDescriptor desc = new TupleDescriptor(new TupleId(1));
            desc.setTable(table);
            desc.setRef(Mockito.mock(TableRef.class));
            PaimonScanNode scan = new PaimonScanNode(new PlanNodeId(1), desc, false, context.getSessionVariable());
            scan.setScanParams(params);
            scan.setSource(new PaimonSource(desc));
            Assertions.assertTrue(scan.getPaimonSplitFromAPI().isEmpty());
            PaimonMvccSnapshot next = (PaimonMvccSnapshot) table.loadSnapshot(Optional.empty(), Optional.of(params));
            Assertions.assertEquals(1, next.getSnapshotCacheValue().getSnapshot().getSnapshotId());
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    void testInvalidTtl() {
        for (String key : Arrays.asList(TABLE_TTL, SNAPSHOT_TTL, SCHEMA_TTL)) {
            for (String bad : Arrays.asList("-2", "", "1.5", "abc", "9223372036854775808")) {
                DdlException error = Assertions.assertThrows(DdlException.class,
                        () -> PaimonCatalogCache.validate(ImmutableMap.of(key, bad)));
                Assertions.assertTrue(error.getMessage().contains(key));
            }
        }
    }
}
