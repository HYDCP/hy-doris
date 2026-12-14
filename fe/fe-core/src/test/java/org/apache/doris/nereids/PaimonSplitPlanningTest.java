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

package org.apache.doris.nereids;

import org.apache.doris.analysis.SetVar;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.LocationPath;
import org.apache.doris.datasource.hive.HiveMetaStoreCache;
import org.apache.doris.datasource.hive.HiveMetaStoreCache.FileCacheValue;
import org.apache.doris.datasource.hive.HiveMetaStoreCache.HiveFileStatus;
import org.apache.doris.datasource.hive.HivePartition;
import org.apache.doris.datasource.hive.ThriftHMSCachedClient;
import org.apache.doris.datasource.hive.source.HiveScanNode;
import org.apache.doris.datasource.paimon.source.PaimonScanNode;
import org.apache.doris.datasource.paimon.source.PaimonScanNode.PreparedSplits;
import org.apache.doris.datasource.paimon.source.PaimonScanNode.SplitRequest;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.utframe.TestWithFeService;

import com.google.gson.JsonObject;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

class PaimonSplitPlanningTest extends TestWithFeService {
    @TempDir
    Path warehouse;

    @Mocked
    private ThriftHMSCachedClient mockedHiveClient;

    @Test
    void planningRebindsOlapTableReplacedDuringPaimonSplitPreparation() throws Exception {
        createDatabase("paimon_lock_test");
        connectContext.setDatabase("paimon_lock_test");
        createTable("create table paimon_lock_test.fact (id int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        createTable("create table paimon_lock_test.fact_replacement (id int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        Database database = Env.getCurrentInternalCatalog().getDbNullable("paimon_lock_test");
        OlapTable fact = (OlapTable) database.getTableNullable("fact");
        OlapTable replacement = (OlapTable) database.getTableNullable("fact_replacement");

        createPaimonCatalog("local_paimon_split");
        VariableMgr.setVar(connectContext.getSessionVariable(),
                new SetVar("enable_preload_external_metadata", new StringLiteral("true")));
        VariableMgr.setVar(connectContext.getSessionVariable(),
                new SetVar("external_scan_split_outside_lock_mode", new StringLiteral("PAIMON")));
        VariableMgr.setVar(connectContext.getSessionVariable(),
                new SetVar("force_jni_scanner", new StringLiteral("true")));

        AtomicInteger loads = new AtomicInteger();
        new MockUp<PaimonScanNode>() {
            @Mock
            PreparedSplits prepareSplits(Invocation invocation, SplitRequest request) throws UserException {
                Assertions.assertTrue(fact.tryWriteLock(0, TimeUnit.MILLISECONDS));
                fact.writeUnlock();
                Env.getCurrentEnv().getAlterInstance().processReplaceTable(database, fact, "fact_replacement", true);
                loads.incrementAndGet();
                return invocation.proceed(request);
            }
        };

        String sql = "select p.id, f.id from local_paimon_split.external_db.data p "
                + "left join paimon_lock_test.fact f on p.id = f.id where p.id = 2";
        LogicalPlanAdapter adapter = (LogicalPlanAdapter) new NereidsParser().parseSQL(sql).get(0);
        StatementContext statement = adapter.getStatementContext();
        statement.setConnectContext(connectContext);
        statement.setOriginStatement(new OriginStatement(sql, 0));
        connectContext.setStatementContext(statement);
        StmtExecutor executor = new StmtExecutor(connectContext, adapter);
        connectContext.setExecutor(executor);
        NereidsPlanner planner = new NereidsPlanner(statement);
        planner.plan(adapter, connectContext.getSessionVariable().toThrift());

        JsonObject details = executor.getSummaryProfile().getPlanningDetails();
        Assertions.assertEquals("used", splitStatus(details));
        Assertions.assertEquals(2, details.get("passes").getAsInt());
        assertPaimonSplitPreparedOnce(details);
        Assertions.assertEquals(1, loads.get());
        Assertions.assertSame(replacement, database.getTableNullable("fact"));
        Assertions.assertTrue(statement.getTables().containsValue(replacement));
        Assertions.assertFalse(statement.getTables().containsValue(fact));
        Assertions.assertTrue(planner.getScanNodes().stream().anyMatch(node -> node instanceof PaimonScanNode));
    }

    @Test
    void concurrentOlapPublishesUsePreparedPaimonSplitsAndLatestVisibleVersion() throws Exception {
        createDatabase("paimon_publish_test");
        connectContext.setDatabase("paimon_publish_test");
        createTable("create table paimon_publish_test.fact (id int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        OlapTable fact = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable("paimon_publish_test")
                .getTableNullable("fact");
        Partition partition = fact.getPartitions().iterator().next();
        long initialVersion = partition.getVisibleVersion() + 1;
        setVisibleVersion(fact, partition, initialVersion);

        createPaimonCatalog("local_paimon_publish");
        setVariable("enable_preload_external_metadata", "true");
        setVariable("external_scan_split_outside_lock_mode", "PAIMON");
        setVariable("force_jni_scanner", "true");
        long publishedVersion = initialVersion + 3;
        AtomicInteger preparations = new AtomicInteger();
        new MockUp<PaimonScanNode>() {
            @Mock
            PreparedSplits prepareSplits(Invocation invocation, SplitRequest request) throws UserException {
                preparations.incrementAndGet();
                CompletableFuture<Void> publisher = CompletableFuture.runAsync(() -> {
                    for (long version = initialVersion + 1; version <= publishedVersion; version++) {
                        setVisibleVersion(fact, partition, version);
                    }
                });
                Assertions.assertDoesNotThrow(() -> publisher.get(5, TimeUnit.SECONDS));
                return invocation.proceed(request);
            }
        };

        String sql = "select p.id, f.id from local_paimon_publish.external_db.data p "
                + "left join paimon_publish_test.fact f on p.id = f.id where p.id = 2";
        NereidsPlanner planner = planQuery(sql);
        JsonObject details = connectContext.getExecutor().getSummaryProfile().getPlanningDetails();
        Assertions.assertEquals("used", splitStatus(details));
        Assertions.assertEquals(1, details.get("passes").getAsInt());
        Assertions.assertEquals(1, preparations.get());
        assertPaimonSplitPreparedOnce(details);
        OlapScanNode olapScan = planner.getScanNodes().stream().filter(OlapScanNode.class::isInstance)
                .map(OlapScanNode.class::cast).findFirst().orElseThrow(() -> new AssertionError("Missing OLAP scan"));
        List<TScanRangeLocations> ranges = olapScan.getScanRangeLocations(0);
        Assertions.assertFalse(ranges.isEmpty());
        ranges.forEach(range -> Assertions.assertEquals(String.valueOf(publishedVersion),
                range.getScanRange().getPaloScanRange().getVersion()));
    }

    private static void setVisibleVersion(OlapTable fact, Partition partition, long version) {
        Assertions.assertTrue(fact.tryWriteLock(1, TimeUnit.SECONDS));
        try {
            long now = System.currentTimeMillis();
            partition.updateVisibleVersionAndTime(version, now);
            fact.updateVisibleVersionAndTime(version, now);
            partition.getBaseIndex().getTablets().forEach(tablet -> tablet.getReplicas()
                    .forEach(replica -> replica.updateVersion(version)));
        } finally {
            fact.writeUnlock();
        }
    }

    @Test
    void mixedHivePaimonRequiresAllAndReusesPaimonAfterHiveRefresh() throws Exception {
        createDatabase("mixed_lock_test");
        connectContext.setDatabase("mixed_lock_test");
        createTable("create table mixed_lock_test.fact (id int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        OlapTable fact = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable("mixed_lock_test")
                .getTableNullable("fact");
        createPaimonCatalog("local_paimon_mixed");
        createMockHiveCatalog();

        AtomicBoolean invalidate = new AtomicBoolean();
        AtomicInteger hiveFileListings = new AtomicInteger();
        new MockUp<HiveMetaStoreCache>() {
            @Mock
            List<FileCacheValue> getFilesByPartitions(Invocation invocation,
                    List<HivePartition> partitions, boolean withCache, boolean concurrent) {
                hiveFileListings.incrementAndGet();
                if (invalidate.getAndSet(false)) {
                    Assertions.assertTrue(fact.tryWriteLock(0, TimeUnit.MILLISECONDS));
                    fact.writeUnlock();
                    HiveMetaStoreCache cache = invocation.getInvokedInstance();
                    cache.invalidateAll();
                }
                FileCacheValue value = new FileCacheValue();
                value.setPartitionValues(Collections.emptyList());
                HiveFileStatus file = new HiveFileStatus();
                file.setPath(LocationPath.of("hdfs://split-test:8020/warehouse/data/part.parquet"));
                file.setLength(1024L);
                file.setBlockSize(1024L);
                file.setBlockLocations(new BlockLocation[0]);
                value.getFiles().add(file);
                return Collections.singletonList(value);
            }
        };
        setVariable("enable_preload_external_metadata", "true");
        setVariable("force_jni_scanner", "true");
        setVariable("num_partitions_in_batch_mode", "-1");
        // The mocked OLAP table has no rows. Keep Paimon on the preserved side so the
        // optimizer cannot fold the whole mixed query to an empty relation.
        String sql = "select h.id, p.id, f.id from local_paimon_mixed.external_db.data p "
                + "left join local_hive_mixed.external_db.data h on p.id = h.id "
                + "left join mixed_lock_test.fact f on f.id = p.id where p.id = 2";

        setVariable("external_scan_split_outside_lock_mode", "PAIMON");
        JsonObject skipped = planMixed(sql);
        Assertions.assertEquals("skipped", splitStatus(skipped));
        Assertions.assertEquals(1, hiveFileListings.get());
        Assertions.assertTrue(skipped.getAsJsonObject("external_scan_split_metrics").has("hive_list_files/in_lock"));

        setVariable("external_scan_split_outside_lock_mode", "ALL");
        JsonObject used = planMixed(sql);
        Assertions.assertEquals("used", splitStatus(used));
        Assertions.assertEquals(2, hiveFileListings.get());
        JsonObject metrics = used.getAsJsonObject("external_scan_split_metrics");
        Assertions.assertTrue(metrics.has("hive_list_files/outside_lock"));
        Assertions.assertTrue(metrics.has("paimon_plan_splits/outside_lock"));
        Assertions.assertFalse(metrics.has("hive_list_files/in_lock"));
        Assertions.assertFalse(metrics.has("paimon_plan_splits/in_lock"));

        invalidate.set(true);
        JsonObject refreshed = planMixed(sql);
        Assertions.assertEquals("used", splitStatus(refreshed));
        Assertions.assertTrue(refreshed.getAsJsonObject("external_scan_split_planning").get("reason")
                .getAsString().contains("Hive metadata changed"));
        Assertions.assertEquals(4, hiveFileListings.get());
        metrics = refreshed.getAsJsonObject("external_scan_split_metrics");
        Assertions.assertTrue(metrics.has("hive_list_files/outside_lock"));
        Assertions.assertFalse(metrics.has("hive_list_files/in_lock"));
        assertPaimonSplitPreparedOnce(refreshed);

        setVariable("num_partitions_in_batch_mode", "0");
        JsonObject batch = planMixed(sql);
        Assertions.assertEquals("used", splitStatus(batch));
        metrics = batch.getAsJsonObject("external_scan_split_metrics");
        Assertions.assertTrue(metrics.has("hive_wait_first_split/outside_lock"));
        Assertions.assertTrue(metrics.has("hive_list_files/async"));
        Assertions.assertEquals(5, hiveFileListings.get());

        verifyLateSplitRetryWithCte();
    }

    private void verifyLateSplitRetryWithCte() throws Exception {
        setVariable("num_partitions_in_batch_mode", "-1");
        setVariable("enable_cte_materialize", "true");
        setVariable("external_scan_split_outside_lock_mode", "OFF");
        String sql = "with h_rows as (select id from local_hive_mixed.external_db.data) "
                + "select p.id, h.id, h2.id, f.id from local_paimon_mixed.external_db.data p "
                + "left join h_rows h on h.id = p.id left join h_rows h2 on h2.id = p.id "
                + "left join mixed_lock_test.fact f on f.id = p.id where p.id = 2";
        NereidsPlanner baseline = planMixedQuery(sql);
        int baselineConsumers = cteConsumers(baseline.getStatementContext());
        Assertions.assertTrue(baselineConsumers >= 2);

        String attemptCacheKey = "discardedExternalSplitAttempt";
        AtomicInteger splitRequests = new AtomicInteger();
        AtomicBoolean remainUnstable = new AtomicBoolean();
        new MockUp<HiveScanNode>() {
            @Mock
            HiveScanNode.SplitRequest splitRequest(Invocation invocation, HiveMetaStoreCache cache, long generation) {
                int requestNumber = splitRequests.incrementAndGet();
                if (requestNumber == 1 || (remainUnstable.get() && requestNumber == 3)) {
                    return invocation.proceed(cache, generation);
                }
                // The first final plan, then both passes of a successful retry, require a different split size.
                SessionVariable variables = connectContext.getSessionVariable();
                long originalSize = variables.getFileSplitSize();
                StatementContext attempt = connectContext.getStatementContext();
                Assertions.assertTrue(cteConsumers(attempt) >= 2);
                if (requestNumber == 2) {
                    attempt.getOrRegisterCache(attemptCacheKey, () -> true);
                }
                try {
                    variables.setFileSplitSize(originalSize + 1024);
                    return invocation.proceed(cache, generation);
                } finally {
                    variables.setFileSplitSize(originalSize);
                }
            }
        };

        setVariable("external_scan_split_outside_lock_mode", "ALL");
        NereidsPlanner retried = planMixedQuery(sql);
        StatementContext retryContext = retried.getStatementContext();
        JsonObject profile = connectContext.getExecutor().getSummaryProfile().getPlanningDetails();
        Assertions.assertEquals(4, splitRequests.get());
        Assertions.assertEquals("used", splitStatus(profile));
        Assertions.assertEquals("Hive scan inputs changed during planning",
                profile.getAsJsonObject("external_scan_split_planning").get("reason").getAsString());
        Assertions.assertEquals(2, profile.get("passes").getAsInt());
        assertPaimonSplitPreparedOnce(profile);
        Assertions.assertFalse(retryContext.getOrRegisterCache(attemptCacheKey, () -> false));
        Assertions.assertEquals(baselineConsumers, cteConsumers(retryContext));
        // The query has one CTE. Its generated ID advances between planning attempts.
        String baselineShape = baseline.getPhysicalPlan().shape("").replaceAll("CTEId#[0-9]+", "CTEId");
        String retryShape = retried.getPhysicalPlan().shape("").replaceAll("CTEId#[0-9]+", "CTEId");
        Assertions.assertEquals(baselineShape, retryShape);

        remainUnstable.set(true);
        splitRequests.set(0);
        AnalysisException failure = Assertions.assertThrows(AnalysisException.class, () -> planMixedQuery(sql));
        Assertions.assertTrue(failure.getMessage().contains("Please retry the statement"));
        JsonObject failed = connectContext.getExecutor().getSummaryProfile().getPlanningDetails();
        Assertions.assertEquals("failed", splitStatus(failed));
        Assertions.assertEquals(2, failed.get("passes").getAsInt());
        Assertions.assertEquals(4, splitRequests.get());
        Assertions.assertFalse(failed.getAsJsonObject("external_scan_split_metrics").has("hive_list_files/in_lock"));
        assertPaimonSplitPreparedOnce(failed);
    }

    private static int cteConsumers(StatementContext context) {
        return context.getCteIdToConsumers().values().stream().mapToInt(consumers -> consumers.size()).sum();
    }

    private void createMockHiveCatalog() throws Exception {
        StorageDescriptor storage = new StorageDescriptor();
        storage.setCols(Collections.singletonList(new FieldSchema("id", "int", "")));
        storage.setLocation("hdfs://split-test:8020/warehouse/data");
        storage.setInputFormat("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat");
        SerDeInfo serde = new SerDeInfo();
        serde.setSerializationLib("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe");
        serde.setParameters(Collections.emptyMap());
        storage.setSerdeInfo(serde);
        Table table = new Table();
        table.setDbName("external_db");
        table.setTableName("data");
        table.setTableType("EXTERNAL_TABLE");
        table.setPartitionKeys(Collections.emptyList());
        table.setSd(storage);
        table.setParameters(Collections.singletonMap("numRows", "1"));
        new MockUp<ThriftHMSCachedClient>() {
            @Mock
            List<String> getAllDatabases() {
                return Collections.singletonList("external_db");
            }

            @Mock
            List<String> getAllTables(String dbName) {
                return Collections.singletonList("data");
            }

            @Mock
            Table getTable(String dbName, String tableName) {
                return table;
            }

            @Mock
            List<FieldSchema> getSchema(String dbName, String tableName) {
                return storage.getCols();
            }

            @Mock
            Map<String, String> getDefaultColumnValues(String dbName, String tableName) {
                return Collections.emptyMap();
            }

            @Mock
            void close() {
            }

            @Mock
            boolean tableExists(String dbName, String tableName) {
                return true;
            }

            @Mock
            org.apache.hadoop.hive.metastore.api.CurrentNotificationEventId getCurrentNotificationEventId() {
                return new org.apache.hadoop.hive.metastore.api.CurrentNotificationEventId(0L);
            }
        };
        createCatalog("create catalog local_hive_mixed properties ('type' = 'hms', "
                + "'hive.metastore.uris' = 'thrift://127.0.0.1:1')");
    }

    private void setVariable(String name, String value) throws Exception {
        VariableMgr.setVar(connectContext.getSessionVariable(), new SetVar(name, new StringLiteral(value)));
    }

    private JsonObject planMixed(String sql) throws UserException {
        planMixedQuery(sql);
        return connectContext.getExecutor().getSummaryProfile().getPlanningDetails();
    }

    private NereidsPlanner planMixedQuery(String sql) throws UserException {
        NereidsPlanner planner = planQuery(sql);
        try {
            Assertions.assertTrue(planner.getScanNodes().stream().anyMatch(HiveScanNode.class::isInstance),
                    () -> planner.getPhysicalPlan().treeString());
            Assertions.assertTrue(planner.getScanNodes().stream().anyMatch(PaimonScanNode.class::isInstance));
            planner.getScanNodes().stream().filter(HiveScanNode.class::isInstance)
                    .forEach(node -> Assertions.assertNull(Deencapsulation.getField(node, "preparedSplits")));
            return planner;
        } finally {
            planner.getScanNodes().stream().filter(HiveScanNode.class::isInstance).forEach(node -> node.stop());
        }
    }

    private NereidsPlanner planQuery(String sql) throws UserException {
        LogicalPlanAdapter adapter = (LogicalPlanAdapter) new NereidsParser().parseSQL(sql).get(0);
        StatementContext statement = adapter.getStatementContext();
        statement.setConnectContext(connectContext);
        statement.setOriginStatement(new OriginStatement(sql, 0));
        connectContext.setStatementContext(statement);
        StmtExecutor executor = new StmtExecutor(connectContext, adapter);
        connectContext.setExecutor(executor);
        NereidsPlanner planner = new NereidsPlanner(statement);
        planner.plan(adapter, connectContext.getSessionVariable().toThrift());
        return planner;
    }

    private String splitStatus(JsonObject details) {
        return details.getAsJsonObject("external_scan_split_planning").get("status").getAsString();
    }

    private static void assertPaimonSplitPreparedOnce(JsonObject details) {
        JsonObject metrics = details.getAsJsonObject("external_scan_split_metrics");
        Assertions.assertFalse(metrics.has("paimon_plan_splits/in_lock"));
        Assertions.assertEquals(1, metrics.getAsJsonObject("paimon_plan_splits/outside_lock").get("calls").getAsInt());
    }

    private void createPaimonCatalog(String catalogName) throws Exception {
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("external_db", false);
            Identifier id = Identifier.create("external_db", "data");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT()).build(), false);
            BatchWriteBuilder builder = catalog.getTable(id).newBatchWriteBuilder();
            try (BatchTableWrite writer = builder.newWrite(); BatchTableCommit committer = builder.newCommit()) {
                writer.write(GenericRow.of(2));
                committer.commit(writer.prepareCommit());
            }
        }
        createCatalog("create catalog " + catalogName + " properties ('type' = 'paimon', 'warehouse' = '"
                + warehouse.toUri() + "', 'fs.local.support' = 'true')");
    }

}
