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

import org.apache.doris.analysis.AlterTableStmt;
import org.apache.doris.analysis.SetVar;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.analysis.TruncateTableStmt;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.LocationPath;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalMetaCacheMgr;
import org.apache.doris.datasource.ExternalRowCountCache;
import org.apache.doris.datasource.ExternalSchemaCache.SchemaCacheKey;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.SessionContext;
import org.apache.doris.datasource.hive.HiveMetaStoreCache;
import org.apache.doris.datasource.hive.HiveMetaStoreCache.FileCacheValue;
import org.apache.doris.datasource.hive.HiveMetaStoreCache.HiveFileStatus;
import org.apache.doris.datasource.hive.HivePartition;
import org.apache.doris.datasource.hive.ThriftHMSCachedClient;
import org.apache.doris.datasource.hive.source.HiveScanNode;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.paimon.PaimonExternalCatalog;
import org.apache.doris.datasource.paimon.PaimonExternalTable;
import org.apache.doris.datasource.paimon.PaimonMetadataCache;
import org.apache.doris.datasource.paimon.PaimonMvccSnapshot;
import org.apache.doris.datasource.paimon.PaimonSnapshotCacheValue;
import org.apache.doris.datasource.paimon.source.PaimonScanNode;
import org.apache.doris.datasource.paimon.source.PaimonScanNode.PreparedSplits;
import org.apache.doris.datasource.paimon.source.PaimonScanNode.SplitRequest;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVRelation;
import org.apache.doris.mtmv.MTMVRelationManager;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.DistributionSpecReplicated;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.commands.insert.OlapInsertExecutor;
import org.apache.doris.nereids.trees.plans.physical.PhysicalDistribute;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.InternalQueryExecutionException;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.PlanningDeadline;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.statistics.util.StatisticsUtil;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TCreatePartitionRequest;
import org.apache.doris.thrift.TCreatePartitionResult;
import org.apache.doris.thrift.TNullableStringLiteral;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionStatus;
import org.apache.doris.utframe.TestWithFeService;
import org.apache.doris.utframe.UtFrameUtils;

import com.google.common.util.concurrent.MoreExecutors;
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
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

class PaimonSplitPlanningTest extends TestWithFeService {
    @TempDir
    Path warehouse;

    @Mocked
    private ThriftHMSCachedClient mockedHiveClient;

    @Override
    protected void runBeforeEach() {
        // Direct planner tests bypass StmtExecutor's finally block for statement-scoped SET_VAR values.
        connectContext.setSessionVariable(VariableMgr.newSessionVariable());
        connectContext.getSessionVariable().feDebug = true;
    }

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

    private String createMixedQuery(String db) throws Exception {
        createDatabase(db);
        connectContext.setDatabase(db);
        createTable("create table " + db + ".fact (id int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        createPaimonCatalog(db + "_pa");
        setVariable("enable_preload_external_metadata", "true");
        setVariable("external_scan_split_outside_lock_mode", "PAIMON");
        setVariable("force_jni_scanner", "true");
        setVariable("enable_fold_constant_by_be", "false");
        return "select p.id as id, f.id as fid from " + db + "_pa.external_db.data p left join "
                + db + ".fact f on p.id = f.id where p.id < ";
    }

    private String ctas(String db, String query) {
        return "create table " + db + ".ct distributed by hash(id) buckets 1 "
                + "properties ('replication_num'='1') as " + query;
    }

    private StmtExecutor execute(String sql, boolean proxy) throws Exception {
        return execute(sql, proxy, false);
    }

    private StmtExecutor execute(String sql, boolean proxy, boolean allowReplan) throws Exception {
        connectContext.getState().reset();
        connectContext.setThreadLocalInfo();
        connectContext.setQueryId(new TUniqueId(System.nanoTime(), System.nanoTime()));
        OriginStatement orig = new OriginStatement(sql, 0);
        StmtExecutor executor;
        if (proxy) {
            executor = new StmtExecutor(connectContext, orig, true);
        } else {
            LogicalPlanAdapter adapter = (LogicalPlanAdapter) new NereidsParser().parseSQL(sql).get(0);
            adapter.setOrigStmt(orig);
            executor = new StmtExecutor(connectContext, adapter);
        }
        connectContext.setExecutor(executor);
        boolean unitTest = FeConstants.runningUnitTest;
        try {
            // CTAS skips the INSERT in unit-test mode.
            FeConstants.runningUnitTest = false;
            if (allowReplan) {
                executor.queryRetry(connectContext.queryId());
            } else {
                executor.execute(connectContext.queryId());
            }
            return executor;
        } finally {
            FeConstants.runningUnitTest = unitTest;
        }
    }

    @Test
    void reuseRequiresMatchingPredicatesAndSkipsUnsupportedInputs() throws Exception {
        String query = createMixedQuery("paimon_reuse");
        for (String unsupported : Arrays.asList("HIVE", "ALL")) {
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> connectContext.getSessionVariable().checkExternalScanSplitOutsideLockMode(unsupported));
        }
        for (int operand : Arrays.asList(42, 99)) {
            planQuery(query + "42 union all " + query + operand);
            JsonObject details = connectContext.getExecutor().getSummaryProfile().getPlanningDetails();
            JsonObject status = details.getAsJsonObject("external_scan_split_planning");
            Assertions.assertEquals("used", splitStatus(details));
            Assertions.assertEquals(2, status.get("requested_scans").getAsInt());
            Assertions.assertEquals(operand == 42 ? 1 : 2, status.get("prepared_requests").getAsInt());
            Assertions.assertEquals(operand == 42 ? 1 : 0, status.get("reused_requests").getAsInt());
        }
        planQuery("select id from paimon_reuse.fact");
        Assertions.assertFalse(connectContext.getExecutor().getPlanningDeadline().isActive());
        planQuery(query + "42 and rand() > 0.1");
        Assertions.assertEquals("skipped", splitStatus(connectContext.getExecutor().getSummaryProfile()
                .getPlanningDetails()));
        Assertions.assertFalse(connectContext.getExecutor().getPlanningDeadline().isActive());
    }

    @Test
    void windowConjunctOrderDoesNotInvalidatePreparedSplits() throws Exception {
        createMixedQuery("paimon_window");
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            Identifier id = Identifier.create("external_db", "window_data");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("a", DataTypes.INT()).column("b", DataTypes.INT()).build(), false);
            appendRow(catalog, id, GenericRow.of(2, 3, 4));
        }
        // Pushing conjuncts through a window can yield different iteration orders on successive passes.
        for (String mode : Arrays.asList("OFF", "PAIMON")) {
            setVariable("external_scan_split_outside_lock_mode", mode);
            for (int i = 1; i <= 16; i++) {
                String sql = "select p.id, p.rn, f.id from (select id, a, b, "
                        + "row_number() over(partition by a,b,id order by b) as rn "
                        + "from paimon_window_pa.external_db.window_data) p left join fact f on p.id=f.id "
                        + "where p.a>0 and p.a<30 and p.b>" + (i - 12) + " and p.b<" + (i + 9)
                        + " and p.id>" + (1 - i) + " and p.id<50";
                NereidsPlanner planner = planQuery(sql);
                Assertions.assertEquals(mode.equals("PAIMON"), planner.wasExternalSplitPlanningAdmitted(), sql);
                if (planner.wasExternalSplitPlanningAdmitted()) {
                    JsonObject details = connectContext.getExecutor().getSummaryProfile().getPlanningDetails();
                    Assertions.assertEquals(1, details.get("passes").getAsInt(), sql);
                    assertPaimonSplitPreparedOnce(details);
                }
            }
        }
    }

    @Test
    void experimentalHintAliasesControlActualSplitAdmission() throws Exception {
        String query = createMixedQuery("paimon_alias") + "42";
        for (String prefix : Arrays.asList("", "experimental_")) {
            for (boolean enable : Arrays.asList(true, false)) {
                setVariable("external_scan_split_outside_lock_mode", enable ? "OFF" : "PAIMON");
                setVariable("enable_preload_external_metadata", Boolean.toString(!enable));
                String hint = "select /*+ SET_VAR(" + prefix + "enable_preload_external_metadata=true,"
                        + prefix + "external_scan_split_outside_lock_mode='" + (enable ? "PAIMON" : "OFF") + "') */ ";
                NereidsPlanner planner = planQuery(query.replace("select ", hint));
                Assertions.assertEquals(enable, planner.wasExternalSplitPlanningAdmitted(), hint);
                Assertions.assertEquals(enable, connectContext.getExecutor().getPlanningDeadline().isActive());
            }
        }
        String invalid = "deprecated_external_scan_split_outside_lock_mode";
        String sql = query.replace("select ", "select /*+ SET_VAR(" + invalid + "='PAIMON') */ ");
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> planQuery(sql));
        Assertions.assertTrue(error.getMessage().contains(invalid), error.getMessage());
    }

    @Test
    void systemTableSuffixDoesNotTriggerAdditionalCatalogLookups() throws Exception {
        String db = "paimon_sys";
        createMixedQuery(db);
        OlapTable fact = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable(db).getTableNullable("fact");
        setVisibleVersion(fact, fact.getPartitions().iterator().next(), 2);
        AtomicInteger lookups = new AtomicInteger();
        new MockUp<PaimonExternalCatalog>() {
            @Mock
            public org.apache.paimon.table.Table getPaimonTable(Invocation invocation, NameMapping mapping,
                    String branch, String type) {
                if (type != null) {
                    lookups.incrementAndGet();
                }
                return invocation.proceed(mapping, branch, type);
            }
        };
        String base = "paimon_sys_pa.external_db.data";
        String query = "select f.id, p.snapshot_id from " + base + "$snapshots p join fact f on f.id=p.snapshot_id";
        for (boolean distributed : Arrays.asList(false, true)) {
            connectContext.getSessionVariable().setEnableNereidsDistributePlanner(distributed);
            for (String mode : Arrays.asList("OFF", "PAIMON")) {
                setVariable("external_scan_split_outside_lock_mode", mode);
                connectContext.setQueryId(new TUniqueId(System.nanoTime(), System.nanoTime()));
                lookups.set(0);
                Assertions.assertFalse(planQuery(query).wasExternalSplitPlanningAdmitted());
                Assertions.assertEquals(1, lookups.get());
            }
        }
        connectContext.getSessionVariable().setEnableNereidsDistributePlanner(false);
        Assertions.assertFalse(planQuery("select f.id from " + base + "$files p cross join fact f")
                .wasExternalSplitPlanningAdmitted());
        Assertions.assertFalse(planQuery(query + " join " + base + " t on t.id=f.id")
                .wasExternalSplitPlanningAdmitted());
        Assertions.assertFalse(candidateInsert("insert into fact select 1 from " + base + "$files"));
        AtomicBoolean began = stopBeforeTransaction();
        StmtExecutor executor = execute(ctas(db, query), true);
        Assertions.assertTrue(began.get(), connectContext.getState().getErrorMessage());
        Assertions.assertFalse(executor.getPlanningDeadline().isActive());
    }

    @Test
    void recollectionDoesNotShadowAnOlapTableWithItsOwnCte() throws Exception {
        String db = "paimon_shadow";
        createMixedQuery(db);
        OlapTable fact = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable(db).getTableNullable("fact");
        String query = "with fact as (select id from fact), c as (select id from fact) select %s p.id, f.id "
                + "from paimon_shadow_pa.external_db.data p left join c f on p.id = f.id";
        for (boolean hint : Arrays.asList(false, true)) {
            setVariable("enable_preload_external_metadata", Boolean.toString(!hint));
            String controls = hint ? "/*+ SET_VAR(enable_preload_external_metadata=true,"
                    + "external_scan_split_outside_lock_mode='PAIMON') */" : "";
            NereidsPlanner planner = planQuery(String.format(query, controls));
            Assertions.assertTrue(planner.getStatementContext().getTables().containsValue(fact));
            JsonObject details = connectContext.getExecutor().getSummaryProfile().getPlanningDetails();
            Assertions.assertEquals(1, details.get("passes").getAsInt());
            assertPaimonSplitPreparedOnce(details);
        }
    }

    @Test
    void insertRejectsSchemaChangeButAllowsTargetPublishBeforeBeginningTransaction() throws Exception {
        String db = "paimon_insert_schema";
        createMixedQuery(db);
        createTable("create table " + db + ".dst (k int, v int) unique key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num'='1',"
                + "'enable_unique_key_merge_on_write'='true')");
        setVariable("enable_unique_key_partial_update", "true");
        OlapTable dst = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable(db).getTableNullable("dst");
        String sql = "insert into " + db + ".dst(k,v) select id,id from " + db + "_pa.external_db.data";
        AtomicInteger prepared = new AtomicInteger();
        AtomicInteger began = new AtomicInteger();
        new MockUp<PaimonScanNode>() {
            @Mock
            PreparedSplits prepareSplits(Invocation invocation, SplitRequest request) throws UserException {
                Assertions.assertTrue(dst.tryWriteLock(1, TimeUnit.SECONDS));
                try {
                    if (prepared.incrementAndGet() == 1) {
                        // Simulate the schema version bump of ADD COLUMN after partial-update normalization.
                        MaterializedIndexMeta meta = dst.getIndexIdToMeta().get(dst.getBaseIndexId());
                        meta.setSchemaVersion(meta.getSchemaVersion() + 1);
                    } else {
                        Partition part = dst.getPartitions().iterator().next();
                        setVisibleVersion(dst, part, part.getVisibleVersion() + 1);
                    }
                } finally {
                    dst.writeUnlock();
                }
                return invocation.proceed(request);
            }
        };
        new MockUp<OlapInsertExecutor>() {
            @Mock
            public void beginTransaction() {
                began.incrementAndGet();
                throw new IllegalStateException("stop before opening test transaction");
            }
        };
        execute(sql, true);
        String error = connectContext.getState().getErrorMessage();
        Assertions.assertTrue(error.contains("Insert target metadata changed"), error);
        Assertions.assertEquals(0, began.get());
        Assertions.assertEquals(1, prepared.get());
        StmtExecutor executor = execute(sql, true);
        Assertions.assertEquals(1, began.get(), connectContext.getState().getErrorMessage());
        Assertions.assertEquals(2, prepared.get());
        assertPaimonSplitPreparedOnce(executor.getSummaryProfile().getPlanningDetails());
    }

    @Test
    void insertRechecksTargetAfterFinalPlanReleasesItsLocks() throws Exception {
        String db = "paimon_insert_swap";
        createMixedQuery(db);
        createTable("create table " + db + ".other (id int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num'='1')");
        Database database = Env.getCurrentInternalCatalog().getDbNullable(db);
        OlapTable target = (OlapTable) database.getTableNullable("fact");
        OlapTable replacement = (OlapTable) database.getTableNullable("other");
        AtomicInteger checked = new AtomicInteger();
        new MockUp<StmtExecutor>() {
            @Mock
            public void checkBlockRules() throws Exception {
                checked.incrementAndGet();
                Env.getCurrentEnv().getAlterInstance().processReplaceTable(database, target, "other", true);
            }
        };
        new MockUp<OlapInsertExecutor>() {
            @Mock
            public void beginTransaction() {
                throw new AssertionError("Must not begin a transaction on the replacement");
            }
        };
        execute("insert into fact select id from paimon_insert_swap_pa.external_db.data", true);
        Assertions.assertEquals(1, checked.get(), connectContext.getState().getErrorMessage());
        Assertions.assertSame(replacement, database.getTableNullable("fact"));
        String error = connectContext.getState().getErrorMessage();
        Assertions.assertTrue(error.contains("Insert sink no longer matches"), error);
    }

    @Test
    void initialInsertLockBudgetIsLimitedToPaimonCandidates() throws Exception {
        createMixedQuery("paimon_insert_scope");
        String insert = "insert into fact select id from paimon_insert_scope_pa.external_db.data";
        Assertions.assertTrue(candidateInsert(insert));
        Assertions.assertFalse(candidateInsert(insert + " for version as of 1"));
        Assertions.assertFalse(candidateInsert("insert into fact select id from fact"));
        Assertions.assertFalse(candidateInsert("insert into fact values(1)"));
        setVariable("external_scan_split_outside_lock_mode", "OFF");
        Assertions.assertFalse(candidateInsert(insert));
    }

    private boolean candidateInsert(String sql) {
        LogicalPlanAdapter adapter = (LogicalPlanAdapter) new NereidsParser().parseSQL(sql).get(0);
        StatementContext context = adapter.getStatementContext();
        context.setConnectContext(connectContext);
        connectContext.setStatementContext(context);
        connectContext.setExecutor(new StmtExecutor(connectContext, adapter));
        InsertIntoTableCommand insert = (InsertIntoTableCommand) adapter.getLogicalPlan();
        return NereidsPlanner.preparePaimonInsert(context, insert.getPlanningInput());
    }

    @Test
    void leadingCteInsertCanStopDuringItsFirstTargetLock() throws Exception {
        String db = "paimon_insert_busy";
        createMixedQuery(db);
        // The CTE consumer is not the unrelated local view named s.
        createView("create view paimon_insert_busy.s as select id from paimon_insert_busy.fact");
        setVariable("enable_preload_external_metadata", "false");
        setVariable("external_scan_split_outside_lock_mode", "OFF");
        String sql = "with s as (select /*+ SET_VAR(enable_preload_external_metadata=true,"
                + "external_scan_split_outside_lock_mode='PAIMON',query_timeout=1,insert_timeout=1) */ id "
                + "from paimon_insert_busy_pa.external_db.data) insert into fact select id from s";
        OlapTable fact = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable(db).getTableNullable("fact");
        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Void> writer = CompletableFuture.runAsync(() -> {
            fact.writeLock();
            try {
                locked.countDown();
                Assertions.assertTrue(Assertions.assertDoesNotThrow(() -> release.await(10, TimeUnit.SECONDS)));
            } finally {
                fact.writeUnlock();
            }
        });
        AtomicBoolean cancel = new AtomicBoolean(true);
        AtomicInteger polls = new AtomicInteger();
        new MockUp<org.apache.doris.catalog.Table>() {
            @Mock
            public boolean tryReadLockInterruptibly(Invocation invocation, long timeout, TimeUnit unit)
                    throws InterruptedException {
                if (invocation.getInvokedInstance() == fact) {
                    polls.incrementAndGet();
                    Assertions.assertFalse(connectContext.getExecutor().getPlanningDeadline().isActive());
                    if (cancel.getAndSet(false)) {
                        connectContext.getExecutor().cancel(Status.CANCELLED);
                    }
                }
                return invocation.proceed(timeout, unit);
            }
        };
        try {
            Assertions.assertTrue(locked.await(5, TimeUnit.SECONDS));
            for (boolean proxy : Arrays.asList(false, true)) {
                polls.set(0);
                execute(sql, proxy);
                Assertions.assertTrue(polls.get() > 0, connectContext.getState().getErrorMessage());
                Assertions.assertEquals(proxy ? ErrorCode.ERR_EXECUTE_TIMEOUT : ErrorCode.ERR_QUERY_INTERRUPTED,
                        connectContext.getState().getErrorCode(), connectContext.getState().getErrorMessage());
                Assertions.assertEquals(SessionVariable.ExternalScanSplitOutsideLockMode.OFF,
                        connectContext.getSessionVariable().getExternalScanSplitOutsideLockMode());
            }
        } finally {
            release.countDown();
            writer.get(5, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"OFF", "PAIMON"})
    void ctasChecksTheCreationSchemaBeforeInsertNormalization(String mode) throws Exception {
        String db = "paimon_ctas_schema_" + mode;
        String sql = ctas(db, createMixedQuery(db) + "42");
        setVariable("external_scan_split_outside_lock_mode", mode);
        Database database = Env.getCurrentInternalCatalog().getDbNullable(db);
        AtomicBoolean began = stopBeforeTransaction();
        new MockUp<InsertIntoTableCommand>() {
            @Mock
            public void run(Invocation invocation, ConnectContext context, StmtExecutor executor) throws Exception {
                OlapTable target = (OlapTable) database.getTableNullable("ct");
                target.writeLock();
                try {
                    MaterializedIndexMeta meta = target.getIndexIdToMeta().get(target.getBaseIndexId());
                    meta.setSchemaVersion(meta.getSchemaVersion() + 1);
                } finally {
                    target.writeUnlock();
                }
                invocation.proceed(context, executor);
            }
        };
        execute(sql, true);
        String error = connectContext.getState().getErrorMessage();
        Assertions.assertTrue(error.contains("CTAS target metadata changed after table creation"), error);
        Assertions.assertTrue(error.contains("SKIPPED_CHANGED"), error);
        Assertions.assertFalse(began.get());
        Assertions.assertNotNull(database.getTableNullable("ct"));
    }

    @Test
    void ctasRejectsReorderedSourceReplacement() throws Exception {
        String db = "paimon_ctas_reorder";
        createMixedQuery(db);
        Database database = Env.getCurrentInternalCatalog().getDbNullable(db);
        for (String name : Arrays.asList("src", "replacement")) {
            String cols = name.equals("src") ? "debit int, credit int" : "credit int, debit int";
            createTable("create table " + db + "." + name + " (id int, " + cols + ") duplicate key(id) "
                    + "distributed by hash(id) buckets 1 properties('replication_num'='1')");
            OlapTable table = (OlapTable) database.getTableNullable(name);
            setVisibleVersion(table, table.getPartitions().iterator().next(), 2);
        }
        OlapTable src = (OlapTable) database.getTableNullable("src");
        OlapTable replacement = (OlapTable) database.getTableNullable("replacement");
        AtomicBoolean began = stopBeforeTransaction();
        new MockUp<PaimonScanNode>() {
            @Mock
            PreparedSplits prepareSplits(Invocation invocation, SplitRequest request) throws UserException {
                Env.getCurrentEnv().getAlterInstance().processReplaceTable(database, src, "replacement", true);
                return invocation.proceed(request);
            }
        };
        execute(ctas(db, "select f.* from src f join paimon_ctas_reorder_pa.external_db.data p "
                + "on f.id=p.id where p.id=2"), true);
        String error = connectContext.getState().getErrorMessage();
        Assertions.assertSame(replacement, database.getTableNullable("src"));
        Assertions.assertTrue(error.contains("CTAS source table metadata changed"), error);
        Assertions.assertFalse(began.get());
        Assertions.assertNull(database.getTableNullable("ct"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void ctasRejectsSourceSchemaChangeEvenAfterRetry(boolean retry) throws Exception {
        String db = "paimon_ctas_source_" + retry;
        String sql = ctas(db, createMixedQuery(db) + "42");
        Database database = Env.getCurrentInternalCatalog().getDbNullable(db);
        OlapTable fact = (OlapTable) database.getTableNullable("fact");
        AtomicBoolean began = stopBeforeTransaction();
        AtomicInteger attempts = new AtomicInteger();
        new MockUp<PaimonScanNode>() {
            @Mock
            PreparedSplits prepareSplits(Invocation invocation, SplitRequest request) throws UserException {
                if (attempts.incrementAndGet() == 1) {
                    Assertions.assertTrue(fact.tryWriteLock(1, TimeUnit.SECONDS));
                    try {
                        MaterializedIndexMeta meta = fact.getIndexIdToMeta().get(fact.getBaseIndexId());
                        meta.setSchemaVersion(meta.getSchemaVersion() + 1);
                    } finally {
                        fact.writeUnlock();
                    }
                    if (retry) {
                        // The next preview must still compare against the original CTAS schema.
                        throw new NereidsPlanner.RetryPaimonPlanning("injected retry");
                    }
                }
                return invocation.proceed(request);
            }
        };
        execute(sql, true);
        String error = connectContext.getState().getErrorMessage();
        Assertions.assertTrue(error.contains("CTAS source table metadata changed"), error);
        Assertions.assertFalse(began.get());
        Assertions.assertEquals(1, attempts.get());
        Assertions.assertNull(database.getTableNullable("ct"));
    }

    @Test
    void ctasAllowsSourcePublishes() throws Exception {
        String db = "paimon_ctas_publish";
        String sql = ctas(db, createMixedQuery(db) + "42");
        Database database = Env.getCurrentInternalCatalog().getDbNullable(db);
        OlapTable fact = (OlapTable) database.getTableNullable("fact");
        AtomicBoolean began = stopBeforeTransaction();
        new MockUp<PaimonScanNode>() {
            @Mock
            PreparedSplits prepareSplits(Invocation invocation, SplitRequest request) throws UserException {
                Partition part = fact.getPartitions().iterator().next();
                for (int i = 0; i < 3; ++i) {
                    setVisibleVersion(fact, part, part.getVisibleVersion() + 1);
                }
                return invocation.proceed(request);
            }
        };
        StmtExecutor executor = execute(sql, true);
        Assertions.assertTrue(began.get(), connectContext.getState().getErrorMessage());
        assertPaimonSplitPreparedOnce(executor.getSummaryProfile().getPlanningDetails());
        Assertions.assertNull(database.getTableNullable("ct"));
    }

    private AtomicBoolean stopBeforeTransaction() {
        AtomicBoolean began = new AtomicBoolean();
        new MockUp<OlapInsertExecutor>() {
            @Mock
            public void beginTransaction() {
                began.set(true);
                throw new IllegalStateException("stop before opening test transaction");
            }
        };
        return began;
    }

    @ParameterizedTest
    @ValueSource(strings = {"OFF", "PAIMON"})
    void failedFirstSubTransactionDoesNotBlockUnrelatedCtasCleanup(String mode) throws Exception {
        String db = "paimon_ctas_subtxn_" + mode;
        String mixedQuery = createMixedQuery(db) + "42";
        Database database = Env.getCurrentInternalCatalog().getDbNullable(db);
        OlapTable fact = (OlapTable) database.getTableNullable("fact");
        setVisibleVersion(fact, fact.getPartitions().iterator().next(), 3L);
        AtomicInteger executions = new AtomicInteger();
        new MockUp<Coordinator>() {
            @Mock
            public void exec() {
                executions.incrementAndGet();
                ConnectContext.get().getState().setError("injected execution failure");
                throw new IllegalStateException("injected execution failure");
            }
        };

        ConnectContext writer = connectContext;
        execute("begin", true);
        try {
            execute("insert into fact select id from fact", true);
            Assertions.assertEquals(QueryState.MysqlStateType.ERR, writer.getState().getStateType());
            TransactionState state = Env.getCurrentGlobalTransactionMgr().getTransactionState(
                    database.getId(), writer.getTxnEntry().getTransactionId());
            Assertions.assertEquals(TransactionStatus.PREPARE, state.getTransactionStatus());
            Assertions.assertTrue(state.getTableIdList().isEmpty());
            Assertions.assertEquals(1, executions.get());

            connectContext = createDefaultCtx();
            connectContext.setDatabase(db);
            setVariable("external_scan_split_outside_lock_mode", mode);
            setVariable("enable_preload_external_metadata", "true");
            String query = mode.equals("OFF") ? "select id from fact" : mixedQuery;
            String sql = ctas(db, query).replace("create table ", "create table if not exists ");
            // Both attempts must reach INSERT. A leftover table would turn the retry into a silent success.
            for (int attempt = 1; attempt <= 2; attempt++) {
                StmtExecutor executor = execute(sql, true);
                String error = connectContext.getState().getErrorMessage();
                Assertions.assertTrue(error.contains("injected execution failure"), error);
                Assertions.assertEquals(mode.equals("PAIMON"), executor.getPlanningDeadline().isActive());
                Assertions.assertEquals(1 + attempt, executions.get());
                Assertions.assertNull(database.getTableNullable("ct"), error);
            }
        } finally {
            connectContext = writer;
            execute("rollback", true);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"untouched", "renamed", "committed"})
    void disabledCtasOnlyDropsUntouchedTarget(String change) throws Exception {
        String db = "paimon_ctas_off_" + change;
        String sql = ctas(db, createMixedQuery(db) + "42");
        setVariable("external_scan_split_outside_lock_mode", "OFF");
        Database database = Env.getCurrentInternalCatalog().getDbNullable(db);
        AtomicReference<OlapTable> created = new AtomicReference<>();
        new MockUp<InsertIntoTableCommand>() {
            @Mock
            public void run(ConnectContext context, StmtExecutor executor) throws Exception {
                OlapTable target = (OlapTable) database.getTableNullable("ct");
                created.set(target);
                if (change.equals("renamed")) {
                    Env.getCurrentEnv().renameTable(database, target, "renamed");
                } else if (change.equals("committed")) {
                    target.writeLock();
                    try {
                        Partition part = target.getPartitions().iterator().next();
                        part.setNextVersion(part.getNextVersion() + 1);
                    } finally {
                        target.writeUnlock();
                    }
                }
                throw new IllegalStateException("injected insert failure");
            }
        };
        execute(sql, true);
        String error = connectContext.getState().getErrorMessage();
        Assertions.assertTrue(error.contains("injected insert failure"), error);
        Assertions.assertNotNull(created.get());
        if (change.equals("untouched")) {
            Assertions.assertNull(database.getTableNullable("ct"), error);
        } else {
            Assertions.assertTrue(error.contains("SKIPPED_CHANGED"), error);
            String name = change.equals("renamed") ? "renamed" : "ct";
            Assertions.assertSame(created.get(), database.getTableNullable(name));
        }
    }

    @Test
    void failedAutoPartitionCtasCanRetryWithIfNotExists() throws Exception {
        String db = "paimon_auto_limit";
        String sql = "create table if not exists " + db + ".ct auto partition by list (id) () "
                + "distributed by hash(id) buckets 1 properties ('replication_num'='1') as "
                + createMixedQuery(db) + "42";
        Database database = Env.getCurrentInternalCatalog().getDbNullable(db);
        AtomicInteger inserts = new AtomicInteger();
        // Simulate only the BE request. The FE must start and abort the transaction and bind its own guard.
        new MockUp<Coordinator>() {
            @Mock
            public void exec(Invocation invocation) throws Exception {
                Coordinator coordinator = invocation.getInvokedInstance();
                OlapTable table = (OlapTable) database.getTableNullable("ct");
                TCreatePartitionRequest request = new TCreatePartitionRequest();
                request.setQueryId(connectContext.queryId());
                request.setTxnId(coordinator.getTxnId());
                request.setDbId(database.getId());
                request.setTableId(table.getId());
                for (String value : Arrays.asList("1", "2")) {
                    request.addToPartitionValues(
                            Collections.singletonList(new TNullableStringLiteral().setValue(value)));
                }
                TCreatePartitionResult result = new FrontendServiceImpl(null).createPartition(request);
                Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, result.getStatus().getStatusCode());
                Assertions.assertEquals(2, table.getPartitionNum());
                inserts.incrementAndGet();
                throw new UserException(result.getStatus().toString());
            }
        };
        int oldLimit = Config.max_auto_partition_num;
        try {
            Config.max_auto_partition_num = 1;
            for (String mode : Arrays.asList("PAIMON", "OFF")) {
                setVariable("external_scan_split_outside_lock_mode", mode);
                execute(sql, true);
                String message = connectContext.getState().getErrorMessage();
                Assertions.assertTrue(message.contains("max_auto_partition_num"), message);
                Assertions.assertNull(database.getTableNullable("ct"), message);
            }
            Assertions.assertEquals(2, inserts.get());
        } finally {
            Config.max_auto_partition_num = oldLimit;
        }
    }

    @Test
    void failedDynamicCtasCanRetryWithIfNotExists() throws Exception {
        String db = "paimon_ctas_dynamic";
        String query = (createMixedQuery(db) + "42").replace("p.id as id", "current_date() as dt, p.id as id");
        String sql = "create table if not exists " + db + ".ct partition by range(dt) () "
                + "distributed by hash(id) buckets 1 properties ('replication_num'='1',"
                + "'dynamic_partition.enable'='true','dynamic_partition.time_unit'='DAY',"
                + "'dynamic_partition.end'='1','dynamic_partition.prefix'='p','dynamic_partition.buckets'='1') as "
                + query;
        Database database = Env.getCurrentInternalCatalog().getDbNullable(db);
        AtomicBoolean began = stopBeforeTransaction();
        AtomicInteger preparations = new AtomicInteger();
        new MockUp<PaimonScanNode>() {
            @Mock
            PreparedSplits prepareSplits(Invocation invocation, SplitRequest request) throws UserException {
                OlapTable target = (OlapTable) database.getTableNullable("ct");
                Assertions.assertTrue(target.getPartitionNum() > 0);
                if (preparations.incrementAndGet() == 1) {
                    throw new UserException("injected split failure");
                }
                return invocation.proceed(request);
            }
        };
        execute(sql, true);
        String error = connectContext.getState().getErrorMessage();
        Assertions.assertTrue(error.contains("injected split failure"), error);
        Assertions.assertNull(database.getTableNullable("ct"), error);
        Assertions.assertFalse(began.get());
        execute(sql, true);
        Assertions.assertTrue(began.get(), connectContext.getState().getErrorMessage());
        Assertions.assertEquals(2, preparations.get());
        Assertions.assertNull(database.getTableNullable("ct"));
    }

    @Test
    void failedCtasRetainsAConcurrentCommitAndExplainsWhy() throws Exception {
        String db = "paimon_ctas_committed";
        String query = createMixedQuery(db) + "42";
        Database database = Env.getCurrentInternalCatalog().getDbNullable(db);
        new MockUp<PaimonScanNode>() {
            @Mock
            PreparedSplits prepareSplits(SplitRequest request) throws UserException {
                OlapTable target = (OlapTable) database.getTableNullable("ct");
                Assertions.assertTrue(target.tryWriteLock(1, TimeUnit.SECONDS));
                try {
                    Partition partition = target.getPartitions().iterator().next();
                    partition.setNextVersion(partition.getNextVersion() + 1);
                } finally {
                    target.writeUnlock();
                }
                throw new UserException("injected split failure");
            }
        };
        execute(ctas(db, query), true);
        String message = connectContext.getState().getErrorMessage();
        Assertions.assertTrue(message.contains("injected split failure"), message);
        Assertions.assertTrue(message.contains("CTAS cleanup SKIPPED_CHANGED"), message);
        Assertions.assertNotNull(database.getTableNullable("ct"));
    }

    @Test
    void firstCommitBetweenScansIsVisibleOnlyToTheNextStatement() throws Exception {
        String db = "paimon_empty";
        String query = createMixedQuery(db).replace("external_db.data", "external_db.no_commits");
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        Identifier id = Identifier.create("external_db", "no_commits");
        AtomicInteger preparations = new AtomicInteger();
        AtomicInteger pins = new AtomicInteger();
        OlapTable fact = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable(db).getTableNullable("fact");
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT()).build(), false);
            new MockUp<PaimonExternalTable>() {
                @Mock
                public Optional<SchemaCacheValue> initSchema(Invocation invocation, SchemaCacheKey key) {
                    // The shared schema entry is evicted immediately after pinning, before taking the OLAP lock.
                    Assertions.assertTrue(fact.tryWriteLock(0, TimeUnit.MILLISECONDS), "Schema reloaded under lock");
                    fact.writeUnlock();
                    return invocation.proceed(key);
                }

                @Mock
                public PaimonMvccSnapshot preloadSnapshotMetadata(Invocation invocation, MvccSnapshot snapshot,
                        PlanningDeadline deadline) {
                    PaimonMvccSnapshot pinned = invocation.proceed(snapshot, deadline);
                    Assertions.assertEquals(pins.incrementAndGet() == 1, pinned.isConfirmedEmpty());
                    PaimonExternalTable table = invocation.getInvokedInstance();
                    Env.getCurrentEnv().getExtMetaCacheMgr().getSchemaCache(table.getCatalog())
                            .invalidateTableCache(table);
                    return pinned;
                }
            };
            new MockUp<PaimonScanNode>() {
                @Mock
                PreparedSplits prepareSplits(Invocation invocation, SplitRequest request) throws Exception {
                    PreparedSplits result = invocation.proceed(request);
                    if (preparations.incrementAndGet() == 1) {
                        appendRow(catalog, id);
                    }
                    return result;
                }
            };
            NereidsPlanner first = planQuery(query + "41 union all " + query + "42");
            Assertions.assertEquals(2, preparations.get());
            Assertions.assertEquals(1, pins.get());
            Assertions.assertEquals(0, paimonRanges(first));
            NereidsPlanner next = planQuery(query + "42");
            Assertions.assertEquals(2, pins.get());
            Assertions.assertTrue(paimonRanges(next) > 0);
        }
    }

    @Test
    void fallbackBranchWithoutMainSnapshotKeepsItsSplits() throws Exception {
        String db = "paimon_fallback";
        String sql = createMixedQuery(db).replace("external_db.data", "external_db.fb") + "43";
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        Identifier id = Identifier.create("external_db", "fb");
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT()).column("dt", DataTypes.INT())
                    .partitionKeys("dt").build(), false);
            FileStoreTable main = (FileStoreTable) catalog.getTable(id);
            main.createBranch("backup");
            BatchWriteBuilder builder = main.switchToBranch("backup").newBatchWriteBuilder();
            try (BatchTableWrite writer = builder.newWrite(); BatchTableCommit committer = builder.newCommit()) {
                writer.write(GenericRow.of(42, 1));
                committer.commit(writer.prepareCommit());
            }
            catalog.alterTable(id, SchemaChange.setOption("scan.fallback-branch", "backup"), false);
            Assertions.assertFalse(catalog.getTable(id).latestSnapshot().isPresent());
            setVariable("external_scan_split_outside_lock_mode", "OFF");
            int expected = paimonRanges(planQuery(sql));
            Assertions.assertTrue(expected > 0);
            setVariable("external_scan_split_outside_lock_mode", "PAIMON");
            NereidsPlanner planner = planQuery(sql);
            Assertions.assertFalse(planner.wasExternalSplitPlanningAdmitted());
            Assertions.assertEquals(expected, paimonRanges(planner));
        }
    }

    @Test
    void coldAndStaleRowCountsUseSnapshotForJoinWithoutLoadingStatistics() throws Exception {
        String db = "paimon_cold_join";
        createMixedQuery(db);
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            appendRow(catalog, Identifier.create("external_db", "data"), GenericRow.of(3));
        }
        createTable("create table " + db + ".dim (id int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        for (String name : Arrays.asList("fact", "dim")) {
            OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable(db).getTableNullable(name);
            Partition partition = table.getPartitions().iterator().next();
            setVisibleVersion(table, partition, partition.getVisibleVersion() + 1);
            partition.getBaseIndex().setRowCount(name.equals("fact") ? 5000000 : 30000);
            partition.getBaseIndex().setRowCountReported(true);
        }
        String sql = "select p.id, d.id, f.id from " + db + "_pa.external_db.data p "
                + "join dim d on p.id = d.id join fact f on d.id = f.id";
        AtomicLong clock = new AtomicLong();
        AtomicInteger loads = new AtomicInteger();
        ExecutorService executor = MoreExecutors.newDirectExecutorService();
        ExternalRowCountCache rows = new ExternalRowCountCache(executor, clock::get);
        new MockUp<ExternalMetaCacheMgr>() {
            @Mock
            public ExternalRowCountCache getRowCountCache() {
                return rows;
            }
        };
        new MockUp<PaimonExternalTable>() {
            @Mock
            public long fetchRowCount() {
                loads.incrementAndGet();
                return 131072L;
            }
        };
        // Exercise the production statistics check normally skipped by FE unit tests.
        boolean internalSchema = FeConstants.enableInternalSchemaDb;
        boolean unitTest = FeConstants.runningUnitTest;
        try {
            FeConstants.enableInternalSchemaDb = true;
            FeConstants.runningUnitTest = false;
            TableIf paimon = assertSnapshotJoinPlan(sql);
            long catalogId = paimon.getDatabase().getCatalog().getId();
            long dbId = paimon.getDatabase().getId();
            Assertions.assertEquals(0, loads.get());
            Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT,
                    rows.getCachedRowCountIfPresent(catalogId, dbId, paimon.getId()));

            // Simulate a larger pre-overwrite estimate. A quiet lookup must neither refresh nor overwrite it.
            Assertions.assertEquals(131072L, rows.getCachedRowCount(catalogId, dbId, paimon.getId()));
            clock.set(TimeUnit.MINUTES.toNanos(Config.external_cache_refresh_time_minutes + 1));
            assertSnapshotJoinPlan(sql);
            Assertions.assertEquals(131072L, rows.getCachedRowCountIfPresent(catalogId, dbId, paimon.getId()));
            Assertions.assertEquals(1, loads.get());
        } finally {
            FeConstants.runningUnitTest = unitTest;
            FeConstants.enableInternalSchemaDb = internalSchema;
            executor.shutdownNow();
        }
    }

    private TableIf assertSnapshotJoinPlan(String sql) throws UserException {
        NereidsPlanner planner = planQuery(sql);
        Assertions.assertTrue(planner.wasExternalSplitPlanningAdmitted());
        StatementContext statement = planner.getStatementContext();
        Assertions.assertFalse(statement.getDisableJoinReorderReason().isPresent(),
                () -> statement.getDisableJoinReorderReason().toString());
        Assertions.assertFalse(connectContext.getSessionVariable().isDisableJoinReorder());
        List<PhysicalFileScan> scans = planner.getPhysicalPlan().collectToList(PhysicalFileScan.class::isInstance);
        Assertions.assertEquals(1, scans.size());
        PhysicalFileScan scan = scans.get(0);
        PaimonMvccSnapshot pinned = (PaimonMvccSnapshot) statement.getSnapshot(scan.getTable()).get();
        Assertions.assertEquals(2L, pinned.getPinnedRowCount());
        Assertions.assertEquals(2D, scan.getStats().getRowCount());
        Assertions.assertTrue(planner.getPhysicalPlan().anyMatch(node -> node instanceof PhysicalDistribute
                && ((PhysicalDistribute<?>) node).getDistributionSpec() instanceof DistributionSpecReplicated
                && node.child(0) == scan), () -> planner.getPhysicalPlan().treeString());
        return scan.getTable();
    }

    @Test
    void pinnedPlansNeverStartASecondScanForRowCounts() throws Exception {
        String db = "paimon_row_count";
        String query = createMixedQuery(db) + "42";
        AtomicInteger loads = new AtomicInteger();
        new MockUp<PaimonExternalTable>() {
            @Mock
            public long fetchRowCount() {
                loads.incrementAndGet();
                return 1L;
            }
        };
        Assertions.assertTrue(connectContext.getSessionVariable().fetchHiveRowCountSync);
        Assertions.assertTrue(planQuery(query).wasExternalSplitPlanningAdmitted());
        AtomicBoolean began = stopBeforeTransaction();
        StmtExecutor executor = execute(ctas(db, query), true);
        Assertions.assertTrue(began.get(), connectContext.getState().getErrorMessage());
        assertPaimonSplitPreparedOnce(executor.getSummaryProfile().getPlanningDetails());
        Assertions.assertEquals(0, loads.get());

        // Prove that the same cold lookup still reaches the regular loader outside this optimization.
        setVariable("external_scan_split_outside_lock_mode", "OFF");
        planQuery(query);
        Assertions.assertEquals(1, loads.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"external_db", "other_db"})
    void evictedPaimonMetadataDoesNotInvalidatePreparedSplits(String secondDb) throws Exception {
        String db = "paimon_eviction_" + secondDb;
        long oldLimit = Config.max_meta_object_cache_num;
        try {
            Config.max_meta_object_cache_num = 1;
            createMixedQuery(db);
            Options options = new Options();
            options.set("warehouse", warehouse.toUri().toString());
            try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
                catalog.createDatabase(secondDb, true);
                Identifier id = Identifier.create(secondDb, "other");
                catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT()).build(), false);
                appendRow(catalog, id);
            }
            OlapTable fact = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable(db).getTableNullable("fact");
            setVisibleVersion(fact, fact.getPartitions().iterator().next(), 2);
            String sql = "select f.id, a.id, b.id from " + db + "_pa.external_db.data a "
                    + "join " + db + "_pa." + secondDb + ".other b on a.id=b.id join fact f on a.id=f.id";
            setVariable("external_scan_split_outside_lock_mode", "OFF");
            int expected = paimonRanges(planQuery(sql));
            Assertions.assertEquals(2, expected);
            setVariable("external_scan_split_outside_lock_mode", "PAIMON");
            NereidsPlanner planner = planQuery(sql);
            Assertions.assertTrue(planner.wasExternalSplitPlanningAdmitted());
            Assertions.assertEquals(expected, paimonRanges(planner));
            JsonObject profile = connectContext.getExecutor().getSummaryProfile().getPlanningDetails();
            Assertions.assertEquals(1, profile.get("passes").getAsInt());
            Assertions.assertFalse(profile.getAsJsonObject("external_scan_split_metrics")
                    .has("paimon_plan_splits/in_lock"));
        } finally {
            Config.max_meta_object_cache_num = oldLimit;
        }
    }

    @Test
    void outerReplanReappliesHintsWithoutReturningToInLockScans() throws Exception {
        String query = createMixedQuery("paimon_outer_retry") + "42";
        setVariable("external_scan_split_outside_lock_mode", "OFF");
        setVariable("enable_preload_external_metadata", "false");
        setVariable("query_timeout", "300");
        String sql = query.replace("select ", "select /*+ SET_VAR(external_scan_split_outside_lock_mode='PAIMON',"
                + "enable_preload_external_metadata=true,query_timeout=45) */ ");
        AtomicInteger calls = new AtomicInteger();
        AtomicReference<Long> firstBudget = new AtomicReference<>();
        new MockUp<Coordinator>() {
            @Mock
            public void exec() throws UserException {
                StmtExecutor executor = connectContext.getExecutor();
                Assertions.assertTrue(((NereidsPlanner) executor.planner()).wasExternalSplitPlanningAdmitted());
                SessionVariable session = connectContext.getSessionVariable();
                Assertions.assertTrue(session.isEnablePreloadExternalMetadata());
                Assertions.assertEquals(45, session.getQueryTimeoutS());
                long remaining = executor.getPlanningDeadline().remainingNanos();
                if (calls.incrementAndGet() == 1) {
                    firstBudget.set(remaining);
                    throw new UserException(SystemInfoService.NO_SCAN_NODE_BACKEND_AVAILABLE_MSG);
                }
                Assertions.assertTrue(remaining < firstBudget.get());
                throw new IllegalStateException("stop after replan");
            }
        };
        IllegalStateException stop = Assertions.assertThrows(IllegalStateException.class,
                () -> execute(sql, false, true));
        Assertions.assertEquals("stop after replan", stop.getMessage());
        Assertions.assertEquals(2, calls.get());
        JsonObject metrics = connectContext.getExecutor().getSummaryProfile().getPlanningDetails()
                .getAsJsonObject("external_scan_split_metrics");
        Assertions.assertFalse(metrics.has("paimon_plan_splits/in_lock"));
        Assertions.assertEquals(300, connectContext.getSessionVariable().getQueryTimeoutS());
        Assertions.assertFalse(connectContext.getSessionVariable().isEnablePreloadExternalMetadata());
    }

    @Test
    void conflictingHintsDeferToAnalyzerAcrossQueryBlocks() throws Exception {
        String db = "paimon_hint_order";
        createMixedQuery(db);
        OlapTable fact = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable(db).getTableNullable("fact");
        setVisibleVersion(fact, fact.getPartitions().iterator().next(), 2);
        setVariable("query_timeout", "300");
        String relation = "paimon_hint_order_pa.external_db.data p join fact f on p.id=f.id";
        String derived = "select /*+ SET_VAR(query_timeout=10) */ p.id from " + relation;
        String scalar = "(select /*+ SET_VAR(query_timeout=60) */ max(id) from fact)";
        new MockUp<Coordinator>() {
            @Mock
            public void exec() {
                Assertions.assertEquals(60, connectContext.getSessionVariable().getQueryTimeoutS());
                throw new IllegalStateException("checked effective timeout");
            }
        };
        for (String sql : Arrays.asList(
                "select d.id from (" + derived + ") d where d.id < " + scalar,
                "select p.id from " + relation + " where p.id < " + scalar + " union all " + derived,
                "with c as (" + derived + ") select /*+ SET_VAR(query_timeout=60) */ id from c",
                "select /*+ SET_VAR(query_timeout=10) */ count(*) from " + relation
                        + " group by p.id in (select /*+ SET_VAR(query_timeout=60) */ id from fact)")) {
            for (String mode : Arrays.asList("OFF", "PAIMON")) {
                setVariable("external_scan_split_outside_lock_mode", mode);
                IllegalStateException stop = Assertions.assertThrows(IllegalStateException.class,
                        () -> execute(sql, false), mode + " " + sql);
                Assertions.assertEquals("checked effective timeout", stop.getMessage());
                Assertions.assertFalse(connectContext.getExecutor().getPlanningDeadline().isActive());
                Assertions.assertEquals(300, connectContext.getSessionVariable().getQueryTimeoutS());
            }
        }
        setVariable("external_scan_split_outside_lock_mode", "PAIMON");
        String alias = "select /*+ SET_VAR(max_execution_time=60000) */ count(*) from " + relation
                + " group by p.id in (select id from fact)";
        IllegalStateException stop = Assertions.assertThrows(IllegalStateException.class, () -> execute(alias, false));
        Assertions.assertEquals("checked effective timeout", stop.getMessage());
        Assertions.assertFalse(connectContext.getExecutor().getPlanningDeadline().isActive());
        Assertions.assertEquals(300, connectContext.getSessionVariable().getQueryTimeoutS());
    }

    @Test
    void groupingSubqueryDefersSplitPlanningEvenWithoutHints() throws Exception {
        String db = "paimon_group_subquery";
        createMixedQuery(db);
        OlapTable fact = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable(db).getTableNullable("fact");
        setVisibleVersion(fact, fact.getPartitions().iterator().next(), 2);
        createMockHiveCatalog("group_hive");
        mockHiveFiles();
        String query = "select count(*) from paimon_group_subquery_pa.external_db.data p join fact f on p.id=f.id";
        String grouped = query + " group by p.id in (select id from group_hive.external_db.data)";
        Assertions.assertFalse(candidateInsert("insert into fact " + grouped));
        Assertions.assertFalse(planQuery(grouped).wasExternalSplitPlanningAdmitted());
        Assertions.assertTrue(planQuery(query + " group by p.id").wasExternalSplitPlanningAdmitted());
    }

    @Test
    void conflictingInsertHintsDeferToAnalyzerAfterLeadingAliasPullUp() throws Exception {
        String db = "paimon_insert_hint_order";
        createMixedQuery(db);
        createTable("create table " + db + ".dst (id int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        OlapTable fact = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable(db).getTableNullable("fact");
        setVisibleVersion(fact, fact.getPartitions().iterator().next(), 2);
        String outer = "insert into dst select /*+ SET_VAR(query_timeout=60,insert_timeout=60) */ x.id from (";
        String inner = "select /*+ LEADING(p f) SET_VAR(query_timeout=10,insert_timeout=10) */ p.id "
                + "from paimon_insert_hint_order_pa.external_db.data p join fact f on p.id=f.id";
        AtomicInteger timeout = new AtomicInteger();
        new MockUp<OlapInsertExecutor>() {
            @Mock
            public void beginTransaction() {
                SessionVariable session = connectContext.getSessionVariable();
                Assertions.assertEquals(session.getQueryTimeoutS(), session.getInsertTimeoutS());
                timeout.set(session.getInsertTimeoutS());
                throw new IllegalStateException("stop before opening test transaction");
            }
        };
        for (String mode : Arrays.asList("OFF", "PAIMON")) {
            setVariable("external_scan_split_outside_lock_mode", mode);
            for (String derived : Arrays.asList(inner, inner.replace("LEADING(p f) ", ""),
                    "select d.id from (" + inner + ") d")) {
                timeout.set(0);
                StmtExecutor executor = execute(outer + derived + ") x", true);
                Assertions.assertEquals(derived.equals(inner) ? 60 : 10, timeout.get(),
                        mode + " " + derived + " " + connectContext.getState().getErrorMessage());
                Assertions.assertFalse(executor.getPlanningDeadline().isActive());
            }
            String left = "(with c as (select id from fact) select /*+ SET_VAR(query_timeout=60,insert_timeout=60) */ "
                    + "id from c) a";
            String query = "select a.id from " + left + " join (" + inner + ") b on a.id=b.id";
            for (String sql : Arrays.asList("insert into dst " + query, ctas(db, query))) {
                timeout.set(0);
                StmtExecutor executor = execute(sql, true);
                Assertions.assertEquals(60, timeout.get(), mode + " " + connectContext.getState().getErrorMessage());
                Assertions.assertFalse(executor.getPlanningDeadline().isActive());
            }
        }
    }

    @Test
    void nonConflictingHintsStillAllowSplitPlanning() throws Exception {
        String query = createMixedQuery("paimon_same_hints") + "42";
        String inner = query.replace("select ", "select /*+ SET_VAR(query_timeout=60) */ ");
        String sql = "select /*+ SET_VAR(QUERY_TIMEOUT=60,insert_timeout=10) */ id from (" + inner + ") d";
        Assertions.assertTrue(planQuery(sql).wasExternalSplitPlanningAdmitted());
    }

    @Test
    void earlyLocalTimeoutRespectsLongerSelectHint() throws Exception {
        String query = createMixedQuery("paimon_early_timeout") + "42";
        setVariable("query_timeout", "1");
        setVariable("external_scan_split_outside_lock_mode", "OFF");
        String sql = query.replace("select ", "select /*+ SET_VAR(external_scan_split_outside_lock_mode='PAIMON',"
                + "query_timeout=60) */ ");
        AtomicBoolean first = new AtomicBoolean(true);
        new MockUp<StatementContext>() {
            @Mock
            public TableIf getAndCacheTable(Invocation invocation, List<String> name, StatementContext.TableFrom from) {
                if (first.getAndSet(false)) {
                    Assertions.assertEquals(1, connectContext.getExecTimeout());
                    connectContext.checkTimeout(connectContext.getStartTime() + 2100L);
                }
                return invocation.proceed(name, from);
            }
        };
        new MockUp<Coordinator>() {
            @Mock
            public void exec() {
                Assertions.assertEquals(60, connectContext.getExecTimeout());
                Assertions.assertTrue(connectContext.getExecutor().getPlanningDeadline().isActive());
                throw new IllegalStateException("reached dispatch");
            }
        };
        MysqlCommand command = connectContext.getCommand();
        try {
            connectContext.setCommand(MysqlCommand.COM_QUERY);
            IllegalStateException stop = Assertions.assertThrows(IllegalStateException.class,
                    () -> execute(sql, false));
            Assertions.assertEquals("reached dispatch", stop.getMessage());
            Assertions.assertFalse(first.get());
            Assertions.assertEquals(1, connectContext.getSessionVariable().getQueryTimeoutS());
        } finally {
            connectContext.setCommand(command);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void externalMvCandidateCannotEnterSplitPreview(boolean appearDuringPreparation) throws Exception {
        String db = "paimon_mv_" + appearDuringPreparation;
        String query = createMixedQuery(db) + "42";
        setVariable("materialized_view_rewrite_enable_contain_external_table", "true");
        TableIf base = connectContext.getCatalog(db + "_pa").getDbNullable("external_db")
                .getTableNullable("data");
        Set<BaseTableInfo> bases = Collections.singleton(new BaseTableInfo(base));
        MTMV candidate = new MTMV() {
            @Override
            public MTMVRelation getRelation() {
                return new MTMVRelation(bases, bases, Collections.emptySet());
            }

            @Override
            public Database getDatabase() {
                return Env.getCurrentInternalCatalog().getDbNullable(db);
            }

            @Override
            public String getName() {
                return "mv";
            }

            @Override
            public boolean isUseForRewrite() {
                // Admission is decided before the rewrite hook selects views and builds their plans.
                return false;
            }
        };
        AtomicBoolean prepared = new AtomicBoolean();
        new MockUp<MTMVRelationManager>() {
            @Mock
            public Set<MTMV> getCandidateMTMVs(List<BaseTableInfo> tables) {
                return !appearDuringPreparation || prepared.get() ? Collections.singleton(candidate)
                        : Collections.emptySet();
            }
        };
        new MockUp<PaimonScanNode>() {
            @Mock
            PreparedSplits prepareSplits(Invocation invocation, SplitRequest request) throws UserException {
                prepared.set(true);
                return invocation.proceed(request);
            }
        };
        boolean wasQuery = connectContext.getState().isQuery();
        connectContext.getState().setIsQuery(true);
        try {
            if (appearDuringPreparation) {
                AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> planQuery(query));
                Assertions.assertTrue(error.getMessage().contains("External materialized view appeared"),
                        error.getMessage());
                Assertions.assertTrue(prepared.get());
            } else {
                Assertions.assertFalse(planQuery(query).wasExternalSplitPlanningAdmitted());
                Assertions.assertFalse(prepared.get());
                Assertions.assertFalse(connectContext.getExecutor().getPlanningDeadline().isActive());
            }
        } finally {
            connectContext.getState().setIsQuery(wasQuery);
        }
    }

    @Test
    void reloadedDatabaseWithoutTablesCanReusePreparedSplits() throws Exception {
        String db = "paimon_reload_db";
        String sql = createMixedQuery(db) + "42";
        PaimonExternalCatalog catalog = (PaimonExternalCatalog) connectContext.getCatalog(db + "_pa");
        new MockUp<PaimonScanNode>() {
            @Mock
            PreparedSplits prepareSplits(Invocation invocation, SplitRequest request) throws UserException {
                PreparedSplits prepared = invocation.proceed(request);
                // Evict the database and simulate a concurrent name-only lookup, without any remote DDL.
                catalog.unregisterDatabase("external_db");
                Assertions.assertFalse(catalog.getDbNullable("external_db").isInitialized());
                return prepared;
            }
        };
        NereidsPlanner planner = planQuery(sql);
        Assertions.assertTrue(planner.wasExternalSplitPlanningAdmitted());
        Assertions.assertEquals(1, paimonRanges(planner));
        assertPaimonSplitPreparedOnce(connectContext.getExecutor().getSummaryProfile().getPlanningDetails());
    }

    @Test
    void cancelledSchemaLoadDoesNotCacheAMissingTable() throws Exception {
        String db = "paimon_cancel_schema";
        String sql = createMixedQuery(db) + "42";
        PaimonExternalCatalog catalog = (PaimonExternalCatalog) connectContext.getCatalog(db + "_pa");
        AtomicBoolean first = new AtomicBoolean(true);
        AtomicBoolean cancel = new AtomicBoolean();
        CompletableFuture<PaimonSnapshotCacheValue> loaded = new CompletableFuture<>();
        new MockUp<PaimonMetadataCache>() {
            @Mock
            public PaimonSnapshotCacheValue getPaimonSnapshot(Invocation invocation, ExternalTable table) {
                if (!first.getAndSet(false)) {
                    return invocation.proceed(table);
                }
                // Force the shared schema loader to check that the table exists again.
                catalog.unregisterDatabase("external_db");
                cancel.set(true);
                try {
                    PaimonSnapshotCacheValue value = invocation.proceed(table);
                    loaded.complete(value);
                    return value;
                } catch (RuntimeException e) {
                    loaded.completeExceptionally(e);
                    throw e;
                }
            }
        };
        new MockUp<PaimonExternalCatalog>() {
            @Mock
            public List<String> listTableNames(Invocation invocation, SessionContext session, String name) {
                if (cancel.getAndSet(false)) {
                    connectContext.getExecutor().cancel(Status.CANCELLED);
                    if (Thread.currentThread().isInterrupted()) {
                        throw new RuntimeException("Interrupted listing tables", new InterruptedException());
                    }
                }
                return invocation.proceed(session, name);
            }
        };
        StmtExecutor executor = execute(sql, true);
        Assertions.assertEquals("cancelled", splitStatus(executor.getSummaryProfile().getPlanningDetails()));
        Assertions.assertNotNull(loaded.get(5, TimeUnit.SECONDS));
        for (String mode : Arrays.asList("PAIMON", "OFF")) {
            setVariable("external_scan_split_outside_lock_mode", mode);
            Assertions.assertEquals(1, paimonRanges(planQuery(sql)));
        }
    }

    @Test
    void cancelledPaimonTableReloadDoesNotBlockPlanningThread() throws Exception {
        String db = "paimon_rebind_cancel";
        String query = createMixedQuery(db) + "42";
        PaimonExternalCatalog catalog = (PaimonExternalCatalog) connectContext.getCatalog(db + "_pa");
        AtomicBoolean evicted = new AtomicBoolean();
        AtomicReference<Thread> loader = new AtomicReference<>();
        new MockUp<PaimonScanNode>() {
            @Mock
            PreparedSplits prepareSplits(Invocation invocation, SplitRequest request) throws UserException {
                PreparedSplits result = invocation.proceed(request);
                catalog.getDbNullable("external_db").unregisterTable("data");
                evicted.set(true);
                return result;
            }
        };
        new MockUp<PaimonExternalCatalog>() {
            @Mock
            public org.apache.paimon.table.Table getPaimonTable(Invocation invocation, NameMapping mapping) {
                if (evicted.get()) {
                    loader.set(Thread.currentThread());
                    connectContext.getExecutor().cancel(Status.CANCELLED);
                }
                return invocation.proceed(mapping);
            }
        };
        StmtExecutor executor = execute(query, true);
        Assertions.assertNotNull(loader.get(), connectContext.getState().getErrorMessage());
        Assertions.assertNotSame(Thread.currentThread(), loader.get());
        Assertions.assertEquals("cancelled", splitStatus(executor.getSummaryProfile().getPlanningDetails()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void sameNameSameColumnsAfterDropIsNotAMetadataCacheHit(boolean repopulate) throws Exception {
        String db = "paimon_replace_" + repopulate;
        String query = createMixedQuery(db) + "42";
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        Identifier id = Identifier.create("external_db", "data");
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            AtomicBoolean replaced = new AtomicBoolean();
            AtomicInteger reloads = new AtomicInteger();
            // Use this catalog for both generations so the connector's own cache sees the DDL.
            new MockUp<PaimonExternalCatalog>() {
                @Mock
                public org.apache.paimon.table.Table getPaimonTable(NameMapping mapping) throws Exception {
                    if (replaced.get()) {
                        reloads.incrementAndGet();
                    }
                    return catalog.getTable(id);
                }
            };
            PaimonExternalCatalog external = (PaimonExternalCatalog) connectContext.getCatalog(db + "_pa");
            new MockUp<PaimonScanNode>() {
                @Mock
                PreparedSplits prepareSplits(Invocation invocation, SplitRequest request) throws Exception {
                    PreparedSplits result = invocation.proceed(request);
                    catalog.dropTable(id, false);
                    catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT()).build(), false);
                    external.getDbNullable("external_db").resetMetaToUninitialized();
                    replaced.set(true);
                    if (repopulate) {
                        Assertions.assertNotNull(external.getDbNullable("external_db").getTableNullable("data"));
                    }
                    return result;
                }
            };
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> planQuery(query));
            Assertions.assertTrue(replaced.get());
            Assertions.assertEquals(repopulate ? 1 : 0, reloads.get());
            Assertions.assertTrue(error.getMessage().contains("Paimon table changed"), error.getMessage());
        }
    }

    private int paimonRanges(NereidsPlanner planner) {
        return planner.getScanNodes().stream().filter(PaimonScanNode.class::isInstance)
                .map(PaimonScanNode.class::cast).mapToInt(PaimonScanNode::getScanRangeNum).sum();
    }

    @Test
    void uncachedCatalogRestoredFromImageSkipsSplitPlanningForAllSources() throws Exception {
        String db = "paimon_uncached";
        String cached = createMixedQuery(db) + "42";
        String name = db + "_legacy";
        createCatalog("create catalog " + name + " properties ('type' = 'paimon', 'warehouse' = '"
                + warehouse.toUri() + "', 'fs.local.support' = 'true', 'use_meta_cache' = 'false')");
        PaimonExternalCatalog catalog = (PaimonExternalCatalog) connectContext.getCatalog(name);
        Assertions.assertNotNull(catalog.getDbNullable("external_db").getTableNullable("data"));
        // Persist the loaded table as in a CatalogMgr image. Its connector handle does not survive replay.
        String image = GsonUtils.GSON.toJson(catalog, CatalogIf.class);
        CatalogIf<?> restored = GsonUtils.GSON.fromJson(image, CatalogIf.class);
        new MockUp<CatalogMgr>() {
            @Mock
            public CatalogIf<?> getCatalog(Invocation invocation, String catalogName) {
                return name.equals(catalogName) ? restored : invocation.proceed();
            }
        };
        String uncached = cached.replace(db + "_pa.", name + ".");
        for (String query : Arrays.asList(uncached, cached + " union all " + uncached)) {
            setVariable("external_scan_split_outside_lock_mode", "OFF");
            int expected = paimonRanges(planQuery(query));
            Assertions.assertTrue(expected > 0);
            setVariable("external_scan_split_outside_lock_mode", "PAIMON");
            NereidsPlanner planner = planQuery(query);
            Assertions.assertFalse(planner.wasExternalSplitPlanningAdmitted());
            Assertions.assertEquals(expected, paimonRanges(planner));
            JsonObject details = connectContext.getExecutor().getSummaryProfile().getPlanningDetails();
            Assertions.assertEquals("META_CACHE_DISABLED",
                    details.getAsJsonObject("external_scan_split_planning").get("reason").getAsString());
        }
        Assertions.assertTrue(planQuery(cached).wasExternalSplitPlanningAdmitted());
    }

    @Test
    void restCatalogIsExcludedBeforeLockFreePlanning() throws Exception {
        String query = createMixedQuery("paimon_rest_skip") + "42";
        new MockUp<PaimonExternalCatalog>() {
            @Mock
            public Map<String, String> getProperties(Invocation invocation) {
                Map<String, String> properties = invocation.proceed();
                properties.put(PaimonExternalCatalog.PAIMON_CATALOG_TYPE, PaimonExternalCatalog.PAIMON_REST);
                return properties;
            }
        };
        planQuery(query);
        StmtExecutor executor = connectContext.getExecutor();
        JsonObject details = executor.getSummaryProfile().getPlanningDetails();
        Assertions.assertFalse(executor.getPlanningDeadline().isActive());
        Assertions.assertEquals("skipped", splitStatus(details));
        Assertions.assertTrue(details.getAsJsonObject("external_scan_split_planning").get("reason")
                .getAsString().contains("REST"));
    }

    @Test
    void forwardedCtasKeepsTimeAcrossSlowPreparationAndReleasesBothLocks() throws Exception {
        String db = "paimon_ctas_clock";
        String query = createMixedQuery(db) + "unix_timestamp()";
        Database database = Env.getCurrentInternalCatalog().getDbNullable(db);
        AtomicInteger preparations = new AtomicInteger();
        AtomicBoolean beforeTransaction = stopBeforeTransaction();
        new MockUp<PaimonScanNode>() {
            @Mock
            PreparedSplits prepareSplits(Invocation invocation, SplitRequest request) throws Exception {
                preparations.incrementAndGet();
                for (String name : Arrays.asList("fact", "ct")) {
                    OlapTable table = (OlapTable) database.getTableNullable(name);
                    Assertions.assertTrue(table.tryWriteLock(100, TimeUnit.MILLISECONDS));
                    table.writeUnlock();
                }
                // Cross a wall-clock second after the preview folded unix_timestamp().
                Thread.sleep(1100);
                return invocation.proceed(request);
            }
        };
        for (boolean jni : Arrays.asList(false, true)) {
            setVariable("force_jni_scanner", Boolean.toString(jni));
            beforeTransaction.set(false);
            preparations.set(0);
            StmtExecutor executor = execute(ctas(db, query), true);
            JsonObject details = executor.getSummaryProfile().getPlanningDetails();
            Assertions.assertTrue(beforeTransaction.get(), connectContext.getState().getErrorMessage());
            Assertions.assertEquals("used", splitStatus(details));
            Assertions.assertEquals(1, preparations.get());
            assertPaimonSplitPreparedOnce(details);
            Assertions.assertNull(database.getTableNullable("ct"));
        }
    }

    @Test
    void ctasCancellationWhileInferringSchemaStopsBeforeDdl() throws Exception {
        String db = "paimon_ctas_cancel";
        String query = createMixedQuery(db) + "42";
        Database database = Env.getCurrentInternalCatalog().getDbNullable(db);
        OlapTable fact = (OlapTable) database.getTableNullable("fact");
        AtomicBoolean cancelled = new AtomicBoolean();
        new MockUp<org.apache.doris.catalog.Table>() {
            @Mock
            public boolean tryReadLockInterruptibly(Invocation invocation, long timeout, TimeUnit unit)
                    throws InterruptedException {
                if (invocation.getInvokedInstance() == fact && cancelled.compareAndSet(false, true)) {
                    Assertions.assertTrue(connectContext.getExecutor().getPlanningDeadline().isActive());
                    connectContext.getExecutor().cancel(Status.CANCELLED);
                    return false;
                }
                return invocation.proceed(timeout, unit);
            }
        };
        StmtExecutor executor = execute(ctas(db, query), true);
        Assertions.assertTrue(cancelled.get());
        Assertions.assertEquals(ErrorCode.ERR_QUERY_INTERRUPTED, connectContext.getState().getErrorCode());
        Assertions.assertEquals("cancelled", splitStatus(executor.getSummaryProfile().getPlanningDetails()));
        Assertions.assertNull(database.getTableNullable("ct"));
    }

    @Test
    void selectPreservesTerminationAndHonorsPlanningHints() throws Exception {
        String query = createMixedQuery("paimon_hint") + "42";
        AtomicBoolean timeout = new AtomicBoolean();
        AtomicReference<Long> budget = new AtomicReference<>();
        new MockUp<PaimonScanNode>() {
            @Mock
            PreparedSplits prepareSplits(SplitRequest request) {
                PlanningDeadline deadline = connectContext.getExecutor().getPlanningDeadline();
                budget.set(deadline.remainingNanos());
                throw timeout.get() ? deadline.timeout() : deadline.cancel(Status.CANCELLED);
            }
        };
        for (boolean proxy : Arrays.asList(false, true)) {
            timeout.set(proxy);
            StmtExecutor executor = execute(query.replace("select ", "select /*+ SET_VAR(query_timeout=5) */ "), proxy);
            Assertions.assertEquals(proxy ? ErrorCode.ERR_EXECUTE_TIMEOUT : ErrorCode.ERR_QUERY_INTERRUPTED,
                    connectContext.getState().getErrorCode(), connectContext.getState().getErrorMessage());
            Assertions.assertTrue(budget.get() <= TimeUnit.SECONDS.toNanos(5));
            Assertions.assertEquals(proxy ? "timeout" : "cancelled",
                    splitStatus(executor.getSummaryProfile().getPlanningDetails()));
        }
        String off = query.replace("select ", "select /*+ SET_VAR(external_scan_split_outside_lock_mode='OFF') */ ");
        new MockUp<Coordinator>() {
            @Mock
            public void exec() {
                throw new IllegalStateException("stop before dispatch");
            }
        };
        Assertions.assertThrows(IllegalStateException.class, () -> execute(off, false));
        StmtExecutor executor = connectContext.getExecutor();
        Assertions.assertEquals("disabled", splitStatus(executor.getSummaryProfile().getPlanningDetails()));
        Assertions.assertFalse(executor.getPlanningDeadline().isActive());
        Assertions.assertEquals(SessionVariable.ExternalScanSplitOutsideLockMode.PAIMON,
                connectContext.getSessionVariable().getExternalScanSplitOutsideLockMode());
    }

    @Test
    void onlyCtasWarmsPaimonOnlySourceBeforeCreatingOlapTarget() throws Exception {
        String db = "paimon_ctas_single_source";
        createMixedQuery(db);
        String query = "select id from " + db + "_pa.external_db.data";
        Database database = Env.getCurrentInternalCatalog().getDbNullable(db);
        AtomicReference<Thread> worker = new AtomicReference<>();
        AtomicBoolean beforeDdl = new AtomicBoolean();
        new MockUp<PaimonExternalTable>() {
            @Mock
            public PaimonMvccSnapshot preloadSnapshotMetadata(MvccSnapshot snapshot, PlanningDeadline deadline) {
                worker.set(Thread.currentThread());
                beforeDdl.set(database.getTableNullable("ct") == null);
                throw new AnalysisException("stop during Paimon metadata warmup");
            }
        };
        planQuery(query);
        Assertions.assertNull(worker.get());
        Assertions.assertFalse(connectContext.getExecutor().getPlanningDeadline().isActive());

        StmtExecutor executor = execute(ctas(db, query), true);
        Assertions.assertNotNull(worker.get(), connectContext.getState().getErrorMessage());
        Assertions.assertNotSame(Thread.currentThread(), worker.get());
        Assertions.assertTrue(beforeDdl.get());
        Assertions.assertEquals("failed", splitStatus(executor.getSummaryProfile().getPlanningDetails()));
        Assertions.assertNull(database.getTableNullable("ct"));
    }

    @Test
    void ctasCanOptInByHintAndDoesNotRetryAnExpiredSnapshot() throws Exception {
        String db = "paimon_ctas_expired";
        String query = createMixedQuery(db) + "42";
        setVariable("enable_preload_external_metadata", "false");
        setVariable("external_scan_split_outside_lock_mode", "OFF");
        String hinted = query.replace("select ", "select /*+ SET_VAR(enable_preload_external_metadata=true,"
                + "external_scan_split_outside_lock_mode='PAIMON', query_timeout=5, insert_timeout=5) */ ");
        AtomicInteger calls = new AtomicInteger();
        new MockUp<PaimonScanNode>() {
            @Mock
            PreparedSplits prepareSplits(SplitRequest request) throws UserException {
                calls.incrementAndGet();
                PlanningDeadline deadline = connectContext.getExecutor().getPlanningDeadline();
                Assertions.assertTrue(deadline.remainingNanos() <= TimeUnit.SECONDS.toNanos(5));
                throw new UserException("Paimon snapshot expired");
            }

            @Mock
            public List<org.apache.paimon.table.source.Split> getPaimonSplitFromAPI() {
                throw new AssertionError("Must not replan under an OLAP lock");
            }
        };
        Assertions.assertFalse(connectContext.getSessionVariable().isEnablePreloadExternalMetadata());
        StmtExecutor executor = execute(ctas(db, hinted), true);
        Assertions.assertEquals(1, calls.get(), connectContext.getState().getErrorMessage());
        Assertions.assertTrue(connectContext.getState().getErrorMessage().contains("Paimon snapshot expired"),
                connectContext.getState().getErrorMessage());
        Assertions.assertEquals("failed", splitStatus(executor.getSummaryProfile().getPlanningDetails()));
        Assertions.assertNull(Env.getCurrentInternalCatalog().getDbNullable(db).getTableNullable("ct"));
        Assertions.assertFalse(connectContext.getSessionVariable().isEnablePreloadExternalMetadata());
        Assertions.assertEquals(SessionVariable.ExternalScanSplitOutsideLockMode.OFF,
                connectContext.getSessionVariable().getExternalScanSplitOutsideLockMode());
    }

    @Test
    void concurrentIfNotExistsPreservesWinningTableEvenWithOptimizationOff() throws Exception {
        String db = "paimon_ctas_race";
        String query = createMixedQuery(db) + "42";
        setVariable("external_scan_split_outside_lock_mode", "OFF");
        createTable("create table " + db + ".ct (id int, fid int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num'='1')");
        Database database = Env.getCurrentInternalCatalog().getDbNullable(db);
        OlapTable winner = (OlapTable) database.getTableNullable("ct");
        AtomicBoolean first = new AtomicBoolean(true);
        new MockUp<Database>() {
            @Mock
            public boolean isTableExist(Invocation invocation, String name) {
                // Only the unlocked existence check misses the other creator's table.
                if (invocation.getInvokedInstance() == database && name.equals("ct") && first.getAndSet(false)) {
                    return false;
                }
                return invocation.proceed(name);
            }
        };
        execute(ctas(db, query).replace("create table ", "create table if not exists "), true);
        Assertions.assertFalse(first.get());
        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType(),
                connectContext.getState().getErrorMessage());
        Assertions.assertSame(winner, database.getTableNullable("ct"));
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
    void forwardedHiveBatchScanKeepsOriginalPlanner() throws Exception {
        createDatabase("forwarded_hive_test");
        connectContext.setDatabase("forwarded_hive_test");
        createMockHiveCatalog("local_hive_forwarded");
        mockHiveFiles();
        setVariable("external_scan_split_outside_lock_mode", "OFF");
        setVariable("enable_nereids_distribute_planner", "true");
        setVariable("num_partitions_in_batch_mode", "1");
        new MockUp<Coordinator>() {
            @Mock
            public void exec() {
                StmtExecutor executor = connectContext.getExecutor();
                Assertions.assertSame(executor.getParsedStmt(),
                        connectContext.getStatementContext().getParsedStatement());
                NereidsPlanner planner = (NereidsPlanner) executor.planner();
                Assertions.assertNull(planner.getDistributedPlans());
                Assertions.assertTrue(((HiveScanNode) planner.getScanNodes().get(0)).isBatchMode());
                throw new IllegalStateException("stop before executing Hive scan");
            }
        };
        IllegalStateException stop = Assertions.assertThrows(IllegalStateException.class,
                () -> execute("select id from local_hive_forwarded.external_db.data", true));
        Assertions.assertEquals("stop before executing Hive scan", stop.getMessage());
    }

    @Test
    void internalHiveStatisticsBatchScanKeepsOriginalPlanner() throws Exception {
        createMockHiveCatalog("local_hive_statistics");
        mockHiveFiles();
        try (AutoCloseConnectContext stats = StatisticsUtil.buildConnectContext(false)) {
            ConnectContext context = stats.connectContext;
            context.getState().setPlanWithUnKnownColumnStats(true);
            SessionVariable session = context.getSessionVariable();
            Assertions.assertEquals(SessionVariable.ExternalScanSplitOutsideLockMode.OFF,
                    session.getExternalScanSplitOutsideLockMode());
            session.setEnableNereidsDistributePlanner(true);
            session.numPartitionsInBatchMode = 1;
            String sql = "select count(1), ndv(id), count(1) - count(id), min(id), max(id) "
                    + "from local_hive_statistics.external_db.data";
            StmtExecutor executor = new StmtExecutor(context, sql);
            new MockUp<Coordinator>() {
                @Mock
                public void exec() {
                    NereidsPlanner planner = (NereidsPlanner) executor.planner();
                    Assertions.assertNull(planner.getDistributedPlans());
                    Assertions.assertTrue(((HiveScanNode) planner.getScanNodes().get(0)).isBatchMode());
                    throw new IllegalStateException("stop before executing Hive statistics");
                }
            };
            InternalQueryExecutionException stop = Assertions.assertThrows(
                    InternalQueryExecutionException.class, executor::executeInternalQuery);
            Assertions.assertEquals("stop before executing Hive statistics", stop.getCause().getMessage());
        }
    }

    private AtomicInteger mockHiveFiles() {
        AtomicInteger hiveFileListings = new AtomicInteger();
        new MockUp<HiveMetaStoreCache>() {
            @Mock
            List<FileCacheValue> getFilesByPartitions(Invocation invocation,
                    List<HivePartition> partitions, boolean withCache, boolean concurrent) {
                hiveFileListings.incrementAndGet();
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
        return hiveFileListings;
    }

    @Test
    void mixedHivePaimonStaysOnOriginalPath() throws Exception {
        createDatabase("mixed_lock_test");
        connectContext.setDatabase("mixed_lock_test");
        createTable("create table mixed_lock_test.fact (id int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        createPaimonCatalog("local_paimon_mixed");
        createMockHiveCatalog("local_hive_mixed");

        AtomicInteger hiveFileListings = mockHiveFiles();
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
        Assertions.assertFalse(skipped.getAsJsonObject("external_scan_split_metrics")
                .has("paimon_plan_splits/outside_lock"));
        Assertions.assertFalse(connectContext.getExecutor().getPlanningDeadline().isActive());
    }

    @Test
    void latePaimonSplitMismatchResetsCteStateAndRetriesOutsideLocks() throws Exception {
        createDatabase("retry_lock_test");
        connectContext.setDatabase("retry_lock_test");
        createTable("create table retry_lock_test.fact (id int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        createPaimonCatalog("local_paimon_cte");
        setVariable("enable_preload_external_metadata", "true");
        setVariable("force_jni_scanner", "true");
        setVariable("enable_cte_materialize", "true");
        setVariable("external_scan_split_outside_lock_mode", "OFF");
        String sql = "with rows_cte as (select id from retry_lock_test.fact) "
                + "select p.id, h.id, h2.id from local_paimon_cte.external_db.data p "
                + "left join rows_cte h on h.id = p.id left join rows_cte h2 on h2.id = p.id where p.id = 2";
        NereidsPlanner baseline = planQuery(sql);
        int baselineConsumers = cteConsumers(baseline.getStatementContext());
        Assertions.assertTrue(baselineConsumers >= 2);

        String attemptCacheKey = "discardedExternalSplitAttempt";
        AtomicInteger splitRequests = new AtomicInteger();
        AtomicBoolean remainUnstable = new AtomicBoolean();
        new MockUp<PaimonScanNode>() {
            @Mock
            SplitRequest splitRequest(Invocation invocation) {
                int requestNumber = splitRequests.incrementAndGet();
                if (requestNumber != 2 && !(remainUnstable.get() && requestNumber == 4)) {
                    return invocation.proceed();
                }
                // Change only the final scan's reader so the pinned request remains reusable on retry.
                SessionVariable variables = connectContext.getSessionVariable();
                StatementContext attempt = connectContext.getStatementContext();
                Assertions.assertTrue(cteConsumers(attempt) >= 2);
                if (requestNumber == 2) {
                    attempt.getOrRegisterCache(attemptCacheKey, () -> true);
                }
                boolean forceJni = variables.isForceJniScanner();
                try {
                    variables.setForceJniScanner(!forceJni);
                    return invocation.proceed();
                } finally {
                    variables.setForceJniScanner(forceJni);
                }
            }
        };

        setVariable("external_scan_split_outside_lock_mode", "PAIMON");
        NereidsPlanner retried = planQuery(sql);
        StatementContext retryContext = retried.getStatementContext();
        JsonObject profile = connectContext.getExecutor().getSummaryProfile().getPlanningDetails();
        Assertions.assertEquals(4, splitRequests.get());
        Assertions.assertEquals("used", splitStatus(profile));
        Assertions.assertEquals("Paimon scan inputs changed during planning",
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
        AnalysisException failure = Assertions.assertThrows(AnalysisException.class, () -> planQuery(sql));
        Assertions.assertTrue(failure.getMessage().contains("Please retry the statement"));
        JsonObject failed = connectContext.getExecutor().getSummaryProfile().getPlanningDetails();
        Assertions.assertEquals("failed", splitStatus(failed));
        Assertions.assertEquals(2, failed.get("passes").getAsInt());
        Assertions.assertEquals(4, splitRequests.get());
        JsonObject status = failed.getAsJsonObject("external_scan_split_planning");
        Assertions.assertEquals(2, status.get("attempts").getAsInt());
        Assertions.assertEquals(1, status.get("reused_requests").getAsInt());
        assertPaimonSplitPreparedOnce(failed);
    }

    private static int cteConsumers(StatementContext context) {
        return context.getCteIdToConsumers().values().stream().mapToInt(consumers -> consumers.size()).sum();
    }

    private void createMockHiveCatalog(String catalogName) throws Exception {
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
        createCatalog("create catalog " + catalogName + " properties ('type' = 'hms', "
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

    private static void appendRow(Catalog catalog, Identifier id) throws Exception {
        appendRow(catalog, id, GenericRow.of(2));
    }

    private static void appendRow(Catalog catalog, Identifier id, GenericRow row) throws Exception {
        BatchWriteBuilder builder = catalog.getTable(id).newBatchWriteBuilder();
        try (BatchTableWrite writer = builder.newWrite(); BatchTableCommit committer = builder.newCommit()) {
            writer.write(row);
            committer.commit(writer.prepareCommit());
        }
    }

    private void createPaimonCatalog(String catalogName) throws Exception {
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("external_db", false);
            Identifier id = Identifier.create("external_db", "data");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT()).build(), false);
            appendRow(catalog, id);
        }
        createCatalog("create catalog " + catalogName + " properties ('type' = 'paimon', 'warehouse' = '"
                + warehouse.toUri() + "', 'fs.local.support' = 'true')");
    }

    @ParameterizedTest
    @ValueSource(strings = {"explicit", "whole", "replaced"})
    void insertValidatesOnlyItsBoundPartitions(String scenario) throws Exception {
        String db = "paimon_insert_parts_" + scenario;
        createMixedQuery(db);
        createTable("create table " + db + ".dst (id int) duplicate key(id) partition by range(id) "
                + "(partition p1 values less than (10)) distributed by hash(id) buckets 1 "
                + "properties ('replication_num'='1')");
        OlapTable dst = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable(db).getTableNullable("dst");
        long initialId = dst.getPartition("p1").getId();
        if (scenario.equals("replaced")) {
            setVisibleVersion(dst, dst.getPartition("p1"), 2);
            TruncateTableStmt truncate = (TruncateTableStmt) UtFrameUtils.parseAndAnalyzeStmt(
                    "truncate table " + db + ".dst partition(p1)", connectContext);
            new MockUp<StmtExecutor>() {
                @Mock
                public void checkBlockRules(Invocation invocation) throws Exception {
                    invocation.proceed();
                    // Replace p1 after final planning, just before the transaction's target lock.
                    Env.getCurrentEnv().truncateTable(truncate);
                }
            };
        } else {
            AlterTableStmt add = (AlterTableStmt) UtFrameUtils.parseAndAnalyzeStmt(
                    "alter table " + db + ".dst add partition p2 values less than (20)", connectContext);
            new MockUp<PaimonScanNode>() {
                @Mock
                PreparedSplits prepareSplits(Invocation invocation, SplitRequest request) throws Exception {
                    PreparedSplits result = invocation.proceed(request);
                    Env.getCurrentEnv().alterTable(add);
                    return result;
                }
            };
        }
        AtomicBoolean began = stopBeforeTransaction();
        String target = scenario.equals("whole") ? "dst" : "dst partition(p1)";
        StmtExecutor executor = execute("insert into " + target + " select id from " + db + "_pa.external_db.data",
                true);
        String error = connectContext.getState().getErrorMessage();
        Assertions.assertTrue(executor.getPlanningDeadline().isActive(), error);
        if (scenario.equals("replaced")) {
            Assertions.assertNotEquals(initialId, dst.getPartition("p1").getId(), error);
        } else {
            Assertions.assertNotNull(dst.getPartition("p2"), error);
            Assertions.assertEquals(initialId, dst.getPartition("p1").getId());
        }
        Assertions.assertEquals(scenario.equals("explicit"), began.get(), error);
        if (!began.get()) {
            Assertions.assertTrue(error.contains("Insert target metadata changed"), error);
        }
    }
}
