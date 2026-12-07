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
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.paimon.source.PaimonScanNode;
import org.apache.doris.datasource.paimon.source.PaimonScanNode.PreparedSplits;
import org.apache.doris.datasource.paimon.source.PaimonScanNode.SplitRequest;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.utframe.TestWithFeService;

import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

class PaimonSplitPlanningTest extends TestWithFeService {
    @TempDir
    Path warehouse;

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
        createCatalog("create catalog local_paimon_split properties ('type' = 'paimon', 'warehouse' = '"
                + warehouse.toUri() + "', 'fs.local.support' = 'true')");
        VariableMgr.setVar(connectContext.getSessionVariable(),
                new SetVar("enable_preload_external_metadata", new StringLiteral("true")));
        VariableMgr.setVar(connectContext.getSessionVariable(),
                new SetVar("enable_paimon_split_outside_lock", new StringLiteral("true")));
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
        NereidsPlanner planner = new NereidsPlanner(statement);
        planner.plan(adapter, connectContext.getSessionVariable().toThrift());

        Assertions.assertEquals(1, loads.get());
        Assertions.assertSame(replacement, database.getTableNullable("fact"));
        Assertions.assertTrue(statement.getTables().containsValue(replacement));
        Assertions.assertFalse(statement.getTables().containsValue(fact));
        Assertions.assertTrue(planner.getScanNodes().stream().anyMatch(node -> node instanceof PaimonScanNode));
    }
}
