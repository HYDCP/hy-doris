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

package org.apache.doris.alter;

import org.apache.doris.analysis.AlterClause;
import org.apache.doris.analysis.Analyzer;
import org.apache.doris.analysis.BackupStmt.BackupContent;
import org.apache.doris.analysis.BuildIndexClause;
import org.apache.doris.analysis.CancelAlterTableStmt;
import org.apache.doris.analysis.CreateIndexClause;
import org.apache.doris.analysis.DropIndexClause;
import org.apache.doris.analysis.IndexDef;
import org.apache.doris.analysis.ShowAlterStmt;
import org.apache.doris.analysis.TableName;
import org.apache.doris.backup.BackupJob;
import org.apache.doris.backup.BackupJobInfo;
import org.apache.doris.backup.BackupMeta;
import org.apache.doris.backup.SnapshotInfo;
import org.apache.doris.catalog.CatalogTestUtil;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FakeEditLog;
import org.apache.doris.catalog.FakeEnv;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexState;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Partition.PartitionState;
import org.apache.doris.catalog.PartitionStateToken;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.FeMetaVersion;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.task.AgentTask;
import org.apache.doris.task.AgentTaskQueue;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TTaskType;
import org.apache.doris.transaction.FakeTransactionIDGenerator;
import org.apache.doris.transaction.GlobalTransactionMgr;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import mockit.Mock;
import mockit.MockUp;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;

import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class IndexChangeJobTest {

    private static String fileName = "./IndexChangeJobTest";

    private static FakeEditLog fakeEditLog;
    private static FakeEnv fakeEnv;
    private static FakeTransactionIDGenerator fakeTransactionIDGenerator;
    private static GlobalTransactionMgr masterTransMgr;
    private static GlobalTransactionMgr slaveTransMgr;
    private static Env masterEnv;
    private static Env slaveEnv;

    private static Analyzer analyzer;
    private static ConnectContext ctx;
    private static CancelAlterTableStmt cancelAlterTableStmt;

    @Rule
    public ExpectedException expectedEx = ExpectedException.none();

    @Before
    public void setUp()
            throws InstantiationException, IllegalAccessException, IllegalArgumentException, InvocationTargetException,
            NoSuchMethodException, SecurityException, UserException {
        FakeEnv.setMetaVersion(FeMetaVersion.VERSION_CURRENT);
        fakeEditLog = new FakeEditLog();
        fakeEnv = new FakeEnv();
        fakeTransactionIDGenerator = new FakeTransactionIDGenerator();
        masterEnv = CatalogTestUtil.createTestCatalog();
        slaveEnv = CatalogTestUtil.createTestCatalog();
        masterTransMgr = (GlobalTransactionMgr) masterEnv.getGlobalTransactionMgr();
        masterTransMgr.setEditLog(masterEnv.getEditLog());
        slaveTransMgr = (GlobalTransactionMgr) slaveEnv.getGlobalTransactionMgr();
        slaveTransMgr.setEditLog(slaveEnv.getEditLog());
        //analyzer = AccessTestUtil.fetchAdminAnalyzer(false);
        // Initialize ConnectContext
        ctx = new ConnectContext();
        new MockUp<ConnectContext>() {
            @Mock
            public ConnectContext get() {
                return ctx;
            }
        };
        FeConstants.runningUnitTest = true;
        AgentTaskQueue.clearAllTasks();
    }

    @Test
    public void testCreateIndexIndexChange() throws UserException {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(0, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
    }

    @Test
    public void testBuildIndexIndexChange() throws UserException {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        BuildIndexClause buildIndexClause = new BuildIndexClause(tableName, indexName, null, false);
        buildIndexClause.analyze(analyzer);
        alterClauses.add(buildIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());
    }

    @Test
    public void testDropIndexIndexChange() throws UserException {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        DropIndexClause dropIndexClause = new DropIndexClause(indexName, false, tableName, false);
        dropIndexClause.analyze(analyzer);
        alterClauses.add(dropIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());
        Assert.assertEquals(olapTable.getIndexes().size(), 0);
    }

    @Test
    // start a build index job, then normally finish it
    public void testBuildIndexIndexChangeNormal() throws UserException {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        BuildIndexClause buildIndexClause = new BuildIndexClause(tableName, indexName, null, false);
        buildIndexClause.analyze(analyzer);
        alterClauses.add(buildIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);
        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        // finish alter tasks
        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assert.assertEquals(3, tasks.size());
        for (AgentTask agentTask : tasks) {
            agentTask.setFinished(true);
        }

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangejob.getJobState());
    }

    @Test
    // start a drop index job, then normally finish it
    public void testDropIndexIndexChangeNormal() throws UserException {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        DropIndexClause dropIndexClause = new DropIndexClause(indexName, false, tableName, false);
        dropIndexClause.analyze(analyzer);
        alterClauses.add(dropIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);
        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        // finish alter tasks
        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assert.assertEquals(3, tasks.size());
        for (AgentTask agentTask : tasks) {
            agentTask.setFinished(true);
        }

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangejob.getJobState());
    }

    @Test
    public void testCancelBuildIndexIndexChangeNormal() throws UserException {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        BuildIndexClause buildIndexClause = new BuildIndexClause(tableName, indexName, null, false);
        buildIndexClause.analyze(analyzer);
        alterClauses.add(buildIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);
        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        // cancel build index job
        cancelAlterTableStmt = new CancelAlterTableStmt(ShowAlterStmt.AlterType.INDEX, tableName);
        cancelAlterTableStmt.analyze(analyzer);
        schemaChangeHandler.cancel(cancelAlterTableStmt);

        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assert.assertEquals(0, tasks.size());
        Assert.assertEquals(IndexChangeJob.JobState.CANCELLED, indexChangejob.getJobState());
    }

    @Test
    public void testBuildIndexIndexChangeWhileTableNotStable() throws  Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        olapTable.setState(OlapTableState.SCHEMA_CHANGE);
        expectedEx.expect(DdlException.class);
        expectedEx.expectMessage("errCode = 2, detailMessage = Table[testTable1]'s state(SCHEMA_CHANGE) is not NORMAL. Do not allow doing ALTER ops");
        schemaChangeHandler.process(alterClauses, db, olapTable);

        olapTable.setState(OlapTableState.NORMAL);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        BuildIndexClause buildIndexClause = new BuildIndexClause(tableName, indexName, null, false);
        buildIndexClause.analyze(analyzer);
        alterClauses.add(buildIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

        Partition testPartition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);
        MaterializedIndex baseIndex = testPartition.getBaseIndex();
        Assert.assertEquals(IndexState.NORMAL, baseIndex.getState());
        Assert.assertEquals(PartitionState.NORMAL, testPartition.getState());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        Tablet baseTablet = baseIndex.getTablets().get(0);
        List<Replica> replicas = baseTablet.getReplicas();
        Replica replica2 = replicas.get(1);

        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job, set replica2 to clone
        replica2.setState(Replica.ReplicaState.CLONE);
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());

        // rerun waiting txn job, set replica2 to normal
        replica2.setState(Replica.ReplicaState.NORMAL);
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);

        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        // finish alter tasks
        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assert.assertEquals(3, tasks.size());
        for (AgentTask agentTask : tasks) {
            agentTask.setFinished(true);
        }

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangejob.getJobState());
    }

    @Test
    public void testDropIndexIndexChangeWhileTableNotStable() throws  Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        olapTable.setState(OlapTableState.SCHEMA_CHANGE);
        expectedEx.expect(DdlException.class);
        expectedEx.expectMessage("errCode = 2, detailMessage = Table[testTable1]'s state(SCHEMA_CHANGE) is not NORMAL. Do not allow doing ALTER ops");
        schemaChangeHandler.process(alterClauses, db, olapTable);

        olapTable.setState(OlapTableState.NORMAL);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        DropIndexClause dropIndexClause = new DropIndexClause(indexName, false, tableName, false);
        dropIndexClause.analyze(analyzer);
        alterClauses.add(dropIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

        Partition testPartition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);
        MaterializedIndex baseIndex = testPartition.getBaseIndex();
        Assert.assertEquals(IndexState.NORMAL, baseIndex.getState());
        Assert.assertEquals(PartitionState.NORMAL, testPartition.getState());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        Tablet baseTablet = baseIndex.getTablets().get(0);
        List<Replica> replicas = baseTablet.getReplicas();
        Replica replica2 = replicas.get(1);

        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job, set replica2 to clone
        replica2.setState(Replica.ReplicaState.CLONE);
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());

        // rerun waiting txn job, set replica2 to normal
        replica2.setState(Replica.ReplicaState.NORMAL);
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);

        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        // finish alter tasks
        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assert.assertEquals(3, tasks.size());
        for (AgentTask agentTask : tasks) {
            agentTask.setFinished(true);
        }

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangejob.getJobState());
    }

    @Test
    public void testBuildIndexFailedWithMinFailedNum() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        BuildIndexClause buildIndexClause = new BuildIndexClause(tableName, indexName, null, false);
        buildIndexClause.analyze(analyzer);
        alterClauses.add(buildIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);
        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assert.assertEquals(3, tasks.size());

        // if one task failed, the job should be failed
        // if task error is not OBTAIN_LOCK_FAILED, the job should be failed after
        // MIN_FAILED_NUM = 3 times
        AgentTask agentTask = tasks.get(0);
        agentTask.setErrorCode(TStatusCode.IO_ERROR);
        Assert.assertEquals(agentTask.getFailedTimes(), 0);
        for (int i = 0; i < IndexChangeJob.MIN_FAILED_NUM; i++) {
            agentTask.failed();
            schemaChangeHandler.runAfterCatalogReady();
            if (i < IndexChangeJob.MIN_FAILED_NUM - 1) {
                Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
            }
        }
        Assert.assertEquals(IndexChangeJob.JobState.CANCELLED, indexChangejob.getJobState());
    }

    @Test
    public void testBuildIndexFailedWithMaxFailedNum() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        BuildIndexClause buildIndexClause = new BuildIndexClause(tableName, indexName, null, false);
        buildIndexClause.analyze(analyzer);
        alterClauses.add(buildIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assert.assertEquals(0, indexChangejob.invertedIndexBatchTask.getTaskNum());

        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assert.assertEquals(3, indexChangejob.invertedIndexBatchTask.getTaskNum());
        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assert.assertEquals(3, tasks.size());

        // if one task failed, the job should be failed
        // if task error is OBTAIN_LOCK_FAILED, the job should be failed after
        // MAX_FAILED_NUM = 10 times
        AgentTask agentTask = tasks.get(0);
        agentTask.setErrorCode(TStatusCode.OBTAIN_LOCK_FAILED);
        Assert.assertEquals(agentTask.getFailedTimes(), 0);
        for (int i = 0; i < IndexChangeJob.MAX_FAILED_NUM; i++) {
            agentTask.failed();
            schemaChangeHandler.runAfterCatalogReady();
            if (i < IndexChangeJob.MAX_FAILED_NUM - 1) {
                Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
            }
        }
        Assert.assertEquals(IndexChangeJob.JobState.CANCELLED, indexChangejob.getJobState());
    }

    @Test
    public void testNgramBfBuildIndex() throws UserException {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        Database db = new Database(CatalogTestUtil.testDbId1, CatalogTestUtil.testDb1);
        masterEnv.unprotectCreateDb(db);
        CatalogTestUtil.createDupTable(db);
        OlapTable table = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId2);
        String indexName = "ngram_bf_index";
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(table.getBaseSchema().get(3).getName()),
                IndexDef.IndexType.NGRAM_BF,
                Maps.newHashMap(), "ngram bf index");
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                table.getName());
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        alterClauses.add(createIndexClause);

        // Test with enable_add_index_for_new_data = true
        ConnectContext context = ConnectContext.get();
        context.getSessionVariable().setEnableAddIndexForNewData(true);
        schemaChangeHandler.process(alterClauses, db, table);
        Map<Long, AlterJobV2> indexChangeJobMap = schemaChangeHandler.getAlterJobsV2();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(1, table.getIndexes().size());
        Assert.assertEquals("ngram_bf_index", table.getIndexes().get(0).getIndexName());

        SchemaChangeJobV2 jobV2 = (SchemaChangeJobV2) indexChangeJobMap.values().stream()
                .findFirst()
                .orElse(null);
        Assert.assertEquals(0, jobV2.schemaChangeBatchTask.getTaskNum());
        Assert.assertEquals(AlterJobV2.JobState.FINISHED, jobV2.getJobState());

        // Clean up for next test
        table.setIndexes(Lists.newArrayList());
        indexChangeJobMap.clear();
        AgentTaskQueue.clearAllTasks();

        // Test with enable_add_index_for_new_data = false
        context.getSessionVariable().setEnableAddIndexForNewData(false);
        String indexName2 = "ngram_bf_index2";
        IndexDef indexDef2 = new IndexDef(indexName2, false,
                Lists.newArrayList(table.getBaseSchema().get(3).getName()),
                IndexDef.IndexType.NGRAM_BF,
                Maps.newHashMap(), "ngram bf index2");

        createIndexClause = new CreateIndexClause(tableName, indexDef2, false);
        createIndexClause.analyze(analyzer);
        ArrayList<AlterClause> alterClauses2 = new ArrayList<>();
        alterClauses2.add(createIndexClause);
        schemaChangeHandler.process(alterClauses2, db, table);
        indexChangeJobMap = schemaChangeHandler.getAlterJobsV2();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.SCHEMA_CHANGE, table.getState());

        jobV2 = (SchemaChangeJobV2) indexChangeJobMap.values().stream()
                .findFirst()
                .orElse(null);
        Assert.assertEquals(0, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(AlterJobV2.JobState.WAITING_TXN, jobV2.getJobState());
        Assert.assertEquals(0, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(AlterJobV2.JobState.RUNNING, jobV2.getJobState());
        Assert.assertEquals(1, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(AlterJobV2.JobState.RUNNING, jobV2.getJobState());
        Assert.assertEquals(1, jobV2.schemaChangeBatchTask.getTaskNum());

        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER);
        Assert.assertEquals(1, tasks.size());
        for (AgentTask agentTask : tasks) {
            agentTask.setFinished(true);
        }

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(AlterJobV2.JobState.FINISHED, jobV2.getJobState());
        Assert.assertEquals(1, table.getIndexes().size());
        Assert.assertEquals("ngram_bf_index2", table.getIndexes().get(0).getIndexName());
    }

    @Test
    public void testCancelNgramBfBuildIndex() throws UserException {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        Database db = new Database(CatalogTestUtil.testDbId1, CatalogTestUtil.testDb1);
        masterEnv.unprotectCreateDb(db);
        CatalogTestUtil.createDupTable(db);
        OlapTable table = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId2);
        String indexName = "ngram_bf_index";
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(table.getBaseSchema().get(3).getName()),
                IndexDef.IndexType.NGRAM_BF,
                Maps.newHashMap(), "ngram bf index");
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                table.getName());
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        alterClauses.add(createIndexClause);

        //cancel test can only with enable_add_index_for_new_data = false
        ctx.getSessionVariable().setEnableAddIndexForNewData(false);
        schemaChangeHandler.process(alterClauses, db, table);
        Map<Long, AlterJobV2> indexChangeJobMap = schemaChangeHandler.getAlterJobsV2();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.SCHEMA_CHANGE, table.getState());

        SchemaChangeJobV2 jobV2 = (SchemaChangeJobV2) indexChangeJobMap.values().stream()
                .findFirst()
                .orElse(null);
        Assert.assertEquals(0, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(AlterJobV2.JobState.WAITING_TXN, jobV2.getJobState());
        Assert.assertEquals(0, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(AlterJobV2.JobState.RUNNING, jobV2.getJobState());
        Assert.assertEquals(1, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(AlterJobV2.JobState.RUNNING, jobV2.getJobState());
        Assert.assertEquals(1, jobV2.schemaChangeBatchTask.getTaskNum());

        cancelAlterTableStmt = new CancelAlterTableStmt(ShowAlterStmt.AlterType.COLUMN, tableName);
        cancelAlterTableStmt.analyze(analyzer);
        schemaChangeHandler.cancel(cancelAlterTableStmt);

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(AlterJobV2.JobState.CANCELLED, jobV2.getJobState());
    }

    // Gives the partition of the test table a state token on the given catalog and returns the partition.
    private static Partition givePartitionStateToken(Env env) throws UserException {
        Database db = env.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        Partition partition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);
        partition.setStateToken(new PartitionStateToken("aaaa", partition.getVisibleVersion(),
                partition.getVisibleVersionTime()));
        Assert.assertEquals("aaaa", PartitionStateToken.effective(partition));
        return partition;
    }

    // Creates an inverted index on the test table of the master and a job of it in WAITING_TXN: a BUILD INDEX job, or
    // a DROP INDEX job that drops the index again.
    private static IndexChangeJob createIndexChangeJob(SchemaChangeHandler schemaChangeHandler, boolean isDrop)
            throws UserException {
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        alterClauses.clear();
        if (isDrop) {
            DropIndexClause dropIndexClause = new DropIndexClause(indexName, false, tableName, false);
            dropIndexClause.analyze(analyzer);
            alterClauses.add(dropIndexClause);
        } else {
            BuildIndexClause buildIndexClause = new BuildIndexClause(tableName, indexName, null, false);
            buildIndexClause.analyze(analyzer);
            alterClauses.add(buildIndexClause);
        }
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        IndexChangeJob indexChangeJob = indexChangeJobMap.values().stream().findAny().get();
        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangeJob.getJobState());
        return indexChangeJob;
    }

    private static IndexChangeJob createBuildIndexJob(SchemaChangeHandler schemaChangeHandler) throws UserException {
        return createIndexChangeJob(schemaChangeHandler, false);
    }

    // Replays the logged job on the follower catalog, as EditLog does with OP_INVERTED_INDEX_JOB.
    private static void replayOnSlave(String loggedJob) throws Exception {
        FakeEnv.setEnv(slaveEnv);
        slaveEnv.getSchemaChangeHandler().replayIndexChangeJob(
                GsonUtils.GSON.fromJson(loggedJob, IndexChangeJob.class));
        FakeEnv.setEnv(masterEnv);
    }

    // The partition of the test table is the only one that has an inverted index job that is not done.
    private static void assertOnlyThePartitionHasAJobThatIsNotDone(SchemaChangeHandler schemaChangeHandler) {
        Map<Long, Set<Long>> partitionIdsOfTables = schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs();
        Assert.assertEquals(Sets.newHashSet(CatalogTestUtil.testTableId1), partitionIdsOfTables.keySet());
        Assert.assertEquals(Sets.newHashSet(CatalogTestUtil.testPartitionId1),
                partitionIdsOfTables.get(CatalogTestUtil.testTableId1));
    }

    // The tasks of the job change the index files of the replicas in place while the table is NORMAL and the version
    // stays the same. The job neither taints the partition nor invalidates its token when it is created, on the master
    // and in the replay: a backup and a restore ask the jobs instead (IndexChangeJob#mayChangeIndexFilesSince).
    private void assertCreatingTheJobChangesNoStateToken(boolean isDrop) throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition partition = givePartitionStateToken(masterEnv);
        Partition slavePartition = givePartitionStateToken(slaveEnv);
        Assert.assertTrue(schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs().isEmpty());
        Assert.assertTrue(slaveEnv.getSchemaChangeHandler().getPartitionIdsOfUnfinishedIndexChangeJobs().isEmpty());

        IndexChangeJob indexChangeJob = createIndexChangeJob(schemaChangeHandler, isDrop);
        Assert.assertEquals(0, AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX).size());
        Assert.assertEquals("aaaa", PartitionStateToken.effective(partition));
        Assert.assertFalse(PartitionStateToken.isTainted(partition));
        assertOnlyThePartitionHasAJobThatIsNotDone(schemaChangeHandler);

        replayOnSlave(indexChangeJob.toJson());
        Assert.assertEquals("aaaa", PartitionStateToken.effective(slavePartition));
        Assert.assertFalse(PartitionStateToken.isTainted(slavePartition));
        assertOnlyThePartitionHasAJobThatIsNotDone(slaveEnv.getSchemaChangeHandler());
    }

    @Test
    public void testBuildIndexJobChangesNoStateTokenWhenCreated() throws Exception {
        assertCreatingTheJobChangesNoStateToken(false);
    }

    @Test
    public void testDropIndexJobChangesNoStateTokenWhenCreated() throws Exception {
        assertCreatingTheJobChangesNoStateToken(true);
    }

    // The tasks wrote the index files of the partition at its version: the state token no longer names them. The
    // partition is not tainted, so its next write (or a backup) gives it a new token.
    private void assertFinishedJobInvalidatesStateToken(boolean isDrop) throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition partition = givePartitionStateToken(masterEnv);
        Partition slavePartition = givePartitionStateToken(slaveEnv);
        long version = partition.getVisibleVersion();
        IndexChangeJob indexChangeJob = createIndexChangeJob(schemaChangeHandler, isDrop);
        String createLog = indexChangeJob.toJson();

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangeJob.getJobState());
        Assert.assertEquals("aaaa", PartitionStateToken.effective(partition));
        assertOnlyThePartitionHasAJobThatIsNotDone(schemaChangeHandler);
        for (AgentTask agentTask : AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX)) {
            agentTask.setFinished(true);
        }
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangeJob.getJobState());
        Assert.assertEquals(version, partition.getVisibleVersion());
        Assert.assertNull(PartitionStateToken.effective(partition));
        Assert.assertFalse(PartitionStateToken.isTainted(partition));
        Assert.assertTrue(schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs().isEmpty());

        replayOnSlave(createLog);
        Assert.assertEquals("aaaa", PartitionStateToken.effective(slavePartition));
        replayOnSlave(indexChangeJob.toJson());
        Assert.assertNull(PartitionStateToken.effective(slavePartition));
        Assert.assertFalse(PartitionStateToken.isTainted(slavePartition));
        Assert.assertTrue(slaveEnv.getSchemaChangeHandler().getPartitionIdsOfUnfinishedIndexChangeJobs().isEmpty());
    }

    @Test
    public void testFinishedIndexChangeInvalidatesStateToken() throws Exception {
        assertFinishedJobInvalidatesStateToken(false);
    }

    @Test
    public void testFinishedDropIndexChangeInvalidatesStateToken() throws Exception {
        assertFinishedJobInvalidatesStateToken(true);
    }

    @Test
    // the tasks may have changed the index files of some replicas and the cancel does not undo them
    public void testCancelAfterTasksSentTaintsPartition() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition partition = givePartitionStateToken(masterEnv);
        Partition slavePartition = givePartitionStateToken(slaveEnv);
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        String createLog = indexChangeJob.toJson();

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangeJob.getJobState());
        Assert.assertEquals("aaaa", PartitionStateToken.effective(partition));
        Assert.assertTrue(indexChangeJob.cancel("user cancelled"));
        Assert.assertEquals(IndexChangeJob.JobState.CANCELLED, indexChangeJob.getJobState());
        Assert.assertTrue(PartitionStateToken.isTainted(partition));
        Assert.assertNull(PartitionStateToken.effective(partition));

        replayOnSlave(createLog);
        Assert.assertFalse(PartitionStateToken.isTainted(slavePartition));
        replayOnSlave(indexChangeJob.toJson());
        Assert.assertTrue(PartitionStateToken.isTainted(slavePartition));
        Assert.assertNull(PartitionStateToken.effective(slavePartition));
    }

    @Test
    // whether the tasks were sent is not logged (and a new master sends them again): a cancel while WAITING_TXN
    // taints too, on the master and in the replay
    public void testCancelWhileWaitingTxnTaintsPartition() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition partition = givePartitionStateToken(masterEnv);
        Partition slavePartition = givePartitionStateToken(slaveEnv);
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        String createLog = indexChangeJob.toJson();
        Assert.assertEquals("aaaa", PartitionStateToken.effective(partition));

        Assert.assertTrue(indexChangeJob.cancel("user cancelled"));
        Assert.assertEquals(IndexChangeJob.JobState.CANCELLED, indexChangeJob.getJobState());
        Assert.assertEquals(0, AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX).size());
        Assert.assertTrue(PartitionStateToken.isTainted(partition));
        Assert.assertNull(PartitionStateToken.effective(partition));

        replayOnSlave(createLog);
        Assert.assertEquals("aaaa", PartitionStateToken.effective(slavePartition));
        replayOnSlave(indexChangeJob.toJson());
        Assert.assertTrue(PartitionStateToken.isTainted(slavePartition));
        Assert.assertNull(PartitionStateToken.effective(slavePartition));
    }

    @Test
    // The table is dropped, and the job is cancelled for that reason: the replay of the cancel finds no table, so no
    // partition to change the token of
    public void testReplayOfTheCancelOfAJobOfADroppedTableChangesNothing() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition slavePartition = givePartitionStateToken(slaveEnv);
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        String createLog = indexChangeJob.toJson();
        Assert.assertTrue(indexChangeJob.cancel("table dropped"));

        replayOnSlave(createLog);
        Assert.assertEquals("aaaa", PartitionStateToken.effective(slavePartition));
        Database slaveDb = slaveEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable slaveTable = (OlapTable) slaveDb.getTableOrDdlException(CatalogTestUtil.testTableId1);
        slaveDb.unregisterTable(slaveTable.getName());
        replayOnSlave(indexChangeJob.toJson());
        Assert.assertEquals(IndexChangeJob.JobState.CANCELLED, slaveEnv.getSchemaChangeHandler()
                .getIndexChangeJobs().get(indexChangeJob.getJobId()).getJobState());
    }

    @Test
    // What a backup and a restore ask the jobs: the partitions, by table, of the jobs that are not done, or that ended
    // at or after a time (a job that is cancelled is as one that is finished)
    public void testTheJobsTellWhichPartitionsMayHaveChangedIndexFilesSince() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Assert.assertTrue(schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs().isEmpty());
        Assert.assertTrue(schemaChangeHandler.getPartitionIdsOfIndexChangeJobsSince(0L).isEmpty());
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        Map<Long, Set<Long>> theTestPartition = Collections.singletonMap(CatalogTestUtil.testTableId1,
                Sets.newHashSet(CatalogTestUtil.testPartitionId1));
        Map<Long, Set<Long>> nothing = Collections.emptyMap();

        // not done: whatever the time is
        Assert.assertEquals(theTestPartition, schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs());
        Assert.assertEquals(theTestPartition,
                schemaChangeHandler.getPartitionIdsOfIndexChangeJobsSince(Long.MAX_VALUE));
        Assert.assertTrue(indexChangeJob.mayChangeIndexFilesSince(Long.MAX_VALUE));

        for (IndexChangeJob.JobState doneState : new IndexChangeJob.JobState[] {
                IndexChangeJob.JobState.FINISHED, IndexChangeJob.JobState.CANCELLED}) {
            indexChangeJob.setJobState(doneState);
            indexChangeJob.setFinishedTimeMs(5000L);
            Assert.assertEquals(nothing, schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs());
            Assert.assertEquals(theTestPartition, schemaChangeHandler.getPartitionIdsOfIndexChangeJobsSince(4999L));
            Assert.assertEquals(theTestPartition, schemaChangeHandler.getPartitionIdsOfIndexChangeJobsSince(5000L));
            Assert.assertEquals(nothing, schemaChangeHandler.getPartitionIdsOfIndexChangeJobsSince(5001L));
            Assert.assertTrue(indexChangeJob.mayChangeIndexFilesSince(5000L));
            Assert.assertFalse(indexChangeJob.mayChangeIndexFilesSince(5001L));
        }
    }

    @Test
    // the job writes its state before its end time: a reader that sees only the state does not take it for an old job
    public void testAJobThatIsDoneWithoutAnEndTimeYetMayChangeIndexFiles() {
        IndexChangeJob indexChangeJob = new IndexChangeJob();
        indexChangeJob.setJobState(IndexChangeJob.JobState.FINISHED);
        Assert.assertEquals(-1L, indexChangeJob.getFinishedTimeMs());
        Assert.assertTrue(indexChangeJob.mayChangeIndexFilesSince(Long.MAX_VALUE));
        indexChangeJob.setFinishedTimeMs(5000L);
        Assert.assertFalse(indexChangeJob.mayChangeIndexFilesSince(5001L));
    }

    // The token that a backup of the test table, created at createTime, records for its partition: the token is copied
    // with the metadata of the table before the snapshots are taken, and omitted when all the snapshots are taken if an
    // index job of the partition may have changed its index files since the backup was created.
    private static String stateTokenRecordedByABackupCreatedAt(long createTime) throws Exception {
        boolean origTrack = Config.restore_state_token_track;
        Config.restore_state_token_track = true;
        try {
            Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
            OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
            Partition partition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);
            BackupMeta meta = new BackupMeta(Lists.newArrayList(olapTable), Lists.newArrayList());
            Map<Long, SnapshotInfo> snapshots = Maps.newHashMap();
            for (MaterializedIndex index : partition.getMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE)) {
                for (Tablet tablet : index.getTablets()) {
                    snapshots.put(tablet.getId(), new SnapshotInfo(db.getId(), olapTable.getId(), partition.getId(),
                            index.getId(), tablet.getId(), 1L, 0, "/p", Lists.newArrayList()));
                }
            }
            BackupJobInfo info = BackupJobInfo.fromCatalog(createTime, "l", db.getFullName(), db.getId(),
                    BackupContent.ALL, meta, snapshots, Maps.newHashMap());
            BackupJob job = new BackupJob();
            Deencapsulation.setField(job, "env", masterEnv);
            Deencapsulation.setField(job, "dbId", db.getId());
            Deencapsulation.setField(job, "jobInfo", info);
            Deencapsulation.setField(job, "createTime", createTime);
            job.omitStateTokenOfTaintedPartitions();
            return info.getOlapTableInfo(olapTable.getName()).getPartInfo(partition.getName()).stateToken;
        } finally {
            Config.restore_state_token_track = origTrack;
        }
    }

    @Test
    // The tasks of the job are being sent or run, and the backup is created before or after the job: the files change
    // while the snapshots are taken, or have been changed by tasks that are not done
    public void testBackupRecordsNoTokenOfAPartitionWhoseIndexJobIsNotDone() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition partition = givePartitionStateToken(masterEnv);
        Assert.assertEquals("aaaa", stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis()));

        // the job is created while the snapshots are taken (and the token was copied before)
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        Assert.assertEquals("aaaa", PartitionStateToken.effective(partition));
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis()));

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangeJob.getJobState());
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis()));
        // the job was created before the backup
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis() + 3600 * 1000L));
    }

    @Test
    // A job that ended at or after the creation of the backup: the files may have changed while the snapshots were
    // taken. A job that ended before it: its tasks are done, and the partition got a new token afterwards.
    public void testBackupRecordsTheTokenOfAPartitionWhoseIndexJobEndedBeforeItWasCreated() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        schemaChangeHandler.runAfterCatalogReady();
        for (AgentTask agentTask : AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX)) {
            agentTask.setFinished(true);
        }
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangeJob.getJobState());
        long finishedTime = indexChangeJob.getFinishedTimeMs();
        // the finished job invalidated the token: the partition got a new one after that (a write, or a backup)
        Partition partition = givePartitionStateToken(masterEnv);
        Assert.assertEquals("aaaa", PartitionStateToken.effective(partition));

        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(finishedTime - 1));
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(finishedTime));
        Assert.assertEquals("aaaa", stateTokenRecordedByABackupCreatedAt(finishedTime + 1));
    }

    @Test
    // A job that is cancelled is asked as one that is finished: the cancel tainted the partition (a restore that
    // downloads it adopts the token of its backup and untaints it, and the job may have changed the files before that)
    public void testBackupAsksACancelledIndexJobAsAFinishedOne() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertTrue(indexChangeJob.cancel("user cancelled"));
        long cancelledTime = indexChangeJob.getFinishedTimeMs();
        Assert.assertNotEquals(-1L, cancelledTime);
        // the taint is not what is asked here: untaint the partition, as a download of a restore does
        Partition partition = givePartitionStateToken(masterEnv);
        Assert.assertFalse(PartitionStateToken.isTainted(partition));

        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(cancelledTime - 1));
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(cancelledTime));
        Assert.assertEquals("aaaa", stateTokenRecordedByABackupCreatedAt(cancelledTime + 1));
    }

    @Test
    // The jobs are asked by table and partition: the job of another partition, or of another table, changes nothing
    // of this partition
    public void testBackupRecordsTheTokenOfAPartitionWhoseOnlyIndexJobsAreOfOtherPartitions() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        givePartitionStateToken(masterEnv);
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis()));

        // the job is of another partition of the table
        indexChangeJob.setPartitionId(CatalogTestUtil.testPartitionId1 + 1);
        Assert.assertEquals("aaaa", stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis()));

        // the job is of a partition with the id of this partition, of another table
        indexChangeJob.setPartitionId(CatalogTestUtil.testPartitionId1);
        schemaChangeHandler.getIndexChangeJobs().remove(indexChangeJob.getJobId());
        IndexChangeJob jobOfAnotherTable = new IndexChangeJob(masterEnv.getNextId(), CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1 + 1, "another_table", 1000L);
        jobOfAnotherTable.setPartitionId(CatalogTestUtil.testPartitionId1);
        schemaChangeHandler.getIndexChangeJobs().put(jobOfAnotherTable.getJobId(), jobOfAnotherTable);
        Assert.assertEquals("aaaa", stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis()));
    }

    @Test
    // A job that is done is removed after history_job_keep_max_second: one that ended since a backup (that is younger
    // than that) was created is still there to be asked
    public void testAJobThatEndedSinceAYoungBackupWasCreatedIsNotCleaned() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        givePartitionStateToken(masterEnv);
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        long now = System.currentTimeMillis();
        indexChangeJob.setJobState(IndexChangeJob.JobState.FINISHED);
        indexChangeJob.setFinishedTimeMs(now - 1000L);

        Deencapsulation.invoke(schemaChangeHandler, "clearExpireFinishedOrCancelledIndexChangeJobs");
        Assert.assertTrue(schemaChangeHandler.getIndexChangeJobs().containsKey(indexChangeJob.getJobId()));
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(now - 2000L));
        Assert.assertEquals("aaaa", stateTokenRecordedByABackupCreatedAt(now));

        // only the jobs that ended long before any backup that could still be running was created are removed
        indexChangeJob.setFinishedTimeMs(now - (Config.history_job_keep_max_second + 10L) * 1000L);
        Deencapsulation.invoke(schemaChangeHandler, "clearExpireFinishedOrCancelledIndexChangeJobs");
        Assert.assertFalse(schemaChangeHandler.getIndexChangeJobs().containsKey(indexChangeJob.getJobId()));
    }
}
