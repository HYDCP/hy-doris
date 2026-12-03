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

package org.apache.doris.service;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.load.routineload.KafkaRoutineLoadJob;
import org.apache.doris.planner.StreamLoadPlanner;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TFileCompressType;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TPipelineFragmentParams;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStreamLoadMultiTablePutResult;
import org.apache.doris.thrift.TStreamLoadPutRequest;
import org.apache.doris.thrift.TStreamLoadPutResult;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.TransactionState.LoadJobSourceType;
import org.apache.doris.transaction.TransactionState.TxnCoordinator;
import org.apache.doris.transaction.TransactionState.TxnSourceType;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

class StreamLoadUsernameTest extends TestWithFeService {
    private static final String DB_NAME = "load_username_db";
    private static final String FIRST_TABLE = "first_target";
    private static final String SECOND_TABLE = "second_target";

    private Database db;
    private OlapTable firstTable;
    private OlapTable secondTable;

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabaseAndUse(DB_NAME);
        addUser("multi_table_owner", false);
        createTable("CREATE TABLE first_target (k INT NOT NULL) DISTRIBUTED BY HASH(k)"
                + " BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        createTable("CREATE TABLE second_target (k INT NOT NULL) DISTRIBUTED BY HASH(k)"
                + " BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        db = Env.getCurrentInternalCatalog().getDbOrMetaException(DB_NAME);
        firstTable = (OlapTable) db.getTableNullable(FIRST_TABLE);
        secondTable = (OlapTable) db.getTableNullable(SECOND_TABLE);
    }

    @Test
    void streamLoadPutSendsRequestUsernameInPipelineFragment() throws Exception {
        long txnId = beginLoadTransaction("username_stream_load", Collections.singletonList(firstTable.getId()),
                LoadJobSourceType.BACKEND_STREAMING);
        TStreamLoadPutRequest request = newLoadRequest("root", txnId);
        FrontendServiceImpl service = new FrontendServiceImpl(ExecuteEnv.getInstance());
        ConnectContext.remove();
        try {
            TStreamLoadPutResult result = service.streamLoadPut(request);
            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.getStatus().toString());
            assertFragmentUsername(FIRST_TABLE, "root", result.getPipelineParams());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    void multiTableRoutineLoadPutSendsRequestOwnerInEveryPipelineFragment() throws Exception {
        long txnId = beginLoadTransaction("username_multi_table_load",
                Arrays.asList(firstTable.getId(), secondTable.getId()), LoadJobSourceType.ROUTINE_LOAD_TASK);
        TStreamLoadPutRequest request = newLoadRequest("multi_table_owner", txnId)
                .setTableNames(Arrays.asList(FIRST_TABLE, SECOND_TABLE));
        FrontendServiceImpl service = new FrontendServiceImpl(ExecuteEnv.getInstance());
        ConnectContext.remove();
        try {
            TStreamLoadMultiTablePutResult result = service.streamLoadMultiTablePut(request);
            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.getStatus().toString());
            Assertions.assertEquals(2, result.getPipelineParamsSize());
            assertFragmentUsername(FIRST_TABLE, "multi_table_owner", result.getPipelineParams().get(0));
            assertFragmentUsername(SECOND_TABLE, "multi_table_owner", result.getPipelineParams().get(1));
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    void singleTableRoutineLoadPlanSendsJobOwnerInsteadOfCaller() throws Exception {
        long txnId = beginLoadTransaction("username_routine_load", Collections.singletonList(firstTable.getId()),
                LoadJobSourceType.ROUTINE_LOAD_TASK);
        UserIdentity owner = UserIdentity.createAnalyzedUserIdentWithIp("single_table_owner", "%");
        KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(Env.getCurrentEnv().getNextId(), "username_routine_load",
                db.getId(), firstTable.getId(), "localhost:9092", "test_topic", owner);
        StreamLoadPlanner planner = new StreamLoadPlanner(db, firstTable, job);
        TPipelineFragmentParams fragment = job.plan(planner, new TUniqueId(1, txnId), txnId);
        assertFragmentUsername(FIRST_TABLE, "single_table_owner", fragment);
    }

    private long beginLoadTransaction(String label, List<Long> tableIds, LoadJobSourceType source) throws Exception {
        return Env.getCurrentGlobalTransactionMgr().beginTransaction(db.getId(), tableIds, label,
                new TxnCoordinator(TxnSourceType.FE, 0L, "127.0.0.1", 0L), source, 60);
    }

    private TStreamLoadPutRequest newLoadRequest(String user, long txnId) {
        return new TStreamLoadPutRequest(user, "", DB_NAME, FIRST_TABLE, new TUniqueId(1, txnId), txnId,
                TFileType.FILE_STREAM, TFileFormatType.FORMAT_CSV_PLAIN)
                .setCompressType(TFileCompressType.UNKNOWN).setTimeout(60);
    }

    private static void assertFragmentUsername(String table, String user, TPipelineFragmentParams fragment) {
        Assertions.assertNotNull(fragment);
        Assertions.assertEquals(table, fragment.getTableName());
        Assertions.assertTrue(fragment.isSetResourceInfo());
        Assertions.assertEquals(user, fragment.getResourceInfo().getUser());
    }
}
