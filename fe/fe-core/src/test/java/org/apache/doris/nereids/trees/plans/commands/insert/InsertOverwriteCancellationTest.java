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

package org.apache.doris.nereids.trees.plans.commands.insert;

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.common.Status;
import org.apache.doris.mysql.MysqlErrPacket;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class InsertOverwriteCancellationTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        createDatabaseAndUse("overwrite_cancel");
        createTable("CREATE TABLE dst (id INT) DUPLICATE KEY(id) "
                + "PARTITION BY RANGE(id) (PARTITION p1 VALUES LESS THAN (10)) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
    }

    @ParameterizedTest
    @CsvSource({"'', registerTask", "PARTITION(p1), registerTask", "PARTITION(*), registerTaskGroup"})
    public void testTimeoutBeforeRegistration(String partition, String stage) throws Exception {
        String sql = "INSERT OVERWRITE TABLE dst " + partition + " SELECT 1";
        StatementBase stmt = new NereidsParser().parseSQL(sql).get(0);
        stmt.setOrigStmt(new OriginStatement(sql, 0));
        StmtExecutor executor = new StmtExecutor(connectContext, stmt);
        connectContext.setExecutor(executor);
        connectContext.getState().reset();

        // A timeout during planning can cancel the command before it has a coordinator or task id.
        executor.cancel(Status.TIMEOUT);
        executor.execute();

        QueryState state = connectContext.getState();
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, state.getStateType());
        Assertions.assertTrue(state.getErrorMessage().contains("insert overwrite is cancelled before " + stage + ","),
                state.getErrorMessage());
        Assertions.assertTrue(state.toResponsePacket() instanceof MysqlErrPacket);
        Assertions.assertFalse(connectContext.isSkipAuth());
    }
}
