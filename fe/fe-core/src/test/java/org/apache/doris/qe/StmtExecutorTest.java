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

package org.apache.doris.qe;

import org.apache.doris.analysis.RedirectStatus;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.InternalSchemaInitializer;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Status;
import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.nereids.analyzer.UnboundInlineTable;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.qe.CommonResultSet.CommonResultSetMetaData;
import org.apache.doris.qe.ConnectContext.ConnectType;
import org.apache.doris.qe.QueryState.MysqlStateType;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TMasterOpResult;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class StmtExecutorTest extends TestWithFeService {

    @Override
    protected void runBeforeAll() throws Exception {
        Config.allow_replica_on_same_host = true;
        FeConstants.runningUnitTest = true;
        InternalSchemaInitializer.createDb();
        InternalSchemaInitializer.createTbl();
        createDatabase("testDb");
    }

    @Test
    public void testShow() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        stmtExecutor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testShowNull() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        stmtExecutor.execute();
        Assertions.assertEquals(MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testKill() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        stmtExecutor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testForwardedCancellationBeforeExecutorRegistration() {
        ConnectContext proxy = new ConnectContext(null, true);
        proxy.getSessionVariable().setEnablePreloadExternalMetadata(true);
        proxy.getSessionVariable().setForwardedSessionVariables(
                Collections.singletonMap(SessionVariable.EXTERNAL_SCAN_SPLIT_OUTSIDE_LOCK_MODE, "PAIMON"));
        proxy.cancelForwardedQuery(Status.TIMEOUT);
        StmtExecutor executor = new StmtExecutor(proxy, new OriginStatement("select 1", 0), true);
        Assertions.assertFalse(executor.getPlanningDeadline().isActive());
        executor.startPaimonPlanning();
        PlanningDeadline deadline = executor.getPlanningDeadline();
        PlanningDeadline.TerminalException stopped =
                Assertions.assertThrows(PlanningDeadline.TerminalException.class, deadline::check);
        Assertions.assertEquals(TStatusCode.TIMEOUT, stopped.getStatus().getErrorCode());

        Coordinator coordinator = Mockito.mock(Coordinator.class);
        executor.setCoord(coordinator);
        Mockito.verify(coordinator).cancel(Mockito.argThat(status -> status.getErrorCode() == TStatusCode.TIMEOUT));
    }

    @Test
    public void testLocalTimeoutDoesNotMaskExplicitCancellationBeforeAdmission() {
        ConnectContext ctx = connectContext.cloneContext();
        ctx.setCommand(MysqlCommand.COM_QUERY);
        ctx.getSessionVariable().setQueryTimeoutS(1);
        StmtExecutor executor = new StmtExecutor(ctx, "select 1");
        ctx.setStartTime();
        ctx.checkTimeout(ctx.getStartTime() + 2000);
        executor.cancel(Status.CANCELLED);
        executor.startPaimonPlanning();
        PlanningDeadline.TerminalException stopped = Assertions.assertThrows(
                PlanningDeadline.TerminalException.class, executor.getPlanningDeadline()::check);
        Assertions.assertEquals(TStatusCode.CANCELLED, stopped.getStatus().getErrorCode());
    }

    @Test
    public void testLocalTimeoutUsesAdmittedBudgetBetweenAttempts() {
        ConnectContext ctx = connectContext.cloneContext();
        ctx.setCommand(MysqlCommand.COM_QUERY);
        ctx.getSessionVariable().setQueryTimeoutS(60);
        StmtExecutor executor = new StmtExecutor(ctx, "select 1");
        executor.startPaimonPlanning();
        ctx.getSessionVariable().setQueryTimeoutS(1);
        ctx.setStartTime();
        ctx.checkTimeout(ctx.getStartTime() + 2000);
        executor.getPlanningDeadline().check();
        ctx.checkTimeout(ctx.getStartTime() + 61000);
        PlanningDeadline.TerminalException stopped = Assertions.assertThrows(
                PlanningDeadline.TerminalException.class, executor.getPlanningDeadline()::check);
        Assertions.assertEquals(TStatusCode.TIMEOUT, stopped.getStatus().getErrorCode());
    }

    @Test
    public void testForwardedValuesSkipSplitPlanning() throws Exception {
        AtomicInteger flattened = new AtomicInteger();
        new MockUp<UnboundInlineTable>() {
            @Mock
            public List<? extends Expression> getExpressions(Invocation invocation) {
                flattened.incrementAndGet();
                return invocation.proceed();
            }
        };
        AtomicReference<TMasterOpRequest> sent = captureForwardRequest();
        ConnectContext sender = connectContext.cloneContext();
        sender.setThreadLocalInfo();
        try {
            sender.getSessionVariable().setEnablePreloadExternalMetadata(true);
            for (String mode : Lists.newArrayList("OFF", "PAIMON")) {
                sender.getSessionVariable().setForwardedSessionVariables(
                        Collections.singletonMap(SessionVariable.EXTERNAL_SCAN_SPLIT_OUTSIDE_LOCK_MODE, mode));
                sent.set(null);
                String sql = "insert into internal.testDb.dst values (1, 2), (3, 4)";
                forwardSql(sender, sql);
                Assertions.assertNotNull(sent.get(), sender.getState().getErrorMessage());
                Assertions.assertEquals(sql, sent.get().getSql());
                Assertions.assertFalse(sent.get().isSetPlanningRemainingMs());
                Assertions.assertEquals(0, flattened.get(), mode);
            }
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testForwardedInsertCapsRpcAndJournalTimeouts() throws Exception {
        AtomicInteger rpcTimeout = new AtomicInteger();
        AtomicInteger journalTimeout = new AtomicInteger();
        new MockUp<FEOpExecutor>() {
            @Mock
            protected TMasterOpResult forward(Invocation invocation, TMasterOpRequest params) {
                FEOpExecutor executor = invocation.getInvokedInstance();
                rpcTimeout.set(executor.thriftTimeoutMs);
                return new TMasterOpResult();
            }
        };
        new MockUp<JournalObservable>() {
            @Mock
            public void waitOn(Long version, int timeoutMs) {
                journalTimeout.set(timeoutMs);
            }
        };
        ConnectContext sender = connectContext.cloneContext();
        sender.setThreadLocalInfo();
        try {
            String controls = "external_scan_split_outside_lock_mode='PAIMON',"
                    + "enable_preload_external_metadata=true,insert_timeout=2,query_timeout=";
            forwardCteInsert(sender, controls + "60");
            Assertions.assertEquals(72000, rpcTimeout.get());
            Assertions.assertEquals(72000, journalTimeout.get());
            forwardCteInsert(sender, controls + Integer.MAX_VALUE);
            Assertions.assertEquals(Integer.MAX_VALUE, rpcTimeout.get());
            Assertions.assertEquals(Integer.MAX_VALUE, journalTimeout.get());
            new MasterOpExecutor(null, sender, RedirectStatus.FORWARD_NO_SYNC, true).syncJournal();
            Assertions.assertEquals(0, journalTimeout.get());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    private static AtomicReference<TMasterOpRequest> captureForwardRequest() {
        AtomicReference<TMasterOpRequest> sent = new AtomicReference<>();
        new MockUp<MasterOpExecutor>() {
            @Mock
            public void execute(Invocation invocation) throws Exception {
                MasterOpExecutor master = invocation.getInvokedInstance();
                sent.set(master.buildStmtForwardParams());
            }
        };
        return sent;
    }

    @Test
    public void testForwardedInsertUsesCteHintsAndRestoresTimeoutAliases() throws Exception {
        AtomicReference<TMasterOpRequest> sent = captureForwardRequest();
        ConnectContext sender = connectContext.cloneContext();
        sender.setThreadLocalInfo();
        try {
            SessionVariable session = sender.getSessionVariable();
            session.setMaxExecutionTimeMS(90000);
            session.setQueryTimeoutS(5);
            session.setInsertTimeoutS(5);
            String controls = "external_scan_split_outside_lock_mode='PAIMON',"
                    + "enable_preload_external_metadata=true,insert_timeout=2,";
            Map<String, Integer> cases = ImmutableMap.of(
                    "query_timeout=60,max_execution_time=12000", 12,
                    "max_execution_time=12000,query_timeout=60", 60,
                    "max_execution_time=3000", 3);
            for (Map.Entry<String, Integer> hint : cases.entrySet()) {
                sent.set(null);
                forwardCteInsert(sender, controls + hint.getKey());
                TMasterOpRequest request = sent.get();
                Assertions.assertNotNull(request, sender.getState().getErrorMessage());
                int timeout = hint.getValue();
                Assertions.assertEquals(timeout, request.getQueryOptions().getQueryTimeout());
                Assertions.assertEquals(2, request.getQueryOptions().getInsertTimeout());
                Assertions.assertTrue(request.isSetPlanningRemainingMs());
                Assertions.assertTrue(request.getPlanningRemainingMs() > (timeout > 5 ? 5000 : 0)
                        && request.getPlanningRemainingMs() <= timeout * 1000L);
                Assertions.assertEquals(5, session.getQueryTimeoutS());
                Assertions.assertEquals(5, session.getInsertTimeoutS());
                Assertions.assertEquals(90000, session.getMaxExecutionTimeMS());
                Assertions.assertEquals(SessionVariable.ExternalScanSplitOutsideLockMode.OFF,
                        session.getExternalScanSplitOutsideLockMode());
            }
            Assertions.assertThrows(AnalysisException.class,
                    () -> forwardCteInsert(sender, controls + "max_execution_time=3000,query_timeout=0"));
            Assertions.assertEquals(5, session.getQueryTimeoutS());
            Assertions.assertEquals(90000, session.getMaxExecutionTimeMS());

            session.setEnablePreloadExternalMetadata(false);
            sent.set(null);
            forwardCteInsert(sender, "experimental_external_scan_split_outside_lock_mode='PAIMON',"
                    + "experimental_enable_preload_external_metadata=true");
            TMasterOpRequest enabled = sent.get();
            Assertions.assertTrue(enabled.isSetPlanningRemainingMs());
            Assertions.assertEquals("PAIMON",
                    enabled.getSessionVariables().get(SessionVariable.EXTERNAL_SCAN_SPLIT_OUTSIDE_LOCK_MODE));
            Assertions.assertEquals("true",
                    enabled.getSessionVariables().get(SessionVariable.ENABLE_PRELOAD_EXTERNAL_METADATA));
            Assertions.assertFalse(session.isEnablePreloadExternalMetadata());
            Assertions.assertEquals(SessionVariable.ExternalScanSplitOutsideLockMode.OFF,
                    session.getExternalScanSplitOutsideLockMode());

            session.setEnablePreloadExternalMetadata(true);
            session.setForwardedSessionVariables(
                    Collections.singletonMap(SessionVariable.EXTERNAL_SCAN_SPLIT_OUTSIDE_LOCK_MODE, "PAIMON"));
            sent.set(null);
            forwardCteInsert(sender, "experimental_external_scan_split_outside_lock_mode='OFF'");
            TMasterOpRequest disabled = sent.get();
            Assertions.assertFalse(disabled.isSetPlanningRemainingMs());
            Assertions.assertEquals("OFF",
                    disabled.getSessionVariables().get(SessionVariable.EXTERNAL_SCAN_SPLIT_OUTSIDE_LOCK_MODE));
            Assertions.assertEquals(SessionVariable.ExternalScanSplitOutsideLockMode.PAIMON,
                    session.getExternalScanSplitOutsideLockMode());
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testForwardedInsertDoesNotApplyConflictingTimeoutAliases() throws Exception {
        AtomicReference<TMasterOpRequest> sent = captureForwardRequest();
        ConnectContext sender = connectContext.cloneContext();
        sender.setThreadLocalInfo();
        try {
            SessionVariable session = sender.getSessionVariable();
            session.setQueryTimeoutS(5);
            String sql = "with s as (select /*+ SET_VAR(external_scan_split_outside_lock_mode='PAIMON',"
                    + "max_execution_time=60000) */ id from pa.db.src) insert into internal.testDb.dst "
                    + "select /*+ SET_VAR(QUERY_TIMEOUT=10) */ id from s";
            String grouped = "insert into internal.testDb.dst select /*+ SET_VAR("
                    + "external_scan_split_outside_lock_mode='PAIMON',query_timeout=10) */ count(*) from pa.db.src "
                    + "group by id in (select /*+ SET_VAR(query_timeout=60) */ id from internal.testDb.dst)";
            for (String query : Lists.newArrayList(sql, grouped)) {
                sent.set(null);
                forwardSql(sender, query);
                TMasterOpRequest request = sent.get();
                Assertions.assertNotNull(request, sender.getState().getErrorMessage());
                Assertions.assertEquals(5, request.getQueryOptions().getQueryTimeout());
                Assertions.assertFalse(request.isSetPlanningRemainingMs());
                Assertions.assertEquals(5, session.getQueryTimeoutS());
            }
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }

    private static void forwardCteInsert(ConnectContext sender, String hint) throws Exception {
        String sql = "with s as (select /*+ SET_VAR(" + hint + ") */ id from pa.db.src) "
                + "insert into internal.testDb.dst select id from s";
        forwardSql(sender, sql);
    }

    private static void forwardSql(ConnectContext sender, String sql) throws Exception {
        new StmtExecutor(sender, sql) {
            @Override
            public boolean isForwardToMaster() {
                return true;
            }
        }.execute();
    }

    @Test
    public void testKillOtherFail() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "kill 1000");
        stmtExecutor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    @Test
    public void testKillNoCtx() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "kill 1");
        stmtExecutor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    @Test
    public void testSet() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        stmtExecutor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testDdlFail() throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext, "CREATE FILE \\\"ca.pem\\\"\\n\"\n"
                + "                + \"PROPERTIES\\n\"\n"
                + "                + \"(\\n\"\n"
                + "                + \"   \\\"url\\\" = \\\"https://test.bj.bcebos.com/kafka-key/ca.pem\\\",\\n\"\n"
                + "                + \"   \\\"catalog\\\" = \\\"kafka\\\"\\n\"\n"
                + "                + \");");
        executor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    @Test
    public void testUse() throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext, "use testDb");
        executor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testUseFail() throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext, "use nondb");
        executor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    @Test
    public void testUseWithCatalog() throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext, "use internal.testDb");
        executor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testUseWithCatalogFail() throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext, "use internal.nondb");
        executor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    @Test
    public void testBlockSqlAst() throws Exception {
        useDatabase("testDb");
        Config.block_sql_ast_names = "CreateFileCommand";
        StmtExecutor.initBlockSqlAstNames();
        StmtExecutor executor = new StmtExecutor(connectContext, "CREATE FILE \"ca.pem\"\n"
                + "PROPERTIES\n"
                + "(\n"
                + "   \"url\" = \"https://test.bj.bcebos.com/kafka-key/ca.pem\",\n"
                + "   \"catalog\" = \"kafka\"\n"
                + ");");
        try {
            executor.execute();
        } catch (Exception ignore) {
            // do nothing
            ignore.printStackTrace();
            Assertions.assertTrue(ignore.getMessage().contains("SQL is blocked with AST name: CreateFileCommand"));
        }

        Config.block_sql_ast_names = "AlterStmt, CreateFileCommand";
        StmtExecutor.initBlockSqlAstNames();
        executor = new StmtExecutor(connectContext, "CREATE FILE \"ca.pem\"\n"
                + "PROPERTIES\n"
                + "(\"file_type\" = \"PEM\")");
        try {
            executor.execute();
        } catch (Exception ignore) {
            ignore.printStackTrace();
            Assertions.assertTrue(ignore.getMessage().contains("SQL is blocked with AST name: CreateFileCommand"));
        }

        Config.block_sql_ast_names = "CreateFunctionStmt, CreateFileCommand";
        StmtExecutor.initBlockSqlAstNames();
        executor = new StmtExecutor(connectContext, "CREATE FUNCTION java_udf_add_one(int) RETURNS int PROPERTIES (\n"
                + "   \"file\"=\"file:///path/to/java-udf-demo-jar-with-dependencies.jar\",\n"
                + "   \"symbol\"=\"org.apache.doris.udf.AddOne\",\n"
                + "   \"always_nullable\"=\"true\",\n"
                + "   \"type\"=\"JAVA_UDF\"\n"
                + ");");
        try {
            executor.execute();
        } catch (Exception ignore) {
            ignore.printStackTrace();
            Assertions.assertTrue(ignore.getMessage().contains("SQL is blocked with AST name: CreateFileCommand"));
        }

        executor = new StmtExecutor(connectContext, "use testDb");
        executor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());

        Config.block_sql_ast_names = "";
        StmtExecutor.initBlockSqlAstNames();
        executor = new StmtExecutor(connectContext, "use testDb");
        executor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testSendTextResultRow() throws IOException {
        ConnectContext mockCtx = Mockito.mock(ConnectContext.class);
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        Mockito.when(mockCtx.getConnectType()).thenReturn(ConnectType.MYSQL);
        Mockito.when(mockCtx.getMysqlChannel()).thenReturn(channel);
        MysqlSerializer mysqlSerializer = MysqlSerializer.newInstance();
        Mockito.when(channel.getSerializer()).thenReturn(mysqlSerializer);
        SessionVariable sessionVariable = VariableMgr.newSessionVariable();
        Mockito.when(mockCtx.getSessionVariable()).thenReturn(sessionVariable);
        OriginStatement stmt = new OriginStatement("", 1);

        List<List<String>> rows = Lists.newArrayList();
        List<String> row1 = Lists.newArrayList();
        row1.add(null);
        row1.add("row1");
        List<String> row2 = Lists.newArrayList();
        row2.add("1234");
        row2.add("row2");
        rows.add(row1);
        rows.add(row2);
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column());
        columns.add(new Column());
        ResultSet resultSet = new CommonResultSet(new CommonResultSetMetaData(columns), rows);
        AtomicInteger i = new AtomicInteger();
        Mockito.doAnswer(invocation -> {
            byte[] expected0 = new byte[]{-5, 4, 114, 111, 119, 49};
            byte[] expected1 = new byte[]{4, 49, 50, 51, 52, 4, 114, 111, 119, 50};
            ByteBuffer buffer = invocation.getArgument(0);
            if (i.get() == 0) {
                Assertions.assertArrayEquals(expected0, buffer.array());
                i.getAndIncrement();
            } else if (i.get() == 1) {
                Assertions.assertArrayEquals(expected1, buffer.array());
                i.getAndIncrement();
            }
            return null;
        }).when(channel).sendOnePacket(Mockito.any(ByteBuffer.class));

        StmtExecutor executor = new StmtExecutor(mockCtx, stmt, false);
        executor.sendTextResultRow(resultSet);
    }

    @Test
    public void testSendBinaryResultRow() throws IOException {
        ConnectContext mockCtx = Mockito.mock(ConnectContext.class);
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        Mockito.when(mockCtx.getConnectType()).thenReturn(ConnectType.MYSQL);
        Mockito.when(mockCtx.getMysqlChannel()).thenReturn(channel);
        MysqlSerializer mysqlSerializer = MysqlSerializer.newInstance();
        Mockito.when(channel.getSerializer()).thenReturn(mysqlSerializer);
        SessionVariable sessionVariable = VariableMgr.newSessionVariable();
        Mockito.when(mockCtx.getSessionVariable()).thenReturn(sessionVariable);
        OriginStatement stmt = new OriginStatement("", 1);

        List<List<String>> rows = Lists.newArrayList();
        List<String> row1 = Lists.newArrayList();
        row1.add(null);
        row1.add("2025-01-01 01:02:03");
        List<String> row2 = Lists.newArrayList();
        row2.add("1234");
        row2.add("2025-01-01 01:02:03.123456");
        rows.add(row1);
        rows.add(row2);
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("col1", PrimitiveType.BIGINT));
        columns.add(new Column("col2", PrimitiveType.DATETIMEV2));
        ResultSet resultSet = new CommonResultSet(new CommonResultSetMetaData(columns), rows);
        AtomicInteger i = new AtomicInteger();
        Mockito.doAnswer(invocation -> {
            byte[] expected0 = new byte[]{0, 4, 7, -23, 7, 1, 1, 1, 2, 3};
            byte[] expected1 = new byte[]{0, 0, -46, 4, 0, 0, 0, 0, 0, 0, 11, -23, 7, 1, 1, 1, 2, 3, 64, -30, 1, 0};
            ByteBuffer buffer = invocation.getArgument(0);
            if (i.get() == 0) {
                Assertions.assertArrayEquals(expected0, buffer.array());
                i.getAndIncrement();
            } else if (i.get() == 1) {
                Assertions.assertArrayEquals(expected1, buffer.array());
                i.getAndIncrement();
            }
            return null;
        }).when(channel).sendOnePacket(Mockito.any(ByteBuffer.class));

        StmtExecutor executor = new StmtExecutor(mockCtx, stmt, false);
        executor.sendBinaryResultRow(resultSet);
    }
}
