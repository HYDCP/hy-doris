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

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.plugin.AuditEvent;
import org.apache.doris.qe.QueryState.MysqlStateType;
import org.apache.doris.resource.workloadschedpolicy.WorkloadRuntimeStatusMgr;
import org.apache.doris.thrift.TMasterOpResult;

import org.apache.commons.codec.digest.DigestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class AuditLogHelperForwardedTest {
    private static final String SQL = "select * from audit_test where k = 1";
    private static final String QUERY_DIGEST = DigestUtils.md5Hex("SELECT * FROM audit_test WHERE k = ?");

    private final List<AuditEvent> events = new ArrayList<>();
    private ConnectContext ctx;
    private ConnectContext previousContext;
    private MockedStatic<Env> envMock;
    private boolean previousRunningUnitTest;
    private boolean previousMetricInit;
    private boolean previousForceForward;
    private boolean previousBdbDebug;
    private long previousThreshold;
    private String previousDeployMode;
    private String previousCloudId;

    @BeforeEach
    public void setUp() {
        previousContext = ConnectContext.get();
        previousRunningUnitTest = FeConstants.runningUnitTest;
        previousMetricInit = MetricRepo.isInit;
        previousForceForward = Config.force_forward_all_queries;
        previousBdbDebug = Config.enable_bdbje_debug_mode;
        previousThreshold = Config.sql_digest_generation_threshold_ms;
        previousDeployMode = Config.deploy_mode;
        previousCloudId = Config.cloud_unique_id;
        FeConstants.runningUnitTest = true;
        MetricRepo.isInit = false;
        Config.force_forward_all_queries = true;
        Config.enable_bdbje_debug_mode = false;
        Config.sql_digest_generation_threshold_ms = Long.MAX_VALUE;
        Config.deploy_mode = "";
        Config.cloud_unique_id = "";

        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(Mockito.mock(CatalogMgr.class));
        InternalCatalog internalCatalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(internalCatalog.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
        Mockito.when(env.getInternalCatalog()).thenReturn(internalCatalog);
        Mockito.when(env.canRead()).thenReturn(true);
        Mockito.when(env.getMasterHost()).thenReturn("127.0.0.1");
        Mockito.when(env.getMasterRpcPort()).thenReturn(9020);
        WorkloadRuntimeStatusMgr manager = Mockito.mock(WorkloadRuntimeStatusMgr.class);
        Mockito.when(env.getWorkloadRuntimeStatusMgr()).thenReturn(manager);
        Mockito.doAnswer(call -> {
            events.add(call.getArgument(0));
            return null;
        }).when(manager).submitFinishQueryToAudit(Mockito.any(AuditEvent.class));
        envMock = Mockito.mockStatic(Env.class);
        envMock.when(Env::getCurrentEnv).thenReturn(env);

        ctx = new ConnectContext();
        ctx.setEnv(env);
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setQualifiedUser("root");
        ctx.setCommand(MysqlCommand.COM_QUERY);
        ctx.getState().setIsQuery(true);
        ctx.setThreadLocalInfo();
    }

    @AfterEach
    public void tearDown() {
        if (envMock != null) {
            envMock.close();
        }
        FeConstants.runningUnitTest = previousRunningUnitTest;
        MetricRepo.isInit = previousMetricInit;
        Config.force_forward_all_queries = previousForceForward;
        Config.enable_bdbje_debug_mode = previousBdbDebug;
        Config.sql_digest_generation_threshold_ms = previousThreshold;
        Config.deploy_mode = previousDeployMode;
        Config.cloud_unique_id = previousCloudId;
        if (previousContext == null) {
            ConnectContext.remove();
        } else {
            previousContext.setThreadLocalInfo();
        }
    }

    @Test
    public void testLocalFailureWithoutExecutorKeepsItsAuditState() {
        StatementBase stmt = parse(SQL);
        ctx.getState().setError(ErrorCode.ERR_ACCESS_DENIED_ERROR, "local failure");

        assertLocalFailure(log(stmt), "local failure");
    }

    @Test
    public void testUnclassifiedFailureBeforeForwardingKeepsItsAuditState() {
        StatementBase stmt = parse(SQL);
        StmtExecutor executor = installExecutor(stmt);
        Assertions.assertTrue(executor.isForwardToMaster());
        Assertions.assertEquals("UNKNOWN", executor.getProxyStatus());
        ctx.getState().setIsQuery(false);
        ctx.getState().setError(ErrorCode.ERR_ACCESS_DENIED_ERROR, "blocked before forwarding");

        AuditEvent event = log(stmt);
        Assertions.assertFalse(event.isQuery);
        assertLocalFailure(event, "blocked before forwarding");
    }

    @Test
    public void testForwardingFailureWithoutResultKeepsItsAuditState() {
        StatementBase stmt = parse(SQL);
        installForwardedResult(stmt, null);
        ctx.getState().setError(ErrorCode.ERR_ACCESS_DENIED_ERROR, "forward RPC failed");

        assertLocalFailure(log(stmt), "forward RPC failed");
    }

    @Test
    public void testMissingOrUnknownRemoteStatusDoesNotOverwriteLocalFields() {
        StatementBase stmt = parse(SQL);
        for (TMasterOpResult result : Arrays.asList(null, new TMasterOpResult(),
                new TMasterOpResult().setStatus("UNKNOWN"), new TMasterOpResult().setStatus(""),
                new TMasterOpResult().setStatus("unrecognized"))) {
            installForwardedResult(stmt, result);
            AuditEvent event = log(stmt);
            Assertions.assertEquals("OK", event.state);
            Assertions.assertEquals(0, event.errorCode);
            Assertions.assertEquals("", event.errorMessage);
            Assertions.assertEquals("", event.sqlDigest);
        }
    }

    @Test
    public void testRemoteFailureUsesTheRemoteErrorAndGeneratesDigest() {
        StatementBase stmt = parse(SQL);
        installForwardedResult(stmt, new TMasterOpResult().setStatus("ERR")
                .setStatusCode(ErrorCode.ERR_BAD_DB_ERROR.getCode()).setErrMessage("remote\nfailure\tdetail"));

        AuditEvent event = log(stmt);
        Assertions.assertEquals("ERR", event.state);
        Assertions.assertEquals(ErrorCode.ERR_BAD_DB_ERROR.getCode(), event.errorCode);
        Assertions.assertEquals("remote failure detail", event.errorMessage);
        Assertions.assertEquals(QUERY_DIGEST, event.sqlDigest);
        Assertions.assertEquals(MysqlStateType.OK, ctx.getState().getStateType());
    }

    @Test
    public void testRemoteFailureWithoutErrorFieldsUsesExistingFallback() {
        StatementBase stmt = parse(SQL);
        installForwardedResult(stmt, new TMasterOpResult().setStatus("ERR"));

        AuditEvent event = log(stmt);
        Assertions.assertEquals("ERR", event.state);
        Assertions.assertEquals(ErrorCode.ERR_UNKNOWN_ERROR.getCode(), event.errorCode);
        Assertions.assertEquals("", event.errorMessage);
        Assertions.assertEquals(QUERY_DIGEST, event.sqlDigest);
    }

    @Test
    public void testLocalFailureWinsAfterAValidMasterResponse() {
        StatementBase stmt = parse(SQL);
        for (String remoteState : Arrays.asList("OK", "EOF", "ERR")) {
            installForwardedResult(stmt, new TMasterOpResult().setStatus(remoteState)
                    .setStatusCode(ErrorCode.ERR_BAD_DB_ERROR.getCode()).setErrMessage("remote result"));
            ctx.getState().setError(ErrorCode.ERR_ACCESS_DENIED_ERROR, "journal replay timed out");

            assertLocalFailure(log(stmt), "journal replay timed out");
        }
    }

    @Test
    public void testSuccessfulRemoteStatesIgnoreFallbackErrorCodeAndKeepThreshold() {
        StatementBase stmt = parse(SQL);
        for (String remoteState : Arrays.asList("OK", "EOF")) {
            // proxyExecute may send the fallback error code for EOF, even though its state is successful.
            installForwardedResult(stmt, new TMasterOpResult().setStatus(remoteState)
                    .setStatusCode(ErrorCode.ERR_UNKNOWN_ERROR.getCode()).setErrMessage("not an error"));
            Config.sql_digest_generation_threshold_ms = Long.MAX_VALUE;
            AuditEvent event = log(stmt);
            Assertions.assertEquals(remoteState, event.state);
            Assertions.assertEquals(0, event.errorCode);
            Assertions.assertEquals("", event.errorMessage);
            Assertions.assertEquals("", event.sqlDigest);

            Config.sql_digest_generation_threshold_ms = -1;
            Assertions.assertEquals(QUERY_DIGEST, log(stmt).sqlDigest);
        }
    }

    @Test
    public void testRemoteNoopDoesNotGenerateASuccessDigest() {
        StatementBase stmt = parse(SQL);
        installForwardedResult(stmt, new TMasterOpResult().setStatus("NOOP"));
        Config.sql_digest_generation_threshold_ms = -1;

        AuditEvent event = log(stmt);
        Assertions.assertEquals("NOOP", event.state);
        Assertions.assertEquals(0, event.errorCode);
        Assertions.assertEquals("", event.errorMessage);
        Assertions.assertEquals("", event.sqlDigest);
    }

    @Test
    public void testReusedConnectionDoesNotRetainForwardedErrorsOrDigests() {
        StatementBase stmt = parse(SQL);
        installForwardedResult(stmt, new TMasterOpResult().setStatus("ERR")
                .setStatusCode(ErrorCode.ERR_BAD_DB_ERROR.getCode()).setErrMessage("first query failed"));
        Assertions.assertEquals(QUERY_DIGEST, log(stmt).sqlDigest);

        ctx.getState().reset();
        ctx.getState().setIsQuery(true);
        StatementBase next = parse("select * from another_table where k = 2");
        installForwardedResult(next, new TMasterOpResult().setStatus("EOF"));
        AuditEvent event = log(next);
        Assertions.assertEquals("EOF", event.state);
        Assertions.assertEquals(0, event.errorCode);
        Assertions.assertEquals("", event.errorMessage);
        Assertions.assertEquals("", event.sqlDigest);

        ctx.getState().reset();
        ctx.getState().setError(ErrorCode.ERR_ACCESS_DENIED_ERROR, "parsing failed");
        ctx.setExecutor(null);
        event = log(null);
        Assertions.assertEquals("ERR", event.state);
        Assertions.assertEquals("parsing failed", event.errorMessage);
        Assertions.assertEquals("", event.sqlDigest);
    }

    private StatementBase parse(String sql) {
        return new NereidsParser().parseSQL(sql).get(0);
    }

    private StmtExecutor installExecutor(StatementBase stmt) {
        StmtExecutor executor = new StmtExecutor(ctx, stmt);
        ctx.setExecutor(executor);
        return executor;
    }

    private void installForwardedResult(StatementBase stmt, TMasterOpResult result) {
        StmtExecutor executor = installExecutor(stmt);
        MasterOpExecutor master = new MasterOpExecutor(ctx);
        master.result = result;
        Deencapsulation.setField(executor, "masterOpExecutor", master);
        Assertions.assertTrue(executor.isForwardToMaster());
    }

    private AuditEvent log(StatementBase stmt) {
        int previousSize = events.size();
        ctx.setStartTime();
        AuditLogHelper.logAuditLog(ctx, SQL, stmt, null, false);
        // The public entry catches Throwable: requiring exactly one event also detects fixture failures.
        Assertions.assertEquals(previousSize + 1, events.size());
        return events.get(previousSize);
    }

    private void assertLocalFailure(AuditEvent event, String message) {
        Assertions.assertEquals("ERR", event.state);
        Assertions.assertEquals(ErrorCode.ERR_ACCESS_DENIED_ERROR.getCode(), event.errorCode);
        Assertions.assertEquals(message, event.errorMessage);
        Assertions.assertEquals(QUERY_DIGEST, event.sqlDigest);
        Assertions.assertEquals(MysqlStateType.ERR, ctx.getState().getStateType());
    }
}
