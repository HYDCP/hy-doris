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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.persist.GlobalVarPersistInfo;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.json.simple.JSONObject;
import org.json.simple.JSONValue;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.HashSet;

public class CheckpointVariablesTest {
    private long originalThreadId;
    private ConnectContext originalContext;
    private SessionVariable serving;
    private long threshold;
    private boolean syncLoad;
    private long ttl;
    private boolean decimal256;

    @Before
    public void setUp() throws Exception {
        originalThreadId = (long) FieldUtils.readStaticField(Env.class, "checkpointThreadId", true);
        originalContext = ConnectContext.get();
        ConnectContext.remove();
        serving = VariableMgr.getDefaultSessionVariable();
        threshold = GlobalVariable.hugePartitionLowerBoundRows;
        syncLoad = SessionVariable.cloudEnableMultiClusterSyncLoad;
        ttl = SessionVariable.cloudPartitionVersionCacheTtlMs;
        decimal256 = serving.enableDecimal256;
    }

    @After
    public void tearDown() {
        finish();
        GlobalVariable.hugePartitionLowerBoundRows = threshold;
        SessionVariable.cloudEnableMultiClusterSyncLoad = syncLoad;
        SessionVariable.cloudPartitionVersionCacheTtlMs = ttl;
        serving.enableDecimal256 = decimal256;
        ConnectContext.remove();
        if (originalContext != null) {
            originalContext.setThreadLocalInfo();
        }
    }

    private CheckpointVariables begin(int mode) {
        Deencapsulation.setField(Env.class, "checkpointThreadId", Thread.currentThread().getId());
        return VariableMgr.beginCheckpoint(mode);
    }

    private void finish() {
        VariableMgr.endCheckpoint();
        Deencapsulation.setField(Env.class, "checkpointThreadId", originalThreadId);
    }

    private static DataInputStream input(String... values) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            for (String value : values) {
                Text.writeString(out, value);
            }
        }
        return new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
    }

    private static void replay(String json) throws Exception {
        VariableMgr.replayGlobalVariableV2(GlobalVarPersistInfo.read(input(json)), false);
    }

    private static byte[] write() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        VariableMgr.write(new DataOutputStream(bytes));
        return bytes.toByteArray();
    }

    private static JSONObject[] readJson(byte[] bytes) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
        JSONObject sessions = (JSONObject) JSONValue.parse(Text.readString(in));
        JSONObject globals = (JSONObject) JSONValue.parse(Text.readString(in));
        Assert.assertEquals(-1, in.read());
        Assert.assertEquals(new HashSet<>(GlobalVariable.getPersistentGlobalVarNames()), globals.keySet());
        return new JSONObject[] {sessions, globals};
    }

    @Test
    public void testJournalBoundaryAndSecondLoad() throws Exception {
        GlobalVariable.hugePartitionLowerBoundRows = 100000000;
        SessionVariable.cloudEnableMultiClusterSyncLoad = false;
        SessionVariable.cloudPartitionVersionCacheTtlMs = 0;
        byte[] original = write();
        GlobalVariable.hugePartitionLowerBoundRows = 5;
        SessionVariable.cloudEnableMultiClusterSyncLoad = true;
        SessionVariable.cloudPartitionVersionCacheTtlMs = 17000;
        for (boolean includesSet : new boolean[] {false, true}) {
            CheckpointVariables variables = begin(GlobalVariable.lowerCaseTableNames);
            VariableMgr.read(new DataInputStream(new ByteArrayInputStream(original)));
            assertServingValues();
            if (includesSet) {
                replay("{\"HuGe_PaRtItIoN_LoWeR_BoUnD_RoWs\":5,\"enable_multi_cluster_sync_load\":true,\""
                        + SessionVariable.CLOUD_PARTITION_VERSION_CACHE_TTL_MS + "\":17000}");
            }
            CheckpointVariables.Snapshot expected = variables.freeze();
            byte[] image = write();
            JSONObject[] values = readJson(image);
            Assert.assertEquals(includesSet ? 5L : 100000000L,
                    values[1].get(GlobalVariable.HUGE_PARTITION_LOWER_BOUND_ROWS));
            Assert.assertEquals(includesSet, values[0].get(SessionVariable.CLOUD_ENABLE_MULTI_CLUSTER_SYNC_LOAD));
            Assert.assertEquals(includesSet ? 17000L : 0L,
                    values[0].get(SessionVariable.CLOUD_PARTITION_VERSION_CACHE_TTL_MS));
            assertServingValues();
            finish();
            CheckpointVariables validation = begin(GlobalVariable.lowerCaseTableNames);
            VariableMgr.read(new DataInputStream(new ByteArrayInputStream(image)));
            validation.verify(expected);
            assertServingValues();
            finish();
        }
    }

    private void assertServingValues() {
        Assert.assertEquals(5, GlobalVariable.hugePartitionLowerBoundRows);
        Assert.assertTrue(SessionVariable.cloudEnableMultiClusterSyncLoad);
        Assert.assertEquals(17000, SessionVariable.cloudPartitionVersionCacheTtlMs);
        Assert.assertNotSame(serving, VariableMgr.getDefaultSessionVariable());
    }

    @Test
    public void testLegacyDefaultsAndReplaySemantics() throws Exception {
        int onlineVersion = GlobalVariable.variableVersion;
        GlobalVariable.hugePartitionLowerBoundRows = 9;
        SessionVariable.cloudEnableMultiClusterSyncLoad = true;
        SessionVariable.cloudPartitionVersionCacheTtlMs = 17000;
        ConnectContext context = new ConnectContext();
        context.setTraceId("serving");
        context.setThreadLocalInfo();
        begin(2);
        VariableMgr.read(input("{}", "{\"unknown_historical_key\":1}"));
        JSONObject[] defaults = readJson(write());
        Assert.assertEquals(0L, defaults[1].get(GlobalVariable.VARIABLE_VERSION));
        Assert.assertEquals(100000000L, defaults[1].get(GlobalVariable.HUGE_PARTITION_LOWER_BOUND_ROWS));
        Assert.assertEquals(2L, defaults[1].get(GlobalVariable.LOWER_CASE_TABLE_NAMES));
        Assert.assertEquals(false, defaults[0].get(SessionVariable.CLOUD_ENABLE_MULTI_CLUSTER_SYNC_LOAD));
        Assert.assertEquals(0L, defaults[0].get(SessionVariable.CLOUD_PARTITION_VERSION_CACHE_TTL_MS));
        replay("{\"validate_password_policy\":\"STRONG\",\"max_execution_time\":23000,"
                + "\"session_context\":\"trace_id:replayed\"}");
        Assert.assertEquals(23, VariableMgr.newSessionVariable().getQueryTimeoutS());
        Assert.assertEquals("trace_id:replayed", VariableMgr.getDefaultSessionVariable().sessionContext);
        Assert.assertEquals(2L, readJson(write())[1].get(GlobalVariable.VALIDATE_PASSWORD_POLICY));
        Assert.assertEquals("serving", context.traceId());
        Assert.assertEquals(onlineVersion, GlobalVariable.variableVersion);
        Assert.assertEquals(9, GlobalVariable.hugePartitionLowerBoundRows);
        Assert.assertThrows(DdlException.class, () -> replay("{\"huge_partition_lower_bound_rows\":\"invalid\"}"));
        Assert.assertThrows(DdlException.class, () -> replay("{\"lower_case_table_names\":0}"));
        Assert.assertThrows(IOException.class,
                () -> VariableMgr.read(input("{\"enable_multi_cluster_sync_load\":0}", "{}")));
    }

    @Test
    public void testServingCallbacksAndSessionImageCompatibility() throws Exception {
        String original = serving.sessionContext;
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        try {
            replay("{\"session_context\":\"trace_id:online\"}");
            Assert.assertEquals("online", context.traceId());
            Assert.assertEquals("trace_id:online", serving.sessionContext);
            ConnectContext.remove();
            serving.enableDecimal256 = true;
            CheckpointVariables variables = begin(0);
            variables.prefetchDecimal256("{}");
            VariableMgr.read(input("{\"cloud_cluster\":null,\"insert_visible_timeout_return_mode\":\"ERROR\"}", "{}"));
            Assert.assertFalse(SessionVariable.getEnableDecimal256());
            Assert.assertNull(VariableMgr.getDefaultSessionVariable().cloudCluster);
            Assert.assertEquals("error", readJson(write())[0].get(SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE));
            replay("{\"session_context\":\"trace_id:checkpoint\"}");
            Assert.assertNull(ConnectContext.get());
            Assert.assertEquals("trace_id:online", serving.sessionContext);
            Assert.assertEquals("trace_id:checkpoint", VariableMgr.getDefaultSessionVariable().sessionContext);
            IOException error = Assert.assertThrows(IOException.class,
                    () -> VariableMgr.read(input("{\"insert_visible_timeout_return_mode\":\"invalid\"}", "{}")));
            Assert.assertTrue(error.getMessage().contains(SessionVariable.INSERT_VISIBLE_TIMEOUT_RETURN_MODE));
        } finally {
            serving.sessionContext = original;
        }
    }

    @Test
    public void testDecimal256AndTableNameModes() throws Exception {
        for (int mode = 0; mode <= 2; ++mode) {
            serving.enableDecimal256 = mode == 1;
            CheckpointVariables variables = begin(mode);
            Assert.assertEquals(mode == 0, Env.isTableNamesCaseSensitive());
            Assert.assertEquals(mode == 1, Env.isStoredTableNamesLowerCase());
            Assert.assertEquals(mode == 2, Env.isTableNamesCaseInsensitive());
            assertDecimalType(false);
            String json = "{\"enable_decimal256\":" + !serving.enableDecimal256 + "}";
            variables.prefetchDecimal256(json);
            assertDecimalType(!serving.enableDecimal256);
            VariableMgr.read(input(json, "{\"HuGe_PaRtItIoN_LoWeR_BoUnD_RoWs\":5}"));
            Assert.assertEquals(5L, readJson(write())[1].get(GlobalVariable.HUGE_PARTITION_LOWER_BOUND_ROWS));
            assertDecimalType(!serving.enableDecimal256);
            replay("{\"enable_decimal256\":" + serving.enableDecimal256 + "}");
            assertDecimalType(serving.enableDecimal256);
            finish();
            Assert.assertSame(serving, VariableMgr.getDefaultSessionVariable());
        }
    }

    private static void assertDecimalType(boolean enabled) {
        Assert.assertNull(ConnectContext.get());
        Assert.assertEquals(enabled, SessionVariable.getEnableDecimal256());
        Type type = Type.getAssignmentCompatibleType(ScalarType.createDecimalV3Type(38, 30),
                Type.INT, false, SessionVariable.getEnableDecimal256());
        Assert.assertEquals(enabled ? ScalarType.createDecimalV3Type(40, 30) : Type.DOUBLE, type);
    }

    @Test
    public void testCandidateRequiresBothSectionsAndExactKeysTypesAndValues() throws Exception {
        CheckpointVariables.Snapshot expected = begin(0).freeze();
        JSONObject[] original = readJson(write());
        finish();
        for (int i = 0; i < 2; i++) {
            String key = i == 0 ? SessionVariable.CLOUD_PARTITION_VERSION_CACHE_TTL_MS
                    : GlobalVariable.HUGE_PARTITION_LOWER_BOUND_ROWS;
            JSONObject section = original[i];
            Object value = section.get(key);
            for (Object changed : new Object[] {null, 99L, value.toString()}) {
                if (changed == null) {
                    section.remove(key);
                } else {
                    section.put(key, changed);
                }
                CheckpointVariables validation = begin(0);
                Assert.assertThrows(IOException.class, () -> {
                    VariableMgr.read(input(original[0].toString(), original[1].toString()));
                    validation.verify(expected);
                });
                finish();
            }
            section.put(key, value);
        }
        CheckpointVariables missing = begin(0);
        Assert.assertThrows(IOException.class, () -> missing.verify(expected));
        Assert.assertThrows(IOException.class, () -> VariableMgr.read(input(original[0].toString())));
    }
}
