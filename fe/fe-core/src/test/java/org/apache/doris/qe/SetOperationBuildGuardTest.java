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

import org.apache.doris.analysis.SetStmt;
import org.apache.doris.common.DdlException;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.utframe.TestWithFeService;

import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TField;
import org.apache.thrift.protocol.TStruct;
import org.apache.thrift.protocol.TType;
import org.apache.thrift.transport.TMemoryBuffer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class SetOperationBuildGuardTest extends TestWithFeService {
    @Test
    public void testSetOperationBuildGuard() throws Exception {
        connectContext.setThreadLocalInfo();
        SessionVariable session = connectContext.getSessionVariable();
        String name = SessionVariable.ENABLE_SET_OPERATION_BUILD_GUARD;
        boolean saved = session.enableSetOperationBuildGuard;
        try {
            TQueryOptions defaults = new SessionVariable().toThrift();
            Assertions.assertTrue(defaults.isSetEnableSetOperationBuildGuard());
            Assertions.assertFalse(defaults.isEnableSetOperationBuildGuard());
            for (boolean guard : new boolean[] {true, false}) {
                SetStmt stmt = (SetStmt) parseAndAnalyzeStmt("set " + name + "=" + guard, connectContext);
                new SetExecutor(connectContext, stmt).execute();
                Assertions.assertEquals(guard, session.enableSetOperationBuildGuard);
                SessionVariable forwarded = new SessionVariable();
                forwarded.enableSetOperationBuildGuard = !guard;
                forwarded.setForwardedSessionVariables(session.getForwardVariables());
                TQueryOptions sent = forwarded.toThrift();
                Assertions.assertTrue(sent.isSetEnableSetOperationBuildGuard());
                TQueryOptions received = new TQueryOptions();
                new TDeserializer().deserialize(received, new TSerializer().serialize(sent));
                Assertions.assertTrue(received.isSetEnableSetOperationBuildGuard());
                Assertions.assertEquals(guard, received.isEnableSetOperationBuildGuard());

                SetStmt invalid = (SetStmt) parseAndAnalyzeStmt("set " + name + "='invalid'", connectContext);
                Assertions.assertThrows(DdlException.class, () -> new SetExecutor(connectContext, invalid).execute());
                Assertions.assertEquals(guard, session.enableSetOperationBuildGuard);
            }
        } finally {
            session.enableSetOperationBuildGuard = saved;
        }
    }

    @Test
    public void testSetOperationBuildGuardWireId() throws Exception {
        // Write IDs directly so a coordinated renumbering of both getters and setters cannot pass.
        for (int bits = 0; bits < 4; bits++) {
            for (Boolean guard : new Boolean[] {null, false, true}) {
                TBinaryProtocol wire = new TBinaryProtocol(new TMemoryBuffer(64));
                wire.writeStructBegin(new TStruct("TQueryOptions"));
                for (short id = 30000; id <= 30002; id++) {
                    if (id == 30002 && guard == null) {
                        continue;
                    }
                    wire.writeFieldBegin(new TField("", TType.BOOL, id));
                    wire.writeBool(id == 30002 ? guard : (bits & (1 << (id - 30000))) != 0);
                    wire.writeFieldEnd();
                }
                wire.writeFieldStop();
                wire.writeStructEnd();
                TQueryOptions received = new TQueryOptions();
                received.read(wire);
                Assertions.assertEquals((bits & 1) != 0, received.isReportQueryStatisticsToCoordinator());
                Assertions.assertEquals(guard != null, received.isSetEnableSetOperationBuildGuard());
                if (guard != null) {
                    Assertions.assertEquals(guard.booleanValue(), received.isEnableSetOperationBuildGuard());
                }
            }
        }
    }
}
