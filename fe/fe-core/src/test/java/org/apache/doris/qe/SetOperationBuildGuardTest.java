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

import java.io.ByteArrayOutputStream;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;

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
        // The BE test consumes each raw struct followed by its Java binding round trip.
        // A 30002-only binding must skip the unknown 30001 without losing explicit false.
        ByteArrayOutputStream fixture = new ByteArrayOutputStream();
        TSerializer serializer = new TSerializer(new TBinaryProtocol.Factory());
        Boolean[] states = {null, false, true};
        for (Boolean report : states) {
            for (Boolean pushdown : states) {
                for (Boolean guard : states) {
                    TMemoryBuffer buffer = new TMemoryBuffer(64);
                    TBinaryProtocol wire = new TBinaryProtocol(buffer);
                    wire.writeStructBegin(new TStruct("TQueryOptions"));
                    writeOptionalBool(wire, (short) 30000, report);
                    writeOptionalBool(wire, (short) 30001, pushdown);
                    writeOptionalBool(wire, (short) 30002, guard);
                    wire.writeFieldStop();
                    wire.writeStructEnd();
                    fixture.write(buffer.getArray(), 0, buffer.length());

                    TQueryOptions received = new TQueryOptions();
                    received.read(wire);
                    Assertions.assertEquals(report != null, received.isSetReportQueryStatisticsToCoordinator());
                    if (report != null) {
                        Assertions.assertEquals(report.booleanValue(), received.isReportQueryStatisticsToCoordinator());
                    }
                    Assertions.assertEquals(guard != null, received.isSetEnableSetOperationBuildGuard());
                    if (guard != null) {
                        Assertions.assertEquals(guard.booleanValue(), received.isEnableSetOperationBuildGuard());
                    }
                    fixture.write(serializer.serialize(received));
                }
            }
        }

        // For the paired FE/BE run use a fresh file in the test output directory.
        String output = System.getenv("DORIS_SET_GUARD_WIRE_FILE");
        if (output != null && !output.isEmpty()) {
            Files.write(Paths.get(output), fixture.toByteArray(), StandardOpenOption.CREATE_NEW);
        }
    }

    private static void writeOptionalBool(TBinaryProtocol wire, short id, Boolean value) throws Exception {
        if (value != null) {
            wire.writeFieldBegin(new TField("", TType.BOOL, id));
            wire.writeBool(value);
            wire.writeFieldEnd();
        }
    }
}
