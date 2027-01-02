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

import org.apache.doris.common.DdlException;
import org.apache.doris.common.io.Text;

import org.json.simple.JSONObject;
import org.json.simple.JSONValue;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Map;

/** One pass over an image. Never reflectively read or write a serving static field in this scope. */
public final class CheckpointVariables {
    final SessionVariable session;
    final int lowerCaseTableNames;
    private final Map<String, Object> staticValues;
    private Boolean prefetchedDecimal256;
    private Snapshot loaded;
    private Snapshot frozen;

    CheckpointVariables(SessionVariable session, Map<String, Object> staticValues, int lowerCaseTableNames) {
        this.session = session;
        this.staticValues = staticValues;
        this.lowerCaseTableNames = lowerCaseTableNames;
        staticValues.put(GlobalVariable.LOWER_CASE_TABLE_NAMES, lowerCaseTableNames);
    }

    void setStatic(String name, Object value) throws DdlException {
        if (GlobalVariable.LOWER_CASE_TABLE_NAMES.equals(name) && !value.equals(lowerCaseTableNames)) {
            throw new DdlException("Conflicting lower_case_table_names in checkpoint, expected "
                    + lowerCaseTableNames + ", got " + value);
        }
        staticValues.put(name, value);
    }

    // Partition keys can be compared while reading db, before the globalVariable module.
    public void prefetchDecimal256(String json) throws IOException {
        JSONObject values = parse(json);
        Object value = values.getOrDefault(SessionVariable.ENABLE_DECIMAL256, session.enableDecimal256);
        if (!(value instanceof Boolean)) {
            throw new IOException("Invalid checkpoint variable " + SessionVariable.ENABLE_DECIMAL256);
        }
        prefetchedDecimal256 = (Boolean) value;
        session.enableDecimal256 = prefetchedDecimal256;
    }

    void read(DataInputStream in) throws IOException, DdlException {
        JSONObject sessionValues = parse(Text.readString(in));
        JSONObject globalValues = parse(Text.readString(in));
        session.readFromJson(sessionValues, staticValues);
        if (prefetchedDecimal256 != null && prefetchedDecimal256 != session.enableDecimal256) {
            throw new IOException("Checkpoint enable_decimal256 differs from the indexed value");
        }
        VariableMgr.replayVariables(globalValues, true, this);
        loaded = new Snapshot(sessionValues, globalValues);
    }

    private static JSONObject parse(String json) throws IOException {
        Object parsed = JSONValue.parse(json);
        if (!(parsed instanceof JSONObject)) {
            throw new IOException("Invalid checkpoint variable JSON");
        }
        return (JSONObject) parsed;
    }

    public Snapshot freeze() throws IOException {
        frozen = snapshot();
        return frozen;
    }

    private Snapshot snapshot() throws IOException {
        JSONObject globals = new JSONObject();
        for (String name : GlobalVariable.getPersistentGlobalVarNames()) {
            globals.put(name, staticValues.get(name));
        }
        return new Snapshot(session.toJson(staticValues), globals);
    }

    void write(DataOutputStream out) throws IOException {
        Snapshot values = frozen == null ? snapshot() : frozen;
        Text.writeString(out, values.session.toJSONString());
        Text.writeString(out, values.globals.toJSONString());
    }

    public void verify(Snapshot expected) throws IOException {
        if (loaded == null) {
            throw new IOException("Missing checkpoint variable module");
        }
        // JSON integers decode as Long, even for int fields. Check the wire keys/types as well as
        // the decoded fields, since the image checksum does not include the two variable payloads.
        Snapshot restored = snapshot();
        if (!loaded.session.equals(parse(expected.session.toJSONString()))
                || !loaded.globals.equals(parse(expected.globals.toJSONString()))
                || !restored.session.equals(expected.session) || !restored.globals.equals(expected.globals)) {
            throw new IOException("Checkpoint variable values differ from the journal boundary");
        }
    }

    public static final class Snapshot {
        private final JSONObject session;
        private final JSONObject globals;

        private Snapshot(JSONObject session, JSONObject globals) {
            this.session = session;
            this.globals = globals;
        }
    }
}
