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

package org.apache.doris.datasource.paimon;

import org.apache.doris.datasource.CacheException;

import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.Table;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class PaimonSnapshot {
    public static long INVALID_SNAPSHOT_ID = -1;
    private final long snapshotId;
    private final long schemaId;
    private final boolean emptyAtCapture;
    private final Table table;
    private final TableSchema capturedSchema;
    private final PaimonCatalogCache.TableEntry owner;
    private final ConcurrentMap<Long, PaimonSchemaCacheValue> history;

    public PaimonSnapshot(long snapshotId, long schemaId, Table table) {
        this.snapshotId = snapshotId;
        this.schemaId = schemaId;
        this.table = table;
        this.capturedSchema = null;
        this.owner = null;
        this.emptyAtCapture = false;
        this.history = null;
    }

    PaimonSnapshot(long snapshotId, TableSchema schema, Table table, PaimonCatalogCache.TableEntry owner,
            boolean emptyAtCapture) {
        this.snapshotId = snapshotId;
        this.schemaId = schema.id();
        this.table = table;
        this.capturedSchema = schema;
        this.owner = owner;
        this.emptyAtCapture = emptyAtCapture;
        this.history = schemaId > 0 ? new ConcurrentHashMap<>() : null;
    }

    PaimonSnapshot forStatement() {
        // Only the physical table and current schema are shared across statements. A query
        // may touch many historical versions, including when schema caching is disabled.
        return history == null ? this : new PaimonSnapshot(snapshotId, capturedSchema, table, owner, emptyAtCapture);
    }

    PaimonSchemaCacheValue schema(long id, boolean incremental) {
        // Scans of the same table can share an ordinary statement snapshot. Only an
        // incremental scan can select files newer than that snapshot's schema.
        if (id == schemaId || (incremental && id > schemaId)) {
            return owner.schema(id, capturedSchema);
        }
        if (id < 0 || id > schemaId) {
            throw new CacheException("Invalid Paimon file schema %s for captured schema %s", null, id, schemaId);
        }
        return history.computeIfAbsent(id, version -> owner.schema(version, capturedSchema));
    }

    PaimonCatalogCache.TableEntry getOwner() {
        return owner;
    }

    public boolean isEmptyAtCapture() {
        return emptyAtCapture;
    }

    public long getSnapshotId() {
        return snapshotId;
    }

    public long getSchemaId() {
        return schemaId;
    }

    public Table getTable() {
        return table;
    }
}
