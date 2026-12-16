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

package org.apache.doris.datasource.paimon.source;

import org.apache.paimon.Snapshot;
import org.apache.paimon.operation.DefaultValueAssigner;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.DelegatedFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataTableBatchScan;
import org.apache.paimon.table.source.DataTableScan;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.table.source.snapshot.StartingScanner;
import org.apache.paimon.table.source.snapshot.StaticFromSnapshotStartingScanner;

import java.util.Map;

/**
 * FE-only view for Paimon 1.1.1. Keep the original ReadBuilder and batch scan, including predicate,
 * deletion vector and limit handling. Only replace the starting scanner's already completed lookup.
 * The BE receives the original table. Copies must not inherit the validated snapshot.
 */
final class PaimonSnapshotScanTable extends DelegatedFileStoreTable {
    private final Snapshot snapshot;

    PaimonSnapshotScanTable(Table table, Snapshot snapshot) {
        super((FileStoreTable) table);
        this.snapshot = snapshot;
    }

    @Override
    public DataTableScan newScan() {
        TableSchema schema = wrapped.schema();
        return new DataTableBatchScan(!schema.primaryKeys().isEmpty(), wrapped.coreOptions(),
                wrapped.newSnapshotReader(), DefaultValueAssigner.create(schema)) {
            @Override
            protected StartingScanner createStartingScanner(boolean streaming) {
                if (streaming || super.createStartingScanner(false).getClass()
                        != StaticFromSnapshotStartingScanner.class) {
                    throw new IllegalStateException("Unexpected Paimon scan mode for a validated snapshot");
                }
                return new StaticFromSnapshotStartingScanner(snapshotReader.snapshotManager(), snapshot.id()) {
                    @Override
                    public SnapshotReader configure(SnapshotReader reader) {
                        return reader.withMode(ScanMode.ALL).withSnapshot(snapshot);
                    }
                };
            }
        };
    }

    @Override
    public FileStoreTable copyWithoutTimeTravel(Map<String, String> options) {
        return wrapped.copyWithoutTimeTravel(options);
    }

    @Override
    public FileStoreTable copyWithLatestSchema() {
        return wrapped.copyWithLatestSchema();
    }

    @Override
    public FileStoreTable switchToBranch(String branch) {
        return wrapped.switchToBranch(branch);
    }

    @Override
    public FileStoreTable copy(Map<String, String> options) {
        return wrapped.copy(options);
    }

    @Override
    public FileStoreTable copy(TableSchema schema) {
        return wrapped.copy(schema);
    }
}
