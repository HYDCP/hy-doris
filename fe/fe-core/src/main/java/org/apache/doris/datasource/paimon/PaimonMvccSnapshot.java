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

import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.nereids.exceptions.AnalysisException;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.utils.SnapshotManager;

import java.util.Objects;

public class PaimonMvccSnapshot implements MvccSnapshot {
    private final PaimonSnapshotCacheValue snapshotCacheValue;
    // The validation is statement-local. Never put it in the shared snapshot cache.
    private final PaimonExternalTable owner;
    private final Snapshot validated;

    public PaimonMvccSnapshot(PaimonSnapshotCacheValue snapshotCacheValue) {
        this(snapshotCacheValue, null, null);
    }

    private PaimonMvccSnapshot(PaimonSnapshotCacheValue value, PaimonExternalTable owner, Snapshot validated) {
        this.snapshotCacheValue = value;
        this.owner = owner;
        this.validated = validated;
    }

    public PaimonSnapshotCacheValue getSnapshotCacheValue() {
        return snapshotCacheValue;
    }

    /** Validate only the ordinary batch snapshot pinned by PaimonMetadataCache.loadLatestSnapshot. */
    public PaimonMvccSnapshot validateForScan(PaimonExternalTable table) {
        PaimonSnapshot pinned = snapshotCacheValue.getSnapshot();
        long id = pinned.getSnapshotId();
        Table target = pinned.getTable();
        if (validated != null || id == PaimonSnapshot.INVALID_SNAPSHOT_ID
                || !table.getCatalog().getUseMetaCache().orElse(false)
                || (target.getClass() != PrimaryKeyFileStoreTable.class
                        && target.getClass() != AppendOnlyFileStoreTable.class)) {
            return this;
        }
        FileStoreTable fileStore = (FileStoreTable) target;
        CoreOptions options = fileStore.coreOptions();
        if (options.startupMode() != CoreOptions.StartupMode.FROM_SNAPSHOT
                || !Objects.equals(options.scanSnapshotId(), id)
                || !Objects.equals(options.branch(), CoreOptions.BRANCH.defaultValue())
                || options.toConfiguration().get(CoreOptions.STREAM_SCAN_MODE) != CoreOptions.StreamScanMode.NONE
                || options.scanTagName() != null
                || target.options().containsKey(CoreOptions.SCAN_FALLBACK_BRANCH.key())) {
            return this;
        }
        // Same bounds as Paimon 1.1.1 StaticFromSnapshotStartingScanner.configure. A concurrent commit
        // may advance latest without invalidating the snapshot already selected for this statement.
        SnapshotManager manager = fileStore.snapshotManager();
        Long earliest = manager.earliestSnapshotId();
        Long latest = manager.latestSnapshotId();
        if (earliest == null || latest == null || id < earliest || id > latest) {
            throw new AnalysisException("Paimon snapshot " + id + " for " + target.name()
                    + " is outside the available range [" + earliest + ", " + latest + "]");
        }
        Snapshot snapshot = manager.snapshot(id);
        if (snapshot.id() != id) {
            throw new AnalysisException("Unexpected Paimon snapshot for " + target.name() + ", expected " + id);
        }
        return new PaimonMvccSnapshot(snapshotCacheValue, table, snapshot);
    }

    public Snapshot getValidatedSnapshot(PaimonExternalTable table, Table target) {
        if (validated != null && (owner != table || snapshotCacheValue.getSnapshot().getTable() != target)) {
            throw new AnalysisException("Paimon table changed after snapshot validation: " + target.name());
        }
        return validated;
    }
}
