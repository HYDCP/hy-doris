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

import com.google.common.base.Throwables;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.utils.SnapshotManager;

import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeoutException;

public class PaimonMvccSnapshot implements MvccSnapshot {
    private final PaimonSnapshotCacheValue snapshotCacheValue;
    // The validation is statement-local. Never put it in the shared snapshot cache.
    private final PaimonExternalTable owner;
    private final Snapshot validated;
    private final RuntimeException validationFailure;

    public PaimonMvccSnapshot(PaimonSnapshotCacheValue snapshotCacheValue) {
        this(snapshotCacheValue, null, null, null);
    }

    private PaimonMvccSnapshot(PaimonSnapshotCacheValue value, PaimonExternalTable owner, Snapshot validated,
            RuntimeException validationFailure) {
        this.snapshotCacheValue = value;
        this.owner = owner;
        this.validated = validated;
        this.validationFailure = validationFailure;
    }

    public PaimonSnapshotCacheValue getSnapshotCacheValue() {
        return snapshotCacheValue;
    }

    /** Validate only the ordinary batch snapshot pinned by PaimonMetadataCache.loadLatestSnapshot. */
    public PaimonMvccSnapshot validateForScan(PaimonExternalTable table) {
        PaimonSnapshot pinned = snapshotCacheValue.getSnapshot();
        long id = pinned.getSnapshotId();
        Table target = pinned.getTable();
        if (owner != null || id == PaimonSnapshot.INVALID_SNAPSHOT_ID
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
        try {
            return new PaimonMvccSnapshot(snapshotCacheValue, table, validateSnapshot(fileStore, id), null);
        } catch (RuntimeException e) {
            Throwable cause = Throwables.getRootCause(e);
            if (Thread.currentThread().isInterrupted() || cause instanceof InterruptedException
                    || cause instanceof CancellationException || cause instanceof TimeoutException) {
                throw e;
            }
            // A plan may stop at analysis or eliminate this scan. Only report the failure if
            // splits are requested, without retrying the lookup under the table locks.
            return new PaimonMvccSnapshot(snapshotCacheValue, table, null, e);
        }
    }

    private static Snapshot validateSnapshot(FileStoreTable target, long id) {
        // Same bounds as Paimon 1.1.1 StaticFromSnapshotStartingScanner.configure. A concurrent commit
        // may advance latest without invalidating the snapshot already selected for this statement.
        SnapshotManager manager = target.snapshotManager();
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
        return snapshot;
    }

    public Snapshot getValidatedSnapshot(PaimonExternalTable table, Table target) {
        if (owner != null && (owner != table || snapshotCacheValue.getSnapshot().getTable() != target)) {
            throw new AnalysisException("Paimon table changed after snapshot validation: " + target.name());
        }
        if (validationFailure != null) {
            throw new AnalysisException(validationFailure.getMessage(), validationFailure);
        }
        return validated;
    }
}
