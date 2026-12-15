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

import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.utils.SnapshotManager;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.channels.ClosedByInterruptException;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

public class PaimonMvccSnapshot implements MvccSnapshot {
    private final PaimonSnapshotCacheValue snapshotCacheValue;
    // The validation is statement-local. Never put it in the shared snapshot cache.
    private final PaimonExternalTable owner;
    // Validation runs eagerly before locking. The supplier only returns the result or reports its failure.
    private final Supplier<Snapshot> validationResult;

    public PaimonMvccSnapshot(PaimonSnapshotCacheValue snapshotCacheValue) {
        this(snapshotCacheValue, null, null);
    }

    private PaimonMvccSnapshot(PaimonSnapshotCacheValue value, PaimonExternalTable owner,
            Supplier<Snapshot> validationResult) {
        this.snapshotCacheValue = value;
        this.owner = owner;
        this.validationResult = validationResult;
    }

    public PaimonSnapshotCacheValue getSnapshotCacheValue() {
        return snapshotCacheValue;
    }

    /** Validate only the ordinary batch snapshot pinned by PaimonMetadataCache.loadLatestSnapshot. */
    public PaimonMvccSnapshot validateForScan(PaimonExternalTable table) {
        PaimonSnapshot pinned = snapshotCacheValue.getSnapshot();
        long id = pinned.getSnapshotId();
        Table target = pinned.getTable();
        if (validationResult != null || id == PaimonSnapshot.INVALID_SNAPSHOT_ID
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
            Snapshot snapshot = validateSnapshot(fileStore, id);
            return new PaimonMvccSnapshot(snapshotCacheValue, table, () -> snapshot);
        } catch (RuntimeException e) {
            if (!canDeferValidationFailure(e)) {
                throw e;
            }
            // An eliminated scan never requests splits. A real scan must not retry under table locks.
            return new PaimonMvccSnapshot(snapshotCacheValue, table, () -> {
                throw new AnalysisException(e.getMessage(), e);
            });
        }
    }

    private static boolean canDeferValidationFailure(RuntimeException failure) {
        if (Thread.currentThread().isInterrupted()) {
            return false;
        }
        // A cancellation or timeout can itself wrap an I/O failure. Check the entire chain
        // before deferring a snapshot read error. InterruptedIOException includes socket timeouts.
        boolean readFailure = false;
        for (Throwable cause : ExceptionUtils.getThrowableList(failure)) {
            if (cause instanceof CancellationException || cause instanceof InterruptedException
                    || cause instanceof TimeoutException || cause instanceof InterruptedIOException
                    || cause instanceof ClosedByInterruptException) {
                return false;
            }
            readFailure |= cause instanceof IOException;
        }
        return failure instanceof AnalysisException || readFailure;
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
        if (validationResult == null) {
            return null;
        }
        if (owner != table || snapshotCacheValue.getSnapshot().getTable() != target) {
            throw new AnalysisException("Paimon table changed after snapshot validation: " + target.name());
        }
        return validationResult.get();
    }
}
