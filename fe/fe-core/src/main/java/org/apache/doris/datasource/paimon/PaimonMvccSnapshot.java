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

import org.apache.doris.common.profile.PlanningDiagnostics;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.qe.ConnectContext;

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

public class PaimonMvccSnapshot implements MvccSnapshot {
    private final PaimonSnapshotCacheValue snapshotCacheValue;
    // A catalog refresh can rebuild the external wrapper without changing the table pinned by MVCC.
    private final NameMapping owner;
    private final long ownerId;
    private final Snapshot validatedSnapshot;
    private final RuntimeException validationFailure;

    public PaimonMvccSnapshot(PaimonSnapshotCacheValue snapshotCacheValue) {
        this(snapshotCacheValue, null, null, null);
    }

    private PaimonMvccSnapshot(PaimonSnapshotCacheValue value, PaimonExternalTable table,
            Snapshot validatedSnapshot, RuntimeException validationFailure) {
        this.snapshotCacheValue = value;
        this.owner = table == null ? null : table.getOrBuildNameMapping();
        this.ownerId = table == null ? 0 : table.getId();
        this.validatedSnapshot = validatedSnapshot;
        this.validationFailure = validationFailure;
    }

    // Server-side prepared statements retain the StatementContext across executions. Neither a
    // previously validated snapshot nor a deferred read failure is valid for a later execution.
    public static boolean supportsPreload(MysqlCommand command) {
        return command != MysqlCommand.COM_STMT_PREPARE && command != MysqlCommand.COM_STMT_EXECUTE;
    }

    public PaimonSnapshotCacheValue getSnapshotCacheValue() {
        return snapshotCacheValue;
    }

    /** Validate only the ordinary batch snapshot pinned by PaimonMetadataCache.loadLatestSnapshot. */
    public PaimonMvccSnapshot validateForScan(PaimonExternalTable table, ConnectContext context) {
        PaimonSnapshot pinned = snapshotCacheValue.getSnapshot();
        long id = pinned.getSnapshotId();
        Table target = pinned.getTable();
        if (owner != null || id == PaimonSnapshot.INVALID_SNAPSHOT_ID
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
        Snapshot snapshot;
        try {
            // Measure the actual read, including failures deferred for scans that may be eliminated.
            snapshot = PlanningDiagnostics.operation(context, "validate_paimon_snapshot",
                    table::getNameWithFullQualifiers, -1, () -> validateSnapshot(fileStore, id));
        } catch (RuntimeException e) {
            if (!canDeferValidationFailure(e)) {
                throw e;
            }
            return new PaimonMvccSnapshot(snapshotCacheValue, table, null, e);
        }
        return new PaimonMvccSnapshot(snapshotCacheValue, table, snapshot, null);
    }

    public boolean hasValidationFailure() {
        return validationFailure != null;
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
        if (owner == null) {
            return null;
        }
        if (snapshotCacheValue.getSnapshot().getTable() != target || ownerId != table.getId()
                || !owner.equals(table.getOrBuildNameMapping())) {
            throw new AnalysisException("Paimon table changed after snapshot validation: " + target.name());
        }
        if (validationFailure != null) {
            throw new AnalysisException(validationFailure.getMessage(), validationFailure);
        }
        return validatedSnapshot;
    }
}
