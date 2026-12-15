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

package org.apache.doris.nereids.rules.analysis;

import org.apache.doris.common.UserException;
import org.apache.doris.common.profile.PlanningDiagnostics;
import org.apache.doris.common.profile.PlanningDiagnostics.Phase;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.datasource.ExternalSplitPreparation;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.datasource.paimon.PaimonExternalTable;
import org.apache.doris.datasource.paimon.PaimonMvccSnapshot;
import org.apache.doris.nereids.ExternalMetadataPreloadResult;
import org.apache.doris.nereids.ExternalTablePreloadInfo;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.PlanningDeadline;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Optional;

/**
 * Preload external metadata after relation collection and before internal table locks are acquired.
 */
public class PreloadExternalMetadata {
    private static final Logger LOG = LogManager.getLogger(PreloadExternalMetadata.class);

    /**
     * Execute external metadata preload after relation collection and before internal table locks.
     */
    public ExternalMetadataPreloadResult executePreload(StatementContext statementContext) {
        return executePreload(statementContext, false, false);
    }

    /** An admitted CTAS can have a Paimon-only source before its OLAP target exists. */
    public ExternalMetadataPreloadResult executePreload(StatementContext statementContext, boolean pendingOlapTarget,
            boolean pinPaimonSnapshots) {
        long preloadStartTime = TimeUtils.getStartTimeMs();
        Optional<String> skipReason = getSkipReason(statementContext, pendingOlapTarget);
        if (skipReason.isPresent()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("{} skip external metadata preload before lock: {}",
                        getPreloadQueryIdentifier(statementContext), skipReason.get());
            }
            return ExternalMetadataPreloadResult.skipped(
                    statementContext.getExternalTablePreloadCandidateCount(), skipReason.get());
        }

        return PlanningDiagnostics.phase(statementContext.getConnectContext(), Phase.PRELOAD_METADATA,
                () -> preloadTables(statementContext, preloadStartTime, pinPaimonSnapshots));
    }

    private ExternalMetadataPreloadResult preloadTables(StatementContext statementContext, long preloadStartTime,
            boolean pinPaimonSnapshots) {
        int preloadedTableCount = 0;
        for (ExternalTablePreloadInfo preloadInfo : statementContext.getExternalTablePreloadInfos()) {
            if (preloadExternalTable(statementContext, preloadInfo, pinPaimonSnapshots)) {
                preloadedTableCount++;
            }
        }
        return ExternalMetadataPreloadResult.executed(
                statementContext.getExternalTablePreloadCandidateCount(),
                preloadedTableCount,
                TimeUtils.getElapsedTimeMs(preloadStartTime));
    }

    private Optional<String> getSkipReason(StatementContext statementContext, boolean pendingOlapTarget) {
        ConnectContext connectContext = statementContext.getConnectContext();
        if (connectContext == null || connectContext.getSessionVariable() == null
                || !connectContext.getSessionVariable().isEnablePreloadExternalMetadata()) {
            return Optional.of("session variable enable_preload_external_metadata is disabled");
        }
        if (statementContext.getExternalTablePreloadCandidateCount() == 0) {
            return Optional.of("no external preload candidates were collected");
        }
        if (!pendingOlapTarget && !statementContext.hasAnyPlanReadLockTable()) {
            return Optional.of("no internal tables require plan-time read lock");
        }
        return Optional.empty();
    }

    private boolean preloadExternalTable(StatementContext statementContext, ExternalTablePreloadInfo preloadInfo,
            boolean pinPaimonSnapshots) {
        ExternalTable table = preloadInfo.getTable();
        if (!table.supportsExternalMetadataPreload()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("{} skip external metadata preload for unsupported table {}",
                        getPreloadQueryIdentifier(statementContext), getExternalTableLogName(table));
            }
            return false;
        }

        long preloadStartTime = TimeUtils.getStartTimeMs();
        boolean supportsLatestSnapshot = table.supportsLatestSnapshotPreload();
        boolean latestOnlyRelation = preloadInfo.shouldPreloadLatestSnapshot();
        boolean preloadLatestSnapshot = latestOnlyRelation && supportsLatestSnapshot;
        // Skip schema and partition warmup for snapshot-aware tables when only non-latest relations are referenced.
        boolean preloadSchema = !supportsLatestSnapshot || latestOnlyRelation;
        boolean preloadPartition = preloadSchema && table.supportInternalPartitionPruned();
        if (pinPaimonSnapshots && preloadLatestSnapshot && table instanceof PaimonExternalTable) {
            preloadPaimon(statementContext, (PaimonExternalTable) table);
        } else {
            if (preloadLatestSnapshot) {
                statementContext.loadSnapshot(table, Optional.empty(), Optional.empty());
            }
            if (preloadSchema) {
                table.getBaseSchema();
            }
            if (preloadPartition) {
                table.initSelectedPartitions(statementContext.getSnapshot(table));
            }
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("{} preloaded external metadata for table {} "
                            + "[supportsLatestSnapshot={}, preloadLatestSnapshot={}, preloadSchema={}, "
                            + "preloadPartition={}, hasLatestRelation={}, hasNonLatestRelation={}, elapsedMs={}]",
                    getPreloadQueryIdentifier(statementContext), getExternalTableLogName(table), supportsLatestSnapshot,
                    preloadLatestSnapshot, preloadSchema, preloadPartition, preloadInfo.hasLatestOnlyRelation(),
                    preloadInfo.hasNonLatestRelation(), TimeUtils.getElapsedTimeMs(preloadStartTime));
        }
        return preloadLatestSnapshot || preloadSchema || preloadPartition;
    }

    private void preloadPaimon(StatementContext statementContext, PaimonExternalTable table) {
        Optional<MvccSnapshot> existing = statementContext.getSnapshot(table);
        if (existing.isPresent() && ((PaimonMvccSnapshot) existing.get()).isPinnedForSplitPlanning()) {
            return;
        }
        PlanningDeadline deadline = PlanningDeadline.forContext(statementContext.getConnectContext());
        try {
            MvccSnapshot snapshot = ExternalSplitPreparation.loadSharedMetadata(deadline, () -> {
                MvccSnapshot loaded = existing.orElseGet(() -> table.loadSnapshot(Optional.empty(), Optional.empty()));
                deadline.check();
                return table.preloadSnapshotMetadata(loaded, deadline);
            });
            // A cancelled worker can finish warming shared caches but cannot change the statement's snapshot.
            statementContext.setSnapshot(new MvccTableInfo(table), snapshot);
        } catch (UserException e) {
            throw new AnalysisException(e.getMessage(), e);
        }
    }

    private String getPreloadQueryIdentifier(StatementContext statementContext) {
        ConnectContext connectContext = statementContext.getConnectContext();
        return connectContext == null ? "stmt[unknown]" : connectContext.getQueryIdentifier();
    }

    private String getExternalTableLogName(ExternalTable table) {
        return table.getCatalog().getName() + "." + table.getDbName() + "." + table.getName();
    }
}
