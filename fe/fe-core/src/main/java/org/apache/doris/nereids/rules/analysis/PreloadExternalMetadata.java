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

import org.apache.doris.common.profile.PlanningDiagnostics;
import org.apache.doris.common.profile.PlanningDiagnostics.Phase;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.datasource.paimon.PaimonExternalTable;
import org.apache.doris.datasource.paimon.PaimonMvccSnapshot;
import org.apache.doris.nereids.ExternalMetadataPreloadResult;
import org.apache.doris.nereids.ExternalTablePreloadInfo;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.properties.SelectHint;
import org.apache.doris.nereids.properties.SelectHintSetVar;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTE;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSelectHint;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalView;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.VariableMgr;

import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Preload external metadata after relation collection and before internal table locks are acquired.
 */
public class PreloadExternalMetadata {
    private static final Logger LOG = LogManager.getLogger(PreloadExternalMetadata.class);

    public ExternalMetadataPreloadResult executePreload(StatementContext statementContext) {
        return executePreload(statementContext, null);
    }

    /** Execute external metadata preload after relation collection and before internal table locks. */
    public ExternalMetadataPreloadResult executePreload(StatementContext statementContext, Plan plan) {
        long preloadStartTime = TimeUtils.getStartTimeMs();
        Optional<String> skipReason = getSkipReason(statementContext);
        if (skipReason.isPresent()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("{} skip external metadata preload before lock: {}",
                        getPreloadQueryIdentifier(statementContext), skipReason.get());
            }
            return ExternalMetadataPreloadResult.skipped(
                    statementContext.getExternalTablePreloadCandidateCount(), skipReason.get());
        }

        return PlanningDiagnostics.phase(statementContext.getConnectContext(), Phase.PRELOAD_METADATA,
                () -> preloadTables(statementContext, plan, preloadStartTime));
    }

    private ExternalMetadataPreloadResult preloadTables(StatementContext statementContext, Plan plan,
            long preloadStartTime) {
        // Resolve hints once, only when a Paimon table actually needs row count preloading.
        Supplier<Boolean> fetchSync = Suppliers.memoize(() -> resolveFetchSync(plan, statementContext));
        boolean preloadRowCounts = !statementContext.hasAcquiredPlanLocks()
                && !statementContext.shouldSkipRowCountPreload()
                && !statementContext.isPrepareStage()
                && !statementContext.isExternalMetadataPreloadDisabledByHint()
                && !willEliminateTopLevelLimit(plan, statementContext);
        int preloadedTableCount = 0;
        for (ExternalTablePreloadInfo preloadInfo : statementContext.getExternalTablePreloadInfos()) {
            if (preloadExternalTable(statementContext, preloadInfo, preloadRowCounts, fetchSync)) {
                preloadedTableCount++;
            }
        }
        return ExternalMetadataPreloadResult.executed(
                statementContext.getExternalTablePreloadCandidateCount(),
                preloadedTableCount,
                TimeUtils.getElapsedTimeMs(preloadStartTime));
    }

    private static boolean willEliminateTopLevelLimit(Plan plan, StatementContext statementContext) {
        // Only unwrap the outer query. An empty subquery or UNION input does not eliminate other scans.
        while (plan instanceof UnboundResultSink || plan instanceof LogicalSelectHint || plan instanceof LogicalCTE) {
            plan = plan.child(0);
        }
        return plan instanceof LogicalLimit && ((LogicalLimit<?>) plan).getLimit() == 0
                && !statementContext.isLimitEliminationDisabled();
    }

    private Optional<String> getSkipReason(StatementContext statementContext) {
        ConnectContext connectContext = statementContext.getConnectContext();
        if (connectContext == null || connectContext.getSessionVariable() == null
                || !connectContext.getSessionVariable().isEnablePreloadExternalMetadata()) {
            return Optional.of("session variable enable_preload_external_metadata is disabled");
        }
        if (statementContext.getExternalTablePreloadCandidateCount() == 0) {
            return Optional.of("no external preload candidates were collected");
        }
        if (!statementContext.hasAnyPlanReadLockTable()) {
            return Optional.of("no internal tables require plan-time read lock");
        }
        return Optional.empty();
    }

    private boolean preloadExternalTable(StatementContext statementContext, ExternalTablePreloadInfo preloadInfo,
            boolean preloadRowCounts, Supplier<Boolean> fetchSync) {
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
        boolean presetSnapshot = table instanceof PaimonExternalTable
                && statementContext.getSnapshot(table).isPresent();
        String validation = preloadLatestSnapshot
                ? preloadSnapshot(statementContext, table, presetSnapshot) : "not_latest";
        if (preloadSchema) {
            table.getBaseSchema();
        }
        if (preloadPartition) {
            table.initSelectedPartitions(statementContext.getSnapshot(table));
        }
        boolean preloadRowCount = preloadRowCounts && table instanceof PaimonExternalTable;
        if (preloadRowCount) {
            table.preloadRowCount(statementContext, fetchSync.get(), latestOnlyRelation, presetSnapshot);
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("{} preloaded external metadata for table {} "
                            + "[supportsLatestSnapshot={}, preloadLatestSnapshot={}, paimonValidation={}, "
                            + "preloadSchema={}, preloadPartition={}, preloadRowCount={}, presetSnapshot={}, "
                            + "hasLatestRelation={}, hasNonLatestRelation={}, elapsedMs={}]",
                    getPreloadQueryIdentifier(statementContext), getExternalTableLogName(table), supportsLatestSnapshot,
                    preloadLatestSnapshot, validation, preloadSchema, preloadPartition, preloadRowCount,
                    presetSnapshot, preloadInfo.hasLatestOnlyRelation(), preloadInfo.hasNonLatestRelation(),
                    TimeUtils.getElapsedTimeMs(preloadStartTime));
        }
        return preloadLatestSnapshot || preloadSchema || preloadPartition || preloadRowCount;
    }

    private String preloadSnapshot(StatementContext statementContext, ExternalTable table, boolean preset) {
        // Keep pre-existing snapshots (including MTMV and multi-stage CTAS) unchanged.
        statementContext.loadSnapshot(table, Optional.empty(), Optional.empty());
        if (!(table instanceof PaimonExternalTable)) {
            return "not_paimon";
        }
        ConnectContext context = statementContext.getConnectContext();
        if (!context.getSessionVariable().isEnablePaimonSnapshotPreload()
                || statementContext.isPaimonSnapshotPreloadDisabledByHint()) {
            return "disabled";
        }
        if (statementContext.isPrepareStage() || !PaimonMvccSnapshot.supportsPreload(context.getCommand())) {
            return "prepared_statement";
        }
        if (statementContext.shouldSkipPaimonSnapshotValidation()) {
            return "no_split_planning";
        }
        if (statementContext.hasAcquiredPlanLocks()) {
            return "already_locked";
        }
        if (preset) {
            return "preset";
        }
        // Proxy parsing can replace the connection's statement context. PaimonSource reads from
        // that context, so it cannot reuse a validation result or deferred error stored here.
        if (context.getStatementContext() != statementContext) {
            return "context_mismatch";
        }
        PaimonMvccSnapshot pinned = (PaimonMvccSnapshot) statementContext.getSnapshot(table).get();
        PaimonMvccSnapshot validated = pinned.validateForScan((PaimonExternalTable) table, context);
        if (validated == pinned) {
            return "unsupported_scan";
        }
        statementContext.setSnapshot(new MvccTableInfo(table), validated);
        return validated.hasValidationFailure() ? "deferred_failure" : "validated";
    }

    private String getPreloadQueryIdentifier(StatementContext statementContext) {
        ConnectContext connectContext = statementContext.getConnectContext();
        return connectContext == null ? "stmt[unknown]" : connectContext.getQueryIdentifier();
    }

    private String getExternalTableLogName(ExternalTable table) {
        return table.getCatalog().getName() + "." + table.getDbName() + "." + table.getName();
    }

    /**
     * Resolve the effective SET_VAR(fetch_hive_row_count_sync=...) value in the same 4-phase
     * order used by Analyzer (CTEs -> outer select hints -> views -> expression subqueries).
     */
    private static boolean resolveFetchSync(Plan plan, StatementContext statementContext) {
        boolean sessionValue = statementContext.getConnectContext().getSessionVariable().fetchHiveRowCountSync;
        if (plan == null || statementContext.getFetchHiveRowCountSyncHintCount() == 0) {
            return sessionValue;
        }
        AtomicReference<Boolean> effective = new AtomicReference<>(sessionValue);
        resolveSyncHintInAnalyzerOrder(plan, statementContext, effective);
        return effective.get();
    }

    private static void resolveSyncHintInAnalyzerOrder(
            Plan root, StatementContext statementContext, AtomicReference<Boolean> effective) {
        if (root == null) {
            return;
        }
        // Phase 1: AnalyzeCTE runs top-down and recursively analyzes each CTE then the CTE body.
        applyCteSyncHintsTopDown(root, statementContext, effective);
        // Phase 2: EliminateLogicalSelectHint runs top-down on the remaining query block nodes.
        applySelectHintsTopDown(root, effective);
        // Phase 3: BindRelation expands referenced views bottom-up.
        if (statementContext.hasPreloadViewPlans()) {
            applyViewSyncHintsBottomUp(root, statementContext, effective);
        }
        // Phase 4: BindExpression analyzes scalar / IN / EXISTS subqueries bottom-up.
        applySubquerySyncHintsBottomUp(root, statementContext, effective);
    }

    private static void applyCteSyncHintsTopDown(
            Plan node, StatementContext statementContext, AtomicReference<Boolean> effective) {
        if (node instanceof LogicalView || node instanceof LogicalCTEAnchor) {
            return;
        }
        if (node instanceof LogicalCTE) {
            @SuppressWarnings("unchecked")
            LogicalCTE<Plan> logicalCte = (LogicalCTE<Plan>) node;
            for (LogicalSubQueryAlias<Plan> aliasQuery : logicalCte.getAliasQueries()) {
                resolveSyncHintInAnalyzerOrder(aliasQuery.child(), statementContext, effective);
            }
            resolveSyncHintInAnalyzerOrder(logicalCte.child(), statementContext, effective);
            return;
        }
        for (Plan child : node.children()) {
            applyCteSyncHintsTopDown(child, statementContext, effective);
        }
    }

    private static void applySelectHintsTopDown(Plan node, AtomicReference<Boolean> effective) {
        if (node instanceof LogicalView || node instanceof LogicalCTEAnchor || node instanceof LogicalCTE) {
            return;
        }
        if (node instanceof LogicalSelectHint) {
            for (Map.Entry<String, SelectHint> entry : ((LogicalSelectHint<?>) node).getHints().entrySet()) {
                if ("SET_VAR".equalsIgnoreCase(entry.getKey()) && entry.getValue() instanceof SelectHintSetVar) {
                    applySetVarSyncHint((SelectHintSetVar) entry.getValue(), effective);
                }
            }
        }
        for (Plan child : node.children()) {
            applySelectHintsTopDown(child, effective);
        }
    }

    private static void applySetVarSyncHint(SelectHintSetVar setVar, AtomicReference<Boolean> effective) {
        for (Map.Entry<String, Optional<String>> entry : setVar.getParameters().entrySet()) {
            VariableMgr.VarContext variable = VariableMgr.getVarContext(entry.getKey());
            Optional<String> value = entry.getValue();
            if (variable != null && value.isPresent()
                    && SessionVariable.FETCH_HIVE_ROW_COUNT_SYNC.equals(variable.getName())) {
                if (VariableMgr.isTrueValue(value.get())) {
                    effective.set(Boolean.TRUE);
                } else if (VariableMgr.isFalseValue(value.get())) {
                    effective.set(Boolean.FALSE);
                }
            }
        }
    }

    private static void applyViewSyncHintsBottomUp(
            Plan node, StatementContext statementContext, AtomicReference<Boolean> effective) {
        if (node instanceof LogicalView || node instanceof LogicalCTEAnchor || node instanceof LogicalCTE) {
            return;
        }
        for (Plan child : node.children()) {
            applyViewSyncHintsBottomUp(child, statementContext, effective);
        }
        if (node instanceof UnboundRelation) {
            LogicalPlan viewPlan = statementContext.getPreloadViewPlan((UnboundRelation) node);
            if (viewPlan != null) {
                resolveSyncHintInAnalyzerOrder(viewPlan, statementContext, effective);
            }
        }
    }

    private static void applySubquerySyncHintsBottomUp(
            Plan node, StatementContext statementContext, AtomicReference<Boolean> effective) {
        if (node instanceof LogicalView || node instanceof LogicalCTEAnchor || node instanceof LogicalCTE) {
            return;
        }
        for (Plan child : node.children()) {
            applySubquerySyncHintsBottomUp(child, statementContext, effective);
        }
        List<SubqueryExpr> subqueries = new ArrayList<>();
        for (Expression expr : CollectRelation.expressionsInBindingOrder(node)) {
            collectSubqueriesInOrder(expr, subqueries);
        }
        for (SubqueryExpr subquery : subqueries) {
            resolveSyncHintInAnalyzerOrder(subquery.getQueryPlan(), statementContext, effective);
        }
    }

    private static void collectSubqueriesInOrder(Expression expr, List<SubqueryExpr> out) {
        if (expr instanceof UnboundFunction && ((UnboundFunction) expr).isHighOrder()) {
            // Match ExpressionAnalyzer.processHighOrderFunction: bind the arrays before the lambda body.
            for (int i = 1; i < expr.arity(); i++) {
                collectSubqueriesInOrder(expr.child(i), out);
            }
            collectSubqueriesInOrder(((Lambda) expr.child(0)).getLambdaFunction(), out);
            return;
        }
        if (expr instanceof SubqueryExpr) {
            out.add((SubqueryExpr) expr);
        }
        for (Expression child : expr.children()) {
            collectSubqueriesInOrder(child, out);
        }
    }
}
