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

package org.apache.doris.nereids;

import org.apache.doris.analysis.DescriptorTable;
import org.apache.doris.analysis.ExplainOptions;
import org.apache.doris.analysis.StatementBase;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.InsertTargetSnapshot;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.View;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.FormatOptions;
import org.apache.doris.common.NereidsException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.profile.PlanningDiagnostics;
import org.apache.doris.common.profile.PlanningDiagnostics.Phase;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.ExternalSplitPreparation;
import org.apache.doris.datasource.FileQueryScanNode;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.paimon.PaimonExternalCatalog;
import org.apache.doris.datasource.paimon.PaimonExternalTable;
import org.apache.doris.datasource.paimon.PaimonMvccSnapshot;
import org.apache.doris.datasource.paimon.source.PaimonScanNode;
import org.apache.doris.datasource.paimon.source.PaimonScanNode.PreparedSplits;
import org.apache.doris.datasource.paimon.source.PaimonScanNode.SplitRequest;
import org.apache.doris.datasource.systable.SysTable;
import org.apache.doris.mtmv.MTMVUtil;
import org.apache.doris.mysql.FieldInfo;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.analyzer.UnboundTVFRelation;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.glue.translator.PhysicalPlanTranslator;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.nereids.hint.DistributeHint;
import org.apache.doris.nereids.hint.Hint;
import org.apache.doris.nereids.jobs.executor.Optimizer;
import org.apache.doris.nereids.jobs.executor.Rewriter;
import org.apache.doris.nereids.memo.Group;
import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.memo.Memo;
import org.apache.doris.nereids.metrics.event.CounterEvent;
import org.apache.doris.nereids.minidump.MinidumpUtils;
import org.apache.doris.nereids.minidump.NereidsTracer;
import org.apache.doris.nereids.processor.post.PlanPostProcessors;
import org.apache.doris.nereids.processor.pre.PlanPreprocessors;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.analysis.EliminateLogicalSelectHint;
import org.apache.doris.nereids.rules.analysis.PreloadExternalMetadata;
import org.apache.doris.nereids.rules.exploration.mv.InitConsistentMaterializationContextHook;
import org.apache.doris.nereids.rules.exploration.mv.InitMaterializationContextHook;
import org.apache.doris.nereids.rules.exploration.mv.MaterializationContext;
import org.apache.doris.nereids.stats.StatsCalculator;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.plans.ComputeResultSet;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.CatalogRelation;
import org.apache.doris.nereids.trees.plans.commands.Command;
import org.apache.doris.nereids.trees.plans.commands.CreateTableCommand;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.distribute.DistributePlanner;
import org.apache.doris.nereids.trees.plans.distribute.DistributedPlan;
import org.apache.doris.nereids.trees.plans.distribute.FragmentIdMapping;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTE;
import org.apache.doris.nereids.trees.plans.logical.LogicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSelectHint;
import org.apache.doris.nereids.trees.plans.logical.LogicalSqlCache;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.UnboundLogicalSink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalSqlCache;
import org.apache.doris.nereids.trees.plans.physical.TopnFilter;
import org.apache.doris.nereids.util.RelationUtil;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.Planner;
import org.apache.doris.planner.RuntimeFilter;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.planner.normalize.QueryCacheNormalizer;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.PlanningDeadline;
import org.apache.doris.qe.ResultSet;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.SessionVariable.ExternalScanSplitOutsideLockMode;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.thrift.TQueryCacheParam;
import org.apache.doris.thrift.TStatusCode;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Stopwatch;
import com.google.common.collect.Lists;
import org.apache.commons.codec.binary.Hex;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Planner to do query plan in Nereids.
 */
public class NereidsPlanner extends Planner {
    public static final Logger LOG = LogManager.getLogger(NereidsPlanner.class);

    protected Plan parsedPlan;
    protected Plan analyzedPlan;
    protected Plan rewrittenPlan;
    protected Plan optimizedPlan;
    protected PhysicalPlan physicalPlan;

    private CascadesContext cascadesContext;
    private final StatementContext statementContext;
    private final List<ScanNode> scanNodeList = Lists.newArrayList();
    private final List<PhysicalRelation> physicalRelations = Lists.newArrayList();
    private DescriptorTable descTable;

    private FragmentIdMapping<DistributedPlan> distributedPlans;
    // The cost of optimized plan
    private double cost = 0;
    private LogicalPlanAdapter logicalPlanAdapter;
    private InsertTargetSnapshot insertTargetSnapshot;
    private boolean ctasSchema;
    private boolean prepareExternalSplits;
    private boolean externalSplitPlanningAdmitted;
    private PlanningDeadline splitPlanningDeadline;
    private PreparedPaimonSplits preparedExternalSplits;
    private Map<List<String>, TableIf> splitSourceBindings;

    static final class RetryPaimonPlanning extends RuntimeException {
        RetryPaimonPlanning(String reason) {
            super(reason);
        }
    }

    private static final class PreparedPaimonSplits {
        final Map<SplitRequest, PreparedSplits> requests = new LinkedHashMap<>();
        int attempts;
        int requestedScans;
        int preparedRequests;
        int reusedRequests;
        int appliedScans;
        String retryReason = "";
    }

    public NereidsPlanner(StatementContext statementContext) {
        this.statementContext = statementContext;
    }

    @Override
    public void plan(StatementBase queryStmt, org.apache.doris.thrift.TQueryOptions queryOptions) throws UserException {
        this.queryOptions = queryOptions;
        if (statementContext.getConnectContext().getSessionVariable().isEnableNereidsTrace()) {
            NereidsTracer.init();
        } else {
            NereidsTracer.disable();
        }
        if (!(queryStmt instanceof LogicalPlanAdapter)) {
            throw new RuntimeException("Wrong type of queryStmt, expected: <? extends LogicalPlanAdapter>");
        }

        logicalPlanAdapter = (LogicalPlanAdapter) queryStmt;

        ExplainLevel explainLevel = getExplainLevel(queryStmt.getExplainOptions());

        LogicalPlan parsedPlan = logicalPlanAdapter.getLogicalPlan();
        NereidsTracer.logImportantTime("EndParsePlan");
        setParsedPlan(parsedPlan);

        PhysicalProperties requireProperties = buildInitRequireProperties();
        statementContext.getStopwatch().reset().start();
        try {
            externalSplitPlanningAdmitted = false;
            boolean showPlanProcess = showPlanProcess(queryStmt.getExplainOptions());
            prepareExternalSplits = explainLevel == ExplainLevel.NONE && supportsPaimonPlanning(statementContext);
            Consumer<Plan> finishPlan = plan -> {
                setOptimizedPlan(plan);
                if (plan instanceof PhysicalPlan) {
                    physicalPlan = (PhysicalPlan) plan;
                    distribute(physicalPlan, explainLevel);
                }
            };
            planWithExternalSplitRetry(parsedPlan, requireProperties, explainLevel,
                    showPlanProcess, finishPlan);
            if (preparedExternalSplits != null) {
                splitPlanningDeadline.check();
                if (preparedExternalSplits.appliedScans > 0) {
                    recordSplitPlanning("used", preparedExternalSplits.retryReason);
                } else {
                    recordSplitPlanning("skipped", "no external scans in the final plan");
                }
            }
        } catch (RuntimeException e) {
            recordSplitFailure(e);
            throw e;
        } finally {
            prepareExternalSplits = false;
            splitPlanningDeadline = null;
            preparedExternalSplits = null;
            splitSourceBindings = null;
            statementContext.getStopwatch().stop();
        }
    }

    @VisibleForTesting
    public void plan(StatementBase queryStmt) {
        try {
            plan(queryStmt, statementContext.getConnectContext().getSessionVariable().toThrift());
        } catch (Exception e) {
            throw new NereidsException(e.getMessage(), e);
        }
    }

    private void planWithExternalSplitRetry(LogicalPlan parsedPlan, PhysicalProperties requireProperties,
            ExplainLevel explainLevel, boolean showPlanProcess, Consumer<Plan> finishPlan) {
        try {
            planWithLock(parsedPlan, requireProperties, explainLevel, showPlanProcess, finishPlan);
        } catch (RetryPaimonPlanning first) {
            // planWithLock has released all table locks. Retain any compatible connector work.
            splitPlanningDeadline.check();
            ExternalSplitPreparation.RETRY.increase(1L);
            preparedExternalSplits.retryReason = first.getMessage();
            recordSplitPlanning("retrying", first.getMessage());
            statementContext.resetForPlanRetry();
            try {
                planWithLock(parsedPlan, requireProperties, explainLevel, showPlanProcess, finishPlan);
            } catch (RetryPaimonPlanning second) {
                splitPlanningDeadline.check();
                throw new AnalysisException("External scan inputs changed during planning. Please retry the statement: "
                        + second.getMessage(), second);
            }
        }
    }

    /** Whether the execution plan entered lock-free external split preparation. */
    public boolean wasExternalSplitPlanningAdmitted() {
        return externalSplitPlanningAdmitted;
    }

    public void setInsertTargetSnapshot(InsertTargetSnapshot snapshot) {
        insertTargetSnapshot = snapshot;
    }

    /** Called with the target locked. A normalized sink cannot be rebound to a different schema on retry. */
    public void verifyInsertTarget(List<String> name, TableIf target) {
        Pair<DatabaseIf<?>, TableIf> current = RelationUtil.getDbAndTable(
                name, statementContext.getConnectContext().getEnv());
        if (current.second != target || !insertTargetSnapshot.matches(current.first.getId(), target)) {
            throw new AnalysisException("Insert target metadata changed during planning. Retry the statement.");
        }
    }

    private void verifyLockedBindings(StatementContext context) {
        context.getInsertTargetTables().forEach(this::verifyInsertTarget);
        context.verifyCollectedOlapBindings();
    }

    private static boolean supportsPaimonPlanning(StatementContext statementContext) {
        if (statementContext.getParsedStatement() instanceof LogicalPlanAdapter) {
            Plan statement = ((LogicalPlanAdapter) statementContext.getParsedStatement()).getLogicalPlan();
            if (statement instanceof Command && !(statement instanceof InsertIntoTableCommand)
                    && !(statement instanceof CreateTableCommand && ((CreateTableCommand) statement).isCtasCommand())) {
                return false;
            }
        }
        MysqlCommand command = statementContext.getConnectContext().getCommand();
        return !Config.isCloudMode() && !statementContext.isPrepareStage()
                && command != MysqlCommand.COM_STMT_PREPARE && command != MysqlCommand.COM_STMT_EXECUTE
                && statementContext.getPlaceholders().isEmpty()
                && statementContext.getPlannerHooks().stream().allMatch(hook ->
                        hook == InitMaterializationContextHook.INSTANCE
                                || hook == InitConsistentMaterializationContextHook.INSTANCE);
    }

    /** Infer the schema under the same budget as the INSERT, without generating scan ranges. */
    public Plan planCtasSchema(LogicalPlan query, boolean olapTarget) {
        ctasSchema = olapTarget && supportsPaimonPlanning(statementContext);
        try {
            return planWithLock(query, PhysicalProperties.ANY, ExplainLevel.NONE);
        } catch (RuntimeException e) {
            recordSplitFailure(e);
            throw e;
        } finally {
            ctasSchema = false;
            splitPlanningDeadline = null;
        }
    }

    @VisibleForTesting
    public PhysicalPlan planWithLock(LogicalPlan plan, PhysicalProperties outputProperties) {
        return (PhysicalPlan) planWithLock(plan, outputProperties, ExplainLevel.NONE, false);
    }

    // TODO check all caller
    public Plan planWithLock(LogicalPlan plan, PhysicalProperties requireProperties, ExplainLevel explainLevel) {
        return planWithLock(plan, requireProperties, explainLevel, false);
    }

    @VisibleForTesting
    public Plan planWithLock(LogicalPlan plan, PhysicalProperties requireProperties,
            ExplainLevel explainLevel, boolean showPlanProcess) {
        Consumer<Plan> noCallback = p -> {};
        return planWithLock(plan, requireProperties, explainLevel, showPlanProcess, noCallback);
    }

    /**
     * Do analyze and optimize for query plan.
     *
     * @param plan wait for plan
     * @param requireProperties request physical properties constraints
     * @param showPlanProcess is record plan process to CascadesContext
     * @param lockCallback this callback function will invoke the table lock
     * @return plan generated by this planner
     * @throws AnalysisException throw exception if failed in ant stage
     */
    private Plan planWithLock(LogicalPlan plan, PhysicalProperties requireProperties,
            ExplainLevel explainLevel, boolean showPlanProcess, Consumer<Plan> lockCallback) {
        return PlanningDiagnostics.plan(statementContext.getConnectContext(),
                () -> planWithLockInternal(plan, requireProperties, explainLevel, showPlanProcess, lockCallback));
    }

    private Plan planWithLockInternal(LogicalPlan plan, PhysicalProperties requireProperties,
            ExplainLevel explainLevel, boolean showPlanProcess, Consumer<Plan> lockCallback) {
        try {
            long beforePlanGcTime = getGarbageCollectionTime();
            if (plan instanceof LogicalSqlCache) {
                rewrittenPlan = analyzedPlan = plan;
                LogicalSqlCache logicalSqlCache = (LogicalSqlCache) plan;
                optimizedPlan = physicalPlan = new PhysicalSqlCache(
                        logicalSqlCache.getQueryId(),
                        logicalSqlCache.getColumnLabels(), logicalSqlCache.getFieldInfos(),
                        logicalSqlCache.getResultExprs(), logicalSqlCache.getResultSetInFe(),
                        logicalSqlCache.getCacheValues(), logicalSqlCache.getBackendAddress(),
                        logicalSqlCache.getPlanBody()
                );
                return physicalPlan;
            }
            if (explainLevel == ExplainLevel.PARSED_PLAN || explainLevel == ExplainLevel.ALL_PLAN) {
                parsedPlan = plan;
                if (explainLevel == ExplainLevel.PARSED_PLAN) {
                    return parsedPlan;
                }
            }

            // pre-process logical plan out of memo, e.g. process SET_VAR hint
            LogicalPlan inputPlan = plan;
            plan = PlanningDiagnostics.phase(statementContext.getConnectContext(), Phase.PREPROCESS,
                    () -> preprocess(inputPlan));

            initCascadesContext(plan, requireProperties);
            // collect table and lock them in the order of table id
            collectAndLockTable(showAnalyzeProcess(explainLevel, showPlanProcess));
            // after table collector, we should use a new context.
            Plan resultPlan = planWithoutLock(plan, requireProperties, explainLevel, showPlanProcess);
            lockCallback.accept(resultPlan);
            if (statementContext.getConnectContext().getExecutor() != null) {
                statementContext.getConnectContext().getExecutor().getSummaryProfile()
                        .setNereidsGarbageCollectionTime(getGarbageCollectionTime() - beforePlanGcTime);
            }
            return resultPlan;
        } finally {
            PlanningDiagnostics.runPhase(statementContext.getConnectContext(), Phase.RELEASE_RESOURCES,
                    statementContext::releasePlannerResources);
        }
    }

    /**
     * do plan but not lock any table
     */
    private Plan planWithoutLock(
            LogicalPlan plan, PhysicalProperties requireProperties, ExplainLevel explainLevel,
            boolean showPlanProcess) {
        // minidump of input must be serialized first, this process ensure minidump string not null
        try {

            MinidumpUtils.serializeInputsToDumpFile(plan, statementContext);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        // analyze this query, resolve column, table and function
        PlanningDiagnostics.runPhase(statementContext.getConnectContext(), Phase.ANALYZE,
                () -> analyze(showAnalyzeProcess(explainLevel, showPlanProcess)));
        if (explainLevel == ExplainLevel.ANALYZED_PLAN || explainLevel == ExplainLevel.ALL_PLAN) {
            analyzedPlan = cascadesContext.getRewritePlan();
            if (explainLevel == ExplainLevel.ANALYZED_PLAN) {
                return analyzedPlan;
            }
        }

        // rule-based optimize
        PlanningDiagnostics.runPhase(statementContext.getConnectContext(), Phase.REWRITE,
                () -> rewrite(showRewriteProcess(explainLevel, showPlanProcess)));
        if (explainLevel == ExplainLevel.REWRITTEN_PLAN || explainLevel == ExplainLevel.ALL_PLAN) {
            rewrittenPlan = cascadesContext.getRewritePlan();
            if (explainLevel == ExplainLevel.REWRITTEN_PLAN) {
                return rewrittenPlan;
            }
        }

        PlanningDiagnostics.runPhase(statementContext.getConnectContext(), Phase.OPTIMIZE, this::optimize);
        // print memo before choose plan.
        // if chooseNthPlan failed, we could get memo to debug
        if (cascadesContext.getConnectContext().getSessionVariable().dumpNereidsMemo) {
            Memo memo = cascadesContext.getMemo();
            if (memo != null) {
                LOG.info("{}\n{}", ConnectContext.get().getQueryIdentifier(), memo.toString());
            } else {
                LOG.info("{}\nMemo is null", ConnectContext.get().getQueryIdentifier());
            }
        }
        int nth = cascadesContext.getConnectContext().getSessionVariable().getNthOptimizedPlan();
        PhysicalPlan chosenPlan = PlanningDiagnostics.phase(statementContext.getConnectContext(), Phase.CHOOSE_PLAN,
                () -> chooseNthPlan(getRoot(), requireProperties, nth));
        PhysicalPlan physicalPlan = PlanningDiagnostics.phase(statementContext.getConnectContext(), Phase.POST_PROCESS,
                () -> postProcess(chosenPlan));
        if (cascadesContext.getConnectContext().getSessionVariable().dumpNereidsMemo) {
            String tree = physicalPlan.treeString();
            LOG.info("{}\n{}", ConnectContext.get().getQueryIdentifier(), tree);
        }
        if (explainLevel == ExplainLevel.OPTIMIZED_PLAN
                || explainLevel == ExplainLevel.ALL_PLAN
                || explainLevel == ExplainLevel.SHAPE_PLAN) {
            optimizedPlan = physicalPlan;
        }
        // serialize optimized plan to dumpfile, dumpfile do not have this part means optimize failed
        MinidumpUtils.serializeOutputToDumpFile(physicalPlan);
        NereidsTracer.output(statementContext.getConnectContext());

        return physicalPlan;
    }

    protected LogicalPlan preprocess(LogicalPlan logicalPlan) {
        return new PlanPreprocessors(statementContext).process(logicalPlan);
    }

    /**
     * config rf wait time if wait time is the same as default value
     * 1. local mode, config according to max table row count
     *     a. olap table:
     *       row < 1G: 1 sec
     *       1G <= row < 10G: 5 sec
     *       10G < row: 20 sec
     *     b. external table:
     *       row < 1G: 5 sec
     *       1G <= row < 10G: 10 sec
     *       10G < row: 50 sec
     * 2. cloud mode, config it as query time out
     */
    private void configRuntimeFilterWaitTime() {
        if (ConnectContext.get() != null && ConnectContext.get().getSessionVariable() != null
                && ConnectContext.get().getSessionVariable().getRuntimeFilterWaitTimeMs()
                == VariableMgr.getDefaultSessionVariable().getRuntimeFilterWaitTimeMs()) {
            SessionVariable sessionVariable = ConnectContext.get().getSessionVariable();
            if (Config.isCloudMode()) {
                sessionVariable.setVarOnce(SessionVariable.RUNTIME_FILTER_WAIT_TIME_MS,
                        String.valueOf(Math.max(VariableMgr.getDefaultSessionVariable().getRuntimeFilterWaitTimeMs(),
                                1000 * sessionVariable.getQueryTimeoutS())));
            } else {
                List<LogicalCatalogRelation> scans = cascadesContext.getRewritePlan()
                        .collectToList(LogicalCatalogRelation.class::isInstance);
                double maxRow = StatsCalculator.getMaxTableRowCount(scans, cascadesContext);
                boolean hasExternalTable = scans.stream().anyMatch(scan -> !(scan instanceof LogicalOlapScan));
                if (hasExternalTable) {
                    if (maxRow < 1_000_000_000L) {
                        sessionVariable.setVarOnce(SessionVariable.RUNTIME_FILTER_WAIT_TIME_MS, "5000");
                    } else if (maxRow < 10_000_000_000L) {
                        sessionVariable.setVarOnce(SessionVariable.RUNTIME_FILTER_WAIT_TIME_MS, "20000");
                    } else {
                        sessionVariable.setVarOnce(SessionVariable.RUNTIME_FILTER_WAIT_TIME_MS, "50000");
                    }
                } else {
                    if (maxRow < 1_000_000_000L) {
                        sessionVariable.setVarOnce(SessionVariable.RUNTIME_FILTER_WAIT_TIME_MS, "1000");
                    } else if (maxRow < 10_000_000_000L) {
                        sessionVariable.setVarOnce(SessionVariable.RUNTIME_FILTER_WAIT_TIME_MS, "5000");
                    } else {
                        sessionVariable.setVarOnce(SessionVariable.RUNTIME_FILTER_WAIT_TIME_MS, "20000");
                    }
                }
            }
        }
    }

    private void initCascadesContext(LogicalPlan plan, PhysicalProperties requireProperties) {
        cascadesContext = CascadesContext.initContext(statementContext, plan, requireProperties);
    }

    protected void collectAndLockTable(boolean showPlanProcess) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("Start collect and lock table");
        }
        collectTables(showPlanProcess);
        SessionVariable session = statementContext.getConnectContext().getSessionVariable();
        boolean candidate = isPaimonSplitCandidate();
        boolean uncached = candidate && hasUncachedPaimonSource();
        boolean deferHints = false;
        if (candidate && !uncached && preparedExternalSplits == null) {
            boolean preload = session.isEnablePreloadExternalMetadata();
            deferHints = !EliminateLogicalSelectHint.applySplitPlanningHints(
                    cascadesContext.getRewritePlan(), statementContext);
            if (!preload && session.isEnablePreloadExternalMetadata()) {
                // The first collection did not register scan parameters while preload was disabled.
                recollectTables(showPlanProcess);
                candidate = isPaimonSplitCandidate();
                uncached = candidate && hasUncachedPaimonSource();
            }
        }
        statementContext.verifyCtasSourceBindings();
        if (splitSourceBindings != null) {
            restorePaimonBindings(statementContext.getTables(), splitSourceBindings);
            statementContext.discardSnapshotsForReplacedTables(splitSourceBindings);
        }
        ExternalScanSplitOutsideLockMode mode = session.getExternalScanSplitOutsideLockMode();
        boolean enabled = candidate && !uncached && !deferHints && isPaimonPlanningEnabled(session);
        boolean restCatalog = enabled && statementContext.getExternalTablePreloadInfos().stream()
                .anyMatch(info -> isPaimonRest(info.getTable().getCatalog()));
        // A cold MV plan uses its own context without the pinned snapshot. A later SET_VAR can
        // enable external MV rewriting, so exclude its candidates before taking OLAP locks.
        boolean externalMv = enabled && statementContext.getCandidateMTMVs().stream()
                .anyMatch(MTMVUtil::mtmvContainsExternalTable);
        boolean admitted = enabled && !restCatalog && !externalMv && canPrepareExternalSplits();
        if (admitted) {
            statementContext.pinStatementTime(Instant.now());
            statementContext.getConnectContext().getExecutor().startPaimonPlanning();
            splitPlanningDeadline = PlanningDeadline.forContext(statementContext.getConnectContext());
        }
        boolean eligible = admitted && prepareExternalSplits;
        if (eligible) {
            splitSourceBindings = new LinkedHashMap<>(statementContext.getTables());
            if (preparedExternalSplits == null) {
                externalSplitPlanningAdmitted = true;
                preparedExternalSplits = new PreparedPaimonSplits();
                recordSplitPlanning("preparing", "");
            }
            splitPlanningDeadline.check();
            preparedExternalSplits.attempts++;
        } else if (preparedExternalSplits != null) {
            throw new AnalysisException("External scan is no longer eligible for lock-free split preparation");
        } else if (prepareExternalSplits && (candidate || mode != ExternalScanSplitOutsideLockMode.OFF)) {
            if (mode == ExternalScanSplitOutsideLockMode.OFF) {
                recordSplitPlanning("disabled", "");
            } else if (uncached) {
                recordSplitPlanning("skipped", "META_CACHE_DISABLED");
            } else if (deferHints) {
                recordSplitPlanning("skipped", "conflicting planning hints or GROUP BY subquery");
            } else if (externalMv) {
                recordSplitPlanning("skipped", "external materialized view candidate");
            } else {
                recordSplitPlanning("skipped", restCatalog
                        ? "Paimon REST credentials may require refresh" : "statement or scan not eligible");
            }
        }

        ExternalMetadataPreloadResult preloadResult = new PreloadExternalMetadata()
                .executePreload(statementContext, admitted && ctasSchema, admitted);
        if (eligible) {
            splitPlanningDeadline.check();
            Map<List<String>, TableIf> originalBindings = splitSourceBindings;
            Map<List<String>, TableIf> originalTargets = new LinkedHashMap<>(statementContext.getInsertTargetTables());
            Stopwatch timer = statementContext.getStopwatch();
            timer.stop();
            try {
                prepareSplitsOutsideLock(originalBindings, originalTargets);
            } finally {
                timer.start();
            }
            recollectTables(showPlanProcess);
            verifySplitBindings(statementContext, originalBindings, originalTargets);
        }
        statementContext.setExternalMetadataPreloadResult(preloadResult);
        if (statementContext.getConnectContext().getExecutor() != null && preloadResult.isExecuted()) {
            statementContext.getConnectContext().getExecutor().getSummaryProfile()
                    .addNereidsPreloadExternalMetadataTime(preloadResult.getElapsedTimeMs());
        }
        if (LOG.isDebugEnabled()) {
            if (preloadResult.isExecuted()) {
                LOG.debug("{} preloaded external metadata for {} of {} candidate tables in {} ms",
                        statementContext.getConnectContext().getQueryIdentifier(),
                        preloadResult.getPreloadedTableCount(),
                        preloadResult.getCandidateTableCount(),
                        preloadResult.getElapsedTimeMs());
            } else {
                LOG.debug("{} skip external metadata preload before lock: {} [candidateTableCount={}]",
                        statementContext.getConnectContext().getQueryIdentifier(), preloadResult.getSkipReason(),
                        preloadResult.getCandidateTableCount());
            }
        }
        if (statementContext.getConnectContext().getExecutor() != null) {
            statementContext.getConnectContext().getExecutor().getSummaryProfile()
                    .setNereidsLockTableStartTime(TimeUtils.getStartTimeMs());
        }
        if (admitted) {
            splitPlanningDeadline.check();
            PlanningDiagnostics.runPhase(statementContext.getConnectContext(), Phase.LOCK_TABLES,
                    () -> statementContext.lock(splitPlanningDeadline));
            if (ctasSchema) {
                statementContext.pinCtasSources();
            } else if (eligible) {
                verifyLockedBindings(statementContext);
            }
        } else {
            PlanningDiagnostics.runPhase(statementContext.getConnectContext(), Phase.LOCK_TABLES,
                    statementContext::lock);
        }
        cascadesContext.setCteContext(new CTEContext());
        NereidsTracer.logImportantTime("EndCollectAndLockTables");
        if (LOG.isDebugEnabled()) {
            LOG.debug("End collect and lock table");
        }
        if (statementContext.getConnectContext().getExecutor() != null) {
            statementContext.getConnectContext().getExecutor().getSummaryProfile()
                    .setNereidsLockTableFinishTime(TimeUtils.getStartTimeMs());
        }
    }

    private void recollectTables(boolean showPlanProcess) {
        statementContext.clearCollectedTables();
        // A CTE name is not visible inside its own definition. Do not inherit it from a previous pass.
        cascadesContext.setCteContext(new CTEContext());
        collectTables(showPlanProcess);
    }

    private void collectTables(boolean showPlanProcess) {
        PlanningDiagnostics.runPhase(statementContext.getConnectContext(), Phase.COLLECT_TABLES,
                () -> keepOrShowPlanProcess(showPlanProcess, () -> cascadesContext.newTableCollector().collect()));
    }

    private boolean isPaimonSplitCandidate() {
        return (prepareExternalSplits || ctasSchema)
                && statementContext.getTables().values().stream().anyMatch(PaimonExternalTable.class::isInstance)
                && (ctasSchema || statementContext.hasAnyPlanReadLockTable())
                && statementContext.getInsertTargetTables().values().stream()
                        .allMatch(table -> table.getClass() == OlapTable.class)
                && statementContext.getTables().entrySet().stream().allMatch(entry ->
                        entry.getValue().getClass() == OlapTable.class
                                || (entry.getValue() instanceof PaimonExternalTable && !isSystemTable(entry.getKey())));
    }

    // A system table resolves to the base table during collection, then becomes a TVF during binding.
    private static boolean isSystemTable(List<String> name) {
        return !SysTable.getTableNameWithSysTableName(name.get(name.size() - 1)).second.isEmpty();
    }

    // A table restored from an image without MetaCache has no local Paimon handle for hasFallbackBranch().
    private boolean hasUncachedPaimonSource() {
        return statementContext.getTables().values().stream().anyMatch(table -> table instanceof PaimonExternalTable
                && !((PaimonExternalTable) table).getCatalog().getUseMetaCache().orElse(false));
    }

    private boolean canPrepareExternalSplits() {
        Plan plan = cascadesContext.getRewritePlan();
        boolean insert = plan.anyMatch(UnboundLogicalSink.class::isInstance);
        return statementContext.getConnectContext().getExecutor() != null
                && (!insert || (insertTargetSnapshot != null && statementContext.getInsertTargetTables().size() == 1))
                && !hasUnsupportedSplitInput(plan, null, null)
                && !statementContext.getExternalTablePreloadInfos().isEmpty()
                && statementContext.getExternalTablePreloadInfos().stream()
                        .allMatch(info -> info.getTable() instanceof PaimonExternalTable
                                && info.shouldPreloadLatestSnapshot()
                                && !((PaimonExternalTable) info.getTable()).hasFallbackBranch());
    }

    private static boolean isPaimonRest(CatalogIf<?> catalog) {
        return catalog instanceof PaimonExternalCatalog && PaimonExternalCatalog.PAIMON_REST.equalsIgnoreCase(
                catalog.getProperties().get(PaimonExternalCatalog.PAIMON_CATALOG_TYPE));
    }

    /** Check only parsed inputs and local catalogs before the very first target lock. Admission is decided later. */
    public static boolean preparePaimonInsert(StatementContext context, LogicalPlan input) {
        ConnectContext connection = context.getConnectContext();
        if (connection.getExecutor() == null || !supportsPaimonPlanning(context)) {
            return false;
        }
        SessionVariable session = connection.getSessionVariable();
        InsertInputs inputs = new InsertInputs();
        if (hasUnsupportedSplitInput(input, inputs, new CTEContext())
                || (!inputs.hasHints && !isPaimonPlanningEnabled(session))) {
            return false;
        }
        boolean paimon = false;
        for (UnboundRelation source : inputs.sources) {
            List<String> name = source.getNameParts();
            CatalogIf<?> catalog = connection.getCatalog(name.size() == 3 ? name.get(0) : null);
            if (catalog instanceof PaimonExternalCatalog) {
                if (!((PaimonExternalCatalog) catalog).getUseMetaCache().orElse(false)
                        || isSystemTable(name) || isPaimonRest(catalog)
                        || source.getTableSnapshot().isPresent() || source.getScanParams() != null) {
                    return false;
                }
                paimon = true;
            } else if (catalog instanceof InternalCatalog) {
                // No view expansion or remote table lookup before the normalization lock.
                Database db = ((InternalCatalog) catalog).getDbNullable(
                        name.size() == 1 ? connection.getDatabase() : name.get(name.size() - 2));
                if (db != null && db.getTableNullable(name.get(name.size() - 1)) instanceof View) {
                    return false;
                }
            } else {
                return false;
            }
        }
        return paimon && (!inputs.hasHints || EliminateLogicalSelectHint.applySplitPlanningHints(input, context))
                && isPaimonPlanningEnabled(session);
    }

    private static boolean isPaimonPlanningEnabled(SessionVariable session) {
        return session.isEnablePreloadExternalMetadata()
                && session.getExternalScanSplitOutsideLockMode() == ExternalScanSplitOutsideLockMode.PAIMON;
    }

    private static final class InsertInputs {
        private final List<UnboundRelation> sources = new ArrayList<>();
        private boolean hasHints;
    }

    // Before normalization only, distinguish physical sources from CTE references using collector visibility rules.
    private static boolean hasUnsupportedSplitInput(Plan plan, InsertInputs inputs, CTEContext scope) {
        // Only CTE definitions need a separate traversal. LogicalFilter.extraPlans() repeats
        // the scalar subqueries already visited through the filter expressions below.
        if (plan instanceof LogicalCTE) {
            CTEContext visible = scope;
            for (LogicalSubQueryAlias<Plan> alias : ((LogicalCTE<?>) plan).getAliasQueries()) {
                if (hasUnsupportedSplitInput(alias.child(), inputs, visible)) {
                    return true;
                }
                if (inputs != null) {
                    visible = new CTEContext(CTEId.DEFAULT, alias, visible);
                }
            }
            return hasUnsupportedSplitInput(plan.child(0), inputs, visible);
        }
        if (inputs != null) {
            if (plan instanceof UnboundRelation) {
                UnboundRelation relation = (UnboundRelation) plan;
                List<String> name = relation.getNameParts();
                if (name.size() != 1 || !scope.findCTEContext(name.get(0)).isPresent()) {
                    inputs.sources.add(relation);
                }
            }
            inputs.hasHints |= plan instanceof LogicalSelectHint;
        }
        // TVFs have no catalog binding. Volatile functions may change the request on every pass.
        return plan instanceof UnboundTVFRelation || EliminateLogicalSelectHint.hasGroupingSubquery(plan)
                || plan.children().stream().anyMatch(child -> hasUnsupportedSplitInput(child, inputs, scope))
                || plan.getExpressions().stream().anyMatch(expr -> expr.anyMatch(node -> {
                    if (node instanceof SubqueryExpr) {
                        return hasUnsupportedSplitInput(((SubqueryExpr) node).getQueryPlan(), inputs, scope);
                    }
                    if (node instanceof UnboundFunction) {
                        String name = ((UnboundFunction) node).getName();
                        return name.equalsIgnoreCase("rand") || name.equalsIgnoreCase("random")
                                || name.equalsIgnoreCase("uuid") || name.equalsIgnoreCase("uuid_numeric");
                    }
                    return false;
                }));
    }

    private void recordSplitFailure(RuntimeException failure) {
        if (splitPlanningDeadline == null) {
            return;
        }
        PlanningDeadline.TerminalException terminal = PlanningDeadline.terminalCause(failure);
        if (terminal != null) {
            boolean timeout = terminal.getStatus().getErrorCode() == TStatusCode.TIMEOUT;
            (timeout ? ExternalSplitPreparation.TIMEOUT : ExternalSplitPreparation.CANCEL).increase(1L);
            recordSplitPlanning(timeout ? "timeout" : "cancelled", terminal.getMessage());
        } else {
            recordSplitPlanning("failed", failure instanceof AnalysisException
                    && failure.getCause() instanceof RetryPaimonPlanning
                    ? failure.getCause().getMessage() : failure.getClass().getSimpleName());
        }
    }

    private void recordSplitPlanning(String status, String reason) {
        ConnectContext context = statementContext.getConnectContext();
        SummaryProfile summary = SummaryProfile.getSummaryProfile(context);
        if (summary != null) {
            summary.setExternalScanSplitPlanning(
                    context.getSessionVariable().getExternalScanSplitOutsideLockMode().name(), status, reason);
            if (preparedExternalSplits != null) {
                summary.setPaimonSplitCounts(preparedExternalSplits.attempts, preparedExternalSplits.requestedScans,
                        preparedExternalSplits.preparedRequests, preparedExternalSplits.reusedRequests,
                        preparedExternalSplits.retryReason);
            }
        }
    }

    static void verifySplitBindings(StatementContext state, Map<List<String>, TableIf> source,
            Map<List<String>, TableIf> target) {
        state.verifyCtasSourceBindings();
        restorePaimonBindings(state.getTables(), source);
        if (!sameSplitBindings(state.getInsertTargetTables(), target)) {
            throw new AnalysisException("Insert target changed during split preparation. Retry the statement.");
        }
        if (!sameSplitBindings(state.getTables(), source)) {
            throw new RetryPaimonPlanning("table binding changed during split preparation");
        }
        for (ExternalTablePreloadInfo info : state.getExternalTablePreloadInfos()) {
            if (info.getTable() instanceof PaimonExternalTable
                    && (!info.shouldPreloadLatestSnapshot() || !state.getSnapshot(info.getTable())
                            .filter(PaimonMvccSnapshot.class::isInstance).map(PaimonMvccSnapshot.class::cast)
                            .filter(PaimonMvccSnapshot::isPinnedForSplitPlanning).isPresent())) {
                throw new RetryPaimonPlanning("Paimon latest snapshot could not be reused");
            }
        }
    }

    private static void restorePaimonBindings(Map<List<String>, TableIf> actual, Map<List<String>, TableIf> saved) {
        for (Map.Entry<List<String>, TableIf> entry : saved.entrySet()) {
            TableIf original = entry.getValue();
            TableIf current = actual.get(entry.getKey());
            if (!(original instanceof PaimonExternalTable) || current == original) {
                continue;
            }
            if (!(current instanceof PaimonExternalTable)
                    || !((PaimonExternalTable) original).sameSplitBinding((PaimonExternalTable) current)) {
                throw paimonBindingChanged(entry.getKey());
            }
            // BindRelation and SplitRequest must use the same object as the pinned statement snapshot.
            actual.put(entry.getKey(), original);
        }
    }

    static AnalysisException paimonBindingChanged(List<String> name) {
        return new AnalysisException("Paimon table changed during split preparation. Retry the statement: "
                + String.join(".", name));
    }

    private static boolean sameSplitBindings(Map<List<String>, TableIf> actual, Map<List<String>, TableIf> saved) {
        return actual.size() == saved.size() && saved.entrySet().stream()
                .allMatch(entry -> actual.get(entry.getKey()) == entry.getValue());
    }

    private void prepareSplitsOutsideLock(Map<List<String>, TableIf> sources,
            Map<List<String>, TableIf> targets) {
        ConnectContext context = statementContext.getConnectContext();
        StatementContext original = context.getStatementContext();
        SessionVariable session = context.getSessionVariable();
        LogicalPlan plan = (LogicalPlan) cascadesContext.getRewritePlan();
        PhysicalProperties properties = cascadesContext.getCurrentJobContext().getRequiredProperties();
        StatementContext previewContext = statementContext.newExternalSplitPreview();
        previewContext.getPlannerHooks().addAll(statementContext.getPlannerHooks());
        NereidsPlanner preview = new NereidsPlanner(previewContext);
        try {
            context.setSessionVariable(VariableMgr.cloneSessionVariable(session));
            context.setStatementContext(previewContext);
            Map<SplitRequest, PaimonScanNode> paimonRequests = new LinkedHashMap<>();
            PlanningDiagnostics.runPhase(context, Phase.EXTERNAL_SPLIT_PREVIEW, () -> {
                previewContext.getStopwatch().start();
                try {
                    previewContext.collectExternalSplitRequests(() -> {
                        preview.initCascadesContext(plan, properties);
                        preview.collectTables(false);
                        verifySplitBindings(previewContext, sources, targets);
                        PlanningDiagnostics.runPhase(context, Phase.LOCK_TABLES,
                                () -> previewContext.lock(splitPlanningDeadline));
                        verifyLockedBindings(previewContext);
                        preview.cascadesContext.setCteContext(new CTEContext());
                        PhysicalPlan physical = (PhysicalPlan) preview.planWithoutLock(plan, properties,
                                ExplainLevel.NONE, false);
                        PlanTranslatorContext translation = new PlanTranslatorContext(preview.cascadesContext);
                        new PhysicalPlanTranslator(translation, null).translatePlan(physical, nodes -> {
                            for (ScanNode node : nodes) {
                                if (node instanceof PaimonScanNode) {
                                    PaimonScanNode scan = (PaimonScanNode) node;
                                    if (!scan.supportsSplitPreparation()) {
                                        throw new AnalysisException(
                                                "Paimon scan does not support lock-free split preparation");
                                    }
                                    SplitRequest request = scan.splitRequest();
                                    preparedExternalSplits.requestedScans++;
                                    if (preparedExternalSplits.requests.containsKey(request)
                                            || paimonRequests.putIfAbsent(request, scan) != null) {
                                        preparedExternalSplits.reusedRequests++;
                                        ExternalSplitPreparation.REUSE.increase(1L);
                                    }
                                } else if (node instanceof FileQueryScanNode) {
                                    throw new AnalysisException(
                                            "External file scan does not support lock-free split preparation");
                                }
                            }
                        }, false);
                        return null;
                    });
                } finally {
                    previewContext.getStopwatch().stop();
                }
            });
            PlanningDiagnostics.runPhase(context, Phase.PREPARE_EXTERNAL_SPLITS, () -> {
                try {
                    for (Map.Entry<SplitRequest, PaimonScanNode> entry : paimonRequests.entrySet()) {
                        splitPlanningDeadline.check();
                        preparedExternalSplits.preparedRequests++;
                        ExternalSplitPreparation.PREPARE.increase(1L);
                        preparedExternalSplits.requests.put(entry.getKey(),
                                entry.getValue().prepareSplits(entry.getKey()));
                    }
                } catch (UserException e) {
                    throw new AnalysisException(e.getMessage(), e);
                }
                splitPlanningDeadline.check();
            });
        } finally {
            context.setStatementContext(original);
            context.setSessionVariable(session);
        }
    }

    private void usePreparedExternalSplits(List<ScanNode> scanNodes) {
        splitPlanningDeadline.check();
        Map<PaimonScanNode, PreparedSplits> paimonMatches = new LinkedHashMap<>();
        for (ScanNode node : scanNodes) {
            if (node instanceof PaimonScanNode) {
                PaimonScanNode scan = (PaimonScanNode) node;
                if (!scan.supportsSplitPreparation()) {
                    throw new AnalysisException("Paimon scan does not support lock-free split preparation");
                }
                PreparedSplits splits = preparedExternalSplits.requests.get(scan.splitRequest());
                if (splits == null) {
                    throw new RetryPaimonPlanning("Paimon scan inputs changed during planning");
                }
                paimonMatches.put(scan, splits);
            } else if (node instanceof FileQueryScanNode) {
                throw new AnalysisException("External file scan does not support lock-free split preparation");
            }
        }
        splitPlanningDeadline.check();
        paimonMatches.forEach(PaimonScanNode::usePreparedSplits);
        preparedExternalSplits.appliedScans = paimonMatches.size();
    }

    protected void analyze(boolean showPlanProcess) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("Start analyze plan");
        }
        keepOrShowPlanProcess(showPlanProcess, () -> cascadesContext.newAnalyzer().analyze());
        this.statementContext.getPlannerHooks().forEach(hook -> hook.afterAnalyze(this));
        NereidsTracer.logImportantTime("EndAnalyzePlan");
        if (LOG.isDebugEnabled()) {
            LOG.debug("End analyze plan");
        }

        if (statementContext.getConnectContext().getExecutor() != null) {
            statementContext.getConnectContext().getExecutor().getSummaryProfile()
                    .setNereidsAnalysisTime(TimeUtils.getStartTimeMs());
        }
    }

    /**
     * Logical plan rewrite based on a series of heuristic rules.
     */
    protected void rewrite(boolean showPlanProcess) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("Start rewrite plan");
        }
        keepOrShowPlanProcess(showPlanProcess, () -> Rewriter.getWholeTreeRewriter(cascadesContext).execute());
        NereidsTracer.logImportantTime("EndRewritePlan");
        if (LOG.isDebugEnabled()) {
            LOG.debug("End rewrite plan");
        }
        if (statementContext.getConnectContext().getExecutor() != null) {
            statementContext.getConnectContext().getExecutor().getSummaryProfile()
                    .setNereidsRewriteTime(TimeUtils.getStartTimeMs());
        }
        cascadesContext.getStatementContext().getPlannerHooks().forEach(hook -> hook.afterRewrite(this));
    }

    // DependsRules: EnsureProjectOnTopJoin.class
    protected void optimize() {
        // if we cannot get table row count, skip join reorder
        // except:
        //   1. user set leading hint
        //   2. ut test. In ut test, FeConstants.enableInternalSchemaDb is false or FeConstants.runningUnitTest is true
        if (FeConstants.enableInternalSchemaDb && !FeConstants.runningUnitTest
                && !cascadesContext.isLeadingDisableJoinReorder()) {
            List<CatalogRelation> scans = cascadesContext.getRewritePlan()
                    .collectToList(CatalogRelation.class::isInstance);
            Optional<String> disableJoinReorderReason = StatsCalculator
                    .disableJoinReorderIfStatsInvalid(scans, cascadesContext);
            disableJoinReorderReason.ifPresent(statementContext::setDisableJoinReorderReason);
        }
        configRuntimeFilterWaitTime();
        if (LOG.isDebugEnabled()) {
            LOG.debug("Start optimize plan");
        }
        new Optimizer(cascadesContext).execute();
        NereidsTracer.logImportantTime("EndOptimizePlan");
        if (LOG.isDebugEnabled()) {
            LOG.debug("End optimize plan");
        }
        if (statementContext.getConnectContext().getExecutor() != null) {
            statementContext.getConnectContext().getExecutor().getSummaryProfile()
                    .setNereidsOptimizeTime(TimeUtils.getStartTimeMs());
        }
    }

    private void splitFragments(PhysicalPlan resultPlan) {
        if (resultPlan instanceof PhysicalSqlCache) {
            return;
        }

        PlanTranslatorContext planTranslatorContext = new PlanTranslatorContext(cascadesContext);
        PhysicalPlanTranslator physicalPlanTranslator = new PhysicalPlanTranslator(planTranslatorContext,
                statementContext.getConnectContext().getStatsErrorEstimator());
        SessionVariable sessionVariable = cascadesContext.getConnectContext().getSessionVariable();
        if (sessionVariable.isEnableNereidsTrace()) {
            CounterEvent.clearCounter();
        }
        if (sessionVariable.isPlayNereidsDump()) {
            return;
        }
        PlanFragment root = preparedExternalSplits == null ? physicalPlanTranslator.translatePlan(physicalPlan)
                : physicalPlanTranslator.translatePlan(physicalPlan, this::usePreparedExternalSplits, true);

        if (statementContext.getConnectContext().getExecutor() != null) {
            statementContext.getConnectContext().getExecutor().getSummaryProfile()
                    .setNereidsTranslateTime(TimeUtils.getStartTimeMs());
        }

        scanNodeList.addAll(planTranslatorContext.getScanNodes());
        physicalRelations.addAll(planTranslatorContext.getPhysicalRelations());
        descTable = planTranslatorContext.getDescTable();
        fragments = new ArrayList<>(planTranslatorContext.getPlanFragments());

        boolean enableQueryCache = sessionVariable.getEnableQueryCache();
        String queryId = DebugUtil.printId(cascadesContext.getConnectContext().queryId());
        for (int seq = 0; seq < fragments.size(); seq++) {
            PlanFragment fragment = fragments.get(seq);
            fragment.setFragmentSequenceNum(seq);
            if (enableQueryCache) {
                try {
                    QueryCacheNormalizer normalizer = new QueryCacheNormalizer(fragment, descTable);
                    Optional<TQueryCacheParam> queryCacheParam =
                            normalizer.normalize(cascadesContext.getConnectContext());
                    if (queryCacheParam.isPresent()) {
                        fragment.queryCacheParam = queryCacheParam.get();
                        // after commons-codec 1.14 (include), Hex.encodeHexString will change ByteBuffer.pos,
                        // so we should copy a new byte buffer to print it
                        ByteBuffer digestCopy = fragment.queryCacheParam.digest.duplicate();
                        LOG.info("Use query cache for fragment {}, node id: {}, digest: {}, queryId: {}",
                                seq,
                                fragment.queryCacheParam.node_id,
                                Hex.encodeHexString(digestCopy), queryId);
                    }
                } catch (Throwable t) {
                    // do nothing
                }
            }
        }
        // set output exprs
        logicalPlanAdapter.setResultExprs(root.getOutputExprs());
        ArrayList<String> columnLabels = Lists.newArrayListWithExpectedSize(physicalPlan.getOutput().size());
        List<FieldInfo> fieldInfos = Lists.newArrayListWithExpectedSize(physicalPlan.getOutput().size());
        for (NamedExpression output : physicalPlan.getOutput()) {
            Optional<Column> column = Optional.empty();
            Optional<TableIf> table = Optional.empty();
            if (output instanceof SlotReference) {
                SlotReference slotReference = (SlotReference) output;
                column = slotReference.getOneLevelColumn();
                table = slotReference.getOneLevelTable();
            }
            columnLabels.add(output.getName());
            FieldInfo fieldInfo = new FieldInfo(
                    table.isPresent() ? (table.get().getDatabase() != null
                            ? table.get().getDatabase().getFullName() : "") : "",
                    !output.getQualifier().isEmpty() ? output.getQualifier().get(output.getQualifier().size() - 1)
                            : (table.isPresent() ? Util.getTempTableDisplayName(table.get().getName()) : ""),
                    table.isPresent() ? Util.getTempTableDisplayName(table.get().getName()) : "",
                    output.getName(),
                    column.isPresent() ? column.get().getName() : ""
            );
            fieldInfos.add(fieldInfo);
        }
        logicalPlanAdapter.setColLabels(columnLabels);
        logicalPlanAdapter.setFieldInfos(fieldInfos);
        logicalPlanAdapter.setViewDdlSqls(statementContext.getViewDdlSqls());
        if (statementContext.getSqlCacheContext().isPresent()) {
            SqlCacheContext sqlCacheContext = statementContext.getSqlCacheContext().get();
            sqlCacheContext.setColLabels(columnLabels);
            sqlCacheContext.setFieldInfos(fieldInfos);
            sqlCacheContext.setResultExprs(root.getOutputExprs());
            sqlCacheContext.setPhysicalPlan(resultPlan.treeString());
        }

        cascadesContext.releaseMemo();

        // update scan nodes visible version at the end of plan phase.
        try {
            ScanNode.setVisibleVersionForOlapScanNodes(getScanNodes());
        } catch (UserException ue) {
            throw new NereidsException(ue.getMessage(), ue);
        }
    }

    private void distribute(PhysicalPlan physicalPlan, ExplainLevel explainLevel) {
        boolean canUseNereidsDistributePlanner = SessionVariable.canUseNereidsDistributePlanner();
        if ((!canUseNereidsDistributePlanner && explainLevel.isPlanLevel)) {
            return;
        } else if ((canUseNereidsDistributePlanner && explainLevel.isPlanLevel
                && (explainLevel != ExplainLevel.ALL_PLAN && explainLevel != ExplainLevel.DISTRIBUTED_PLAN))) {
            return;
        }

        PlanningDiagnostics.runPhase(statementContext.getConnectContext(), Phase.TRANSLATE,
                () -> splitFragments(physicalPlan));

        if (!canUseNereidsDistributePlanner) {
            return;
        }

        distributedPlans = PlanningDiagnostics.phase(statementContext.getConnectContext(), Phase.DISTRIBUTE,
                () -> new DistributePlanner(fragments).plan());
        if (statementContext.getConnectContext().getExecutor() != null) {
            statementContext.getConnectContext().getExecutor().getSummaryProfile()
                    .setDistributeTime(TimeUtils.getStartTimeMs());
        }
    }

    protected PhysicalPlan postProcess(PhysicalPlan physicalPlan) {
        return new PlanPostProcessors(cascadesContext).process(physicalPlan);
    }

    @Override
    public List<ScanNode> getScanNodes() {
        return scanNodeList;
    }

    public List<PhysicalRelation> getPhysicalRelations() {
        return physicalRelations;
    }

    public Group getRoot() {
        return cascadesContext.getMemo().getRoot();
    }

    protected PhysicalPlan chooseNthPlan(Group rootGroup, PhysicalProperties physicalProperties, int nthPlan) {
        if (nthPlan <= 1) {
            cost = rootGroup.getLowestCostPlan(physicalProperties).orElseThrow(
                    () -> new AnalysisException("lowestCostPlans with physicalProperties("
                            + physicalProperties + ") doesn't exist in root group")).first.getValue();
            return chooseBestPlan(rootGroup, physicalProperties);
        }
        Memo memo = cascadesContext.getMemo();

        Pair<Long, Double> idCost = memo.rank(nthPlan);
        cost = idCost.second;
        return memo.unrank(idCost.first);
    }

    private PhysicalPlan chooseBestPlan(Group rootGroup, PhysicalProperties physicalProperties)
            throws AnalysisException {
        try {
            GroupExpression groupExpression = rootGroup.getLowestCostPlan(physicalProperties).orElseThrow(
                    () -> new AnalysisException("lowestCostPlans with physicalProperties("
                            + physicalProperties + ") doesn't exist in root group")).second;
            if (rootGroup.getEnforcers().containsKey(groupExpression)) {
                rootGroup.addChosenEnforcerId(groupExpression.getId().asInt());
                rootGroup.addChosenEnforcerProperties(physicalProperties);
            } else {
                rootGroup.setChosenProperties(physicalProperties);
                rootGroup.setChosenGroupExpressionId(groupExpression.getId().asInt());
            }
            List<PhysicalProperties> inputPropertiesList = groupExpression.getInputPropertiesList(physicalProperties);
            List<Plan> planChildren = Lists.newArrayList();
            for (int i = 0; i < groupExpression.arity(); i++) {
                planChildren.add(chooseBestPlan(groupExpression.child(i), inputPropertiesList.get(i)));
            }

            Plan plan = groupExpression.getPlan().withChildren(planChildren);
            if (!(plan instanceof PhysicalPlan)) {
                // TODO need add some log
                throw new AnalysisException("Result plan must be PhysicalPlan");
            }
            // add groupExpression to plan so that we could print group id in plan.treeString()
            plan = plan.withGroupExpression(Optional.of(groupExpression));
            PhysicalPlan physicalPlan = ((PhysicalPlan) plan).withPhysicalPropertiesAndStats(
                    physicalProperties, groupExpression.getOwnerGroup().getStatistics());
            return physicalPlan;
        } catch (Exception e) {
            if (e instanceof AnalysisException && e.getMessage().contains("Failed to choose best plan")) {
                throw e;
            }
            LOG.warn("Failed to choose best plan, memo structure:{}", cascadesContext.getMemo(), e);
            throw new AnalysisException("Failed to choose best plan: " + e.getMessage(), e);
        }
    }

    private long getGarbageCollectionTime() {
        if (!ConnectContext.get().getSessionVariable().enableProfile()) {
            return 0;
        }
        List<GarbageCollectorMXBean> gcMxBeans = ManagementFactory.getGarbageCollectorMXBeans();
        long initialGCTime = 0;
        for (GarbageCollectorMXBean gcBean : gcMxBeans) {
            initialGCTime += gcBean.getCollectionTime();
        }
        return initialGCTime;
    }

    /**
     * getting hints explain string, which specified by enumerate and show in lists
     * @param hints hint map recorded in statement context
     * @return explain string shows using of hint
     */
    public String getHintExplainString(List<Hint> hints) {
        String used = "";
        String unUsed = "";
        String syntaxError = "";
        int distributeHintIndex = 0;
        for (Hint hint : hints) {
            String distributeIndex = "";
            if (hint instanceof DistributeHint) {
                distributeHintIndex++;
                if (!hint.getExplainString().equals("")) {
                    distributeIndex = "_" + distributeHintIndex;
                }
            }
            switch (hint.getStatus()) {
                case UNUSED:
                    unUsed = unUsed + " " + hint.getExplainString() + distributeIndex;
                    break;
                case SYNTAX_ERROR:
                    syntaxError = syntaxError + " " + hint.getExplainString() + distributeIndex
                        + " Msg:" + hint.getErrorMessage();
                    break;
                case SUCCESS:
                    used = used + " " + hint.getExplainString() + distributeIndex;
                    break;
                default:
                    break;
            }
        }
        return "\nHint log:" + "\nUsed:" + used + "\nUnUsed:" + unUsed + "\nSyntaxError:" + syntaxError;
    }

    @Override
    public String getExplainString(ExplainOptions explainOptions) {
        if (getConnectContext().getSessionVariable().enableExplainNone) {
            return "";
        }
        ExplainLevel explainLevel = getExplainLevel(explainOptions);
        String plan = "";
        String mvSummary = "";
        if ((this.getPhysicalPlan() != null || this.getOptimizedPlan() != null) && cascadesContext != null) {
            mvSummary = cascadesContext.getMaterializationContexts().isEmpty() ? "" :
                    "\n\n========== MATERIALIZATIONS ==========\n"
                            + MaterializationContext.toSummaryString(cascadesContext.getMaterializationContexts(),
                            this.getPhysicalPlan() == null ? this.getOptimizedPlan() : this.getPhysicalPlan());
        }
        switch (explainLevel) {
            case PARSED_PLAN:
                plan = parsedPlan.treeString();
                break;
            case ANALYZED_PLAN:
                plan = analyzedPlan.treeString();
                break;
            case REWRITTEN_PLAN:
                plan = rewrittenPlan.treeString();
                break;
            case OPTIMIZED_PLAN:
                plan = "cost = " + cost + "\n" + optimizedPlan.treeString() + mvSummary;
                break;
            case SHAPE_PLAN:
                plan = optimizedPlan.shape("");
                break;
            case MEMO_PLAN:
                Memo memo = cascadesContext.getMemo();
                if (memo == null) {
                    plan = "Memo is null";
                } else {
                    plan = memo.toString()
                        + "\n\n========== OPTIMIZED PLAN ==========\n"
                        + optimizedPlan.treeString()
                        + mvSummary;
                }
                break;
            case DISTRIBUTED_PLAN:
                StringBuilder distributedPlanStringBuilder = new StringBuilder();

                distributedPlanStringBuilder.append("========== DISTRIBUTED PLAN ==========\n");
                if (distributedPlans == null || distributedPlans.isEmpty()) {
                    plan = "Distributed plan not generated, please set enable_nereids_distribute_planner "
                            + "and enable_pipeline_x_engine to true";
                } else {
                    plan += DistributedPlan.toString(Lists.newArrayList(distributedPlans.values())) + "\n\n";
                }
                break;
            case ALL_PLAN:
                plan = "========== PARSED PLAN "
                        + getTimeMetricString(SummaryProfile::getPrettyParseSqlTime) + " ==========\n"
                        + parsedPlan.treeString() + "\n\n"
                        + "========== LOCK TABLE "
                        + getTimeMetricString(SummaryProfile::getPrettyNereidsLockTableTime) + " ==========\n"
                        + "\n\n"
                        + "========== ANALYZED PLAN "
                        + getTimeMetricString(SummaryProfile::getPrettyNereidsAnalysisTime) + " ==========\n"
                        + analyzedPlan.treeString() + "\n\n"
                        + "========== REWRITTEN PLAN "
                        + getTimeMetricString(SummaryProfile::getPrettyNereidsRewriteTime) + " ==========\n"
                        + rewrittenPlan.treeString() + "\n\n"
                        + "========== OPTIMIZED PLAN "
                        + getTimeMetricString(SummaryProfile::getPrettyNereidsOptimizeTime) + " ==========\n"
                        + optimizedPlan.treeString() + "\n\n";

                if (distributedPlans != null && !distributedPlans.isEmpty()) {
                    plan += "========== DISTRIBUTED PLAN "
                            + getTimeMetricString(SummaryProfile::getPrettyDistributeTime) + " ==========\n";
                    plan += DistributedPlan.toString(Lists.newArrayList(distributedPlans.values())) + "\n\n";
                }
                plan += mvSummary;
                break;
            default:
                plan = super.getExplainString(explainOptions);
                plan += mvSummary;
                plan += "\n\n\n========== STATISTICS ==========\n";
                if (statementContext != null) {
                    if (statementContext.isHasUnknownColStats()) {
                        plan += "planed with unknown column statistics\n";
                    }
                }
        }

        if (statementContext != null) {
            if (!statementContext.getHints().isEmpty()) {
                String hint = getHintExplainString(statementContext.getHints());
                return plan + hint;
            }
        }
        return plan;
    }

    @Override
    public DescriptorTable getDescTable() {
        return descTable;
    }

    @Override
    public void appendTupleInfo(StringBuilder str) {
        str.append(descTable.getExplainString());
    }

    @Override
    public List<RuntimeFilter> getRuntimeFilters() {
        return cascadesContext.getRuntimeFilterContext().getLegacyFilters();
    }

    @Override
    public Optional<ResultSet> handleQueryInFe(StatementBase parsedStmt) {
        if (!(parsedStmt instanceof LogicalPlanAdapter)) {
            return Optional.empty();
        }

        setFormatOptions();
        if (physicalPlan instanceof ComputeResultSet) {
            Optional<SqlCacheContext> sqlCacheContext = statementContext.getSqlCacheContext();
            Optional<ResultSet> resultSet = ((ComputeResultSet) physicalPlan)
                    .computeResultInFe(cascadesContext, sqlCacheContext, physicalPlan.getOutput());
            if (resultSet.isPresent()) {
                return resultSet;
            }
        }

        return Optional.empty();
    }

    private void setFormatOptions() {
        ConnectContext ctx = statementContext.getConnectContext();
        SessionVariable sessionVariable = ctx.getSessionVariable();
        switch (sessionVariable.serdeDialect) {
            case "presto":
            case "trino":
                statementContext.setFormatOptions(FormatOptions.getForPresto());
                break;
            case "hive":
                statementContext.setFormatOptions(FormatOptions.getForHive());
                break;
            case "doris":
                statementContext.setFormatOptions(FormatOptions.getDefault());
                break;
            default:
                throw new AnalysisException("Unsupported serde dialect: " + sessionVariable.serdeDialect);
        }
    }

    @VisibleForTesting
    public CascadesContext getCascadesContext() {
        return cascadesContext;
    }

    public ConnectContext getConnectContext() {
        return cascadesContext == null ? ConnectContext.get() : cascadesContext.getConnectContext();
    }

    public StatementContext getStatementContext() {
        return statementContext;
    }

    public static PhysicalProperties buildInitRequireProperties() {
        return PhysicalProperties.GATHER;
    }

    protected ExplainLevel getExplainLevel(ExplainOptions explainOptions) {
        if (explainOptions == null) {
            return ExplainLevel.NONE;
        }
        ExplainLevel explainLevel = explainOptions.getExplainLevel();
        return explainLevel == null ? ExplainLevel.NONE : explainLevel;
    }

    @VisibleForTesting
    public Plan getParsedPlan() {
        return parsedPlan;
    }

    @VisibleForTesting
    public void setParsedPlan(Plan parsedPlan) {
        this.parsedPlan = parsedPlan;
    }

    @VisibleForTesting
    public void setOptimizedPlan(Plan optimizedPlan) {
        this.optimizedPlan = optimizedPlan;
    }

    @VisibleForTesting
    public Plan getAnalyzedPlan() {
        return analyzedPlan;
    }

    @VisibleForTesting
    public Plan getRewrittenPlan() {
        return rewrittenPlan;
    }

    @VisibleForTesting
    public Plan getOptimizedPlan() {
        return optimizedPlan;
    }

    public PhysicalPlan getPhysicalPlan() {
        return physicalPlan;
    }

    public FragmentIdMapping<DistributedPlan> getDistributedPlans() {
        return distributedPlans;
    }

    public LogicalPlanAdapter getLogicalPlanAdapter() {
        return logicalPlanAdapter;
    }

    private String getTimeMetricString(Function<SummaryProfile, String> profileSupplier) {
        return getProfile(summaryProfile -> {
            String metricString = profileSupplier.apply(summaryProfile);
            return (metricString == null || "N/A".equals(metricString)) ? "" : "(time: " + metricString + ")";
        }, "");
    }

    private <T> T getProfile(Function<SummaryProfile, T> profileSupplier, T defaultMetric) {
        T metric = null;
        if (statementContext.getConnectContext().getExecutor() != null) {
            SummaryProfile summaryProfile = statementContext.getConnectContext().getExecutor().getSummaryProfile();
            if (summaryProfile != null) {
                metric = profileSupplier.apply(summaryProfile);
            }
        }
        return metric == null ? defaultMetric : metric;
    }

    private boolean showAnalyzeProcess(ExplainLevel explainLevel, boolean showPlanProcess) {
        return showPlanProcess
                && (explainLevel == ExplainLevel.ANALYZED_PLAN || explainLevel == ExplainLevel.ALL_PLAN);
    }

    private boolean showRewriteProcess(ExplainLevel explainLevel, boolean showPlanProcess) {
        return showPlanProcess
                && (explainLevel == ExplainLevel.REWRITTEN_PLAN || explainLevel == ExplainLevel.ALL_PLAN);
    }

    private boolean showPlanProcess(ExplainOptions explainOptions) {
        return explainOptions != null && explainOptions.showPlanProcess();
    }

    protected void keepOrShowPlanProcess(boolean showPlanProcess, Runnable task) {
        if (showPlanProcess) {
            cascadesContext.withPlanProcess(showPlanProcess, task);
        } else {
            task.run();
        }
    }

    @Override
    public List<TopnFilter> getTopnFilters() {
        return cascadesContext.getTopnFilterContext().getTopnFilters();
    }
}
