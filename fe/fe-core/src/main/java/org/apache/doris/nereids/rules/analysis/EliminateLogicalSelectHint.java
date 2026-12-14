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

import org.apache.doris.analysis.SetVar;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.common.profile.PlanningDiagnostics;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.hint.Hint;
import org.apache.doris.nereids.hint.LeadingHint;
import org.apache.doris.nereids.hint.OrderedHint;
import org.apache.doris.nereids.hint.UseCboRuleHint;
import org.apache.doris.nereids.processor.pre.PullUpSubqueryAliasToCTE;
import org.apache.doris.nereids.properties.SelectHint;
import org.apache.doris.nereids.properties.SelectHintLeading;
import org.apache.doris.nereids.properties.SelectHintSetVar;
import org.apache.doris.nereids.properties.SelectHintUseCboRule;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.rewrite.OneRewriteRuleFactory;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTE;
import org.apache.doris.nereids.trees.plans.logical.LogicalSelectHint;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.SessionVariable.ExternalScanSplitOutsideLockMode;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.VariableMgr;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;

/**
 * eliminate logical select hint and set them to cascade context
 */
public class EliminateLogicalSelectHint extends OneRewriteRuleFactory {
    private Logger logger = LoggerFactory.getLogger(getClass());

    @Override
    public Rule build() {
        return logicalSelectHint().thenApply(ctx -> {
            LogicalSelectHint<Plan> selectHintPlan = ctx.root;
            for (Entry<String, SelectHint> hint : selectHintPlan.getHints().entrySet()) {
                String hintName = hint.getKey();
                if (hintName.equalsIgnoreCase("SET_VAR")) {
                    setVar((SelectHintSetVar) hint.getValue(), ctx.statementContext, false);
                } else if (hintName.equalsIgnoreCase("ORDERED")) {
                    if (!ctx.cascadesContext.getConnectContext().getSessionVariable()
                                .setVarOnce(SessionVariable.DISABLE_JOIN_REORDER, "true")) {
                        throw new RuntimeException("set DISABLE_JOIN_REORDER=true once failed");
                    }
                    OrderedHint ordered = new OrderedHint("Ordered");
                    ordered.setStatus(Hint.HintStatus.SUCCESS);
                    ctx.cascadesContext.getHintMap().put("Ordered", ordered);
                    ctx.statementContext.addHint(ordered);
                } else if (hintName.equalsIgnoreCase("LEADING")) {
                    extractLeading((SelectHintLeading) hint.getValue(), ctx.cascadesContext,
                            ctx.statementContext, selectHintPlan.getHints());
                } else if (hintName.equalsIgnoreCase("USE_CBO_RULE")) {
                    extractRule((SelectHintUseCboRule) hint.getValue(), ctx.statementContext);
                } else {
                    logger.warn("Can not process select hint '{}' and skip it", hint.getKey());
                }
            }
            return selectHintPlan.child();
        }).toRule(RuleType.ELIMINATE_LOGICAL_SELECT_HINT);
    }

    private static String canonicalVariableName(String key) {
        VariableMgr.VarContext variable = VariableMgr.getVarContext(key);
        return variable == null ? key : variable.getField().getAnnotation(VariableMgr.VarAttr.class).name();
    }

    private static boolean isPlanningKey(String name) {
        return SessionVariable.EXTERNAL_SCAN_SPLIT_OUTSIDE_LOCK_MODE.equalsIgnoreCase(name)
                || SessionVariable.ENABLE_PRELOAD_EXTERNAL_METADATA.equalsIgnoreCase(name)
                || SessionVariable.QUERY_TIMEOUT.equalsIgnoreCase(name)
                || SessionVariable.MAX_EXECUTION_TIME.equalsIgnoreCase(name)
                || SessionVariable.INSERT_TIMEOUT.equalsIgnoreCase(name);
    }

    /** Apply only planning controls before acquiring locks, without replaying them on each pass. */
    public static void applySplitPlanningHints(Plan plan, StatementContext context) {
        List<SelectHintSetVar> hints = new ArrayList<>();
        collectPlanningHints(plan, hints, true);
        if (hints.isEmpty()) {
            return;
        }
        SessionVariable session = context.getConnectContext().getSessionVariable();
        if (session.getExternalScanSplitOutsideLockMode() == ExternalScanSplitOutsideLockMode.OFF
                && hints.stream().noneMatch(hint -> hint.getParameters().keySet().stream()
                        .map(EliminateLogicalSelectHint::canonicalVariableName)
                        .anyMatch(SessionVariable.EXTERNAL_SCAN_SPLIT_OUTSIDE_LOCK_MODE::equalsIgnoreCase))) {
            return;
        }
        StmtExecutor executor = context.getConnectContext().getExecutor();
        if (executor != null && hints.stream().anyMatch(hint -> hint.getParameters().keySet().stream()
                .map(EliminateLogicalSelectHint::canonicalVariableName)
                .anyMatch(SessionVariable.MAX_EXECUTION_TIME::equalsIgnoreCase))) {
            // Capture before any hint mutates either timeout alias.
            executor.preserveSplitQueryTimeout();
        }
        for (SelectHintSetVar hint : hints) {
            if (context.markEarlySplitHint(hint)) {
                setVar(hint, context, true);
            }
        }
    }

    private static void collectPlanningHints(Plan plan, List<SelectHintSetVar> hints, boolean canPullUp) {
        // Match Analyzer order when different query blocks set the same variable. AnalyzeCTE
        // runs first, then this block's hints top-down, then BindExpression visits subqueries bottom-up.
        List<SelectHintSetVar> direct = new ArrayList<>();
        List<Plan> subqueries = new ArrayList<>();
        collectPlanningHints(plan, hints, direct, subqueries, canPullUp);
        hints.addAll(direct);
        subqueries.forEach(query -> collectPlanningHints(query, hints, false));
    }

    private static void collectPlanningHints(Plan plan, List<SelectHintSetVar> hints,
            List<SelectHintSetVar> direct, List<Plan> subqueries, boolean canPullUp) {
        if (plan instanceof LogicalCTE) {
            ((LogicalCTE<?>) plan).getAliasQueries()
                    .forEach(alias -> collectPlanningHints(alias.child(), hints, false));
            collectPlanningHints(plan.child(0), hints, canPullUp);
            return;
        }
        // INSERT target locking and forwarding see the raw tree. Preprocessing lifts a LEADING
        // derived table into a CTE, but never descends through an alias or into an expression subquery.
        if (canPullUp && plan instanceof LogicalSubQueryAlias) {
            if (PullUpSubqueryAliasToCTE.shouldPullUp((LogicalSubQueryAlias<?>) plan)) {
                collectPlanningHints(plan.child(0), hints, false);
            } else {
                collectPlanningHints(plan.child(0), hints, direct, subqueries, false);
            }
            return;
        }
        if (plan instanceof LogicalSelectHint) {
            ((LogicalSelectHint<?>) plan).getHints().values().stream()
                    .filter(SelectHintSetVar.class::isInstance).map(SelectHintSetVar.class::cast)
                    .filter(h -> h.getParameters().keySet().stream()
                            .map(EliminateLogicalSelectHint::canonicalVariableName)
                            .anyMatch(EliminateLogicalSelectHint::isPlanningKey))
                    .forEach(direct::add);
        }
        plan.children().forEach(child -> collectPlanningHints(child, hints, direct, subqueries, canPullUp));
        // Filter subqueries are already reached through their expressions.
        plan.getExpressions().forEach(expr -> expr.foreach(node -> {
            if (node instanceof SubqueryExpr) {
                subqueries.add(((SubqueryExpr) node).getQueryPlan());
            }
        }));
    }

    private static void setVar(SelectHintSetVar selectHint, StatementContext context, boolean early) {
        SessionVariable sessionVariable = context.getConnectContext().getSessionVariable();
        // set temporary session value, and then revert value in the 'finally block' of StmtExecutor#execute
        sessionVariable.setIsSingleSetVar(true);
        boolean appliedEarly = context.hasEarlySplitHint(selectHint);
        try {
            for (Entry<String, Optional<String>> kv : selectHint.getParameters().entrySet()) {
                String key = kv.getKey();
                String name = appliedEarly ? canonicalVariableName(key) : key;
                if (appliedEarly && early != isPlanningKey(name)) {
                    continue;
                }
                Optional<String> value = kv.getValue();
                if (value.isPresent()) {
                    try {
                        VariableMgr.setVar(sessionVariable, new SetVar(key, new StringLiteral(value.get())));
                        context.invalidCache(name);
                    } catch (Throwable t) {
                        throw new AnalysisException("Can not set session variable '"
                            + key + "' = '" + value.get() + "'", t);
                    }
                }
            }
        } finally {
            // A later SET_VAR parameter may fail after the timeout has already changed.
            PlanningDiagnostics.refreshTimeout(context.getConnectContext());
        }
    }

    private void extractLeading(SelectHintLeading selectHint, CascadesContext context,
                                    StatementContext statementContext, Map<String, SelectHint> hints) {
        LeadingHint hint = new LeadingHint("Leading", selectHint.getParameters(), selectHint.toString());
        if (context.getHintMap().get("Leading") != null) {
            hint.setStatus(Hint.HintStatus.SYNTAX_ERROR);
            context.getHintMap().get("Leading").setStatus(Hint.HintStatus.UNUSED);
            hint.setErrorMessage("one query block can only have one leading clause");
            statementContext.addHint(hint);
            context.setLeadingJoin(false);
            return;
        }
        statementContext.addHint(hint);
        context.getHintMap().put("Leading", hint);
        if (hint.getTablelist().size() < 2) {
            hint.setStatus(Hint.HintStatus.SYNTAX_ERROR);
            context.getHintMap().get("Leading").setStatus(Hint.HintStatus.UNUSED);
            hint.setErrorMessage("less than two tables is not allowed in leading clause");
            statementContext.addHint(hint);
            context.setLeadingJoin(false);
            return;
        }
        if (!hint.isSyntaxError()) {
            hint.setStatus(Hint.HintStatus.SUCCESS);
        }
        if (hints.get("ordered") != null || ConnectContext.get().getSessionVariable().isDisableJoinReorder()
                || context.isLeadingDisableJoinReorder()) {
            context.setLeadingJoin(false);
            hint.setStatus(Hint.HintStatus.UNUSED);
        } else {
            context.setLeadingJoin(true);
        }
        assert (selectHint != null);
        assert (context != null);
    }

    private void extractRule(SelectHintUseCboRule selectHint, StatementContext statementContext) {
        // rule hint need added to statementContext only cause it's set in all scopes
        for (String parameter : selectHint.getParameters()) {
            UseCboRuleHint hint = new UseCboRuleHint(parameter, selectHint.isNotUseCboRule());
            statementContext.addHint(hint);
        }
    }

}
