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

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.constraint.TableIdentifier;
import org.apache.doris.common.FormatOptions;
import org.apache.doris.common.Id;
import org.apache.doris.common.IdGenerator;
import org.apache.doris.common.Pair;
import org.apache.doris.common.profile.PlanningDiagnostics;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTable;
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.datasource.paimon.PaimonMvccSnapshot;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVCache;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.hint.Hint;
import org.apache.doris.nereids.memo.Group;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.analysis.ColumnAliasGenerator;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Placeholder;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.plans.ObjectId;
import org.apache.doris.nereids.trees.plans.PlaceholderId;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.TableId;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.util.RelationUtil;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.ShortCircuitQueryContext;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.qe.cache.CacheAnalyzer;
import org.apache.doris.statistics.Statistics;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Stopwatch;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.base.Throwables;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.Stack;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import javax.annotation.concurrent.GuardedBy;

/**
 * Statement context for nereids
 */
public class StatementContext implements Closeable {
    private static final Logger LOG = LogManager.getLogger(StatementContext.class);

    /**
     * indicate where the table come from.
     * QUERY: in query sql directly
     * INSERT_TARGET: the insert target table
     * MTMV: mtmv itself and its related tables witch do not belong to this sql, but maybe used in rewrite by mtmv.
     */
    public enum TableFrom {
        QUERY,
        INSERT_TARGET,
        MTMV
    }

    private ConnectContext connectContext;

    private final Stopwatch stopwatch = Stopwatch.createUnstarted();
    private final Stopwatch materializedViewStopwatch = Stopwatch.createUnstarted();

    @GuardedBy("this")
    private final Map<String, Supplier<Object>> contextCacheMap = Maps.newLinkedHashMap();

    private OriginStatement originStatement;
    // NOTICE: we set the plan parsed by DorisParser to parsedStatement and if the plan is command, create a
    // LogicalPlanAdapter with the logical plan in the command.
    private StatementBase parsedStatement;
    private ColumnAliasGenerator columnAliasGenerator;

    private int joinCount = 0;
    private int maxNAryInnerJoin = 0;

    private boolean isDpHyp = false;

    private boolean hasNondeterministic = false;

    // hasUnknownColStats true if any column stats in the tables used by this sql is unknown
    // the algorithm to derive plan when column stats are unknown is implemented in cascading framework, not in dphyper.
    // And hence, when column stats are unknown, even if the tables used by a sql is more than
    // MAX_TABLE_COUNT_USE_CASCADES_JOIN_REORDER, join reorder should choose cascading framework.
    // Thus hasUnknownColStats has higher priority than isDpHyp
    private boolean hasUnknownColStats = false;

    private final IdGenerator<ExprId> exprIdGenerator;
    private final IdGenerator<ObjectId> objectIdGenerator = ObjectId.createGenerator();
    private final IdGenerator<RelationId> relationIdGenerator = RelationId.createGenerator();
    private final IdGenerator<CTEId> cteIdGenerator = CTEId.createGenerator();
    private final IdGenerator<TableId> talbeIdGenerator = TableId.createGenerator();

    private final Map<CTEId, Set<LogicalCTEConsumer>> cteIdToConsumers = new HashMap<>();
    private final Map<CTEId, Set<Slot>> cteIdToOutputIds = new HashMap<>();
    private final Map<RelationId, Set<Expression>> consumerIdToFilters = new HashMap<>();
    // Used to update consumer's stats
    private final Map<CTEId, List<Pair<Multimap<Slot, Slot>, Group>>> cteIdToConsumerGroup = new HashMap<>();
    private final Map<CTEId, LogicalPlan> rewrittenCteProducer = new HashMap<>();
    private final Map<CTEId, LogicalPlan> rewrittenCteConsumer = new HashMap<>();
    private final Set<String> viewDdlSqlSet = Sets.newHashSet();
    private final SqlCacheContext sqlCacheContext;

    // generate for next id for prepared statement's placeholders, which is connection level
    private final IdGenerator<PlaceholderId> placeHolderIdGenerator = PlaceholderId.createGenerator();
    // relation id to placeholders for prepared statement, ordered by placeholder id
    private final Map<PlaceholderId, Expression> idToPlaceholderRealExpr = new TreeMap<>();
    // map placeholder id to comparison slot, which will used to replace conjuncts directly
    private final Map<PlaceholderId, SlotReference> idToComparisonSlot = new TreeMap<>();

    // collect all hash join conditions to compute node connectivity in join graph
    private final List<Expression> joinFilters = new ArrayList<>();

    private final List<Hint> hints = new ArrayList<>();
    private boolean hintForcePreAggOn = false;
    private boolean hasDistributePlannerHint;
    private boolean externalMetadataPreloadDisabledByHint;
    private boolean paimonSnapshotPreloadDisabledByHint;
    private boolean limitEliminationDisabledByHint;
    private int fetchHiveRowCountSyncHintCount;

    // the columns in Plan.getExpressions(), such as columns in join condition or filter condition, group by expression
    private final Set<SlotReference> keySlots = Sets.newHashSet();
    private BitSet disableRules;

    // table locks
    private final Stack<CloseableResource> plannerResources = new Stack<>();

    // placeholder params for prepared statement
    private List<Placeholder> placeholders = new ArrayList<>();

    // all tables in query
    private boolean needLockTables = true;

    // tables in this query directly
    private final Map<List<String>, TableIf> tables = Maps.newHashMap();
    // tables maybe used by mtmv rewritten in this query,
    // this contains mvs which use table in tables and the tables in mvs
    // such as
    // mv1 use t1, t2.
    // mv2 use mv1, t3, t4.
    // mv3 use t3, t4, t5
    // if query is: select * from t2 join t5
    // mtmvRelatedTables is mv1, mv2, mv3, t1, t2, t3, t4, t5
    private final Map<List<String>, TableIf> mtmvRelatedTables = Maps.newHashMap();
    private final Set<MTMV> candidateMTMVs = Sets.newHashSet();
    // insert into target tables
    private final Map<List<String>, TableIf> insertTargetTables = Maps.newHashMap();
    // save view's def and sql mode to avoid them change before lock
    private final Map<List<String>, Pair<String, Long>> viewInfos = Maps.newHashMap();
    // save insert into schema to avoid schema changed between two read locks
    private final List<Column> insertTargetSchema = new ArrayList<>();

    // for create view support in nereids
    // key is the start and end position of the sql substring that needs to be replaced,
    // and value is the new string used for replacement.
    private final TreeMap<Pair<Integer, Integer>, String> indexInSqlToString
            = new TreeMap<>(new Pair.PairComparator<>());
    // Record table id mapping, the key is the hash code of union catalogId, databaseId, tableId
    // the value is the auto-increment id in the cascades context
    private final Map<TableIdentifier, TableId> tableIdMapping = new LinkedHashMap<>();
    // Record the materialization statistics by id which is used for cost estimation.
    // Maybe return null, which means the id according statistics should calc normally rather than getting
    // form this map
    private final Map<RelationId, Statistics> relationIdToStatisticsMap = new LinkedHashMap<>();

    // Indicates the query is short-circuited in both plan and execution phase, typically
    // for high speed/concurrency point queries
    private boolean isShortCircuitQuery;

    private ShortCircuitQueryContext shortCircuitQueryContext;

    private FormatOptions formatOptions = FormatOptions.getDefault();

    private final Set<PlannerHook> plannerHooks = new HashSet<>();

    private String disableJoinReorderReason;

    private boolean privChecked;

    private final Map<MvccTableInfo, MvccSnapshot> snapshots = Maps.newHashMap();
    // Record external tables that can be preloaded before internal table locks are acquired.
    private final Map<Long, ExternalTablePreloadInfo> externalTablePreloadInfos = new LinkedHashMap<>();
    // A missing key permits normal lookup. An empty value pins a failed load without retrying under locks.
    private final Map<PreloadedRowCountKey, PreloadedRowCount> preloadedRowCounts = new HashMap<>();
    private MvRowCountDependencies mvRowCounts;
    private Map<MTMV, MTMVCache> statementOnlyMvCaches;
    private final Set<PreloadedRowCountKey> asyncPreloadedRowCounts = new HashSet<>();
    private Map<UnboundRelation, LogicalPlan> preloadViewPlans;
    private ExternalMetadataPreloadResult externalMetadataPreloadResult;

    // if greater than 0 means the duration has used
    private long materializedViewRewriteDuration = 0L;

    // Record used table and it's used partitions
    private final Multimap<List<String>, Pair<RelationId, Set<String>>> tableUsedPartitionNameMap =
            HashMultimap.create();

    // Record mtmv and valid partitions map because this is time-consuming behavior
    private final Map<BaseTableInfo, Collection<Partition>> mvCanRewritePartitionsMap = new HashMap<>();

    private boolean prepareStage = false;
    private boolean skipPaimonSnapshotValidation = false;
    private boolean skipRowCountPreload = false;

    public StatementContext() {
        this(ConnectContext.get(), null, 0);
    }

    public StatementContext(int initialId) {
        this(ConnectContext.get(), null, initialId);
    }

    public StatementContext(ConnectContext connectContext, OriginStatement originStatement) {
        this(connectContext, originStatement, 0);
    }

    /**
     * StatementContext
     */
    public StatementContext(ConnectContext connectContext, OriginStatement originStatement, int initialId) {
        this.connectContext = connectContext;
        this.originStatement = originStatement;
        exprIdGenerator = ExprId.createGenerator(initialId);
        if (connectContext != null && connectContext.getSessionVariable() != null
                && CacheAnalyzer.canUseSqlCache(connectContext.getSessionVariable())) {
            // cannot set the queryId here because the queryId for the current query is set in the subsequent steps.
            this.sqlCacheContext = new SqlCacheContext(
                    connectContext.getCurrentUserIdentity());
            if (originStatement != null) {
                this.sqlCacheContext.setOriginSql(originStatement.originStmt);
            }
        } else {
            this.sqlCacheContext = null;
        }
    }

    public void setNeedLockTables(boolean needLockTables) {
        this.needLockTables = needLockTables;
    }

    /** Observe SET_VAR before preload. Analysis still applies the hints and reports invalid values. */
    public void collectPreloadHint(String key, Optional<String> value) {
        VariableMgr.VarContext variable = VariableMgr.getVarContext(key);
        if (variable == null || !value.isPresent()) {
            return;
        }
        String name = variable.getName();
        if (SessionVariable.ENABLE_NEREIDS_DISTRIBUTE_PLANNER.equals(name)) {
            hasDistributePlannerHint = true;
        } else if (SessionVariable.ENABLE_PRELOAD_EXTERNAL_METADATA.equals(name)) {
            boolean disabled = VariableMgr.isFalseValue(value.get());
            externalMetadataPreloadDisabledByHint |= disabled;
            paimonSnapshotPreloadDisabledByHint |= disabled;
        } else if (SessionVariable.ENABLE_PAIMON_SNAPSHOT_PRELOAD.equals(name)) {
            // A disabling hint in any query block is enough to leave validation to the native scan.
            paimonSnapshotPreloadDisabledByHint |= VariableMgr.isFalseValue(value.get());
        } else if (SessionVariable.FETCH_HIVE_ROW_COUNT_SYNC.equals(name)) {
            fetchHiveRowCountSyncHintCount++;
        } else if (SessionVariable.DISABLE_NEREIDS_RULES.equals(name)) {
            // SET_VAR takes effect after preloading. A surviving scan still needs its count before table locks.
            for (String rule : value.get().split(",")) {
                limitEliminationDisabledByHint |= RuleType.ELIMINATE_LIMIT.name().equalsIgnoreCase(rule.trim());
            }
        }
    }

    public boolean isLimitEliminationDisabled() {
        return limitEliminationDisabledByHint
                || getOrCacheDisableRules(connectContext.getSessionVariable()).get(RuleType.ELIMINATE_LIMIT.type());
    }

    public int getFetchHiveRowCountSyncHintCount() {
        return fetchHiveRowCountSyncHintCount;
    }

    public boolean isExternalMetadataPreloadDisabledByHint() {
        return externalMetadataPreloadDisabledByHint;
    }

    public boolean isPaimonSnapshotPreloadDisabledByHint() {
        return paimonSnapshotPreloadDisabledByHint;
    }

    public boolean hasDistributePlannerHint() {
        return hasDistributePlannerHint;
    }

    public void setHintForcePreAggOn(boolean preAggOn) {
        this.hintForcePreAggOn = preAggOn;
    }

    public boolean isHintForcePreAggOn() {
        return hintForcePreAggOn;
    }

    /**
     * cache view info to avoid view's def and sql mode changed before lock it.
     *
     * @param qualifiedViewName full qualified name of the view
     * @param view view need to cache info
     *
     * @return view info, first is view's def sql, second is view's sql mode
     */
    public Pair<String, Long> getAndCacheViewInfo(List<String> qualifiedViewName, View view) {
        return viewInfos.computeIfAbsent(qualifiedViewName, k -> {
            String viewDef;
            long sqlMode;
            view.readLock();
            try {
                viewDef = view.getInlineViewDef();
                sqlMode = view.getSqlMode();
            } finally {
                view.readUnlock();
            }
            return Pair.of(viewDef, sqlMode);
        });
    }

    public Map<List<String>, TableIf> getInsertTargetTables() {
        return insertTargetTables;
    }

    public Map<List<String>, TableIf> getMtmvRelatedTables() {
        return mtmvRelatedTables;
    }

    public Set<MTMV> getCandidateMTMVs() {
        return candidateMTMVs;
    }

    public Map<List<String>, TableIf> getTables() {
        return tables;
    }

    public List<Column> getInsertTargetSchema() {
        return insertTargetSchema;
    }

    public void setTables(Map<List<String>, TableIf> tables) {
        this.tables.clear();
        this.tables.putAll(tables);
    }

    /** get table by table name, try to get from information from dumpfile first */
    public TableIf getAndCacheTable(List<String> tableQualifier, TableFrom tableFrom) {
        Map<List<String>, TableIf> tables;
        switch (tableFrom) {
            case QUERY:
                tables = this.tables;
                break;
            case INSERT_TARGET:
                tables = this.insertTargetTables;
                break;
            case MTMV:
                tables = this.mtmvRelatedTables;
                break;
            default:
                throw new AnalysisException("Unknown table from " + tableFrom);
        }
        return tables.computeIfAbsent(tableQualifier, k -> PlanningDiagnostics.operation(connectContext,
                "resolve_table", () -> String.join(".", k), -1,
                () -> RelationUtil.getTable(k, connectContext.getEnv())));
    }

    /**
     * Register an external relation that may preload metadata before internal table locks are acquired.
     *
     * @param table external table referenced by the relation
     * @param tableSnapshot optional explicit snapshot specification on the relation
     * @param scanParams optional relation scan parameters such as branch or tag
     */
    public void registerExternalTableForPreload(TableIf table, Optional<TableSnapshot> tableSnapshot,
            Optional<TableScanParams> scanParams) {
        if (connectContext == null || connectContext.getSessionVariable() == null
                || !connectContext.getSessionVariable().isEnablePreloadExternalMetadata()) {
            return;
        }
        if (!(table instanceof ExternalTable)) {
            return;
        }
        ExternalTablePreloadInfo preloadInfo = externalTablePreloadInfos.get(table.getId());
        if (preloadInfo == null) {
            preloadInfo = new ExternalTablePreloadInfo((ExternalTable) table);
            externalTablePreloadInfos.put(table.getId(), preloadInfo);
        }
        if (tableSnapshot.isPresent() || scanParams.isPresent()) {
            preloadInfo.markNonLatestRelation();
        } else {
            preloadInfo.markLatestRelation();
        }
    }

    public void setConnectContext(ConnectContext connectContext) {
        this.connectContext = connectContext;
    }

    public void setHasNondeterministic(boolean hasNondeterministic) {
        this.hasNondeterministic = hasNondeterministic;
    }

    public boolean hasNondeterministic() {
        return hasNondeterministic;
    }

    public ConnectContext getConnectContext() {
        return connectContext;
    }

    public void setOriginStatement(OriginStatement originStatement) {
        this.originStatement = originStatement;
        if (originStatement != null && sqlCacheContext != null) {
            sqlCacheContext.setOriginSql(originStatement.originStmt.trim());
        }
    }

    public OriginStatement getOriginStatement() {
        return originStatement;
    }

    public Stopwatch getStopwatch() {
        return stopwatch;
    }

    public Stopwatch getMaterializedViewStopwatch() {
        return materializedViewStopwatch;
    }

    public long getMaterializedViewRewriteDuration() {
        return materializedViewRewriteDuration;
    }

    public void addMaterializedViewRewriteDuration(long millisecond) {
        materializedViewRewriteDuration += millisecond;
    }

    public void setMaxNAryInnerJoin(int maxNAryInnerJoin) {
        if (maxNAryInnerJoin > this.maxNAryInnerJoin) {
            this.maxNAryInnerJoin = maxNAryInnerJoin;
        }
    }

    public int getMaxNAryInnerJoin() {
        return maxNAryInnerJoin;
    }

    public void setMaxContinuousJoin(int joinCount) {
        if (joinCount > this.joinCount) {
            this.joinCount = joinCount;
        }
    }

    public boolean isShortCircuitQuery() {
        return isShortCircuitQuery;
    }

    public void setShortCircuitQuery(boolean shortCircuitQuery) {
        isShortCircuitQuery = shortCircuitQuery;
    }

    public ShortCircuitQueryContext getShortCircuitQueryContext() {
        return shortCircuitQueryContext;
    }

    public void setShortCircuitQueryContext(ShortCircuitQueryContext shortCircuitQueryContext) {
        this.shortCircuitQueryContext = shortCircuitQueryContext;
    }

    public Optional<SqlCacheContext> getSqlCacheContext() {
        return Optional.ofNullable(sqlCacheContext);
    }

    public boolean isDpHyp() {
        return isDpHyp;
    }

    public void setDpHyp(boolean dpHyp) {
        isDpHyp = dpHyp;
    }

    public ExprId getNextExprId() {
        return exprIdGenerator.getNextId();
    }

    public CTEId getNextCTEId() {
        return cteIdGenerator.getNextId();
    }

    public ObjectId getNextObjectId() {
        return objectIdGenerator.getNextId();
    }

    public RelationId getNextRelationId() {
        return relationIdGenerator.getNextId();
    }

    public TableId getNextTableId() {
        return talbeIdGenerator.getNextId();
    }

    public void setParsedStatement(StatementBase parsedStatement) {
        this.parsedStatement = parsedStatement;
    }

    /** getOrRegisterCache */
    public synchronized <T> T getOrRegisterCache(String key, Supplier<T> cacheSupplier) {
        Supplier<T> supplier = (Supplier<T>) contextCacheMap.get(key);
        if (supplier == null) {
            contextCacheMap.put(key, (Supplier<Object>) Suppliers.memoize(cacheSupplier));
            supplier = cacheSupplier;
        }
        return supplier.get();
    }

    public synchronized BitSet getOrCacheDisableRules(SessionVariable sessionVariable) {
        if (this.disableRules != null) {
            return this.disableRules;
        }
        this.disableRules = sessionVariable.getDisableNereidsRules();
        return this.disableRules;
    }

    /**
     * Some value of the cacheKey may change, invalid cache when value change
     */
    public synchronized void invalidCache(String cacheKey) {
        contextCacheMap.remove(cacheKey);
        if (cacheKey.equalsIgnoreCase(SessionVariable.DISABLE_NEREIDS_RULES)) {
            this.disableRules = null;
        }
    }

    public ColumnAliasGenerator getColumnAliasGenerator() {
        return columnAliasGenerator == null
            ? columnAliasGenerator = new ColumnAliasGenerator()
            : columnAliasGenerator;
    }

    public String generateColumnName() {
        return getColumnAliasGenerator().getNextAlias();
    }

    public StatementBase getParsedStatement() {
        return parsedStatement;
    }

    public Map<CTEId, Set<LogicalCTEConsumer>> getCteIdToConsumers() {
        return cteIdToConsumers;
    }

    public Map<CTEId, Set<Slot>> getCteIdToOutputIds() {
        return cteIdToOutputIds;
    }

    public Map<RelationId, Set<Expression>> getConsumerIdToFilters() {
        return consumerIdToFilters;
    }

    public PlaceholderId getNextPlaceholderId() {
        return placeHolderIdGenerator.getNextId();
    }

    public Map<PlaceholderId, Expression> getIdToPlaceholderRealExpr() {
        return idToPlaceholderRealExpr;
    }

    public Map<PlaceholderId, SlotReference> getIdToComparisonSlot() {
        return idToComparisonSlot;
    }

    public Map<CTEId, List<Pair<Multimap<Slot, Slot>, Group>>> getCteIdToConsumerGroup() {
        return cteIdToConsumerGroup;
    }

    public Map<CTEId, LogicalPlan> getRewrittenCteProducer() {
        return rewrittenCteProducer;
    }

    public Map<CTEId, LogicalPlan> getRewrittenCteConsumer() {
        return rewrittenCteConsumer;
    }

    public void addViewDdlSql(String ddlSql) {
        this.viewDdlSqlSet.add(ddlSql);
    }

    public List<String> getViewDdlSqls() {
        return ImmutableList.copyOf(viewDdlSqlSet);
    }

    public void addHint(Hint hint) {
        this.hints.add(hint);
    }

    public List<Hint> getHints() {
        return ImmutableList.copyOf(hints);
    }

    public List<Expression> getJoinFilters() {
        return joinFilters;
    }

    public void addJoinFilters(Collection<Expression> newJoinFilters) {
        this.joinFilters.addAll(newJoinFilters);
    }

    public boolean isHasUnknownColStats() {
        return hasUnknownColStats;
    }

    public void setHasUnknownColStats(boolean hasUnknownColStats) {
        this.hasUnknownColStats = hasUnknownColStats;
    }

    public TreeMap<Pair<Integer, Integer>, String> getIndexInSqlToString() {
        return indexInSqlToString;
    }

    public void addIndexInSqlToString(Pair<Integer, Integer> pair, String replacement) {
        indexInSqlToString.put(pair, replacement);
    }

    public void addStatistics(Id id, Statistics statistics) {
        if (id instanceof RelationId) {
            this.relationIdToStatisticsMap.put((RelationId) id, statistics);
        }
    }

    public Optional<Statistics> getStatistics(Id id) {
        if (id instanceof RelationId) {
            return Optional.ofNullable(this.relationIdToStatisticsMap.get((RelationId) id));
        }
        return Optional.empty();
    }

    @VisibleForTesting
    public Map<RelationId, Statistics> getRelationIdToStatisticsMap() {
        return relationIdToStatisticsMap;
    }

    /**
     * lock all table collect by TableCollector
     */
    public synchronized void lock() {
        if (!needLockTables
                || (tables.isEmpty() && mtmvRelatedTables.isEmpty() && insertTargetTables.isEmpty())
                || !plannerResources.isEmpty()) {
            return;
        }
        PriorityQueue<TableIf> tableIfs = new PriorityQueue<>(
                tables.size() + mtmvRelatedTables.size() + insertTargetTables.size(),
                Comparator.comparing(TableIf::getId));
        tableIfs.addAll(tables.values());
        tableIfs.addAll(mtmvRelatedTables.values());
        tableIfs.addAll(insertTargetTables.values());
        while (!tableIfs.isEmpty()) {
            TableIf tableIf = tableIfs.poll();
            if (!tableIf.needReadLockWhenPlan()) {
                continue;
            }
            String fullTableName = tableIf.getNameWithFullQualifiers();
            PlanningDiagnostics.operation(connectContext, "read_lock_wait", fullTableName,
                    TimeUnit.MINUTES.toMillis(1), () -> {
                        if (!tableIf.tryReadLock(1, TimeUnit.MINUTES)) {
                            close();
                            throw new RuntimeException("Failed to get read lock on table:" + tableIf.getName());
                        }
                        return null;
                    });
            PlanningDiagnostics diagnostics = PlanningDiagnostics.current(connectContext);
            PlanningDiagnostics.LockHold hold = diagnostics == null ? null : diagnostics.acquiredLock(fullTableName);
            String resourceName = "tableReadLock(" + fullTableName + ")";
            plannerResources.push(new CloseableResource(
                    resourceName, Thread.currentThread().getName(),
                    originStatement == null ? null : originStatement.originStmt, () -> {
                        tableIf.readUnlock();
                        if (hold != null) {
                            hold.close();
                        }
                    }));
        }
    }

    /** releasePlannerResources */
    public synchronized void releasePlannerResources() {
        preloadedRowCounts.clear();
        statementOnlyMvCaches = null;
        mvRowCounts = null;
        asyncPreloadedRowCounts.clear();
        preloadViewPlans = null;
        fetchHiveRowCountSyncHintCount = 0;
        externalMetadataPreloadDisabledByHint = false;
        paimonSnapshotPreloadDisabledByHint = false;
        limitEliminationDisabledByHint = false;
        hasDistributePlannerHint = false;
        Throwable throwable = null;
        while (!plannerResources.isEmpty()) {
            try {
                plannerResources.pop().close();
            } catch (Throwable t) {
                if (throwable == null) {
                    throwable = t;
                }
            }
        }
        if (throwable != null) {
            Throwables.throwIfInstanceOf(throwable, RuntimeException.class);
            throw new IllegalStateException("Release resource failed", throwable);
        }
    }

    // CHECKSTYLE OFF
    @Override
    protected void finalize() throws Throwable {
        if (!plannerResources.isEmpty()) {
            String msg = "Resources leak: " + plannerResources;
            LOG.error(msg);
            throw new IllegalStateException(msg);
        }
    }
    // CHECKSTYLE ON

    @Override
    public void close() {
        releasePlannerResources();
    }

    public List<Placeholder> getPlaceholders() {
        return placeholders;
    }

    public void setPlaceholders(List<Placeholder> placeholders) {
        this.placeholders = placeholders;
    }

    public void setFormatOptions(FormatOptions options) {
        this.formatOptions = options;
    }

    public FormatOptions getFormatOptions() {
        return formatOptions;
    }

    public Set<PlannerHook> getPlannerHooks() {
        return plannerHooks;
    }

    public void addPlannerHook(PlannerHook plannerHook) {
        this.plannerHooks.add(plannerHook);
    }

    /**
     * Load snapshot information of mvcc
     */
    public void loadSnapshots(Optional<TableSnapshot> tableSnapshot, Optional<TableScanParams> scanParams) {
        for (TableIf tableIf : tables.values()) {
            loadSnapshot(tableIf, tableSnapshot, scanParams);
        }
    }

    /**
     * Load snapshot information of one mvcc table.
     */
    public void loadSnapshot(TableIf tableIf, Optional<TableSnapshot> tableSnapshot,
            Optional<TableScanParams> scanParams) {
        if (!(tableIf instanceof MvccTable)) {
            return;
        }
        PlanningDiagnostics.operation(connectContext, "load_snapshot", tableIf::getNameWithFullQualifiers,
                -1, () -> {
                    loadSnapshotInternal(tableIf, tableSnapshot, scanParams);
                    return null;
                });
    }

    private void loadSnapshotInternal(TableIf tableIf, Optional<TableSnapshot> tableSnapshot,
            Optional<TableScanParams> scanParams) {
        MvccTableInfo mvccTableInfo = new MvccTableInfo(tableIf);
        // may be set by MTMV, we can not load again
        if (!snapshots.containsKey(mvccTableInfo)) {
            snapshots.put(mvccTableInfo, ((MvccTable) tableIf).loadSnapshot(tableSnapshot, scanParams));
        }
    }

    /**
     * Obtain snapshot information of mvcc
     *
     * @param tableIf tableIf
     * @return MvccSnapshot
     */
    public Optional<MvccSnapshot> getSnapshot(TableIf tableIf) {
        if (!(tableIf instanceof MvccTable)) {
            return Optional.empty();
        }
        MvccTableInfo mvccTableInfo = new MvccTableInfo(tableIf);
        return Optional.ofNullable(snapshots.get(mvccTableInfo));
    }

    /**
     * Obtain snapshot information of mvcc
     *
     * @param mvccTableInfo mvccTableInfo
     * @param snapshot snapshot
     */
    public void setSnapshot(MvccTableInfo mvccTableInfo, MvccSnapshot snapshot) {
        snapshots.put(mvccTableInfo, snapshot);
    }

    public Collection<ExternalTablePreloadInfo> getExternalTablePreloadInfos() {
        return Collections.unmodifiableCollection(externalTablePreloadInfos.values());
    }

    public int getExternalTablePreloadCandidateCount() {
        return externalTablePreloadInfos.size();
    }

    public boolean hasAcquiredPlanLocks() {
        return !plannerResources.isEmpty();
    }

    public boolean hasAnyPlanReadLockTable() {
        return containsPlanReadLockTable(tables.values())
                || containsPlanReadLockTable(mtmvRelatedTables.values())
                || containsPlanReadLockTable(insertTargetTables.values());
    }

    public Optional<ExternalMetadataPreloadResult> getExternalMetadataPreloadResult() {
        return Optional.ofNullable(externalMetadataPreloadResult);
    }

    public void setExternalMetadataPreloadResult(ExternalMetadataPreloadResult result) {
        this.externalMetadataPreloadResult = result;
    }

    private boolean containsPlanReadLockTable(Collection<TableIf> tableIfs) {
        for (TableIf tableIf : tableIfs) {
            if (tableIf.needReadLockWhenPlan()) {
                return true;
            }
        }
        return false;
    }

    private static class CloseableResource implements Closeable {
        public final String resourceName;
        public final String threadName;
        public final String sql;

        private final Closeable resource;

        private boolean closed;

        public CloseableResource(String resourceName, String threadName, String sql, Closeable resource) {
            this.resourceName = resourceName;
            this.threadName = threadName;
            this.sql = sql;
            this.resource = resource;
        }

        @Override
        public void close() {
            if (!closed) {
                try {
                    resource.close();
                } catch (Throwable t) {
                    Throwables.throwIfInstanceOf(t, RuntimeException.class);
                    throw new IllegalStateException("Close resource failed: " + t.getMessage(), t);
                }
                closed = true;
            }
        }

        @Override
        public String toString() {
            return "\nResource {\n  name: " + resourceName + ",\n  thread: " + threadName
                    + ",\n  sql:\n" + sql + "\n}";
        }
    }

    public void addKeySlot(SlotReference slot) {
        keySlots.add(slot);
    }

    public boolean isKeySlot(SlotReference slot) {
        return keySlots.contains(slot);
    }

    /** Get table id with lazy */
    public TableId getTableId(TableIf tableIf) {
        TableIdentifier tableIdentifier = new TableIdentifier(tableIf);
        TableId tableId = this.tableIdMapping.get(tableIdentifier);
        if (tableId != null) {
            return tableId;
        }
        tableId = StatementScopeIdGenerator.newTableId();
        this.tableIdMapping.put(tableIdentifier, tableId);
        return tableId;
    }

    public Optional<String> getDisableJoinReorderReason() {
        return Optional.ofNullable(disableJoinReorderReason);
    }

    public void setDisableJoinReorderReason(String disableJoinReorderReason) {
        this.disableJoinReorderReason = disableJoinReorderReason;
    }

    public boolean isPrivChecked() {
        return privChecked;
    }

    public void setPrivChecked(boolean privChecked) {
        this.privChecked = privChecked;
    }

    public Multimap<List<String>, Pair<RelationId, Set<String>>> getTableUsedPartitionNameMap() {
        return tableUsedPartitionNameMap;
    }

    public Map<BaseTableInfo, Collection<Partition>> getMvCanRewritePartitionsMap() {
        return mvCanRewritePartitionsMap;
    }

    public void setPrepareStage(boolean isPrepare) {
        this.prepareStage = isPrepare;
    }

    public boolean isPrepareStage() {
        return prepareStage;
    }

    /** A snapshot count may be shared only with a plan using the same snapshot. */
    public void putSnapshotRowCount(ExternalTable table, long count, boolean preset, long snapshotId) {
        putPreloadedRowCount(table, new PreloadedRowCount(OptionalLong.of(count), preset, snapshotId));
    }

    /** Pin the result of a load, including failures. A preset snapshot belongs to the outer query only. */
    public void putPreloadedRowCount(ExternalTable table, OptionalLong count, boolean preset) {
        putPreloadedRowCount(table, new PreloadedRowCount(count, preset, null));
    }

    private void putPreloadedRowCount(ExternalTable table, PreloadedRowCount rowCount) {
        if (table == null || table.getCatalog() == null) {
            return;
        }
        PreloadedRowCountKey key = preloadedRowCountKey(table);
        preloadedRowCounts.put(key, rowCount);
        asyncPreloadedRowCounts.remove(key);
    }

    /** Return the statement-pinned row count if preloaded before table locks. */
    public OptionalLong getPreloadedRowCount(ExternalTable table) {
        if (table == null || table.getCatalog() == null || preloadedRowCounts.isEmpty()) {
            return OptionalLong.empty();
        }
        PreloadedRowCount rowCount = preloadedRowCounts.get(preloadedRowCountKey(table));
        return rowCount == null ? OptionalLong.empty()
                : OptionalLong.of(rowCount.count.orElse(TableIf.UNKNOWN_ROW_COUNT));
    }

    /** Record the value actually used by the plan, even if an async load completes later during planning. */
    public OptionalLong resolvePreloadedRowCount(ExternalTable table) {
        if ((preloadedRowCounts.isEmpty() && asyncPreloadedRowCounts.isEmpty())
                || table == null || table.getCatalog() == null) {
            return OptionalLong.empty();
        }
        PreloadedRowCountKey key = preloadedRowCountKey(table);
        if (mvRowCounts != null) {
            // A miss falls through to the global cache, which may be cold on the next rebuild.
            mvRowCounts.rebuildTables.add(key);
        }
        PreloadedRowCount pinned = preloadedRowCounts.get(key);
        if (pinned == null && !asyncPreloadedRowCounts.contains(key)) {
            return OptionalLong.empty();
        }
        OptionalLong count = pinned == null ? table.peekCachedRowCount() : pinned.count;
        if (!count.isPresent()) {
            if (mvRowCounts != null) {
                mvRowCounts.statementOnly = true;
            }
            return OptionalLong.of(TableIf.UNKNOWN_ROW_COUNT);
        }
        if (mvRowCounts != null && pinned != null && pinned.snapshotId != null) {
            mvRowCounts.recordSnapshot(key, pinned, getSnapshot(table).orElse(null));
        }
        return count;
    }

    /** MTMVCache retains only the dependencies actually used, after planWithLock releases this context. */
    public MvRowCountDependencies trackMvRowCounts() {
        mvRowCounts = new MvRowCountDependencies();
        return mvRowCounts;
    }

    public MTMVCache getStatementOnlyMvCache(MTMV mv) {
        return statementOnlyMvCaches == null ? null : statementOnlyMvCaches.get(mv);
    }

    /** Reuse a provisional plan for repeated lookups of the same MV during this statement only. */
    public void putStatementOnlyMvCache(MTMV mv, MTMVCache cache) {
        if (statementOnlyMvCaches == null) {
            statementOnlyMvCaches = Maps.newIdentityHashMap();
        }
        statementOnlyMvCaches.put(mv, cache);
    }

    /** Mark an external table whose row count load was submitted asynchronously before locks. */
    public void markAsyncPreloadedRowCount(ExternalTable table) {
        if (table == null || table.getCatalog() == null) {
            return;
        }
        asyncPreloadedRowCounts.add(preloadedRowCountKey(table));
    }

    /** Return whether this table's row count was submitted asynchronously before table locks. */
    public boolean isAsyncPreloadedRowCount(ExternalTable table) {
        if (table == null || table.getCatalog() == null || asyncPreloadedRowCounts.isEmpty()) {
            return false;
        }
        return asyncPreloadedRowCounts.contains(preloadedRowCountKey(table));
    }

    /** Reuse non-preset pre-lock row counts when building nested MTMV plan caches under already-held locks. */
    public void inheritPreloadedRowCounts(StatementContext parent) {
        if (parent == null) {
            return;
        }
        for (Map.Entry<PreloadedRowCountKey, PreloadedRowCount> entry : parent.preloadedRowCounts.entrySet()) {
            if (!entry.getValue().preset) {
                preloadedRowCounts.put(entry.getKey(), entry.getValue());
            }
        }
        asyncPreloadedRowCounts.addAll(parent.asyncPreloadedRowCounts);
    }

    private static PreloadedRowCountKey preloadedRowCountKey(ExternalTable table) {
        long resolvedDbId = table.getDatabase() != null ? table.getDatabase().getId() : table.getDbId();
        return new PreloadedRowCountKey(table.getCatalog().getId(), resolvedDbId, table.getId());
    }

    /** Only follow references bound to views by the collector. A CTE can shadow a view of the same name. */
    public void putPreloadViewPlan(UnboundRelation reference, LogicalPlan plan) {
        if (preloadViewPlans == null) {
            preloadViewPlans = Maps.newIdentityHashMap();
        }
        preloadViewPlans.put(reference, plan);
    }

    public boolean hasPreloadViewPlans() {
        return preloadViewPlans != null;
    }

    public LogicalPlan getPreloadViewPlan(UnboundRelation reference) {
        return preloadViewPlans == null ? null : preloadViewPlans.get(reference);
    }

    public boolean shouldSkipRowCountPreload() {
        return skipRowCountPreload;
    }

    /** Skip pre-lock row count loading for planning steps that will not optimize or already hold locks. */
    public <T> T withoutRowCountPreload(Supplier<T> action) {
        boolean previous = skipRowCountPreload;
        skipRowCountPreload = true;
        try {
            return action.get();
        } finally {
            skipRowCountPreload = previous;
        }
    }

    public boolean shouldSkipPaimonSnapshotValidation() {
        return skipPaimonSnapshotValidation;
    }

    /** Keep metadata warmup, but skip scan validation for a planning step that cannot scan Paimon. */
    public <T> T withoutPaimonSnapshotValidation(Supplier<T> action) {
        boolean previous = skipPaimonSnapshotValidation;
        skipPaimonSnapshotValidation = true;
        try {
            return action.get();
        } finally {
            skipPaimonSnapshotValidation = previous;
        }
    }

    private static final class PreloadedRowCount {
        private final OptionalLong count;
        private final boolean preset;
        private final Long snapshotId;

        private PreloadedRowCount(OptionalLong count, boolean preset, Long snapshotId) {
            this.count = count;
            this.preset = preset;
            this.snapshotId = snapshotId;
        }
    }

    /** Only stable table and snapshot IDs escape the child planner, never tables or statement contexts. */
    public static final class MvRowCountDependencies {
        private final Map<PreloadedRowCountKey, Long> snapshots = new HashMap<>();
        private final Set<PreloadedRowCountKey> rebuildTables = new HashSet<>();
        private boolean statementOnly;

        public boolean isStatementOnly() {
            return statementOnly;
        }

        private void recordSnapshot(PreloadedRowCountKey key, PreloadedRowCount pinned, MvccSnapshot snapshot) {
            // A metadata refresh can complete between the outer preload and the MV's BindRelation.
            if (pinned.preset || !(snapshot instanceof PaimonMvccSnapshot)
                    || ((PaimonMvccSnapshot) snapshot).getSnapshotCacheValue().getSnapshot().getSnapshotId()
                            != pinned.snapshotId) {
                statementOnly = true;
                return;
            }
            snapshots.put(key, pinned.snapshotId);
        }

        /** Match only counts derived from ordinary snapshots of the same tables. */
        public boolean matches(StatementContext statement) {
            for (Map.Entry<PreloadedRowCountKey, Long> entry : snapshots.entrySet()) {
                PreloadedRowCount pinned = statement == null ? null : statement.preloadedRowCounts.get(entry.getKey());
                if (pinned == null || pinned.preset || !entry.getValue().equals(pinned.snapshotId)) {
                    return false;
                }
            }
            return true;
        }

        /** Replanning under outer locks needs every external count, including those read from the global cache. */
        public boolean canRebuild(StatementContext statement) {
            for (PreloadedRowCountKey key : rebuildTables) {
                PreloadedRowCount pinned = statement == null ? null : statement.preloadedRowCounts.get(key);
                if (pinned == null || pinned.preset || !pinned.count.isPresent()) {
                    return false;
                }
            }
            return true;
        }
    }

    private static final class PreloadedRowCountKey {
        private final long catalogId;
        private final long dbId;
        private final long tableId;

        private PreloadedRowCountKey(long catalogId, long dbId, long tableId) {
            this.catalogId = catalogId;
            this.dbId = dbId;
            this.tableId = tableId;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof PreloadedRowCountKey)) {
                return false;
            }
            PreloadedRowCountKey other = (PreloadedRowCountKey) obj;
            return catalogId == other.catalogId && dbId == other.dbId && tableId == other.tableId;
        }

        @Override
        public int hashCode() {
            return Objects.hash(catalogId, dbId, tableId);
        }
    }
}
