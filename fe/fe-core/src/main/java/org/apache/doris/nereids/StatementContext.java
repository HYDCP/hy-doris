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
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.constraint.TableIdentifier;
import org.apache.doris.cluster.ClusterNamespace;
import org.apache.doris.common.FormatOptions;
import org.apache.doris.common.Id;
import org.apache.doris.common.IdGenerator;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.profile.PlanningDiagnostics;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalSplitPreparation;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTable;
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.datasource.paimon.PaimonExternalCatalog;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.hint.Hint;
import org.apache.doris.nereids.memo.Group;
import org.apache.doris.nereids.properties.SelectHintSetVar;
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
import org.apache.doris.qe.PlanningDeadline;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.ShortCircuitQueryContext;
import org.apache.doris.qe.cache.CacheAnalyzer;
import org.apache.doris.statistics.Statistics;
import org.apache.doris.thrift.TQueryGlobals;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Stopwatch;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.base.Throwables;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.Closeable;
import java.time.Instant;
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
import java.util.Optional;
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

    // Shared by CTAS schema inference, preview, final planning and the single retry.
    private Instant statementInstant;
    private Set<SelectHintSetVar> earlySplitHints = Collections.emptySet();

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
    private final IdGenerator<ObjectId> objectIdGenerator;
    private final IdGenerator<RelationId> relationIdGenerator;
    private final IdGenerator<CTEId> cteIdGenerator;
    private final IdGenerator<TableId> talbeIdGenerator = TableId.createGenerator();

    private final Map<CTEId, Set<LogicalCTEConsumer>> cteIdToConsumers = new HashMap<>();
    private final Map<CTEId, Set<Slot>> cteIdToOutputIds = new HashMap<>();
    private final Map<RelationId, Set<Expression>> consumerIdToFilters = new HashMap<>();
    // Used to update consumer's stats
    private final Map<CTEId, List<Pair<Multimap<Slot, Slot>, Group>>> cteIdToConsumerGroup = new HashMap<>();
    private final Map<CTEId, LogicalPlan> rewrittenCteProducer = new HashMap<>();
    private final Map<CTEId, LogicalPlan> rewrittenCteConsumer = new HashMap<>();
    private final Set<String> viewDdlSqlSet = Sets.newHashSet();
    private SqlCacheContext sqlCacheContext;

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
    private Map<List<String>, CtasSourceSnapshot> ctasSources = Collections.emptyMap();
    // Record external tables that can be preloaded before internal table locks are acquired.
    private final Map<Long, ExternalTablePreloadInfo> externalTablePreloadInfos = new LinkedHashMap<>();
    private ExternalMetadataPreloadResult externalMetadataPreloadResult;

    // if greater than 0 means the duration has used
    private long materializedViewRewriteDuration = 0L;

    // Record used table and it's used partitions
    private final Multimap<List<String>, Pair<RelationId, Set<String>>> tableUsedPartitionNameMap =
            HashMultimap.create();

    // Record mtmv and valid partitions map because this is time-consuming behavior
    private final Map<BaseTableInfo, Collection<Partition>> mvCanRewritePartitionsMap = new HashMap<>();

    private boolean prepareStage = false;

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
        this(connectContext, originStatement, initialId, null);
    }

    private StatementContext(ConnectContext connectContext, OriginStatement originStatement, int initialId,
            StatementContext original) {
        this.connectContext = connectContext;
        this.originStatement = originStatement;
        exprIdGenerator = original == null ? ExprId.createGenerator(initialId) : original.exprIdGenerator;
        objectIdGenerator = original == null ? ObjectId.createGenerator() : original.objectIdGenerator;
        relationIdGenerator = original == null ? RelationId.createGenerator() : original.relationIdGenerator;
        cteIdGenerator = original == null ? CTEId.createGenerator() : original.cteIdGenerator;
        sqlCacheContext = createSqlCacheContext();
    }

    private SqlCacheContext createSqlCacheContext() {
        if (connectContext == null || connectContext.getSessionVariable() == null
                || !CacheAnalyzer.canUseSqlCache(connectContext.getSessionVariable())) {
            return null;
        }
        SqlCacheContext cacheContext = new SqlCacheContext(connectContext.getCurrentUserIdentity());
        if (originStatement != null) {
            cacheContext.setOriginSql(originStatement.originStmt);
        }
        return cacheContext;
    }

    public boolean markEarlySplitHint(SelectHintSetVar hint) {
        if (earlySplitHints.isEmpty()) {
            earlySplitHints = Sets.newIdentityHashSet();
        }
        return earlySplitHints.add(hint);
    }

    public boolean hasEarlySplitHint(SelectHintSetVar hint) {
        return earlySplitHints.contains(hint);
    }

    /** The outer query retry reuses the parsed hints after restoring the original session variables. */
    public void clearEarlySplitHints() {
        earlySplitHints = Collections.emptySet();
    }

    void pinStatementTime(Instant instant) {
        if (statementInstant == null) {
            statementInstant = instant;
        }
    }

    /** Use a stable instant only for admitted multi-pass statements. */
    public static Instant currentInstant() {
        ConnectContext context = ConnectContext.get();
        StatementContext statement = context == null ? null : context.getStatementContext();
        return statement == null || statement.statementInstant == null ? Instant.now() : statement.statementInstant;
    }

    /** Keep remote constant folding and execution on the same clock as the FE. */
    public static void applyStatementTime(ConnectContext context, TQueryGlobals globals) {
        StatementContext statement = context.getStatementContext();
        if (statement != null && statement.statementInstant != null) {
            Instant instant = statement.statementInstant;
            globals.setNowString(TimeUtils.getDatetimeFormatWithTimeZone().format(instant));
            globals.setTimestampMs(instant.toEpochMilli());
            globals.setNanoSeconds(instant.getNano());
        }
    }

    StatementContext newExternalSplitPreview() {
        StatementContext preview = new StatementContext(connectContext, originStatement, 0, this);
        preview.snapshots.putAll(snapshots);
        preview.ctasSources = ctasSources;
        preview.statementInstant = statementInstant;
        preview.earlySplitHints = earlySplitHints;
        preview.parsedStatement = parsedStatement;
        return preview;
    }

    <T> T collectExternalSplitRequests(Supplier<T> collect) {
        try {
            return collect.get();
        } finally {
            releasePlannerResources();
        }
    }

    void clearCollectedTables() {
        tables.clear();
        insertTargetTables.clear();
        mtmvRelatedTables.clear();
        candidateMTMVs.clear();
        viewInfos.clear();
        externalTablePreloadInfos.clear();
        insertTargetSchema.clear();
    }

    /**
     * Reset the discarded planning attempt on the statement context shared by the planner and executor.
     * Keep the parsed inputs, ID generators, timeout and pinned snapshots for unchanged bindings.
     */
    synchronized void resetForPlanRetry() {
        clearCollectedTables();
        externalMetadataPreloadResult = null;
        cteIdToConsumers.clear();
        cteIdToOutputIds.clear();
        consumerIdToFilters.clear();
        cteIdToConsumerGroup.clear();
        rewrittenCteProducer.clear();
        rewrittenCteConsumer.clear();
        joinCount = 0;
        maxNAryInnerJoin = 0;
        isDpHyp = false;
        hasNondeterministic = false;
        hasUnknownColStats = false;
        disableJoinReorderReason = null;
        joinFilters.clear();
        hints.clear();
        hintForcePreAggOn = false;
        keySlots.clear();
        tableIdMapping.clear();
        relationIdToStatisticsMap.clear();
        tableUsedPartitionNameMap.clear();
        mvCanRewritePartitionsMap.clear();
        viewDdlSqlSet.clear();
        isShortCircuitQuery = false;
        shortCircuitQueryContext = null;
        privChecked = false;
        contextCacheMap.clear();
        disableRules = null;
        materializedViewStopwatch.reset();
        materializedViewRewriteDuration = 0L;
        SqlCacheContext newCacheContext = createSqlCacheContext();
        if (newCacheContext != null && sqlCacheContext != null) {
            // Cache lookup before planning may already have selected a variable-aware cache key.
            newCacheContext.setCacheKeyType(sqlCacheContext.getCacheKeyType());
        }
        sqlCacheContext = newCacheContext;
    }

    void discardSnapshotsForReplacedTables(Map<List<String>, TableIf> previousBindings) {
        // Snapshot keys are name-based; retain the statement's snapshot only for the same table object.
        previousBindings.forEach((name, table) -> {
            if (table instanceof MvccTable && table != tables.get(name)) {
                snapshots.remove(new MvccTableInfo(table));
            }
        });
    }

    // CTAS expands SELECT * before creating the target. Its INSERT binds those columns positionally.
    // Capture the original schema under the source locks and keep it across recollection and retries.
    void pinCtasSources() {
        ImmutableMap.Builder<List<String>, CtasSourceSnapshot> sources = ImmutableMap.builder();
        tables.forEach((name, table) -> {
            if (table instanceof OlapTable) {
                sources.put(ImmutableList.copyOf(name), new CtasSourceSnapshot((OlapTable) table));
            }
        });
        ctasSources = sources.build();
        // A source can be replaced between initial collection and acquiring its read lock.
        verifyOlapBindings(tables);
    }

    private static final class CtasSourceSnapshot {
        private final OlapTable table;
        private final long tableId;
        private final long baseIndexId;
        private final int schemaVersion;

        private CtasSourceSnapshot(OlapTable table) {
            this.table = table;
            tableId = table.getId();
            baseIndexId = table.getBaseIndexId();
            schemaVersion = table.getBaseSchemaVersion();
        }

        private boolean matches(TableIf current) {
            return table == current && tableId == table.getId() && baseIndexId == table.getBaseIndexId()
                    && schemaVersion == table.getBaseSchemaVersion();
        }
    }

    // Before acquiring locks only compare object identity. Check the schema once the locks are held.
    void verifyCtasSourceBindings() {
        ctasSources.forEach((name, source) -> {
            if (tables.get(name) != source.table) {
                throw ctasSourceChanged(name);
            }
        });
    }

    private static AnalysisException ctasSourceChanged(List<String> name) {
        return new AnalysisException("CTAS source table metadata changed after schema inference. Retry the statement: "
                + String.join(".", name));
    }

    void verifyCollectedOlapBindings() {
        verifyOlapBindings(tables);
        verifyOlapBindings(mtmvRelatedTables);
    }

    private void verifyOlapBindings(Map<List<String>, TableIf> bindings) {
        for (Map.Entry<List<String>, TableIf> binding : bindings.entrySet()) {
            if (binding.getValue() instanceof OlapTable) {
                List<String> name = binding.getKey();
                CtasSourceSnapshot source = ctasSources.get(name);
                TableIf current;
                try {
                    current = RelationUtil.getTable(name, connectContext.getEnv());
                } catch (AnalysisException e) {
                    if (source != null) {
                        throw ctasSourceChanged(name);
                    }
                    throw new NereidsPlanner.RetryPaimonPlanning(
                            "OLAP table disappeared during split planning: " + String.join(".", name));
                }
                if (source != null && (current != binding.getValue() || !source.matches(current))) {
                    throw ctasSourceChanged(name);
                }
                if (current != binding.getValue()) {
                    throw new NereidsPlanner.RetryPaimonPlanning(
                            "OLAP table changed during split planning: " + String.join(".", name));
                }
            }
        }
    }

    public void setNeedLockTables(boolean needLockTables) {
        this.needLockTables = needLockTables;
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
                () -> resolveTable(k)));
    }

    private TableIf resolveTable(List<String> name) {
        PlanningDeadline deadline = PlanningDeadline.forContext(connectContext);
        if (!deadline.isActive() || InternalCatalog.INTERNAL_CATALOG_NAME.equals(name.get(0))) {
            return RelationUtil.getTable(name, connectContext.getEnv());
        }
        // Never initialize a catalog/database or list tables synchronously on the planning thread.
        deadline.check();
        CatalogIf<?> catalog = connectContext.getCatalog(name.get(0));
        if (!(catalog instanceof PaimonExternalCatalog) || !((PaimonExternalCatalog) catalog).isInitialized()) {
            throw NereidsPlanner.paimonBindingChanged(name);
        }
        String dbName = ClusterNamespace.getNameFromFullName(name.get(1));
        String tableName = name.get(2);
        ExternalDatabase<?> db = ((PaimonExternalCatalog) catalog).getDbForReplay(dbName).orElse(null);
        if (db != null) {
            // A name-only lookup can recreate an evicted database without initializing its tables.
            // Only a reset of an existing table cache requires an immediate retry.
            if (db.isTableCacheReset()) {
                throw NereidsPlanner.paimonBindingChanged(name);
            }
            TableIf cached = db.getTableForReplay(tableName).orElse(null);
            if (cached != null) {
                return cached;
            }
        }
        // A small MetaCache may evict a database or table within one SQL. Bound the reload and let
        // verifySplitBindings check the reloaded identity before reusing the original snapshot.
        try {
            return ExternalSplitPreparation.loadSharedMetadata(deadline, () -> {
                DatabaseIf<?> reloaded = catalog.getDbOrException(dbName,
                        missing -> NereidsPlanner.paimonBindingChanged(name));
                deadline.check();
                return reloaded.getTableOrException(tableName, missing -> NereidsPlanner.paimonBindingChanged(name));
            });
        } catch (UserException e) {
            throw new AnalysisException(e.getMessage(), e);
        }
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
    public void lock() {
        lock(null);
    }

    /** Lock collected tables within the statement planning deadline. */
    public synchronized void lock(PlanningDeadline deadline) {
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
        try {
            while (!tableIfs.isEmpty()) {
                TableIf tableIf = tableIfs.poll();
                if (!tableIf.needReadLockWhenPlan()) {
                    continue;
                }
                String fullTableName = tableIf.getNameWithFullQualifiers();
                PlanningDiagnostics.operation(connectContext, "read_lock_wait", fullTableName,
                        TimeUnit.MINUTES.toMillis(1), () -> {
                            boolean acquired = deadline == null ? tableIf.tryReadLock(1, TimeUnit.MINUTES)
                                    : deadline.tryReadLock(tableIf, 1, TimeUnit.MINUTES);
                            if (!acquired) {
                                throw new RuntimeException("Failed to get read lock on table:" + tableIf.getName());
                            }
                            return null;
                        });
                PlanningDiagnostics diagnostics = PlanningDiagnostics.current(connectContext);
                PlanningDiagnostics.LockHold hold =
                        diagnostics == null ? null : diagnostics.acquiredLock(fullTableName);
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
        } catch (RuntimeException e) {
            try {
                close();
            } catch (RuntimeException releaseFailure) {
                e.addSuppressed(releaseFailure);
            }
            throw e;
        }
    }

    /** releasePlannerResources */
    public synchronized void releasePlannerResources() {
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
}
