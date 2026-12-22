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

import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.DdlException;
import org.apache.doris.datasource.CacheException;
import org.apache.doris.datasource.ExternalRowCountCache;
import org.apache.doris.datasource.ExternalSchemaCache.SchemaCacheKey;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTable;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.datasource.systable.SupportedSysTables;
import org.apache.doris.datasource.systable.SysTable;
import org.apache.doris.mtmv.MTMVBaseTableIf;
import org.apache.doris.mtmv.MTMVRefreshContext;
import org.apache.doris.mtmv.MTMVRelatedTableIf;
import org.apache.doris.mtmv.MTMVSnapshotIdSnapshot;
import org.apache.doris.mtmv.MTMVSnapshotIf;
import org.apache.doris.mtmv.MTMVTimestampSnapshot;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.statistics.AnalysisInfo;
import org.apache.doris.statistics.BaseAnalysisTask;
import org.apache.doris.statistics.ExternalAnalysisTask;
import org.apache.doris.thrift.THiveTable;
import org.apache.doris.thrift.TTableDescriptor;
import org.apache.doris.thrift.TTableType;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.partition.Partition;
import org.apache.paimon.privilege.PrivilegedFileStoreTable;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.DelegatedFileStoreTable;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.tag.Tag;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeRoot;

import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Collectors;

public class PaimonExternalTable extends ExternalTable implements MTMVRelatedTableIf, MTMVBaseTableIf, MvccTable {

    private static final Logger LOG = LogManager.getLogger(PaimonExternalTable.class);

    private final Table paimonTable;

    public PaimonExternalTable(long id, String name, String remoteName, PaimonExternalCatalog catalog,
            PaimonExternalDatabase db) {
        super(id, name, remoteName, catalog, db, TableType.PAIMON_EXTERNAL_TABLE);
        this.paimonTable = catalog.getPaimonTable(getOrBuildNameMapping());
    }

    public String getPaimonCatalogType() {
        return ((PaimonExternalCatalog) catalog).getCatalogType();
    }

    protected synchronized void makeSureInitialized() {
        super.makeSureInitialized();
        if (!objectCreated) {
            objectCreated = true;
        }
    }

    public Table getPaimonTable(Optional<MvccSnapshot> snapshot) {
        return getOrFetchSnapshotCacheValue(snapshot).getSnapshot().getTable();
    }

    private PaimonSnapshotCacheValue getPaimonSnapshotCacheValue(Optional<TableSnapshot> tableSnapshot,
            Optional<TableScanParams> scanParams) {
        makeSureInitialized();

        // Current limitation: cannot specify both table snapshot and scan parameters simultaneously.
        if (tableSnapshot.isPresent() || (scanParams.isPresent() && scanParams.get().isTag())) {
            // If a snapshot is specified,
            // use the specified snapshot and the corresponding schema(not the latest
            // schema).
            try {
                Snapshot snapshot = PaimonUtil.getPaimonSnapshot(paimonTable, tableSnapshot, scanParams);
                Table dataTable = paimonTable.copy(
                        Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), String.valueOf(snapshot.id())));
                return new PaimonSnapshotCacheValue(PaimonPartitionInfo.EMPTY,
                        new PaimonSnapshot(snapshot.id(), snapshot.schemaId(), dataTable));
            } catch (Exception e) {
                LOG.warn("Failed to get Paimon snapshot for table {}", paimonTable.name(), e);
                throw new RuntimeException(
                        "Failed to get Paimon snapshot: " + (e.getMessage() == null ? "unknown cause" : e.getMessage()),
                        e);
            }
        } else if (scanParams.isPresent() && scanParams.get().isBranch()) {
            try {
                String branch = PaimonUtil.resolvePaimonBranch(scanParams.get(), paimonTable);
                Table table = ((PaimonExternalCatalog) catalog).getPaimonTable(getOrBuildNameMapping(), branch, null);
                Optional<Snapshot> latestSnapshot = table.latestSnapshot();
                long latestSnapshotId = PaimonSnapshot.INVALID_SNAPSHOT_ID;
                if (latestSnapshot.isPresent()) {
                    latestSnapshotId = latestSnapshot.get().id();
                }
                // Branches in Paimon can have independent schemas and snapshots.
                // TODO: Add time travel support for paimon branch tables.
                DataTable dataTable = (DataTable) table;
                Long schemaId = dataTable.schemaManager().latest().map(TableSchema::id).orElse(0L);
                return new PaimonSnapshotCacheValue(PaimonPartitionInfo.EMPTY,
                        new PaimonSnapshot(latestSnapshotId, schemaId, dataTable));
            } catch (Exception e) {
                LOG.warn("Failed to get Paimon branch for table {}", paimonTable.name(), e);
                throw new RuntimeException(
                        "Failed to get Paimon branch: " + (e.getMessage() == null ? "unknown cause" : e.getMessage()),
                        e);
            }
        } else {
            // Otherwise, use the latest snapshot and the latest schema.
            return Env.getCurrentEnv().getExtMetaCacheMgr().getPaimonMetadataCache()
                    .getPaimonSnapshot(this);
        }
    }

    @Override
    public TTableDescriptor toThrift() {
        List<Column> schema = getFullSchema();
        if (PaimonExternalCatalog.PAIMON_HMS.equals(getPaimonCatalogType())
                || PaimonExternalCatalog.PAIMON_FILESYSTEM.equals(getPaimonCatalogType())
                || PaimonExternalCatalog.PAIMON_DLF.equals(getPaimonCatalogType())
                || PaimonExternalCatalog.PAIMON_REST.equals(getPaimonCatalogType())) {
            THiveTable tHiveTable = new THiveTable(dbName, name, new HashMap<>());
            TTableDescriptor tTableDescriptor = new TTableDescriptor(getId(), TTableType.HIVE_TABLE, schema.size(), 0,
                    getName(), dbName);
            tTableDescriptor.setHiveTable(tHiveTable);
            return tTableDescriptor;
        } else {
            throw new IllegalArgumentException(
                    "Currently only supports hms/dlf/rest/filesystem catalog, do not support :"
                    + getPaimonCatalogType());
        }
    }

    @Override
    public BaseAnalysisTask createAnalysisTask(AnalysisInfo info) {
        makeSureInitialized();
        return new ExternalAnalysisTask(info);
    }

    protected Table getBasePaimonTable() {
        return paimonTable;
    }

    @Override
    protected ExternalRowCountCache getRowCountCache() {
        return super.getRowCountCache();
    }

    @Override
    public long fetchRowCount() {
        makeSureInitialized();
        Table effectiveTable = getBasePaimonTable();
        if (!(effectiveTable instanceof FileStoreTable)) {
            return UNKNOWN_ROW_COUNT;
        }
        FileStoreTable rawTable = (FileStoreTable) effectiveTable;
        FileStoreTable unwrapped = unwrapToFallbackOrBase(rawTable);
        CoreOptions options = unwrapped.coreOptions();
        if (options.toConfiguration().get(CoreOptions.STREAM_SCAN_MODE)
                == CoreOptions.StreamScanMode.COMPACT_BUCKET_TABLE
                || options.bucket() == BucketMode.POSTPONE_BUCKET) {
            return UNKNOWN_ROW_COUNT;
        }
        switch (options.startupMode()) {
            case LATEST:
            case LATEST_FULL:
            case FROM_TIMESTAMP:
            case FROM_SNAPSHOT:
            case FROM_SNAPSHOT_FULL:
                break;
            case COMPACTED_FULL:
                // Paimon's scanner selects the compacted snapshot, which need not be the latest.
                return fetchRowCountFromSplits(rawTable);
            default:
                // Incremental and file-creation-time scans do not necessarily read a complete snapshot.
                return UNKNOWN_ROW_COUNT;
        }
        if (hasFallbackBranch(rawTable, unwrapped) || isBatchScanSkippingLevel0(unwrapped, options)) {
            // A single snapshot misses fallback partitions or includes skipped level-0 files.
            // Plan on the original table to preserve branch selection and SELECT checks.
            return fetchRowCountFromSplits(rawTable);
        }
        FileStoreTable authorizedTable = authorizeAndUnwrap(rawTable);
        Snapshot snapshot = resolveRowCountSnapshot(authorizedTable, options);
        // Older snapshots may have manifests but no record counter. An empty table still returns unknown.
        if (snapshot != null && snapshot.totalRecordCount() == null) {
            return fetchRowCountFromSplits(rawTable);
        }
        return extractRowCountFromSnapshot(snapshot);
    }

    private long fetchRowCountFromSplits(Table table) {
        long rowCount = 0;
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        for (Split split : splits) {
            rowCount += split.rowCount();
        }
        if (rowCount == 0) {
            LOG.info("Paimon table {} row count is 0, return -1", name);
        }
        return rowCount > 0 ? rowCount : UNKNOWN_ROW_COUNT;
    }

    @Override
    public void preloadRowCount(StatementContext statementContext, boolean sync, boolean latestOnlyRelation,
            boolean presetSnapshot) {
        if (statementContext.getPreloadedRowCount(this).isPresent()) {
            return;
        }
        try {
            makeSureInitialized();
        } catch (Exception e) {
            LOG.warn("Failed to initialize table {}.{}.{} during row count preload",
                    catalog.getName(), dbName, name, e);
            // Initialization failed before consulting any snapshot. Nested plans must not retry under locks.
            statementContext.putPreloadedRowCount(this, OptionalLong.empty(), false);
            return;
        }
        ExternalRowCountCache rowCountCache = getRowCountCache();
        long catalogId = catalog.getId();
        long resolvedDbId = db != null ? db.getId() : dbId;
        if (!presetSnapshot) {
            OptionalLong completed = rowCountCache.getCompletedCachedRowCount(catalogId, resolvedDbId, id);
            if (completed.isPresent()) {
                statementContext.putPreloadedRowCount(this, completed, false);
                return;
            }
        }
        if (latestOnlyRelation) {
            Optional<MvccSnapshot> mvccSnapshot = statementContext.getSnapshot(this);
            if (mvccSnapshot.isPresent() && mvccSnapshot.get() instanceof PaimonMvccSnapshot) {
                PaimonMvccSnapshot paimonMvcc = (PaimonMvccSnapshot) mvccSnapshot.get();
                if (paimonMvcc.hasValidationFailure()) {
                    // Keep deferred validation failure semantics and avoid extra remote I/O before or inside locks.
                    statementContext.putPreloadedRowCount(this, OptionalLong.empty(), presetSnapshot);
                    return;
                }
                try {
                    OptionalLong reused = tryReuseLatestSnapshotRowCount(paimonMvcc);
                    if (reused.isPresent()) {
                        // An ordinary snapshot can predate a metadata refresh. Never seed the global row
                        // count cache, and preserve its identity when an MV plan inherits the estimate.
                        long snapshotId = paimonMvcc.getSnapshotCacheValue().getSnapshot().getSnapshotId();
                        statementContext.putSnapshotRowCount(this, reused.getAsLong(), presetSnapshot, snapshotId);
                        return;
                    }
                } catch (Exception e) {
                    LOG.warn("Failed to reuse Paimon snapshot row count for {}.{}.{}, reason: {}",
                            catalog.getName(), dbName, name, e.getMessage());
                    statementContext.putPreloadedRowCount(this, OptionalLong.empty(), presetSnapshot);
                    return;
                }
            }
        }
        OptionalLong rowCount = rowCountCache.getOrLoadRowCount(catalogId, resolvedDbId, id, sync);
        if (sync || rowCount.isPresent()) {
            // The global load is independent of the preset snapshot and can be inherited by nested plans.
            statementContext.putPreloadedRowCount(this, rowCount, false);
        } else {
            statementContext.markAsyncPreloadedRowCount(this);
        }
    }

    private OptionalLong tryReuseLatestSnapshotRowCount(PaimonMvccSnapshot mvccSnapshot) {
        Table baseRaw = getBasePaimonTable();
        PaimonSnapshot pinned = mvccSnapshot.getSnapshotCacheValue().getSnapshot();
        Table pinnedRaw = pinned.getTable();
        if (!(baseRaw instanceof FileStoreTable) || !(pinnedRaw instanceof FileStoreTable)) {
            return OptionalLong.empty();
        }
        FileStoreTable baseFileStore = (FileStoreTable) baseRaw;
        FileStoreTable pinnedFileStore = (FileStoreTable) pinnedRaw;
        FileStoreTable baseUnwrapped = unwrapToFallbackOrBase(baseFileStore);
        FileStoreTable pinnedUnwrapped = unwrapToFallbackOrBase(pinnedFileStore);
        if (hasFallbackBranch(baseFileStore, baseUnwrapped) || hasFallbackBranch(pinnedFileStore, pinnedUnwrapped)) {
            return OptionalLong.empty();
        }
        CoreOptions baseOptions = baseUnwrapped.coreOptions();
        CoreOptions pinnedOptions = pinnedUnwrapped.coreOptions();
        if (!isEligibleForSnapshotRowCount(baseUnwrapped, baseOptions)
                || !isEligibleForSnapshotRowCount(pinnedUnwrapped, pinnedOptions)) {
            return OptionalLong.empty();
        }
        // Only reuse the latest default-branch snapshot when the base table itself reads the latest snapshot.
        CoreOptions.StartupMode baseMode = baseOptions.startupMode();
        if ((baseMode != CoreOptions.StartupMode.LATEST && baseMode != CoreOptions.StartupMode.LATEST_FULL)
                || !Objects.equals(baseOptions.branch(), CoreOptions.BRANCH.defaultValue())
                || !Objects.equals(pinnedOptions.branch(), CoreOptions.BRANCH.defaultValue())
                || pinnedOptions.scanTagName() != null) {
            return OptionalLong.empty();
        }
        authorizeAndUnwrap(baseFileStore);
        authorizeAndUnwrap(pinnedFileStore);
        Snapshot snapshot = mvccSnapshot.getValidatedSnapshot(this);
        if (snapshot == null) {
            snapshot = pinned.getSnapshot();
        }
        if (snapshot != null) {
            // A missing counter must go through the normal sync/async loader, not pin a completed -1.
            return snapshot.totalRecordCount() == null
                    ? OptionalLong.empty() : OptionalLong.of(extractRowCountFromSnapshot(snapshot));
        }
        if (pinned.getSnapshotId() == PaimonSnapshot.INVALID_SNAPSHOT_ID) {
            return OptionalLong.of(UNKNOWN_ROW_COUNT);
        }
        return OptionalLong.empty();
    }

    private static boolean hasFallbackBranch(FileStoreTable table, FileStoreTable unwrapped) {
        return unwrapped instanceof FallbackReadFileStoreTable
                || table.options().containsKey(CoreOptions.SCAN_FALLBACK_BRANCH.key())
                || unwrapped.options().containsKey(CoreOptions.SCAN_FALLBACK_BRANCH.key());
    }

    private static FileStoreTable unwrapToFallbackOrBase(FileStoreTable table) {
        FileStoreTable current = table;
        while (current instanceof DelegatedFileStoreTable && !(current instanceof FallbackReadFileStoreTable)) {
            current = ((DelegatedFileStoreTable) current).wrapped();
        }
        return current;
    }

    private static FileStoreTable authorizeAndUnwrap(FileStoreTable table) {
        FileStoreTable current = table;
        while (current instanceof DelegatedFileStoreTable) {
            if (current instanceof PrivilegedFileStoreTable) {
                // Preserve SELECT authorization without planning. Calling tagManager() on the
                // privilege wrapper would incorrectly require INSERT permission.
                current.newScan();
            }
            current = ((DelegatedFileStoreTable) current).wrapped();
        }
        return current;
    }

    private static boolean isBatchScanSkippingLevel0(FileStoreTable table, CoreOptions options) {
        // In Paimon 1.1.1 DataTableBatchScan skips level-0 files for primary-key tables with
        // deletion vectors or first-row merge engine.
        return !table.primaryKeys().isEmpty()
                && (options.deletionVectorsEnabled()
                        || options.mergeEngine() == CoreOptions.MergeEngine.FIRST_ROW);
    }

    private static boolean isEligibleForSnapshotRowCount(FileStoreTable table, CoreOptions options) {
        return options.toConfiguration().get(CoreOptions.STREAM_SCAN_MODE)
                != CoreOptions.StreamScanMode.COMPACT_BUCKET_TABLE
                && options.bucket() != BucketMode.POSTPONE_BUCKET
                && !isBatchScanSkippingLevel0(table, options);
    }

    private static Snapshot resolveRowCountSnapshot(FileStoreTable table, CoreOptions options) {
        switch (options.startupMode()) {
            case LATEST:
            case LATEST_FULL:
                return table.latestSnapshot().orElse(null);
            case FROM_TIMESTAMP:
                Long timestampMillis = options.scanTimestampMills();
                return timestampMillis == null
                        ? null : table.snapshotManager().earlierOrEqualTimeMills(timestampMillis);
            case FROM_SNAPSHOT:
                if (options.scanSnapshotId() != null) {
                    long snapshotId = options.scanSnapshotId();
                    return table.snapshotManager().snapshotExists(snapshotId)
                            ? table.snapshotManager().snapshot(snapshotId) : null;
                }
                if (options.scanWatermark() != null) {
                    return table.snapshotManager().laterOrEqualWatermark(options.scanWatermark());
                }
                if (options.scanTagName() != null) {
                    return table.tagManager().get(options.scanTagName()).map(Tag::trimToSnapshot).orElse(null);
                }
                return null;
            case FROM_SNAPSHOT_FULL:
                Long snapshotId = options.scanSnapshotId();
                return snapshotId != null && table.snapshotManager().snapshotExists(snapshotId)
                        ? table.snapshotManager().snapshot(snapshotId) : null;
            default:
                return null;
        }
    }

    private long extractRowCountFromSnapshot(Snapshot snapshot) {
        // Read the snapshot counter without enumerating manifests/files or materializing splits.
        // For primary-key tables this is a physical record estimate, not an exact logical count.
        Long totalRecordCount = snapshot == null ? null : snapshot.totalRecordCount();
        if (totalRecordCount == null || totalRecordCount <= 0) {
            LOG.debug("Paimon table {} row count is {}, return -1", name, totalRecordCount);
            return UNKNOWN_ROW_COUNT;
        }
        return totalRecordCount;
    }

    @Override
    public void beforeMTMVRefresh(MTMV mtmv) throws DdlException {
    }

    @Override
    public Map<String, PartitionItem> getAndCopyPartitionItems(Optional<MvccSnapshot> snapshot) {
        return Maps.newHashMap(getNameToPartitionItems(snapshot));
    }

    @Override
    public PartitionType getPartitionType(Optional<MvccSnapshot> snapshot) {
        if (isPartitionInvalid(snapshot)) {
            return PartitionType.UNPARTITIONED;
        }
        return getPartitionColumns(snapshot).size() > 0 ? PartitionType.LIST : PartitionType.UNPARTITIONED;
    }

    @Override
    public Set<String> getPartitionColumnNames(Optional<MvccSnapshot> snapshot) {
        return getPartitionColumns(snapshot).stream()
                .map(c -> c.getName().toLowerCase()).collect(Collectors.toSet());
    }

    @Override
    public List<Column> getPartitionColumns(Optional<MvccSnapshot> snapshot) {
        if (isPartitionInvalid(snapshot)) {
            return Collections.emptyList();
        }
        return getPaimonSchemaCacheValue(snapshot).getPartitionColumns();
    }

    public boolean isPartitionInvalid(Optional<MvccSnapshot> snapshot) {
        PaimonSnapshotCacheValue paimonSnapshotCacheValue = getOrFetchSnapshotCacheValue(snapshot);
        return paimonSnapshotCacheValue.getPartitionInfo().isPartitionInvalid();
    }

    @Override
    public MTMVSnapshotIf getPartitionSnapshot(String partitionName, MTMVRefreshContext context,
            Optional<MvccSnapshot> snapshot)
            throws AnalysisException {
        Partition paimonPartition = getOrFetchSnapshotCacheValue(snapshot).getPartitionInfo().getNameToPartition()
                .get(partitionName);
        if (paimonPartition == null) {
            throw new AnalysisException("can not find partition: " + partitionName);
        }
        return new MTMVTimestampSnapshot(paimonPartition.lastFileCreationTime());
    }

    @Override
    public MTMVSnapshotIf getTableSnapshot(MTMVRefreshContext context, Optional<MvccSnapshot> snapshot)
            throws AnalysisException {
        PaimonSnapshotCacheValue paimonSnapshot = getOrFetchSnapshotCacheValue(snapshot);
        return new MTMVSnapshotIdSnapshot(paimonSnapshot.getSnapshot().getSnapshotId());
    }

    public Map<String, Partition> getPartitionSnapshot(
            Optional<MvccSnapshot> snapshot) {
        return getOrFetchSnapshotCacheValue(snapshot).getPartitionInfo()
                .getNameToPartition();
    }

    @Override
    public boolean isPartitionColumnAllowNull() {
        // Paimon will write to the 'null' partition regardless of whether it is' null or 'null'.
        // The logic is inconsistent with Doris' empty partition logic, so it needs to return false.
        // However, when Spark creates Paimon tables, specifying 'not null' does not take effect.
        // In order to successfully create the materialized view, false is returned here.
        // The cost is that Paimon partition writes a null value, and the materialized view cannot detect this data.
        return true;
    }

    @Override
    public MvccSnapshot loadSnapshot(Optional<TableSnapshot> tableSnapshot, Optional<TableScanParams> scanParams) {
        return new PaimonMvccSnapshot(getPaimonSnapshotCacheValue(tableSnapshot, scanParams));
    }

    @Override
    public Map<String, PartitionItem> getNameToPartitionItems(Optional<MvccSnapshot> snapshot) {
        return getOrFetchSnapshotCacheValue(snapshot).getPartitionInfo().getNameToPartitionItem();
    }

    @Override
    public boolean supportsExternalMetadataPreload() {
        return true;
    }

    @Override
    public boolean supportsLatestSnapshotPreload() {
        return true;
    }

    @Override
    public boolean supportInternalPartitionPruned() {
        return true;
    }

    @Override
    public List<Column> getFullSchema() {
        return getPaimonSchemaCacheValue(MvccUtil.getSnapshotFromContext(this)).getSchema();
    }

    @Override
    public Optional<SchemaCacheValue> initSchema(SchemaCacheKey key) {
        makeSureInitialized();
        PaimonSchemaCacheKey paimonSchemaCacheKey = (PaimonSchemaCacheKey) key;
        try {
            Table table = ((PaimonExternalCatalog) getCatalog()).getPaimonTable(getOrBuildNameMapping());
            TableSchema tableSchema = ((DataTable) table).schemaManager().schema(paimonSchemaCacheKey.getSchemaId());
            List<DataField> columns = tableSchema.fields();
            List<Column> dorisColumns = Lists.newArrayListWithCapacity(columns.size());
            Set<String> partitionColumnNames = Sets.newHashSet(tableSchema.partitionKeys());
            List<Column> partitionColumns = Lists.newArrayList();
            for (DataField field : columns) {
                Column column = new Column(field.name().toLowerCase(),
                        PaimonUtil.paimonTypeToDorisType(field.type()), true, null, true, field.description(), true,
                        -1);
                PaimonUtil.updatePaimonColumnUniqueId(column, field);
                if (field.type().getTypeRoot() == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
                    column.setWithTZExtraInfo();
                }
                dorisColumns.add(column);
                if (partitionColumnNames.contains(field.name())) {
                    partitionColumns.add(column);
                }
            }
            return Optional.of(new PaimonSchemaCacheValue(dorisColumns, partitionColumns, tableSchema));
        } catch (Exception e) {
            throw new CacheException("failed to initSchema for: %s.%s.%s.%s",
                    null, getCatalog().getName(), key.getNameMapping().getLocalDbName(),
                    key.getNameMapping().getLocalTblName(),
                    paimonSchemaCacheKey.getSchemaId());
        }

    }

    private PaimonSchemaCacheValue getPaimonSchemaCacheValue(Optional<MvccSnapshot> snapshot) {
        PaimonSnapshotCacheValue snapshotCacheValue = getOrFetchSnapshotCacheValue(snapshot);
        return Env.getCurrentEnv().getExtMetaCacheMgr().getPaimonMetadataCache()
                .getPaimonSchemaCacheValue(getOrBuildNameMapping(), snapshotCacheValue.getSnapshot().getSchemaId());
    }

    private PaimonSnapshotCacheValue getOrFetchSnapshotCacheValue(Optional<MvccSnapshot> snapshot) {
        if (snapshot.isPresent()) {
            return ((PaimonMvccSnapshot) snapshot.get()).getSnapshotCacheValue();
        } else {
            return getPaimonSnapshotCacheValue(Optional.empty(), Optional.empty());
        }
    }

    @Override
    public List<SysTable> getSupportedSysTables() {
        makeSureInitialized();
        return SupportedSysTables.PAIMON_SUPPORTED_SYS_TABLES;
    }

    @Override
    public String getComment() {
        return paimonTable.comment().isPresent() ? paimonTable.comment().get() : "";
    }

    public Map<String, String> getTableProperties() {

        if (paimonTable instanceof DataTable) {
            DataTable dataTable = (DataTable) paimonTable;
            Map<String, String> properties = new LinkedHashMap<>(dataTable.coreOptions().toMap());

            if (!dataTable.primaryKeys().isEmpty()) {
                properties.put(CoreOptions.PRIMARY_KEY.key(), String.join(",", dataTable.primaryKeys()));
            }

            return properties;
        } else {
            return Collections.emptyMap();
        }
    }

    @Override
    public boolean isPartitionedTable() {
        makeSureInitialized();
        return !paimonTable.partitionKeys().isEmpty();
    }
}
