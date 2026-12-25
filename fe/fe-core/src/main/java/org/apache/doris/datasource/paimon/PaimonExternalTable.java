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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.partition.Partition;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeRoot;

import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Collectors;

public class PaimonExternalTable extends ExternalTable implements MTMVRelatedTableIf, MTMVBaseTableIf, MvccTable {

    private static final Logger LOG = LogManager.getLogger(PaimonExternalTable.class);

    private final Table legacyTable;

    public PaimonExternalTable(long id, String name, String remoteName, PaimonExternalCatalog catalog,
            PaimonExternalDatabase db) {
        super(id, name, remoteName, catalog, db, TableType.PAIMON_EXTERNAL_TABLE);
        this.legacyTable = catalog.hasPaimonCacheTtl() ? null : catalog.getPaimonTable(getOrBuildNameMapping());
    }

    public boolean usesCatalogCacheTtl() {
        return ((PaimonExternalCatalog) getCatalog()).hasPaimonCacheTtl();
    }

    private Table baseTable() {
        return usesCatalogCacheTtl()
                ? ((PaimonExternalCatalog) getCatalog()).getPaimonTable(getOrBuildNameMapping()) : legacyTable;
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
            PaimonCatalogCache cache = ((PaimonExternalCatalog) catalog).configuredCache();
            if (cache != null) {
                return cache.getVersionedSnapshot(getOrBuildNameMapping(), tableSnapshot, scanParams);
            }
            Table paimonTable = legacyTable;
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
            Table paimonTable = baseTable();
            try {
                String branch = PaimonUtil.resolvePaimonBranch(scanParams.get(), paimonTable);
                PaimonCatalogCache cache = ((PaimonExternalCatalog) catalog).configuredCache();
                if (cache != null) {
                    return cache.getBranchSnapshot(getOrBuildNameMapping(), branch);
                }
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
            PaimonSnapshotCacheValue value = Env.getCurrentEnv().getExtMetaCacheMgr().getPaimonMetadataCache()
                    .getPaimonSnapshot(this, scanParams.isPresent() && scanParams.get().incrementalRead());
            PaimonCatalogCache.TableEntry owner = value.getSnapshot().getOwner();
            if (owner != null && owner.isUncached()) {
                // With table TTL zero the raw schema is loaded on every capture. A later
                // column conversion by this statement must not advance UPDATE_TIME again.
                recordSchemaLoad(System.currentTimeMillis());
            } else if (owner != null && owner.isCurrent()) {
                recordSchemaLoad(value.getSchemaLoadedAtMillis());
            }
            return value;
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

    @VisibleForTesting
    @Override
    protected ExternalRowCountCache getRowCountCache() {
        return super.getRowCountCache();
    }

    /** Load the same table-level estimate as getRowCount(), independently of the scan snapshot. */
    public void preloadRowCount(StatementContext statement, boolean sync) {
        if (statement.hasPreloadedRowCount(this)) {
            return;
        }
        try {
            makeSureInitialized();
        } catch (Exception e) {
            LOG.warn("Failed to initialize table {}.{}.{} during row count preload",
                    catalog.getName(), dbName, name, e);
            statement.putPreloadedRowCount(this, OptionalLong.of(UNKNOWN_ROW_COUNT));
            return;
        }
        // A scan may still be eliminated. Leave a deferred validation error for the scan to report.
        MvccSnapshot snapshot = statement.getSnapshot(this).orElse(null);
        if (snapshot instanceof PaimonMvccSnapshot && ((PaimonMvccSnapshot) snapshot).hasValidationFailure()) {
            statement.putPreloadedRowCount(this, OptionalLong.of(UNKNOWN_ROW_COUNT));
            return;
        }
        long resolvedDbId = db != null ? db.getId() : dbId;
        statement.putPreloadedRowCount(this, getRowCountCache().getOrLoadRowCount(
                catalog.getId(), resolvedDbId, id, sync));
    }

    @Override
    public long fetchRowCount() {
        makeSureInitialized();
        long rowCount = 0;
        List<Split> splits = baseTable().newReadBuilder().newScan().plan().splits();
        for (Split split : splits) {
            rowCount += split.rowCount();
        }
        if (rowCount == 0) {
            LOG.info("Paimon table {} row count is 0, return -1", name);
        }
        return rowCount > 0 ? rowCount : UNKNOWN_ROW_COUNT;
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
        return new PaimonMvccSnapshot(getPaimonSnapshotCacheValue(tableSnapshot, scanParams).forStatement());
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
            return Optional.of(loadSchema(table, paimonSchemaCacheKey.getSchemaId()));
        } catch (Exception e) {
            throw new CacheException("failed to initSchema for: %s.%s.%s.%s",
                    null, getCatalog().getName(), key.getNameMapping().getLocalDbName(),
                    key.getNameMapping().getLocalTblName(),
                    paimonSchemaCacheKey.getSchemaId());
        }
    }

    static PaimonSchemaCacheValue loadSchema(Table table, long id) {
        return loadSchema(((DataTable) table).schemaManager().schema(id));
    }

    static PaimonSchemaCacheValue loadSchema(TableSchema tableSchema) {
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
        return new PaimonSchemaCacheValue(dorisColumns, partitionColumns, tableSchema);
    }

    private PaimonSchemaCacheValue getPaimonSchemaCacheValue(Optional<MvccSnapshot> snapshot) {
        PaimonSnapshotCacheValue snapshotCacheValue = getOrFetchSnapshotCacheValue(snapshot);
        PaimonSnapshot pinned = snapshotCacheValue.getSnapshot();
        return getSchemaForSnapshot(pinned, pinned.getSchemaId());
    }

    public PaimonSchemaCacheValue getSchemaForSnapshot(PaimonSnapshot pinned, long id) {
        return getSchemaForSnapshot(pinned, id, null);
    }

    public PaimonSchemaCacheValue getSchemaForSnapshot(PaimonSnapshot pinned, long id, TableScanParams scanParams) {
        boolean captured = pinned != null && pinned.getOwner() != null;
        PaimonSchemaCacheValue value = captured ? pinned.schema(id, scanParams != null && scanParams.incrementalRead())
                : Env.getCurrentEnv().getExtMetaCacheMgr().getPaimonMetadataCache()
                        .getPaimonSchemaCacheValue(getOrBuildNameMapping(), id);
        // Old or statement-local handles do not own the active table's UPDATE_TIME.
        if (captured ? pinned.getOwner().isCurrent() : usesCatalogCacheTtl()) {
            recordSchemaLoad(value.getLoadedAtMillis());
        }
        return value;
    }

    private void recordSchemaLoad(long loadedAtMillis) {
        if (loadedAtMillis <= schemaUpdateTime) {
            return;
        }
        synchronized (this) {
            schemaUpdateTime = Math.max(schemaUpdateTime, loadedAtMillis);
        }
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
        return baseTable().comment().orElse("");
    }

    // A cached name can outlive the remote table. Only this condition is safe to skip
    // during enumeration. Keep permission, transport and other load failures visible.
    public Optional<String> getCommentForTableStatus() {
        try {
            return Optional.of(getComment());
        } catch (CacheException e) {
            if (ExceptionUtils.indexOfType(e, Catalog.TableNotExistException.class) >= 0) {
                return Optional.empty();
            }
            throw e;
        }
    }

    public Map<String, String> getTableProperties() {

        Table paimonTable = baseTable();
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
        return !baseTable().partitionKeys().isEmpty();
    }
}
