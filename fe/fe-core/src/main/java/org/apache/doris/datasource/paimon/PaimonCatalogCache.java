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
import org.apache.doris.common.CacheFactory;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.datasource.CacheException;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.NameMapping;

import com.github.benmanes.caffeine.cache.CacheLoader;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.benmanes.caffeine.cache.Ticker;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.Striped;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.CachingCatalog;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogUtils;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.partition.Partition;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Caffeine;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.locks.Lock;
import java.util.function.Predicate;

/** Opt-in caches for a single Paimon catalog. Old statements keep their original table generation. */
final class PaimonCatalogCache {
    // Multiple FE generations can share the same SDK cache. Never take these locks in
    // REFRESH, a removal listener or while holding the catalog's initialization monitor.
    private static final Striped<Lock> SDK_TABLE_LOCKS = Striped.lazyWeakLock(65536);

    private static final String TABLE_TTL = "meta.cache.paimon.table.ttl-second";
    private static final String SNAPSHOT_TTL = "meta.cache.paimon.snapshot.ttl-second";
    private static final String SCHEMA_TTL = "meta.cache.paimon.schema.ttl-second";
    private static final List<String> TTL_KEYS = ImmutableList.of(TABLE_TTL, SNAPSHOT_TTL, SCHEMA_TTL);

    private final Catalog client;
    private volatile boolean retired;
    private final Map<String, String> properties;
    private final String catalogType;
    private final ExecutionAuthenticator authenticator;
    private final LoadingCache<NameMapping, TableEntry> tables;
    private final LoadingCache<TableEntry, PaimonSnapshotCacheValue> snapshots;
    private final LoadingCache<Pair<TableEntry, Long>, PaimonSchemaCacheValue> schemas;

    static boolean isTtlKey(String key) {
        return TTL_KEYS.contains(key);
    }

    static void validate(Map<String, String> properties) throws DdlException {
        for (String key : TTL_KEYS) {
            if (properties.containsKey(key)) {
                String value = properties.get(key);
                try {
                    if (Long.parseLong(value) >= -1) {
                        continue;
                    }
                } catch (NumberFormatException ignored) {
                    // Report the property name for both malformed and out-of-range values.
                }
                throw new DdlException("Invalid " + key + ": expected an integer >= -1, got " + value);
            }
        }
    }

    PaimonCatalogCache(Catalog client, String catalogType, ExecutionAuthenticator authenticator,
            Map<String, String> properties, ExecutorService executor, Ticker ticker) {
        this.properties = properties;
        this.client = client;
        this.catalogType = catalogType;
        this.authenticator = authenticator;
        long tableTtl = ttl(properties, TABLE_TTL, Config.external_cache_expire_time_seconds_after_access);
        long snapshotTtl = ttl(properties, SNAPSHOT_TTL, tableTtl);
        long schemaTtl = ttl(properties, SCHEMA_TTL, ttl(properties, ExternalCatalog.SCHEMA_CACHE_TTL_SECOND,
                Config.external_cache_expire_time_seconds_after_access));
        // No published table generation means neither of its derived entries can be reused.
        tables = tableTtl == 0 ? null : factory(tableTtl, Config.max_external_table_cache_num, true, ticker)
                .buildCacheWithAsyncRemovalListener(new CacheLoader<NameMapping, TableEntry>() {
                    @Override
                    public TableEntry load(NameMapping name) {
                        // Publish the generation before SDK I/O. REFRESH can retire an in-flight
                        // first load without waiting for HMS or allowing that load to repopulate the cache.
                        return new TableEntry(name);
                    }

                    @Override
                    public TableEntry reload(NameMapping name, TableEntry oldValue) {
                        TableEntry next = new TableEntry(name);
                        next.table.get();
                        return next;
                    }
                }, (name, entry, cause) -> retire(entry), executor);
        snapshots = tables == null || snapshotTtl == 0 ? null
                : factory(snapshotTtl, Config.max_external_table_cache_num, true, ticker)
                        .buildCache(this::loadSnapshot, executor);
        // A schema id is immutable within a table generation.
        schemas = tables == null || schemaTtl == 0 ? null
                : factory(schemaTtl, Config.max_external_schema_cache_num, false, ticker)
                        .buildCacheWithAsyncRemovalListener(key -> key.first.cacheSchema(key.second, null),
                                (key, value, cause) -> key.first.cachedSchemas.remove(key.second, value), executor);
    }

    boolean matches(Catalog client, Map<String, String> properties) {
        return this.client == client && this.properties == properties;
    }

    private static long ttl(Map<String, String> properties, String key, long fallback) {
        String value = properties.get(key);
        return value == null ? fallback : Long.parseLong(value);
    }

    private static CacheFactory factory(long ttl, long capacity, boolean refresh, Ticker ticker) {
        return new CacheFactory(ttl < 0 ? OptionalLong.empty() : OptionalLong.of(ttl),
                refresh && Config.external_cache_refresh_time_minutes > 0
                        ? OptionalLong.of(Config.external_cache_refresh_time_minutes * 60L) : OptionalLong.empty(),
                capacity, true, ticker);
    }

    private <T> T execute(NameMapping name, Callable<T> task) {
        try {
            return authenticator.execute(task);
        } catch (Exception e) {
            throw new CacheException("Failed to load Paimon metadata for %s: %s", e, name, e.getMessage());
        }
    }

    private Table loadTable(NameMapping name) {
        Identifier identifier = Identifier.create(name.getRemoteDbName(), name.getRemoteTblName());
        return execute(name, () -> readSdkTable(client, identifier, true));
    }

    static Table readSdkTable(Catalog client, Identifier identifier, boolean reload)
            throws Catalog.TableNotExistException, InterruptedException {
        // PrivilegedCatalog does not forward invalidateTable in Paimon 1.1.1. Always
        // perform the read through the original client so its checks remain in force.
        Catalog layer = client;
        while (layer instanceof DelegateCatalog && !(layer instanceof CachingCatalog)) {
            layer = ((DelegateCatalog) layer).wrapped();
        }
        if (!(layer instanceof CachingCatalog)) {
            return client.getTable(identifier);
        }
        // CachingCatalog uses getIfPresent -> remote load -> put. A preceding miss must
        // finish its put before we invalidate, including misses initiated by tableExist.
        // System table reads also populate the origin table's cache entry.
        Identifier key = identifier.isSystemTable() ? new Identifier(identifier.getDatabaseName(),
                identifier.getTableName(), identifier.getBranchName()) : identifier;
        Lock lock = SDK_TABLE_LOCKS.get(Pair.of(layer, key));
        lock.lockInterruptibly();
        try {
            if (reload) {
                layer.invalidateTable(key);
            }
            return client.getTable(identifier);
        } finally {
            lock.unlock();
        }
    }

    private TableEntry entry(NameMapping name) {
        if (tables == null || retired) {
            return new TableEntry(name);
        }
        TableEntry entry = tables.get(name);
        if (retired) {
            tables.asMap().remove(name, entry);
        }
        return entry;
    }

    Table getTable(NameMapping name) {
        return entry(name).table.get();
    }

    PaimonSnapshotCacheValue getSnapshot(NameMapping name) {
        return getSnapshot(name, false);
    }

    PaimonSnapshotCacheValue getSnapshot(NameMapping name, boolean incremental) {
        TableEntry entry = entry(name);
        // The SDK scans an explicit interval independently of scan.snapshot-id. Bind its
        // columns and partitions to a fresh observation, not a cached ordinary scan.
        PaimonSnapshotCacheValue value = incremental || snapshots == null || retired
                ? loadSnapshot(entry) : snapshots.get(entry);
        TableEntry owner = value.getSnapshot().getOwner();
        if (tables != null && owner != entry) {
            // A same-name replacement was detected on the snapshot path. Publish only after
            // leaving the snapshot loader, and never overwrite a concurrent REFRESH.
            tables.asMap().replace(name, entry, owner);
        }
        if (snapshots != null && !entry.isCurrent()) {
            snapshots.asMap().remove(entry, value);
        }
        return value;
    }

    PaimonSchemaCacheValue getSchema(NameMapping name, long id) {
        return entry(name).schema(id);
    }

    private PaimonSchemaCacheValue loadSchema(TableEntry entry, long id, TableSchema captured) {
        return execute(entry.name, () -> {
            TableSchema schema = captured;
            if (captured == null || id != captured.id()) {
                SchemaManager manager = ((DataTable) entry.table.get()).schemaManager();
                schema = manager.schema(id);
                // A retained table still points at the same path after DROP + CREATE. Validate
                // the generation AFTER reading a file schema, before publishing its column map.
                TableSchema anchor = captured == null ? entry.observedSchema : captured;
                if (anchor != null && id != anchor.id() && !anchor.equals(manager.schema(anchor.id()))) {
                    throw new IllegalStateException("Paimon table changed while reading historical schema " + id);
                }
            }
            PaimonSchemaCacheValue value = PaimonExternalTable.loadSchema(schema);
            value.validateSchema();
            return value;
        });
    }

    private PaimonSnapshotCacheValue loadSnapshot(TableEntry entry) {
        return execute(entry.name, () -> loadPartitions(capture(entry, null)));
    }

    PaimonSnapshotCacheValue getVersionedSnapshot(NameMapping name, Optional<TableSnapshot> querySnapshot,
            Optional<TableScanParams> scanParams) {
        TableEntry entry = entry(name);
        return execute(name, () -> {
            DataTable table = isolatedTable((DataTable) entry.table.get());
            Snapshot selected = PaimonUtil.getPaimonSnapshot(table, querySnapshot, scanParams);
            TableSchema schema = table.schemaManager().schema(selected.schemaId());
            // A historical version can differ from the current table, or reuse ids after
            // DROP + CREATE. Only share file schemas when the captured generation matches.
            TableEntry owner = entry.observeSchema(table, schema) != null ? entry : new TableEntry(name, table);
            PaimonSnapshot pinned;
            if (table instanceof FileStoreTable
                    && !table.options().containsKey(CoreOptions.SCAN_FALLBACK_BRANCH.key())) {
                // Use the schema already read above instead of reopening its path during time travel.
                FileStoreTable file = (FileStoreTable) table;
                pinned = pin(owner, file.copy(schema.copy(file.schema().options())), selected.id(), schema);
            } else {
                // The SDK maps a main snapshot to the fallback branch by timestamp.
                Table selectedTable = table.copy(Collections.singletonMap(
                        CoreOptions.SCAN_SNAPSHOT_ID.key(), Long.toString(selected.id())));
                pinned = new PaimonSnapshot(selected.id(), schema, selectedTable, owner, false);
            }
            return new PaimonSnapshotCacheValue(PaimonPartitionInfo.EMPTY, pinned);
        });
    }

    PaimonSnapshotCacheValue getBranchSnapshot(NameMapping name, String branch) {
        return execute(name, () -> {
            // Branch schema ids are independent of main. Keep the branch handle local to
            // the statement so a historical file lookup cannot hit main's schema cache.
            Identifier id = new Identifier(name.getRemoteDbName(), name.getRemoteTblName(), branch);
            Table table = readSdkTable(client, id, tables == null);
            PaimonSnapshot pinned = capture(new TableEntry(name, table), id);
            return new PaimonSnapshotCacheValue(PaimonPartitionInfo.EMPTY, pinned);
        });
    }

    private DataTable isolatedTable(DataTable base) {
        if (base instanceof FileStoreTable) {
            // A rollback and rewrite can reuse a snapshot file name. Never share the SDK's
            // path-keyed snapshot cache across observations or mutate the cached base table.
            FileStoreTable file = (FileStoreTable) base;
            // copy(TableSchema) applies main's options to both sides of a fallback table
            // in Paimon 1.1.1. An options copy retains each branch's own handle.
            FileStoreTable copy = file.options().containsKey(CoreOptions.SCAN_FALLBACK_BRANCH.key())
                    ? file.copyWithoutTimeTravel(Collections.emptyMap()) : file.copy(file.schema());
            copy.setSnapshotCache(Caffeine.newBuilder().maximumSize(1).build());
            return copy;
        }
        return base;
    }

    private PaimonSnapshot capture(TableEntry entry, Identifier branch)
            throws Catalog.TableNotExistException, InterruptedException {
        NameMapping name = entry.name;
        // Reopen the same branch once if the SDK handle predates the observed schema.
        for (int attempt = 0; attempt < 2; attempt++) {
            if (attempt > 0) {
                entry = branch == null ? new TableEntry(name)
                        : new TableEntry(name, readSdkTable(client, branch, true));
            }
            DataTable base = (DataTable) entry.table.get();
            Table table = isolatedTable(base);
            long id = table.latestSnapshot().map(Snapshot::id).orElse(PaimonSnapshot.INVALID_SNAPSHOT_ID);
            TableSchema latest = base.schemaManager().latest().orElseThrow(
                    () -> new IllegalStateException("Missing schema for " + name));
            TableSchema schema = entry.observeSchema(base, latest);
            if (schema != null) {
                return pin(entry, table, id, schema);
            }
        }
        throw new IllegalStateException("Paimon table changed during reload: " + name);
    }

    private PaimonSnapshot pin(TableEntry entry, Table table, long id, TableSchema schema) {
        long scanId = id;
        if (id == PaimonSnapshot.INVALID_SNAPSHOT_ID && table instanceof FileStoreTable) {
            String fallback = table.options().get(CoreOptions.SCAN_FALLBACK_BRANCH.key());
            if (fallback != null && !fallback.trim().isEmpty()) {
                // An empty main branch can still serve committed fallback partitions. Pin
                // only that branch so a concurrent first main commit cannot join this scan.
                FileStoreTable file = (FileStoreTable) table;
                file.newScan(); // Validate main/fallback schema compatibility before switching.
                table = file.switchToBranch(fallback);
                scanId = table.latestSnapshot().map(Snapshot::id).orElse(PaimonSnapshot.INVALID_SNAPSHOT_ID);
            }
        }
        boolean empty = scanId == PaimonSnapshot.INVALID_SNAPSHOT_ID;
        if (!empty) {
            Map<String, String> options = Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(),
                    Long.toString(scanId));
            table = table instanceof FileStoreTable ? ((FileStoreTable) table).copyWithoutTimeTravel(options)
                    : table.copy(options);
        }
        // The main id remains the version reported to MTMV, even for a fallback-only scan.
        return new PaimonSnapshot(id, schema, table, entry, empty);
    }

    private PaimonSnapshotCacheValue loadPartitions(PaimonSnapshot pinned) throws Exception {
        TableEntry entry = pinned.getOwner();
        Table table = pinned.getTable();
        if (table.partitionKeys().isEmpty()) {
            return new PaimonSnapshotCacheValue(PaimonPartitionInfo.EMPTY, pinned);
        }
        List<Partition> partitions;
        if (table instanceof FileStoreTable && !PaimonExternalCatalog.PAIMON_REST.equals(catalogType)
                && ((FileStoreTable) table).coreOptions().tagToPartitionField() == null) {
            if (pinned.isEmptyAtCapture()) {
                return new PaimonSnapshotCacheValue(PaimonPartitionInfo.EMPTY, pinned);
            }
            partitions = CatalogUtils.listPartitionsFromFileSystem(table);
        } else {
            // REST and HMS tag mappings can define partitions independently of the file store.
            partitions = client.listPartitions(Identifier.create(entry.name.getRemoteDbName(),
                    entry.name.getRemoteTblName()));
        }
        PaimonSchemaCacheValue schema = pinned.schema(pinned.getSchemaId(), false);
        PaimonPartitionInfo info = PaimonUtil.generatePartitionInfo(schema.getPartitionColumns(), partitions);
        return new PaimonSnapshotCacheValue(info, pinned, schema.getLoadedAtMillis());
    }

    void invalidate(Predicate<NameMapping> matches) {
        if (tables != null) {
            tables.asMap().keySet().removeIf(matches);
        }
    }

    void retire() {
        // Prepared statements may retain an owner after DROP/ALTER. Do not wait for in-flight
        // SDK calls. Such loads check the flag again after publishing their result.
        retired = true;
        if (tables != null) {
            tables.invalidateAll();
        }
        if (snapshots != null) {
            snapshots.asMap().forEach((key, value) -> snapshots.asMap().remove(key, value));
        }
        if (schemas != null) {
            schemas.asMap().forEach((key, value) -> schemas.asMap().remove(key, value));
        }
    }

    private void retire(TableEntry entry) {
        // A removal notification can lag behind the next generation. Only clean the
        // removed owner. In-flight misses recheck ownership after publication themselves.
        if (snapshots != null && snapshots.policy().getIfPresentQuietly(entry) != null) {
            snapshots.invalidate(entry);
        }
        if (schemas != null) {
            entry.cachedSchemas.forEach((id, value) -> schemas.asMap().remove(Pair.of(entry, id), value));
        }
    }

    // Identity equality intentionally separates same-name tables after refresh, expiry or recreation.
    final class TableEntry {
        private final NameMapping name;
        private final Supplier<Table> table;
        // Index only this owner's cached versions. Value-conditional removals keep a delayed
        // eviction from dropping the index for a later load of the same schema id.
        private final ConcurrentMap<Long, PaimonSchemaCacheValue> cachedSchemas = new ConcurrentHashMap<>();
        private volatile TableSchema observedSchema;

        private TableEntry(NameMapping name) {
            this.name = name;
            this.table = Suppliers.memoize(() -> loadTable(name));
        }

        private TableEntry(NameMapping name, Table selectedTable) {
            this.name = name;
            this.table = () -> selectedTable;
        }

        boolean isUncached() {
            return tables == null;
        }

        boolean isCurrent() {
            return !retired && tables != null && tables.policy().getIfPresentQuietly(name) == this;
        }

        private synchronized TableSchema observeSchema(DataTable base, TableSchema schema) {
            // A rollback or same-path recreation can reuse a schema id before the table TTL
            // expires. Compare raw schemas, excluding SDK-injected options on the base handle.
            TableSchema previous = observedSchema;
            if (previous == null && base instanceof FileStoreTable) {
                previous = ((FileStoreTable) base).schema().copy(schema.options());
            }
            // Even a higher id may belong to a recreated table with different historical
            // file schemas. Reopen once on schema evolution, never on a data-only append.
            if (previous != null) {
                if (schema.id() != previous.id() || !schema.equals(previous)) {
                    return null;
                }
                // Reuse the raw schema so repeated lookups in this statement compare by identity.
                schema = previous;
            }
            // A historical scan may have populated this id before the first latest lookup.
            PaimonSchemaCacheValue cached = cachedSchemas.get(schema.id());
            if (cached != null && !schema.equals(cached.getTableSchema())) {
                return null;
            }
            observedSchema = schema;
            return schema;
        }

        private PaimonSchemaCacheValue cacheSchema(long id, TableSchema captured) {
            PaimonSchemaCacheValue value = loadSchema(this, id, captured);
            cachedSchemas.put(id, value);
            return value;
        }

        PaimonSchemaCacheValue schema(long id) {
            return schema(id, null);
        }

        PaimonSchemaCacheValue schema(long id, TableSchema captured) {
            // A newer incremental file must be checked against this capture's schema
            // even if another scan has already cached the requested id.
            if (schemas == null || !isCurrent() || (captured != null && id > captured.id())) {
                return loadSchema(this, id, captured);
            }
            Pair<TableEntry, Long> key = Pair.of(this, id);
            PaimonSchemaCacheValue value = captured == null ? schemas.get(key)
                    : schemas.get(key, ignored -> cacheSchema(id, captured));
            if (!isCurrent()) {
                schemas.asMap().remove(key, value);
            }
            // A history lookup may have filled the same id from a recreated table after
            // this statement captured its schema. Never give that value to the old reader.
            if (captured != null && id == captured.id() && !captured.equals(value.getTableSchema())) {
                return loadSchema(this, id, captured);
            }
            return value;
        }
    }
}
