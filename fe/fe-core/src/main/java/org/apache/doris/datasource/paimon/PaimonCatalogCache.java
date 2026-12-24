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
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogUtils;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.partition.Partition;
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
import java.util.concurrent.ExecutorService;
import java.util.function.Predicate;

/** Opt-in caches for a single Paimon catalog. Old statements keep their original table generation. */
final class PaimonCatalogCache {
    private static final String TABLE_TTL = "meta.cache.paimon.table.ttl-second";
    private static final String SNAPSHOT_TTL = "meta.cache.paimon.snapshot.ttl-second";
    private static final String SCHEMA_TTL = "meta.cache.paimon.schema.ttl-second";
    private static final List<String> TTL_KEYS = ImmutableList.of(TABLE_TTL, SNAPSHOT_TTL, SCHEMA_TTL);

    private final Catalog client;
    private final Map<String, String> properties;
    private final String catalogType;
    private final ExecutionAuthenticator authenticator;
    private final LoadingCache<NameMapping, TableEntry> tables;
    private final LoadingCache<TableEntry, PaimonSnapshotCacheValue> snapshots;
    private final LoadingCache<Pair<TableEntry, Long>, PaimonSchemaCacheValue> schemas;

    static boolean isTtlKey(String key) {
        return TTL_KEYS.contains(key);
    }

    static boolean configured(Map<String, String> properties) {
        return TTL_KEYS.stream().anyMatch(properties::containsKey);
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
                .buildCache(new CacheLoader<NameMapping, TableEntry>() {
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
                }, executor);
        snapshots = tables == null || snapshotTtl == 0 ? null
                : factory(snapshotTtl, Config.max_external_table_cache_num, true, ticker)
                        .buildCache(this::loadSnapshot, executor);
        // A schema id is immutable within a table generation.
        schemas = tables == null || schemaTtl == 0 ? null
                : factory(schemaTtl, Config.max_external_schema_cache_num, false, ticker)
                        .buildCache(key -> loadSchema(key.first, key.second), executor);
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
        return execute(name, () -> {
            Identifier identifier = Identifier.create(name.getRemoteDbName(), name.getRemoteTblName());
            // An SDK table hit must not silently extend the FE table TTL.
            client.invalidateTable(identifier);
            return client.getTable(identifier);
        });
    }

    private TableEntry entry(NameMapping name) {
        return tables == null ? new TableEntry(name) : tables.get(name);
    }

    Table getTable(NameMapping name) {
        return entry(name).table.get();
    }

    PaimonSnapshotCacheValue getSnapshot(NameMapping name) {
        TableEntry entry = entry(name);
        return snapshots == null ? loadSnapshot(entry) : snapshots.get(entry);
    }

    PaimonSchemaCacheValue getSchema(NameMapping name, long id) {
        return entry(name).schema(id);
    }

    private PaimonSchemaCacheValue loadSchema(TableEntry entry, long id) {
        return execute(entry.name, () -> {
            PaimonSchemaCacheValue value = PaimonExternalTable.loadSchema(entry.table.get(), id);
            value.validateSchema();
            return value;
        });
    }

    private PaimonSnapshotCacheValue loadSnapshot(TableEntry entry) {
        DataTable base = (DataTable) entry.table.get();
        return execute(entry.name, () -> {
            PaimonSnapshot pinned = capture(entry, base);
            return new PaimonSnapshotCacheValue(loadPartitions(entry, pinned), pinned);
        });
    }

    private PaimonSnapshot capture(TableEntry entry, DataTable base) {
        Table table = base;
        if (base instanceof FileStoreTable) {
            // A rollback and rewrite can reuse a snapshot file name. Never share the SDK's
            // path-keyed snapshot cache across observations or mutate the cached base table.
            FileStoreTable file = (FileStoreTable) base;
            FileStoreTable copy = file.copy(file.schema());
            copy.setSnapshotCache(Caffeine.newBuilder().maximumSize(1).build());
            table = copy;
        }
        Optional<Snapshot> latest = table.latestSnapshot();
        long id = latest.map(Snapshot::id).orElse(PaimonSnapshot.INVALID_SNAPSHOT_ID);
        TableSchema schema = base.schemaManager().latest().orElseThrow(
                () -> new IllegalStateException("Missing schema for " + entry.name));
        if (table instanceof FileStoreTable) {
            FileStoreTable file = (FileStoreTable) table;
            file = file.copy(schema.copy(file.schema().options()));
            table = latest.isPresent() ? file.copyWithoutTimeTravel(
                    Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), Long.toString(id))) : file;
        } else if (latest.isPresent()) {
            table = table.copy(Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), Long.toString(id)));
        }
        return new PaimonSnapshot(id, schema.id(), table, entry);
    }

    private PaimonPartitionInfo loadPartitions(TableEntry entry, PaimonSnapshot pinned) throws Exception {
        Table table = pinned.getTable();
        if (table.partitionKeys().isEmpty()) {
            return PaimonPartitionInfo.EMPTY;
        }
        List<Partition> partitions;
        if (table instanceof FileStoreTable && !PaimonExternalCatalog.PAIMON_REST.equals(catalogType)
                && ((FileStoreTable) table).coreOptions().tagToPartitionField() == null) {
            if (pinned.isEmptyAtCapture()) {
                return PaimonPartitionInfo.EMPTY;
            }
            partitions = CatalogUtils.listPartitionsFromFileSystem(table);
        } else {
            // REST and HMS tag mappings can define partitions independently of the file store.
            partitions = client.listPartitions(Identifier.create(entry.name.getRemoteDbName(),
                    entry.name.getRemoteTblName()));
        }
        return PaimonUtil.generatePartitionInfo(entry.schema(pinned.getSchemaId()).getPartitionColumns(), partitions);
    }

    void invalidate(Predicate<NameMapping> matches) {
        if (tables != null) {
            tables.asMap().keySet().removeIf(matches);
        }
        if (snapshots != null) {
            snapshots.asMap().keySet().removeIf(entry -> matches.test(entry.name));
        }
        if (schemas != null) {
            schemas.asMap().keySet().removeIf(key -> matches.test(key.first.name));
        }
    }

    // Identity equality intentionally separates same-name tables after refresh, expiry or recreation.
    final class TableEntry {
        private final NameMapping name;
        private final Supplier<Table> table;

        private TableEntry(NameMapping name) {
            this.name = name;
            this.table = Suppliers.memoize(() -> loadTable(name));
        }

        PaimonSchemaCacheValue schema(long id) {
            return schemas == null ? loadSchema(this, id) : schemas.get(Pair.of(this, id));
        }
    }
}
