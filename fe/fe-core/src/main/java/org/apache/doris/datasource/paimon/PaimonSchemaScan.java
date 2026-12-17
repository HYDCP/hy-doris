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

import org.apache.doris.datasource.ExternalSchemaCache;
import org.apache.doris.datasource.NameMapping;

import org.apache.paimon.AppendOnlyFileStore;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.KeyValueFileStore;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.mergetree.compact.LookupMergeFunction;
import org.apache.paimon.mergetree.compact.MergeFunctionFactory;
import org.apache.paimon.schema.KeyValueFieldsExtractor;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.table.PrimaryKeyTableUtils;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.SnapshotManager;

import java.util.Objects;

/**
 * Paimon 1.1.1 binds SchemaManager when constructing the file store. Use a scan-local store
 * with the same options and delegate metadata factories to preserve Paimon's own caches.
 * This view is only for FE split planning, never for serialization, commits or catalog caching.
 */
public final class PaimonSchemaScan {
    private PaimonSchemaScan() {
    }

    public static Table forPlanning(PaimonSnapshot snapshot, NameMapping mapping, ExternalSchemaCache cache) {
        Table table = snapshot.getTable();
        Table owner = snapshot.getCatalogTable();
        if (owner == null || snapshot.getSnapshotId() == PaimonSnapshot.INVALID_SNAPSHOT_ID
                || owner.getClass() != table.getClass()
                || (table.getClass() != PrimaryKeyFileStoreTable.class
                        && table.getClass() != AppendOnlyFileStoreTable.class)) {
            return table;
        }
        FileStoreTable pinned = (FileStoreTable) table;
        CoreOptions options = pinned.coreOptions();
        if (!Objects.equals(options.branch(), CoreOptions.BRANCH.defaultValue())
                || options.startupMode() != CoreOptions.StartupMode.FROM_SNAPSHOT
                || !Objects.equals(options.scanSnapshotId(), snapshot.getSnapshotId())
                || options.toConfiguration().get(CoreOptions.STREAM_SCAN_MODE) != CoreOptions.StreamScanMode.NONE
                || options.scanTagName() != null
                || table.options().containsKey(CoreOptions.SCAN_FALLBACK_BRANCH.key())) {
            return table;
        }

        SchemaManager manager = new SchemaManager(pinned.fileIO(), pinned.location(), options.branch()) {
            @Override
            public TableSchema schema(long id) {
                // A drop/recreate can reuse a schema id and name. Never prune files using another
                // catalog table's schema, and never invoke the catalog loader on a planning worker.
                return cache.getSchemaValueIfPresent(new PaimonSchemaCacheKey(mapping, id))
                        .filter(PaimonSchemaCacheValue.class::isInstance)
                        .map(PaimonSchemaCacheValue.class::cast)
                        .filter(value -> value.isFrom(owner))
                        .map(PaimonSchemaCacheValue::getTableSchema)
                        .filter(schema -> schema.id() == id)
                        .orElseGet(() -> super.schema(id));
            }
        };
        return pinned instanceof PrimaryKeyFileStoreTable
                ? primaryKey((PrimaryKeyFileStoreTable) pinned, manager)
                : appendOnly((AppendOnlyFileStoreTable) pinned, manager);
    }

    private static FileStoreTable primaryKey(PrimaryKeyFileStoreTable table, SchemaManager manager) {
        KeyValueFileStore original = table.store();
        TableSchema schema = table.schema();
        CoreOptions options = table.coreOptions();
        KeyValueFieldsExtractor extractor = PrimaryKeyTableUtils.PrimaryKeyFieldsExtractor.EXTRACTOR;
        MergeFunctionFactory<KeyValue> merge = PrimaryKeyTableUtils.createMergeFunctionFactory(schema, extractor);
        if (options.needLookup()) {
            merge = LookupMergeFunction.wrap(merge);
        }
        KeyValueFileStore store = new KeyValueFileStore(table.fileIO(), manager, schema,
                schema.crossPartitionUpdate(), options, schema.logicalPartitionType(),
                PrimaryKeyTableUtils.addKeyNamePrefix(schema.logicalBucketKeyType()),
                new RowType(extractor.keyFields(schema)), schema.logicalRowType(), extractor, merge,
                table.name(), table.catalogEnvironment()) {
            @Override
            public SnapshotManager snapshotManager() {
                return original.snapshotManager();
            }

            @Override
            protected ManifestFile.Factory manifestFileFactory(boolean forWrite) {
                if (forWrite) {
                    throw new UnsupportedOperationException("Read-only Paimon scan");
                }
                return original.manifestFileFactory();
            }

            @Override
            protected ManifestList.Factory manifestListFactory(boolean forWrite) {
                if (forWrite) {
                    throw new UnsupportedOperationException("Read-only Paimon scan");
                }
                return original.manifestListFactory();
            }

            @Override
            public IndexFileHandler newIndexFileHandler() {
                return original.newIndexFileHandler();
            }
        };
        return new PrimaryKeyFileStoreTable(table.fileIO(), table.location(), schema, table.catalogEnvironment()) {
            @Override
            public KeyValueFileStore store() {
                return store;
            }
        };
    }

    private static FileStoreTable appendOnly(AppendOnlyFileStoreTable table, SchemaManager manager) {
        AppendOnlyFileStore original = table.store();
        TableSchema schema = table.schema();
        AppendOnlyFileStore store = new AppendOnlyFileStore(table.fileIO(), manager, schema, table.coreOptions(),
                schema.logicalPartitionType(), schema.logicalBucketKeyType(), schema.logicalRowType().notNull(),
                table.name(), table.catalogEnvironment()) {
            @Override
            public SnapshotManager snapshotManager() {
                return original.snapshotManager();
            }

            @Override
            protected ManifestFile.Factory manifestFileFactory(boolean forWrite) {
                if (forWrite) {
                    throw new UnsupportedOperationException("Read-only Paimon scan");
                }
                return original.manifestFileFactory();
            }

            @Override
            protected ManifestList.Factory manifestListFactory(boolean forWrite) {
                if (forWrite) {
                    throw new UnsupportedOperationException("Read-only Paimon scan");
                }
                return original.manifestListFactory();
            }

            @Override
            public IndexFileHandler newIndexFileHandler() {
                return original.newIndexFileHandler();
            }
        };
        return new AppendOnlyFileStoreTable(table.fileIO(), table.location(), schema, table.catalogEnvironment()) {
            @Override
            public AppendOnlyFileStore store() {
                return store;
            }
        };
    }
}
