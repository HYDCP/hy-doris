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
import org.apache.doris.qe.SessionVariable;

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Caffeine;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.SegmentsCache;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class PaimonSchemaScanTest {
    @TempDir
    java.nio.file.Path directory;

    private final CountingFileIO io = new CountingFileIO();

    private static class CountingFileIO extends LocalFileIO {
        private final List<String> opened = new CopyOnWriteArrayList<>();

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            opened.add(path.getName());
            return super.newInputStream(path);
        }

        private void reset() {
            opened.clear();
        }
    }

    private void write(FileStoreTable table, GenericRow row) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite writer = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
            writer.write(row);
            commit.commit(writer.prepareCommit());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testSchemaEvolutionAndCacheIdentity(boolean primaryKey) throws Exception {
        SessionVariable variables = new SessionVariable();
        Assertions.assertFalse(variables.isEnablePaimonSchemaCacheReuse());
        variables.setEnablePaimonSchemaCacheReuse(true);
        SessionVariable forwarded = new SessionVariable();
        forwarded.setForwardedSessionVariables(variables.getForwardVariables());
        Assertions.assertTrue(forwarded.isEnablePaimonSchemaCacheReuse());
        Path path = new Path(directory.toString());
        Schema.Builder schema = Schema.newBuilder().column("part", DataTypes.INT()).column("id", DataTypes.INT())
                .column("v", DataTypes.INT()).partitionKeys("part").option("file.format", "avro");
        if (primaryKey) {
            schema.primaryKey("part", "id").option("bucket", "1");
        }
        SchemaManager manager = new SchemaManager(io, path);
        manager.createTable(schema.build());
        write(FileStoreTableFactory.create(io, path), GenericRow.of(2, 13, 4));
        manager.commitChanges(SchemaChange.addColumn("z", DataTypes.INT()));
        FileStoreTable table = FileStoreTableFactory.create(io, path);
        write(table, GenericRow.of(3, 15, 8, 105));
        table.setManifestCache(SegmentsCache.create(MemorySize.ofMebiBytes(16), 1L << 20));
        table.setSnapshotCache(Caffeine.newBuilder().maximumSize(8).build());
        table.snapshotManager().commitEarliestHint(1L);
        Table pinned = table.copy(Collections.singletonMap("scan.snapshot-id", "2"));
        PaimonSnapshot snapshot = new PaimonSnapshot(2, 1, pinned, table);
        NameMapping mapping = NameMapping.createForTest("db", "t");
        PaimonExternalCatalog catalog = Mockito.mock(PaimonExternalCatalog.class);
        Mockito.doReturn("catalog").when(catalog).getName();
        Mockito.doReturn(Collections.emptyMap()).when(catalog).getProperties();
        Mockito.doReturn(table).when(catalog).getPaimonTable(mapping);
        PaimonExternalTable external = Mockito.mock(PaimonExternalTable.class);
        Mockito.doReturn(mapping).when(external).getOrBuildNameMapping();
        Mockito.doReturn(catalog).when(external).getCatalog();
        Mockito.doCallRealMethod().when(external).initSchema(Mockito.any());
        Mockito.doAnswer(call -> external.initSchema(call.getArgument(0))).when(catalog).getSchema(Mockito.any());
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            ExternalSchemaCache cache = new ExternalSchemaCache(catalog, executor);
            io.reset();
            List<Split> expected = plan(pinned);
            Assertions.assertFalse(expected.isEmpty());
            Assertions.assertTrue(io.opened.contains("schema-0"), io.opened.toString());
            io.reset();
            Assertions.assertEquals(expected, plan(PaimonSchemaScan.forPlanning(snapshot, mapping, cache)));
            Assertions.assertTrue(io.opened.contains("schema-0"));
            Mockito.verify(catalog, Mockito.never()).getSchema(Mockito.any());

            PaimonSchemaCacheKey key = new PaimonSchemaCacheKey(mapping, 0);
            Assertions.assertTrue(cache.getSchemaValue(key).isPresent());
            io.reset();
            Assertions.assertEquals(expected, plan(PaimonSchemaScan.forPlanning(snapshot, mapping, cache)));
            Assertions.assertFalse(io.opened.contains("schema-0"), io.opened.toString());
            Assertions.assertFalse(io.opened.stream().anyMatch(name -> name.startsWith("manifest-")
                    || name.startsWith("snapshot-")), io.opened.toString());

            // Another catalog instance with the same name and schema id must never control pruning.
            Table different = FileStoreTableFactory.create(io, path);
            PaimonSnapshot replaced = new PaimonSnapshot(2, 1, pinned, different);
            io.reset();
            Assertions.assertEquals(expected, plan(PaimonSchemaScan.forPlanning(replaced, mapping, cache)));
            Assertions.assertTrue(io.opened.contains("schema-0"));
            cache.invalidateAll();
            io.reset();
            Assertions.assertEquals(expected, plan(PaimonSchemaScan.forPlanning(snapshot, mapping, cache)));
            Assertions.assertTrue(io.opened.contains("schema-0"));
            Mockito.verify(catalog, Mockito.times(1)).getSchema(Mockito.any());
            Assertions.assertSame(pinned, PaimonSchemaScan.forPlanning(new PaimonSnapshot(2, 1, pinned), mapping, cache));
        } finally {
            executor.shutdownNow();
        }
    }

    private List<Split> plan(Table table) {
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        return table.newReadBuilder().withFilter(PredicateBuilder.and(builder.equal(0, 2), builder.greaterThan(2, 1)))
                .withProjection(new int[] {1}).newScan().plan().splits();
    }
}
