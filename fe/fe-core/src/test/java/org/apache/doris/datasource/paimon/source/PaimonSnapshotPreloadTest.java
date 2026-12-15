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

package org.apache.doris.datasource.paimon.source;

import org.apache.doris.analysis.TableRef;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.datasource.paimon.PaimonExternalCatalog;
import org.apache.doris.datasource.paimon.PaimonExternalTable;
import org.apache.doris.datasource.paimon.PaimonMvccSnapshot;
import org.apache.doris.datasource.paimon.PaimonPartitionInfo;
import org.apache.doris.datasource.paimon.PaimonSnapshot;
import org.apache.doris.datasource.paimon.PaimonSnapshotCacheValue;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.analysis.PreloadExternalMetadata;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

public class PaimonSnapshotPreloadTest {
    @TempDir
    java.nio.file.Path directory;

    private final CountingFileIO io = new CountingFileIO();

    private static class CountingFileIO extends LocalFileIO {
        private final List<String> opened = new CopyOnWriteArrayList<>();
        private final List<String> checked = new CopyOnWriteArrayList<>();

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            opened.add(path.getName());
            return super.newInputStream(path);
        }

        @Override
        public boolean exists(Path path) throws IOException {
            checked.add(path.getName());
            return super.exists(path);
        }

        private void reset() {
            opened.clear();
            checked.clear();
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
    public void testRepeatedScansAndConcurrentCommit(boolean primaryKey) throws Exception {
        Path path = new Path(directory.toString());
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT()).option("file.format", "avro");
        if (primaryKey) {
            schema.primaryKey("id").option("bucket", "1");
        }
        new SchemaManager(io, path).createTable(schema.build());
        FileStoreTable table = FileStoreTableFactory.create(io, path);
        write(table, GenericRow.of(1));
        table.snapshotManager().commitEarliestHint(1L);
        Table pinned = table.copy(Collections.singletonMap("scan.snapshot-id", "1"));
        List<Split> expected = pinned.newReadBuilder().newScan().plan().splits();
        Assertions.assertFalse(expected.isEmpty());
        PaimonMvccSnapshot original = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(
                PaimonPartitionInfo.EMPTY, new PaimonSnapshot(1, 0, pinned)));
        PaimonExternalTable external = mockTable(original, pinned);
        SessionVariable variables = new SessionVariable();
        Assertions.assertFalse(variables.isEnablePaimonSnapshotPreload());
        variables.setEnablePreloadExternalMetadata(true);
        io.reset();
        StatementContext disabled = preload(variables, external);
        Assertions.assertSame(original, disabled.getSnapshot(external).get());
        Assertions.assertTrue(io.opened.isEmpty());

        variables.setEnablePaimonSnapshotPreload(true);
        SessionVariable forwarded = new SessionVariable();
        forwarded.setForwardedSessionVariables(variables.getForwardVariables());
        Assertions.assertTrue(forwarded.isEnablePaimonSnapshotPreload());
        // A pre-existing snapshot must not be revalidated or overwritten.
        new PreloadExternalMetadata().executePreload(disabled);
        Assertions.assertSame(original, disabled.getSnapshot(external).get());
        Assertions.assertTrue(io.opened.isEmpty());
        StatementContext statement = preload(variables, external);
        new PreloadExternalMetadata().executePreload(statement);
        Assertions.assertEquals(1, Collections.frequency(io.opened, "EARLIEST"));
        Assertions.assertEquals(1, Collections.frequency(io.opened, "LATEST"));
        PaimonMvccSnapshot validated = (PaimonMvccSnapshot) statement.getSnapshot(external).get();
        Assertions.assertEquals(1L, validated.getValidatedSnapshot(external, pinned).id());
        Assertions.assertNull(original.getValidatedSnapshot(external, pinned));
        Assertions.assertThrows(AnalysisException.class,
                () -> validated.getValidatedSnapshot(external, table));

        write(table, GenericRow.of(2));
        io.reset();
        for (int i = 0; i < 2; i++) {
            TupleDescriptor desc = new TupleDescriptor(new TupleId(i));
            desc.setTable(external);
            desc.setRef(Mockito.mock(TableRef.class));
            PaimonScanNode node = new PaimonScanNode(new PlanNodeId(i), desc, false, variables);
            ConnectContext previous = ConnectContext.get();
            try {
                statement.getConnectContext().setThreadLocalInfo();
                node.setSource(new PaimonSource(desc));
                node.convertPredicate();
            } finally {
                ConnectContext.remove();
                if (previous != null) {
                    previous.setThreadLocalInfo();
                }
            }
            Assertions.assertEquals(expected, node.getPaimonSplitFromAPI());
        }
        Assertions.assertFalse(io.opened.contains("EARLIEST"));
        Assertions.assertFalse(io.opened.contains("LATEST"));
        Assertions.assertFalse(io.opened.contains("snapshot-1"));
        Assertions.assertFalse(io.checked.stream().anyMatch(name -> name.startsWith("snapshot-")));

        // A subsequent statement must validate again and reject the expired snapshot.
        table.snapshotManager().commitEarliestHint(2L);
        Assertions.assertThrows(AnalysisException.class, () -> preload(variables, external));
        Mockito.when(external.getCatalog().getUseMetaCache()).thenReturn(Optional.of(false));
        Assertions.assertSame(original, preload(variables, external).getSnapshot(external).get());
    }

    private StatementContext preload(SessionVariable variables, PaimonExternalTable external) {
        ConnectContext context = new ConnectContext();
        context.setSessionVariable(variables);
        StatementContext statement = new StatementContext(context, null);
        context.setStatementContext(statement);
        TableIf internal = Mockito.mock(TableIf.class);
        Mockito.when(internal.needReadLockWhenPlan()).thenReturn(true);
        statement.getTables().put(Arrays.asList("internal", "db", "t"), internal);
        statement.registerExternalTableForPreload(external, Optional.empty(), Optional.empty());
        new PreloadExternalMetadata().executePreload(statement);
        return statement;
    }

    private PaimonExternalTable mockTable(PaimonMvccSnapshot original, Table pinned) {
        PaimonExternalTable external = Mockito.mock(PaimonExternalTable.class);
        PaimonExternalCatalog catalog = Mockito.mock(PaimonExternalCatalog.class);
        DatabaseIf db = Mockito.mock(DatabaseIf.class);
        Mockito.doReturn(catalog).when(db).getCatalog();
        Mockito.when(db.getFullName()).thenReturn("db");
        Mockito.when(catalog.getName()).thenReturn("catalog");
        Mockito.when(catalog.getUseMetaCache()).thenReturn(Optional.of(true));
        Mockito.doReturn(db).when(external).getDatabase();
        Mockito.when(external.getCatalog()).thenReturn(catalog);
        Mockito.when(external.getName()).thenReturn("t");
        Mockito.when(external.supportsExternalMetadataPreload()).thenReturn(true);
        Mockito.when(external.supportsLatestSnapshotPreload()).thenReturn(true);
        Mockito.when(external.loadSnapshot(Optional.empty(), Optional.empty())).thenReturn(original);
        Mockito.when(external.getPaimonTable(Mockito.any())).thenReturn(pinned);
        return external;
    }
}
