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

import org.apache.doris.catalog.TableIf;
import org.apache.doris.datasource.ExternalRowCountCache;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableMap;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.privilege.PrivilegeChecker;
import org.apache.paimon.privilege.PrivilegedFileStoreTable;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class PaimonRowCountTest {

    @TempDir
    java.nio.file.Path tempDir;

    @Test
    public void testHistoricalAndIncrementalScanEstimates() throws Exception {
        FileStoreTable table = newTable("history", false, ImmutableMap.of("file.format", "avro"));
        assertEstimate(table, TableIf.UNKNOWN_ROW_COUNT);
        appendRows(table, 10);
        table.createTag("t1", 1L);
        table.createBranch("historic", "t1");
        appendRows(table, 40);

        assertEstimate(table, 50);
        assertEstimate(table.copy(ImmutableMap.of("scan.mode", "latest-full")), 50);
        assertEstimate(table.copy(ImmutableMap.of("scan.snapshot-id", "1")), 10);
        assertEstimate(table.copy(ImmutableMap.of("scan.mode", "from-snapshot-full", "scan.snapshot-id", "1")), 10);
        assertEstimate(table.copy(ImmutableMap.of("scan.tag-name", "t1")), 10);
        assertEstimate(table.switchToBranch("historic"), 10);
        assertEstimate(table.copy(ImmutableMap.of("incremental-between", "1,2")), 40);
    }

    @Test
    public void testPrimaryKeyLevel0SkippingTablesUseSplits() throws Exception {
        FileStoreTable deletionVectors = newTable("dv_splits", true,
                ImmutableMap.of("deletion-vectors.enabled", "true", "file.format", "avro"));
        writeCompactedRows(deletionVectors, 25);
        assertEstimate(deletionVectors, 25);

        FileStoreTable firstRow = newTable("first_row_splits", true,
                ImmutableMap.of("merge-engine", "first-row", "file.format", "avro"));
        writeCompactedRows(firstRow, 30);
        assertEstimate(firstRow, 30);

        // Split planning requires SELECT only.
        PrivilegeChecker checker = Mockito.mock(PrivilegeChecker.class);
        Identifier identifier = Identifier.create("db", "dv_tbl");
        Mockito.doThrow(new IllegalStateException("INSERT is not granted"))
                .when(checker).assertCanInsert(identifier);
        FileStoreTable privileged = PrivilegedFileStoreTable.wrap(deletionVectors, checker, identifier);
        assertEstimate(privileged, 25);
        Mockito.verify(checker, Mockito.atLeastOnce()).assertCanSelect(identifier);
        Mockito.verify(checker, Mockito.never()).assertCanInsert(identifier);

        Mockito.doThrow(new IllegalStateException("SELECT is not granted"))
                .when(checker).assertCanSelect(identifier);
        Assertions.assertThrows(IllegalStateException.class, () -> externalTable(privileged).fetchRowCount());
    }

    @Test
    public void testSelectOnlyPrivilegeWrapper() throws Exception {
        FileStoreTable table = newTable("priv", false, ImmutableMap.of("file.format", "avro"));
        appendRows(table, 10);
        table.createTag("t1", 1L);

        PrivilegeChecker checker = Mockito.mock(PrivilegeChecker.class);
        Identifier identifier = Identifier.create("db", "tbl");
        Mockito.doThrow(new IllegalStateException("INSERT is not granted"))
                .when(checker).assertCanInsert(identifier);

        FileStoreTable privileged = PrivilegedFileStoreTable.wrap(table, checker, identifier);
        assertEstimate(privileged, 10);
        assertEstimate(privileged.copy(ImmutableMap.of("scan.tag-name", "t1")), 10);
        Mockito.verify(checker, Mockito.atLeastOnce()).assertCanSelect(identifier);
        Mockito.verify(checker, Mockito.never()).assertCanInsert(identifier);

        Mockito.doThrow(new IllegalStateException("SELECT is not granted"))
                .when(checker).assertCanSelect(identifier);
        Assertions.assertThrows(IllegalStateException.class, () -> externalTable(privileged).fetchRowCount());
    }

    private PaimonExternalTable externalTable(Table table) {
        PaimonExternalCatalog catalog = Mockito.mock(PaimonExternalCatalog.class);
        Mockito.when(catalog.getId()).thenReturn(100L);
        Mockito.when(catalog.getPaimonTable(Mockito.any())).thenReturn(table);
        Mockito.when(catalog.getUseMetaCache()).thenReturn(Optional.of(true));
        PaimonExternalDatabase db = Mockito.mock(PaimonExternalDatabase.class);
        Mockito.when(db.getId()).thenReturn(200L);
        Mockito.when(db.getFullName()).thenReturn("db");
        Mockito.doReturn(catalog).when(db).getCatalog();
        PaimonExternalTable external = Mockito.spy(new PaimonExternalTable(300L, "t", "t", catalog, db));
        Mockito.doNothing().when(external).makeSureInitialized();
        return external;
    }

    private void assertEstimate(Table table, long expected) throws Exception {
        PaimonExternalTable external = externalTable(table);
        Assertions.assertEquals(expected, external.fetchRowCount());
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try (StatementContext stmt = new StatementContext(new ConnectContext(), null)) {
            ExternalRowCountCache cache = new ExternalRowCountCache(pool,
                    new ExternalRowCountCache.RowCountCacheLoader() {
                        @Override
                        protected TableIf findTable(ExternalRowCountCache.RowCountKey key) {
                            return external;
                        }
                    });
            Mockito.doReturn(cache).when(external).getRowCountCache();
            external.preloadRowCount(stmt, true);
            Assertions.assertEquals(expected, stmt.resolvePreloadedRowCount(external).getAsLong());
            Assertions.assertEquals(expected, cache.getCachedRowCountIfPresent(100L, 200L, 300L));
        } finally {
            pool.shutdownNow();
        }
    }

    private FileStoreTable newTable(String dirName, boolean primaryKey, Map<String, String> options) throws Exception {
        Path path = new Path(tempDir.resolve(dirName).toUri());
        LocalFileIO fileIO = LocalFileIO.create();
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT());
        if (primaryKey) {
            schema.primaryKey("id").option("bucket", "1");
        }
        options.forEach(schema::option);
        new SchemaManager(fileIO, path).createTable(schema.build());
        return FileStoreTableFactory.create(fileIO, path);
    }

    private void writeCompactedRows(FileStoreTable table, int count) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        java.nio.file.Path ioTemp = tempDir.resolve("io_" + System.nanoTime());
        try (IOManager ioManager = IOManager.create(ioTemp.toString());
                BatchTableWrite writer = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            writer.withIOManager(ioManager);
            for (int i = 0; i < count; i++) {
                writer.write(GenericRow.of(i));
            }
            ((TableWriteImpl<?>) writer).compact(BinaryRow.EMPTY_ROW, 0, true);
            commit.commit(writer.prepareCommit());
        }
    }

    private void appendRows(FileStoreTable table, int count) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite writer = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
            for (int i = 0; i < count; i++) {
                writer.write(GenericRow.of(i));
            }
            commit.commit(writer.prepareCommit());
        }
    }
}
