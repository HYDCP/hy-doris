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

import com.google.common.collect.ImmutableMap;
import org.apache.paimon.Snapshot;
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
import org.apache.paimon.table.FallbackReadFileStoreTable;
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

import java.util.Collections;
import java.util.Map;

public class PaimonRowCountTest {

    @TempDir
    java.nio.file.Path tempDir;

    @Test
    public void testReadsRowCountFromSnapshotMetadataWithoutManifests() throws Exception {
        FileStoreTable appendTable = newTable("append", false, Collections.emptyMap());
        Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, rowCount(appendTable));

        writeSnapshot(appendTable, 1L, 0L, 1000L, null);
        Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, rowCount(appendTable));

        writeSnapshot(appendTable, 2L, null, 2000L, null);
        Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, rowCount(appendTable));

        writeSnapshot(appendTable, 3L, 120L, 3000L, 300L);
        writeSnapshot(appendTable, 4L, 250L, 4000L, 400L);
        appendTable.createTag("t3", 3L);

        Assertions.assertEquals(250L, rowCount(appendTable));
        Assertions.assertEquals(250L, rowCount(appendTable.copy(ImmutableMap.of("scan.mode", "latest"))));
        Assertions.assertEquals(250L, rowCount(appendTable.copy(ImmutableMap.of("scan.mode", "latest-full"))));
        Assertions.assertEquals(120L, rowCount(appendTable.copy(ImmutableMap.of("scan.snapshot-id", "3"))));
        Assertions.assertEquals(120L, rowCount(appendTable.copy(
                ImmutableMap.of("scan.mode", "from-snapshot-full", "scan.snapshot-id", "3"))));
        Assertions.assertEquals(120L, rowCount(appendTable.copy(ImmutableMap.of("scan.timestamp-millis", "3500"))));
        Assertions.assertEquals(120L, rowCount(appendTable.copy(ImmutableMap.of("scan.tag-name", "t3"))));
        Assertions.assertEquals(250L, rowCount(appendTable.copy(ImmutableMap.of("scan.watermark", "350"))));
        Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT,
                rowCount(appendTable.copy(ImmutableMap.of("scan.snapshot-id", "999"))));

        FileStoreTable pkTable = newTable("pk", true, Collections.emptyMap());
        writeSnapshot(pkTable, 1L, 42L, 1000L, null);
        Assertions.assertEquals(42L, rowCount(pkTable));
    }

    @Test
    public void testUnsupportedScanModesAndSkippedFileModesReturnUnknownWithoutPlanning() throws Exception {
        FileStoreTable table = newTable("modes", false, Collections.emptyMap());
        writeSnapshot(table, 1L, 10L, 1000L, null);
        writeSnapshot(table, 2L, 20L, 2000L, null);

        String[][] unsupportedOptions = {
                {"scan.mode", "compacted-full"},
                {"scan.file-creation-time-millis", "1500"},
                {"incremental-between", "1,2"},
                {"incremental-between-timestamp", "1000,2000"},
                {"scan.fallback-branch", "fallback"}
        };
        for (String[] option : unsupportedOptions) {
            Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT,
                    rowCount(table.copy(ImmutableMap.of(option[0], option[1]))),
                    "Expected UNKNOWN_ROW_COUNT for " + option[0] + "=" + option[1]);
        }

        FileStoreTable postponedBuckets = newTable("postpone", true,
                ImmutableMap.of("bucket", "-2"));
        writeSnapshot(postponedBuckets, 1L, 10L, 1000L, null);
        Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, rowCount(postponedBuckets));
    }

    @Test
    public void testPrimaryKeyLevel0SkippingTablesFallbackToSplits() throws Exception {
        FileStoreTable deletionVectors = newTable("dv_splits", true,
                ImmutableMap.of("deletion-vectors.enabled", "true", "file.format", "avro"));
        writeCompactedRows(deletionVectors, 25);
        Assertions.assertEquals(25L, rowCount(deletionVectors));

        FileStoreTable firstRow = newTable("first_row_splits", true,
                ImmutableMap.of("merge-engine", "first-row", "file.format", "avro"));
        writeCompactedRows(firstRow, 30);
        Assertions.assertEquals(30L, rowCount(firstRow));

        // Privilege wrapper SELECT-only enforcement must also hold on the split fallback path.
        PrivilegeChecker checker = Mockito.mock(PrivilegeChecker.class);
        Identifier identifier = Identifier.create("db", "dv_tbl");
        Mockito.doThrow(new IllegalStateException("INSERT is not granted"))
                .when(checker).assertCanInsert(identifier);
        FileStoreTable privileged = PrivilegedFileStoreTable.wrap(deletionVectors, checker, identifier);
        Assertions.assertEquals(25L, rowCount(privileged));
        Mockito.verify(checker, Mockito.atLeastOnce()).assertCanSelect(identifier);
        Mockito.verify(checker, Mockito.never()).assertCanInsert(identifier);

        Mockito.doThrow(new IllegalStateException("SELECT is not granted"))
                .when(checker).assertCanSelect(identifier);
        Assertions.assertThrows(IllegalStateException.class, () -> rowCount(privileged));
    }

    @Test
    public void testUnsupportedTablesDoNotPlan() throws Exception {
        Table formatTable = Mockito.mock(Table.class);
        Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, rowCount(formatTable));
        Mockito.verify(formatTable, Mockito.never()).newReadBuilder();

        FileStoreTable main = newTable("main", false, Collections.emptyMap());
        FileStoreTable other = newTable("other", false, Collections.emptyMap());
        writeSnapshot(main, 1L, 10L, 1000L, null);
        writeSnapshot(other, 1L, 20L, 1000L, null);
        Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT,
                rowCount(new FallbackReadFileStoreTable(main, other)));
    }

    @Test
    public void testSelectOnlyPrivilegeWrapper() throws Exception {
        FileStoreTable table = newTable("priv", false, Collections.emptyMap());
        writeSnapshot(table, 1L, 10L, 1000L, null);
        table.createTag("t1", 1L);

        PrivilegeChecker checker = Mockito.mock(PrivilegeChecker.class);
        Identifier identifier = Identifier.create("db", "tbl");
        Mockito.doThrow(new IllegalStateException("INSERT is not granted"))
                .when(checker).assertCanInsert(identifier);

        FileStoreTable privileged = PrivilegedFileStoreTable.wrap(table, checker, identifier);
        Assertions.assertEquals(10L, rowCount(privileged));
        Assertions.assertEquals(10L, rowCount(privileged.copy(ImmutableMap.of("scan.tag-name", "t1"))));
        Mockito.verify(checker, Mockito.atLeastOnce()).assertCanSelect(identifier);
        Mockito.verify(checker, Mockito.never()).assertCanInsert(identifier);

        Mockito.doThrow(new IllegalStateException("SELECT is not granted"))
                .when(checker).assertCanSelect(identifier);
        Assertions.assertThrows(IllegalStateException.class, () -> rowCount(privileged));
    }

    private long rowCount(Table table) {
        PaimonExternalTable external = Mockito.mock(PaimonExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doNothing().when(external).makeSureInitialized();
        Mockito.doReturn(table).when(external).getBasePaimonTable();
        return external.fetchRowCount();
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

    private void writeSnapshot(FileStoreTable table, long id, Long totalRecordCount, long timeMillis,
            Long watermark) throws Exception {
        // Deliberately omit manifest files: accidentally falling back to split planning will fail.
        Snapshot snapshot = new Snapshot(id, 0L, "unused-base", null, "unused-delta", null,
                null, null, null, "test", id, Snapshot.CommitKind.APPEND, timeMillis,
                Collections.emptyMap(), totalRecordCount, totalRecordCount, null, watermark, null);
        table.fileIO().mkdirs(table.snapshotManager().snapshotPath(id).getParent());
        table.fileIO().overwriteFileUtf8(table.snapshotManager().snapshotPath(id), snapshot.toJson());
        table.snapshotManager().commitLatestHint(id);
    }
}
