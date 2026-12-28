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


package org.apache.doris.statistics;

import org.apache.doris.analysis.DropStatsStmt;
import org.apache.doris.analysis.PartitionNames;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.Pair;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.TableStatsDeletionLog;
import org.apache.doris.qe.QueryState;
import org.apache.doris.statistics.AnalysisInfo.AnalysisMethod;
import org.apache.doris.statistics.util.StatisticsUtil;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

class StatisticsDropPublicationTest {
    private static final long TABLE_ID = 27;
    private static final long INDEX_ID = 28;
    private static final String INDEX_NAME = "index";
    private static final Set<String> DROP_COLUMNS = Collections.singleton("c1");
    private static final Set<Pair<String, String>> ANALYZE_COLUMNS = ImmutableSet.of(
            Pair.of(INDEX_NAME, "c1"), Pair.of(INDEX_NAME, "c2"));
    private static final Set<Pair<String, String>> RETAINED_COLUMNS = Collections.singleton(Pair.of(INDEX_NAME, "c2"));

    @Test
    void partialColumnDropInvalidatesOnlySelectedColumns() throws Exception {
        Fixture fixture = new Fixture();
        fixture.populateStatistics();
        Mockito.when(fixture.drop.getColumnNames()).thenReturn(DROP_COLUMNS);
        fixture.failOnDelete = 2;

        DdlException failure = Assertions.assertThrows(DdlException.class,
                () -> fixture.manager.dropStats(fixture.drop));
        Assertions.assertSame(fixture.deleteError, failure.getCause());
        fixture.assertColumnDropKeptOtherMetadata();
    }

    @Test
    void wholeTableDropRemovesExistingMetadata() throws Exception {
        Fixture fixture = new Fixture();
        TableStatsMeta metadata = fixture.populateStatistics();

        fixture.manager.dropStats(fixture.drop);

        Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
        Assertions.assertTrue(metadata.analyzeColumns().isEmpty());
        Assertions.assertEquals(1, fixture.localInvalidations);
        Assertions.assertEquals(1, fixture.followerInvalidations);
        fixture.assertWholeTableDeleteSql(0);
        Mockito.verify(fixture.editLog).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));
        Assertions.assertEquals(Collections.singletonList(ANALYZE_COLUMNS), fixture.journaledColumns);
    }

    @Test
    void partialWholeTableDropClearsExistingColumnsAndRetryRemovesMetadata() throws Exception {
        Fixture fixture = new Fixture();
        TableStatsMeta metadata = fixture.populateStatistics();
        fixture.failOnDelete = 2;

        DdlException failure = Assertions.assertThrows(DdlException.class,
                () -> fixture.manager.dropStats(fixture.drop));

        Assertions.assertSame(fixture.deleteError, failure.getCause());
        Assertions.assertSame(metadata, fixture.manager.findTableStatsStatus(TABLE_ID));
        Assertions.assertTrue(metadata.analyzeColumns().isEmpty());
        Assertions.assertEquals(17, metadata.updatedRows.get());
        Assertions.assertEquals(1, fixture.localInvalidations);
        Assertions.assertEquals(1, fixture.followerInvalidations);
        fixture.assertWholeTableDeleteSql(0);
        Mockito.verify(fixture.editLog, Mockito.never()).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));

        fixture.manager.dropStats(fixture.drop);

        Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
        Assertions.assertEquals(2, fixture.localInvalidations);
        Assertions.assertEquals(2, fixture.followerInvalidations);
        fixture.assertWholeTableDeleteSql(2);
        Mockito.verify(fixture.editLog).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void backgroundCleanupKeepsUpdateCounters(boolean failPartitionDelete) throws Exception {
        Fixture fixture = new Fixture();
        TableStatsMeta metadata = fixture.populateStatistics();
        fixture.failOnDelete = failPartitionDelete ? 2 : 0;

        fixture.manager.new DropStatsTask(0, 0, TABLE_ID, metadata, null, true).run();
        Assertions.assertTrue(fixture.followerInvalidated.await(10, TimeUnit.SECONDS));

        Assertions.assertSame(metadata, fixture.manager.findTableStatsStatus(TABLE_ID));
        Assertions.assertTrue(metadata.analyzeColumns().isEmpty());
        Assertions.assertEquals(17, metadata.updatedRows.get());
        Assertions.assertEquals(1, fixture.localInvalidations);
        Assertions.assertEquals(1, fixture.followerInvalidations);
        fixture.assertWholeTableDeleteSql(0);
        Mockito.verify(fixture.editLog, Mockito.never()).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));
        Assertions.assertEquals(ImmutableList.of(ANALYZE_COLUMNS, Collections.emptySet()), fixture.journaledColumns);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void partitionOnlyDropReportsWhetherItsDeleteSucceeded(boolean failDelete) {
        Fixture fixture = new Fixture();
        fixture.failOnDelete = failDelete ? 1 : 0;

        StatisticsRepository.DropStatisticsResult result = StatisticsRepository.dropStatistics(
                0, 0, TABLE_ID, null, Collections.singleton("p1"));

        Assertions.assertEquals(!failDelete, result.anyDeleteSucceeded());
        if (failDelete) {
            Assertions.assertSame(fixture.deleteError, result.failure().getCause());
        } else {
            Assertions.assertNull(result.failure());
        }
        Assertions.assertEquals(Collections.singletonList(fixture.partitionDeleteSql() + " AND part_name IN ('p1')"),
                fixture.deleteSqls);
    }

    @Test
    void catalogFailureAfterPartialDeleteKeepsOriginalErrorAndJournalsRemainingColumns() throws Exception {
        Fixture fixture = new Fixture();
        TableStatsMeta metadata = fixture.populateStatistics();
        Mockito.when(fixture.drop.getColumnNames()).thenReturn(DROP_COLUMNS);
        Mockito.when(fixture.table.getPartitionNames()).thenThrow(new IllegalStateException("catalog unavailable"));
        fixture.failOnDelete = 2;

        DdlException error = Assertions.assertThrows(DdlException.class, () -> fixture.manager.dropStats(fixture.drop));

        Assertions.assertSame(fixture.deleteError, error.getCause());
        Assertions.assertEquals(1, fixture.cacheScans);
        Assertions.assertEquals(17, metadata.updatedRows.get());
        fixture.assertColumnDropKeptOtherMetadata();
    }

    @Test
    void partitionDropWithoutCatalogPreservesTableAndUnrelatedColumnBaselines() throws Exception {
        Fixture fixture = new Fixture();
        TableStatsMeta metadata = fixture.populateStatistics();
        ColStatsMeta first = metadata.findColumnStatsMeta(INDEX_NAME, "c1");
        ColStatsMeta second = metadata.findColumnStatsMeta(INDEX_NAME, "c2");
        first.partitionUpdateRows.put(1L, 11L);
        second.partitionUpdateRows.put(1L, 12L);
        Mockito.when(fixture.drop.getColumnNames()).thenReturn(DROP_COLUMNS);
        Mockito.when(fixture.drop.getPartitionNames())
                .thenReturn(new PartitionNames(false, Collections.singletonList("p1")));
        Mockito.when(fixture.table.isPartitionedTable()).thenThrow(new IllegalStateException("catalog unavailable"));

        fixture.manager.dropStats(fixture.drop);

        Assertions.assertEquals(1, fixture.deletes);
        Assertions.assertTrue(first.partitionUpdateRows.isEmpty());
        Assertions.assertEquals(Collections.singletonMap(1L, 12L), second.partitionUpdateRows);
        Assertions.assertEquals(ImmutableList.of(ANALYZE_COLUMNS, ANALYZE_COLUMNS), fixture.journaledColumns);
        Assertions.assertEquals(17, metadata.updatedRows.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cacheFailureIsReportedWithoutScanningTheCacheOrLosingTheDelete(boolean partial) throws Exception {
        Fixture fixture = new Fixture();
        TableStatsMeta stats = fixture.populateStatistics();
        IllegalStateException error = new IllegalStateException("cache failure");
        fixture.cacheError = error;
        fixture.failOnDelete = partial ? 2 : 0;

        DdlException failure = Assertions.assertThrows(DdlException.class,
                () -> fixture.manager.dropStats(fixture.drop));

        Assertions.assertEquals(0, fixture.cacheScans);
        Assertions.assertEquals(1, fixture.followerInvalidations);
        if (partial) {
            Assertions.assertSame(fixture.deleteError, failure.getCause());
            Assertions.assertArrayEquals(new Throwable[] {error}, failure.getSuppressed());
            Assertions.assertSame(stats, fixture.manager.findTableStatsStatus(TABLE_ID));
            Assertions.assertEquals(17, stats.updatedRows.get());
            Assertions.assertEquals(ImmutableList.of(ANALYZE_COLUMNS, Collections.emptySet()),
                    fixture.journaledColumns);
        } else {
            Assertions.assertSame(error, failure.getCause());
            Assertions.assertNull(fixture.manager.findTableStatsStatus(TABLE_ID));
            Mockito.verify(fixture.editLog).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));
        }
    }

    @Test
    void firstDeleteFailureKeepsExistingMetadataAndCaches() {
        Fixture fixture = new Fixture();
        TableStatsMeta stats = fixture.populateStatistics();
        fixture.failOnDelete = 1;
        Assertions.assertThrows(DdlException.class, () -> fixture.manager.dropStats(fixture.drop));
        Assertions.assertEquals(1, fixture.deletes);
        Assertions.assertEquals(ANALYZE_COLUMNS, stats.analyzeColumns());
        Assertions.assertEquals(0, fixture.localInvalidations);
        Assertions.assertEquals(0, fixture.followerInvalidations);
    }

    private static class Fixture {
        private final DropStatsStmt drop = Mockito.mock(DropStatsStmt.class);
        private final OlapTable table = Mockito.mock(OlapTable.class);
        private final EditLog editLog = Mockito.mock(EditLog.class);
        private final List<Set<Pair<String, String>>> journaledColumns = new ArrayList<>();
        private final List<String> deleteSqls = new ArrayList<>();
        private final CountDownLatch followerInvalidated = new CountDownLatch(1);
        private final DdlException deleteError = new DdlException("injected DELETE failure");
        private int failOnDelete;
        private int deletes;
        private RuntimeException cacheError;
        private int cacheScans;
        private int localInvalidations;
        private int followerInvalidations;
        private final AnalysisManager manager = new AnalysisManager() {
            @Override
            public void invalidateLocalStats(long catalogId, long dbId, long tableId, Set<String> columns,
                    TableStatsMeta stats, PartitionNames partitions) {
                localInvalidations++;
                super.invalidateLocalStats(catalogId, dbId, tableId, columns, stats, partitions);
            }
        };

        Fixture() {
            Mockito.when(drop.getTblId()).thenReturn(TABLE_ID);
            // DROP STATS without a column list uses null, not Mockito's default empty set.
            Mockito.when(drop.getColumnNames()).thenReturn(null);

            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            Database database = Mockito.mock(Database.class);
            Mockito.when(database.getCatalog()).thenReturn(catalog);
            Mockito.when(table.getDatabase()).thenReturn(database);
            Mockito.when(table.getId()).thenReturn(TABLE_ID);
            Mockito.when(table.getName()).thenReturn(INDEX_NAME);
            Mockito.when(table.isPartitionedTable()).thenReturn(true);
            Mockito.when(table.getRowCount()).thenReturn(10L);
            Mockito.when(table.getBaseIndexId()).thenReturn(INDEX_ID);
            Mockito.when(table.getIndexNameById(INDEX_ID)).thenReturn(INDEX_NAME);
            Column firstColumn = new Column("c1", Type.INT);
            Column secondColumn = new Column("c2", Type.INT);
            Mockito.when(table.getSchemaAllIndexes(false)).thenReturn(ImmutableSet.of(firstColumn, secondColumn));
            Mockito.when(table.getMvColumnIndexIds("c1")).thenReturn(Collections.singletonList(-1L));
            Mockito.when(table.getMvColumnIndexIds("c2")).thenReturn(Collections.singletonList(-1L));
            Mockito.doAnswer(invocation -> {
                TableStatsMeta stats = invocation.getArgument(0);
                journaledColumns.add(ImmutableSet.copyOf(stats.analyzeColumns()));
                return null;
            }).when(editLog).logCreateTableStats(Mockito.any(TableStatsMeta.class));

            StatisticsCache cache = new StatisticsCache() {
                @Override
                public void invalidateColumnStatsCache(long ctlId, long dbId, long tblId, long idxId, String colName) {
                    if (cacheError != null) {
                        throw cacheError;
                    }
                    super.invalidateColumnStatsCache(ctlId, dbId, tblId, idxId, colName);
                }

                @Override
                void invalidateByKey(long catalogId, long dbId, long tableId, Set<String> columns,
                        Set<String> partitions) {
                    cacheScans++;
                    super.invalidateByKey(catalogId, dbId, tableId, columns, partitions);
                }

                @Override
                boolean invalidateFollowerStats(InvalidateStatsTarget target) {
                    Assertions.assertEquals(localInvalidations, followerInvalidations + 1);
                    followerInvalidations++;
                    followerInvalidated.countDown();
                    return false;
                }
            };
            Env env = Mockito.mock(Env.class);
            Mockito.when(env.getEditLog()).thenReturn(editLog);
            Mockito.when(env.getStatisticsCache()).thenReturn(cache);
            new MockUp<Env>() {
                @Mock
                public Env getCurrentEnv() {
                    return env;
                }
            };
            new MockUp<StatisticsUtil>() {
                @Mock
                public TableIf findTable(long catalogId, long dbId, long tableId) {
                    return table;
                }

                @Mock
                public QueryState execUpdate(String sql) throws Exception {
                    deleteSqls.add(sql.replaceAll("\\s+", " ").trim());
                    if (++deletes == failOnDelete) {
                        throw deleteError;
                    }
                    return new QueryState();
                }
            };
        }

        TableStatsMeta populateStatistics() {
            AnalysisInfo job = new AnalysisInfoBuilder().setJobType(AnalysisInfo.JobType.MANUAL)
                    .setJobColumns(ANALYZE_COLUMNS).setAnalysisMethod(AnalysisMethod.FULL).setRowCount(10).build();
            TableStatsMeta metadata = new TableStatsMeta(10, job, table);
            metadata.updatedRows.set(17);
            manager.updateTableStatsStatus(metadata);
            return metadata;
        }

        void assertWholeTableDeleteSql(int offset) {
            Assertions.assertEquals("DELETE FROM " + StatisticConstants.DB_NAME + ".column_statistics"
                    + deletePredicate(), deleteSqls.get(offset));
            Assertions.assertEquals(partitionDeleteSql(), deleteSqls.get(offset + 1));
        }

        String partitionDeleteSql() {
            return "DELETE FROM " + StatisticConstants.DB_NAME + ".partition_statistics" + deletePredicate();
        }

        String deletePredicate() {
            return " WHERE `catalog_id` = '0' AND `db_id` = '0' AND `tbl_id` = '" + TABLE_ID + "'";
        }

        void assertColumnDropKeptOtherMetadata() {
            Assertions.assertEquals(RETAINED_COLUMNS, manager.findTableStatsStatus(TABLE_ID).analyzeColumns());
            Assertions.assertEquals(ImmutableList.of(ANALYZE_COLUMNS, RETAINED_COLUMNS), journaledColumns);
            Assertions.assertEquals(2, deletes);
            Assertions.assertEquals(1, localInvalidations);
            Assertions.assertEquals(1, followerInvalidations);
            Mockito.verify(editLog, Mockito.never()).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));
        }
    }
}
