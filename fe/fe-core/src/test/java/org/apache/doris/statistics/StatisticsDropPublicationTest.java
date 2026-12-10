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

import org.apache.doris.analysis.AnalyzeTblStmt;
import org.apache.doris.analysis.DropStatsStmt;
import org.apache.doris.analysis.PartitionNames;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.Pair;
import org.apache.doris.persist.EditLog;
import org.apache.doris.qe.QueryState;
import org.apache.doris.statistics.AnalysisInfo.AnalysisMethod;
import org.apache.doris.statistics.AnalysisInfo.JobType;
import org.apache.doris.statistics.util.StatisticsUtil;

import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

class StatisticsDropPublicationTest {
    private static final long TABLE_ID = 27;

    @Test
    void partialDropInvalidatesAcrossFrontendsAndRetryWorksWithoutMetadata() throws Exception {
        Fixture fixture = new Fixture();
        fixture.failOnDelete = 2;
        DdlException failure = Assertions.assertThrows(DdlException.class,
                () -> fixture.manager.dropStats(fixture.drop));
        Assertions.assertSame(fixture.deleteError, failure.getCause());
        Assertions.assertEquals(2, fixture.deletes);
        Assertions.assertEquals(1, fixture.localInvalidations);
        Assertions.assertEquals(1, fixture.followerInvalidations);

        fixture.manager.dropStats(fixture.drop);
        Assertions.assertEquals(4, fixture.deletes);
        Assertions.assertEquals(2, fixture.localInvalidations);
        Assertions.assertEquals(2, fixture.followerInvalidations);
    }

    @Test
    void firstDeleteFailureKeepsCurrentPublicationAndCaches() {
        Fixture fixture = new Fixture();
        fixture.failOnDelete = 1;
        AnalysisManager.StatisticsPublication publication = fixture.manager.captureStatisticsPublication(
                fixture.table, true);
        Assertions.assertThrows(DdlException.class, () -> fixture.manager.dropStats(fixture.drop));
        Assertions.assertEquals(1, fixture.deletes);
        Assertions.assertEquals(0, fixture.localInvalidations);
        Assertions.assertEquals(0, fixture.followerInvalidations);
        publication.checkCurrent();
    }

    @Test
    void dropAfterSynchronousTasksFinishRejectsOldStatistics() throws Exception {
        Fixture fixture = new Fixture();
        fixture.failOnDelete = 2;
        AnalyzeTblStmt stmt = Mockito.mock(AnalyzeTblStmt.class);
        Mockito.when(stmt.isSync()).thenReturn(true);

        fixture.dropBeforePublication = true;
        IllegalStateException failure = Assertions.assertThrows(IllegalStateException.class,
                () -> fixture.manager.buildAndAssignJob(stmt));
        Assertions.assertTrue(failure.getMessage().contains("Statistics were dropped"));
        Assertions.assertEquals(0, fixture.publications);

        fixture.dropBeforePublication = false;
        fixture.manager.buildAndAssignJob(stmt);
        Assertions.assertEquals(1, fixture.publications);
    }

    private static class Fixture {
        private final DropStatsStmt drop = Mockito.mock(DropStatsStmt.class);
        private final OlapTable table = Mockito.mock(OlapTable.class);
        private final DdlException deleteError = new DdlException("injected DELETE failure");
        private int failOnDelete;
        private int deletes;
        private int localInvalidations;
        private int followerInvalidations;
        private int publications;
        private boolean dropBeforePublication;
        private final AnalysisManager manager = new AnalysisManager() {
            @Override
            public AnalysisInfo buildAnalysisJobInfo(AnalyzeTblStmt ignored) {
                AnalysisInfo job = new AnalysisInfoBuilder().setJobId(28).setTblId(TABLE_ID)
                        .setJobType(JobType.MANUAL).setAnalysisMethod(AnalysisMethod.FULL).setEnablePartition(true)
                        .setPartitionNames(Collections.emptySet())
                        .setJobColumns(new HashSet<>(Collections.singleton(Pair.of("index", "c1"))))
                        .setState(AnalysisState.PENDING).build();
                job.statisticsPublication = captureStatisticsPublication(table, true);
                return job;
            }

            @Override
            public void createTaskForEachColumns(AnalysisInfo job, Map<Long, BaseAnalysisTask> tasks, boolean isSync) {
            }

            @Override
            public void syncExecute(Collection<BaseAnalysisTask> tasks) {
                if (dropBeforePublication) {
                    Assertions.assertThrows(DdlException.class, () -> dropStats(drop));
                }
            }

            @Override
            public void updateTableStats(AnalysisInfo job) {
                publications++;
            }

            @Override
            public void invalidateLocalStats(long catalogId, long dbId, long tableId, Set<String> columns,
                    TableStatsMeta stats, PartitionNames partitions) {
                localInvalidations++;
            }
        };

        Fixture() {
            Mockito.when(drop.getTblId()).thenReturn(TABLE_ID);
            Mockito.when(table.getId()).thenReturn(TABLE_ID);
            Mockito.when(table.isPartitionedTable()).thenReturn(true);
            EditLog editLog = Mockito.mock(EditLog.class);
            StatisticsCache cache = new StatisticsCache() {
                @Override
                boolean invalidateFollowerStats(InvalidateStatsTarget target) {
                    Assertions.assertEquals(localInvalidations, followerInvalidations + 1);
                    followerInvalidations++;
                    return false;
                }
            };
            Env env = Mockito.mock(Env.class);
            Mockito.when(env.getEditLog()).thenReturn(editLog);
            Mockito.when(env.getStatisticsCache()).thenReturn(cache);
            Mockito.when(env.getAnalysisManager()).thenReturn(manager);
            new MockUp<Env>() {
                @Mock
                public Env getCurrentEnv() {
                    return env;
                }
            };
            new MockUp<StatisticsUtil>() {
                @Mock
                public QueryState execUpdate(String sql) throws Exception {
                    if (++deletes == failOnDelete) {
                        throw deleteError;
                    }
                    return new QueryState();
                }
            };
        }
    }
}
