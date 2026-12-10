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

package org.apache.doris.common.proc;

import org.apache.doris.analysis.ShowProcStmt;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.profile.RuntimeProfile;
import org.apache.doris.qe.QueryStatisticsItem;
import org.apache.doris.qe.QueryStatisticsItem.FragmentInstanceInfo;
import org.apache.doris.qe.ShowExecutor;
import org.apache.doris.qe.ShowResultSet;
import org.apache.doris.resource.workloadschedpolicy.WorkloadRuntimeStatusMgr.QueryStatisticsSnapshot;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TQueryStatistics;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

class CurrentQueryProgressDisplayTest {
    @Test
    void onlyFinishedQueriesRoundToOneHundred() {
        Assertions.assertEquals("99.9%", CurrentQueryStatementsProcNode.formatProgress(2047, 2048));
        Assertions.assertEquals("100.0%", CurrentQueryStatementsProcNode.formatProgress(2048, 2048));
        Assertions.assertEquals("66.7%", CurrentQueryStatementsProcNode.formatProgress(2, 3));
        Assertions.assertEquals("0.0%", CurrentQueryStatementsProcNode.formatProgress(0, 3));
    }

    @Test
    void progressWaitsForReportsFromAllDistinctBackends() {
        TNetworkAddress first = new TNetworkAddress("first", 9060);
        TNetworkAddress second = new TNetworkAddress("second", 9060);
        QueryStatisticsItem item = new QueryStatisticsItem.Builder().queryId("query")
                .profile(new RuntimeProfile("query"))
                .fragmentInstanceInfos(ImmutableList.of(
                        new FragmentInstanceInfo.Builder().address(first).build(),
                        new FragmentInstanceInfo.Builder().address(first).build(),
                        new FragmentInstanceInfo.Builder().address(second).build()))
                .build();

        Assertions.assertEquals(ImmutableList.of("N/A", "N/A", "N/A"), progressColumns(item, 1));
        Assertions.assertEquals(ImmutableList.of("10", "10", "100.0%"), progressColumns(item, 2));
    }

    @Test
    void workloadGroupIdRequiresAPositiveReportedValue() {
        QueryStatisticsItem item = new QueryStatisticsItem.Builder().queryId("query")
                .profile(new RuntimeProfile("query"))
                .build();
        int workloadGroupColumn = CurrentQueryStatementsProcNode.EXTENDED_TITLE_NAMES.indexOf("WorkloadGroupId")
                - CurrentQueryStatementsProcNode.TITLE_NAMES.size();
        TQueryStatistics statistics = new TQueryStatistics();

        Assertions.assertEquals("N/A", statisticsColumns(item, statistics, 1).get(workloadGroupColumn));
        for (long invalidId : new long[] {-1, 0}) {
            statistics.setWorkloadGroupId(invalidId);
            Assertions.assertEquals("N/A", statisticsColumns(item, statistics, 1).get(workloadGroupColumn));
        }
        statistics.setWorkloadGroupId(4_294_967_297L);
        Assertions.assertEquals("4294967297", statisticsColumns(item, statistics, 1).get(workloadGroupColumn));
    }

    @Test
    void showProcUsesOneResultForColumnsAndRows() throws Exception {
        for (int firstWidth : new int[] {8, 22}) {
            BaseProcResult first = result(firstWidth);
            ProcNodeInterface node = Mockito.mock(ProcNodeInterface.class);
            Mockito.when(node.fetchResult()).thenReturn(first, result(30 - firstWidth));
            ShowProcStmt stmt = new ShowProcStmt("/current_query_stmts");
            Deencapsulation.setField(stmt, "node", node);

            ShowResultSet result = new ShowExecutor(null, stmt).execute();
            Assertions.assertEquals(firstWidth, result.getMetaData().getColumnCount());
            Assertions.assertEquals(firstWidth, result.getResultRows().get(0).size());
            Mockito.verify(node).fetchResult();
        }
    }

    private List<String> progressColumns(QueryStatisticsItem item, int reportingBackends) {
        TQueryStatistics statistics = new TQueryStatistics().setTotalTasksNum(10).setFinishedTasksNum(10);
        List<String> row = statisticsColumns(item, statistics, reportingBackends);
        return row.subList(row.size() - 3, row.size());
    }

    private List<String> statisticsColumns(QueryStatisticsItem item, TQueryStatistics statistics,
            int reportingBackends) {
        QueryStatisticsSnapshot snapshot = Deencapsulation.newInstance(QueryStatisticsSnapshot.class,
                ImmutableMap.of(item.getQueryId(), statistics), ImmutableMap.of(item.getQueryId(), reportingBackends));
        List<String> row = new ArrayList<>();
        Deencapsulation.invoke(new CurrentQueryStatementsProcNode(), "appendStatistics", row, snapshot, item);
        return row;
    }

    private BaseProcResult result(int width) {
        BaseProcResult result = new BaseProcResult();
        result.setNames(Collections.nCopies(width, "column"));
        result.addRow(Collections.nCopies(width, "value"));
        return result;
    }
}
