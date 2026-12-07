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

package org.apache.doris.resource.workloadschedpolicy;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.datasource.hive.HiveTransactionMgr;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.QeProcessorImpl;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TQueryStatistics;
import org.apache.doris.thrift.TReportWorkloadRuntimeStatusParams;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.ImmutableMap;
import org.apache.thrift.protocol.TCompactProtocol;
import org.apache.thrift.protocol.TField;
import org.apache.thrift.protocol.TStruct;
import org.apache.thrift.protocol.TType;
import org.apache.thrift.transport.TMemoryBuffer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.Map;

class WorkloadQueryProgressTest {
    @Test
    void forwardedReportingAndFileCacheOptionsUseDistinctWireFields() throws Exception {
        TMemoryBuffer buffer = new TMemoryBuffer(64);
        TCompactProtocol protocol = new TCompactProtocol(buffer);
        protocol.writeStructBegin(new TStruct("TQueryOptions"));
        protocol.writeFieldBegin(new TField("file_cache_query_limit_percent", TType.I32, (short) 1001));
        protocol.writeI32(37);
        protocol.writeFieldEnd();
        protocol.writeFieldBegin(new TField("report_query_statistics_to_coordinator", TType.BOOL, (short) 30000));
        protocol.writeBool(true);
        protocol.writeFieldEnd();
        protocol.writeFieldStop();
        protocol.writeStructEnd();

        TQueryOptions options = new TQueryOptions();
        options.read(new TCompactProtocol(buffer));
        Assertions.assertTrue(options.isReportQueryStatisticsToCoordinator());
        Assertions.assertEquals(30000, TQueryOptions._Fields.REPORT_QUERY_STATISTICS_TO_COORDINATOR.getThriftFieldId());
    }

    @Test
    void sumsProgressAcrossReportingBackends() {
        WorkloadRuntimeStatusMgr manager = new WorkloadRuntimeStatusMgr();
        report(manager, 1L, new TQueryStatistics().setTotalTasksNum(10).setFinishedTasksNum(8));
        report(manager, 2L, new TQueryStatistics().setTotalTasksNum(20).setFinishedTasksNum(4));

        manager.aggregateQueryStatistics(true);
        WorkloadRuntimeStatusMgr.QueryStatisticsSnapshot snapshot = manager.getQueryStatisticsSnapshot();
        Assertions.assertEquals(2, snapshot.getReportingBackends().get("query").intValue());
        Assertions.assertEquals(30, snapshot.getStatistics().get("query").getTotalTasksNum());
        Assertions.assertEquals(12, snapshot.getStatistics().get("query").getFinishedTasksNum());
    }

    @Test
    void mixedBackendProgressIsUnknownRegardlessOfReportOrder() {
        for (long oldBackendId : new long[] {1L, 2L}) {
            WorkloadRuntimeStatusMgr manager = new WorkloadRuntimeStatusMgr();
            report(manager, oldBackendId, new TQueryStatistics().setScanBytes(3));
            report(manager, 3L - oldBackendId,
                    new TQueryStatistics().setTotalTasksNum(10).setFinishedTasksNum(10).setScanBytes(6));

            TQueryStatistics merged = manager.aggregateQueryStatistics(true).get("query");
            Assertions.assertFalse(merged.isSetTotalTasksNum());
            Assertions.assertFalse(merged.isSetFinishedTasksNum());
            Assertions.assertEquals(9L, merged.getScanBytes());
        }
    }

    @Test
    void failedSubmissionReplacesPreviouslyReportedTaskCounts() {
        WorkloadRuntimeStatusMgr manager = new WorkloadRuntimeStatusMgr();
        report(manager, 1L, new TQueryStatistics().setTotalTasksNum(2).setFinishedTasksNum(1));
        report(manager, 2L, new TQueryStatistics().setTotalTasksNum(3).setFinishedTasksNum(3));
        Assertions.assertEquals(5, manager.aggregateQueryStatistics(true).get("query").getTotalTasksNum());

        report(manager, 1L, new TQueryStatistics().setProcessRows(13));
        TQueryStatistics failed = manager.aggregateQueryStatistics(true).get("query");
        Assertions.assertFalse(failed.isSetTotalTasksNum());
        Assertions.assertFalse(failed.isSetFinishedTasksNum());
        Assertions.assertEquals(13, failed.getProcessRows());
    }

    @Test
    void progressWaitsForTasksOnEveryBackend() {
        for (long preparingBackendId : new long[] {1L, 2L}) {
            WorkloadRuntimeStatusMgr manager = new WorkloadRuntimeStatusMgr();
            report(manager, preparingBackendId, new TQueryStatistics().setTotalTasksNum(0).setFinishedTasksNum(0));
            report(manager, 3L - preparingBackendId,
                    new TQueryStatistics().setTotalTasksNum(5).setFinishedTasksNum(5));

            TQueryStatistics merged = manager.aggregateQueryStatistics(true).get("query");
            Assertions.assertFalse(merged.isSetTotalTasksNum());
            Assertions.assertFalse(merged.isSetFinishedTasksNum());

            report(manager, preparingBackendId, new TQueryStatistics().setTotalTasksNum(10).setFinishedTasksNum(0));
            merged = manager.aggregateQueryStatistics(true).get("query");
            Assertions.assertEquals(15, merged.getTotalTasksNum());
            Assertions.assertEquals(5, merged.getFinishedTasksNum());
        }
    }

    @Test
    void expiredBackendReportRetainsOnlyRegisteredQueries() throws Exception {
        WorkloadRuntimeStatusMgr manager = new WorkloadRuntimeStatusMgr();
        TUniqueId queryId = new TUniqueId(10, 11);
        String runningQuery = DebugUtil.printId(queryId);
        String endedQuery = DebugUtil.printId(new TUniqueId(10, 12));
        report(manager, 1L, runningQuery, new TQueryStatistics().setTotalTasksNum(4).setFinishedTasksNum(4));
        report(manager, 1L, endedQuery, new TQueryStatistics().setTotalTasksNum(7).setFinishedTasksNum(7));

        Map<Long, ?> backendReports = Deencapsulation.getField(manager, "beToQueryStatsMap");
        Object backendReport = backendReports.get(1L);
        Deencapsulation.setField(backendReport, "beLastReportTime", 0L);
        Map<String, Pair<Long, TQueryStatistics>> reports = Deencapsulation.getField(backendReport, "queryStatsMap");
        reports.values().forEach(report -> report.first = 0L);

        Coordinator coordinator = Mockito.mock(Coordinator.class);
        Mockito.when(coordinator.getQueryOptions()).thenReturn(new TQueryOptions());
        HiveTransactionMgr hiveTransactionMgr = Mockito.mock(HiveTransactionMgr.class);
        boolean previous = Config.enable_extended_current_query_stats;
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            env.when(Env::getCurrentHiveTransactionMgr).thenReturn(hiveTransactionMgr);
            Config.enable_extended_current_query_stats = true;
            QeProcessorImpl.INSTANCE.registerQuery(queryId, new QeProcessorImpl.QueryInfo(coordinator));
            try {
                manager.clearReportTimeoutBeStatistics();
                Map<String, TQueryStatistics> retained = manager.aggregateQueryStatistics(true);
                Assertions.assertEquals(Collections.singleton(runningQuery), retained.keySet());
                Assertions.assertEquals(4L, retained.get(runningQuery).getFinishedTasksNum());
            } finally {
                QeProcessorImpl.INSTANCE.unregisterQuery(queryId);
            }

            manager.clearReportTimeoutBeStatistics();
            Assertions.assertTrue(manager.aggregateQueryStatistics(true).isEmpty());
            Assertions.assertTrue(backendReports.isEmpty());
        } finally {
            Config.enable_extended_current_query_stats = previous;
        }
    }

    @Test
    void disablingExtendedStatsReleasesSnapshotAndPreservesAudit() {
        WorkloadRuntimeStatusMgr manager = new WorkloadRuntimeStatusMgr();
        report(manager, 1L, new TQueryStatistics().setScanBytes(15).setTotalTasksNum(10).setFinishedTasksNum(2));
        boolean previous = Config.enable_extended_current_query_stats;
        try {
            Config.enable_extended_current_query_stats = true;
            manager.runAfterCatalogReady();
            Assertions.assertEquals(10, manager.getQueryStatisticsSnapshot().getStatistics().get("query").total_tasks_num);

            Config.enable_extended_current_query_stats = false;
            manager.runAfterCatalogReady();
            Assertions.assertTrue(manager.getQueryStatisticsSnapshot().getStatistics().isEmpty());
            Assertions.assertTrue(manager.getQueryStatisticsSnapshot().getReportingBackends().isEmpty());
            TQueryStatistics audit = manager.aggregateQueryStatistics(false).get("query");
            Assertions.assertEquals(15, audit.scan_bytes);
            Assertions.assertFalse(audit.isSetTotalTasksNum());

            Config.enable_extended_current_query_stats = true;
            manager.runAfterCatalogReady();
            Assertions.assertEquals(2, manager.getQueryStatisticsSnapshot().getStatistics().get("query").finished_tasks_num);
        } finally {
            Config.enable_extended_current_query_stats = previous;
        }
    }

    private void report(WorkloadRuntimeStatusMgr manager, long backendId, TQueryStatistics statistics) {
        report(manager, backendId, "query", statistics);
    }

    private void report(WorkloadRuntimeStatusMgr manager, long backendId, String queryId, TQueryStatistics statistics) {
        manager.updateBeQueryStats(new TReportWorkloadRuntimeStatusParams()
                .setBackendId(backendId).setQueryStatisticsMap(ImmutableMap.of(queryId, statistics)));
    }
}
