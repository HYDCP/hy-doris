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

package org.apache.doris.qe;

import org.apache.doris.analysis.Analyzer;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.planner.OriginalPlanner;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TUniqueId;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;

class CoordinatorQueryStatisticsTest {
    @Test
    void testReportQueryStatisticsOnlyForForwardedQueriesWhenEnabled()
            throws UserException, ReflectiveOperationException {
        boolean previousConfig = Config.enable_extended_current_query_stats;
        ConnectContext previousContext = ConnectContext.get();
        Field localIpField = Coordinator.class.getDeclaredField("localIP");
        localIpField.setAccessible(true);
        String localFe = (String) localIpField.get(null);
        String remoteFe = "192.0.2.1".equals(localFe) ? "192.0.2.2" : "192.0.2.1";

        try {
            Config.enable_extended_current_query_stats = true;
            TQueryOptions forwardedOptions = prepareQuery(true, remoteFe);
            Assertions.assertTrue(forwardedOptions.isSetReportQueryStatisticsToCoordinator());
            Assertions.assertTrue(forwardedOptions.isReportQueryStatisticsToCoordinator());
            Assertions.assertFalse(prepareQuery(true, localFe).isSetReportQueryStatisticsToCoordinator());
            Assertions.assertFalse(prepareQuery(true, null).isSetReportQueryStatisticsToCoordinator());
            Assertions.assertFalse(prepareQuery(false, remoteFe).isSetReportQueryStatisticsToCoordinator());

            Config.enable_extended_current_query_stats = false;
            Assertions.assertFalse(prepareQuery(true, remoteFe).isSetReportQueryStatisticsToCoordinator());
        } finally {
            Config.enable_extended_current_query_stats = previousConfig;
            if (previousContext == null) {
                ConnectContext.remove();
            } else {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    private TQueryOptions prepareQuery(boolean forwarded, String connectedFe) throws UserException {
        ConnectContext context = new ConnectContext(null, forwarded);
        context.setQueryId(new TUniqueId(1, 2));
        context.setQualifiedUser("root");
        context.setCurrentConnectedFEIp(connectedFe);
        context.setThreadLocalInfo();

        Analyzer analyzer = new Analyzer(Env.getCurrentEnv(), context);
        Coordinator coordinator = new Coordinator(context, analyzer, new OriginalPlanner(analyzer));
        coordinator.prepare();
        return coordinator.getQueryOptions();
    }
}
