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

import org.apache.doris.analysis.CreateWorkloadSchedPolicyStmt;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.UserException;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.thrift.TCompareOperator;
import org.apache.doris.thrift.TPublishTopicRequest;
import org.apache.doris.thrift.TTopicInfoType;
import org.apache.doris.thrift.TWorkloadActionType;
import org.apache.doris.thrift.TWorkloadCondition;
import org.apache.doris.thrift.TWorkloadMetricType;
import org.apache.doris.thrift.TWorkloadSchedPolicy;
import org.apache.doris.thrift.TopicInfo;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

class WorkloadUsernameReplayTest {
    @ParameterizedTest
    @ValueSource(strings = {" ", " Test_User "})
    void replayPreservesHistoricalUsernameWhitespace(String username) throws Exception {
        WorkloadConditionMeta condition = new WorkloadConditionMeta("username", "=", username);
        WorkloadActionMeta action = new WorkloadActionMeta("set_session_variable", "query_timeout=10");
        WorkloadSchedPolicy policy = new WorkloadSchedPolicy(1L, "old_policy",
                ImmutableList.of(WorkloadCondition.createWorkloadCondition(condition)),
                ImmutableList.of(WorkloadAction.createWorkloadAction(action)), ImmutableMap.of(), ImmutableList.of());
        policy.setConditionMeta(ImmutableList.of(condition));
        policy.setActionMeta(ImmutableList.of(action));

        WorkloadSchedPolicy replayed = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(policy), WorkloadSchedPolicy.class);
        WorkloadQueryInfo query = new WorkloadQueryInfo();
        query.metricMap = ImmutableMap.of(WorkloadMetricType.USERNAME, username);
        Assertions.assertTrue(replayed.isMatch(query));
        query.metricMap = ImmutableMap.of(WorkloadMetricType.USERNAME, username.trim());
        Assertions.assertFalse(replayed.isMatch(query));
    }

    @Test
    void rejectsInvalidNewUsernameConditions() throws Exception {
        WorkloadSchedPolicyMgr mgr = new WorkloadSchedPolicyMgr();
        WorkloadActionMeta cancel = new WorkloadActionMeta("cancel_query", "");
        for (WorkloadConditionMeta condition : ImmutableList.of(
                new WorkloadConditionMeta("username", "=", ""),
                new WorkloadConditionMeta("username", "=", " "),
                new WorkloadConditionMeta("username", ">", "test_user"))) {
            CreateWorkloadSchedPolicyStmt stmt = new CreateWorkloadSchedPolicyStmt(false, "invalid_policy",
                    ImmutableList.of(condition), ImmutableList.of(cancel), ImmutableMap.of());
            Assertions.assertThrows(UserException.class, () -> mgr.createWorkloadSchedPolicy(stmt));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {" Test_User", "Test_User "})
    void rejectsNewUsernameWithEdgeWhitespace(String username) throws Exception {
        WorkloadSchedPolicyMgr mgr = new WorkloadSchedPolicyMgr();
        WorkloadActionMeta cancel = new WorkloadActionMeta("cancel_query", "");
        WorkloadConditionMeta condition = new WorkloadConditionMeta("username", "=", username);
        UserException error = Assertions.assertThrows(UserException.class,
                () -> mgr.createWorkloadSchedPolicy(createPolicy("invalid_policy", cancel, condition)));
        Assertions.assertEquals("username cannot start or end with whitespace", error.getDetailMessage());
    }

    @Test
    void createsAndPublishesUsernamePoliciesAccordingToTheirActions() throws Exception {
        WorkloadSchedPolicyMgr mgr = new WorkloadSchedPolicyMgr();
        Env env = Mockito.mock(Env.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        Mockito.when(env.getNextId()).thenReturn(1L, 2L, 3L);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        Mockito.when(env.getWorkloadSchedPolicyMgr()).thenReturn(mgr);

        WorkloadConditionMeta username = new WorkloadConditionMeta("username", "=", "Test_User");
        WorkloadConditionMeta queryTime = new WorkloadConditionMeta("query_time", ">", "1000");
        WorkloadActionMeta cancel = new WorkloadActionMeta("cancel_query", "");
        WorkloadActionMeta setVariable = new WorkloadActionMeta("set_session_variable", "query_timeout=10");

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            mgr.createWorkloadSchedPolicy(createPolicy("username_fe", setVariable, username));
            mgr.createWorkloadSchedPolicy(createPolicy("username_be", cancel, username));
            mgr.createWorkloadSchedPolicy(createPolicy("username_and_query_time_be", cancel, username, queryTime));

            UserException error = Assertions.assertThrows(UserException.class, () -> mgr.createWorkloadSchedPolicy(
                    createPolicy("username_and_query_time_fe", setVariable, username, queryTime)));
            Assertions.assertEquals("action and metric must run in FE together or run in BE together",
                    error.getDetailMessage());
        }

        ArgumentCaptor<WorkloadSchedPolicy> captor = ArgumentCaptor.forClass(WorkloadSchedPolicy.class);
        Mockito.verify(editLog, Mockito.times(3)).logCreateWorkloadSchedPolicy(captor.capture());
        Map<String, WorkloadSchedPolicy> created = captor.getAllValues().stream()
                .collect(Collectors.toMap(WorkloadSchedPolicy::getName, policy -> policy));
        Assertions.assertTrue(created.get("username_fe").isFePolicy());
        Assertions.assertFalse(created.get("username_be").isFePolicy());
        Assertions.assertFalse(created.get("username_and_query_time_be").isFePolicy());

        TPublishTopicRequest request = new TPublishTopicRequest();
        new WorkloadSchedPolicyPublisher(env).getTopicInfo(request);
        List<TopicInfo> topicInfos = request.getTopicMap().get(TTopicInfoType.WORKLOAD_SCHED_POLICY);
        Map<String, TWorkloadSchedPolicy> published = topicInfos.stream().map(TopicInfo::getWorkloadSchedPolicy)
                .collect(Collectors.toMap(TWorkloadSchedPolicy::getName, policy -> policy));
        Assertions.assertEquals(ImmutableSet.of("username_be", "username_and_query_time_be"), published.keySet());

        TWorkloadCondition expectedUsername = new TWorkloadCondition().setMetricName(TWorkloadMetricType.USERNAME)
                .setOp(TCompareOperator.EQUAL).setValue("Test_User");
        TWorkloadCondition expectedQueryTime = new TWorkloadCondition().setMetricName(TWorkloadMetricType.QUERY_TIME)
                .setOp(TCompareOperator.GREATER).setValue("1000");
        Assertions.assertEquals(ImmutableList.of(expectedUsername), published.get("username_be").getConditionList());
        Assertions.assertEquals(ImmutableList.of(expectedUsername, expectedQueryTime),
                published.get("username_and_query_time_be").getConditionList());
        for (TWorkloadSchedPolicy policy : published.values()) {
            Assertions.assertEquals(1, policy.getActionListSize());
            Assertions.assertEquals(TWorkloadActionType.CANCEL_QUERY, policy.getActionList().get(0).getAction());
        }
    }

    private static CreateWorkloadSchedPolicyStmt createPolicy(String name, WorkloadActionMeta action,
            WorkloadConditionMeta... conditions) {
        return new CreateWorkloadSchedPolicyStmt(false, name, ImmutableList.copyOf(conditions),
                ImmutableList.of(action), ImmutableMap.of());
    }
}
