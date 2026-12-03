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

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <vector>

#include "agent/workload_sched_policy_listener.h"
#include "gen_cpp/BackendService_types.h"
#include "gen_cpp/PaloInternalService_types.h"
#include "pipeline/pipeline_tracing.h"
#include "runtime/exec_env.h"
#include "runtime/fragment_mgr.h"
#include "runtime/query_context.h"
#include "runtime/runtime_query_statistics_mgr.h"
#include "runtime/stream_load/stream_load_context.h"
#include "runtime/workload_management/workload_sched_policy.h"
#include "runtime/workload_management/workload_sched_policy_mgr.h"
#include "util/defer_op.h"
#include "vec/spill/spill_stream_manager.h"

namespace doris {

TEST(WorkloadUsernameConditionTest, RequiresUsernameAndOtherMetric) {
    TWorkloadCondition username;
    username.__set_metric_name(TWorkloadMetricType::USERNAME);
    username.__set_op(TCompareOperator::EQUAL);
    username.__set_value("alice");
    std::vector<std::unique_ptr<WorkloadCondition>> conditions;
    conditions.push_back(WorkloadConditionFactory::create_workload_condition(&username));
    conditions.push_back(std::make_unique<WorkloadConditionQueryTime>(GREATER, "100"));
    std::vector<std::unique_ptr<WorkloadAction>> actions;
    actions.push_back(std::make_unique<WorkloadActionCancelQuery>());
    WorkloadSchedPolicy policy;
    policy.init(1, "by_user", 0, true, 0, {}, std::move(conditions), std::move(actions));

    WorkloadQueryInfo query {};
    query.metric_map[QUERY_TIME] = "101";
    EXPECT_FALSE(policy.is_match(&query));
    query.metric_map[USERNAME] = "bob";
    EXPECT_FALSE(policy.is_match(&query));
    query.metric_map[USERNAME] = "alice";
    EXPECT_TRUE(policy.is_match(&query));
    query.metric_map[QUERY_TIME] = "100";
    EXPECT_FALSE(policy.is_match(&query));
}

TEST(WorkloadUsernameConditionTest, SkipsEntirePolicyWithMalformedUsernameCondition) {
    WorkloadSchedPolicyMgr policy_mgr;
    ExecEnv env;
    env._workload_sched_mgr = &policy_mgr;
    Defer detach_manager {[&] { env._workload_sched_mgr = nullptr; }};
    WorkloadschedPolicyListener listener(&env);

    TWorkloadCondition query_time;
    query_time.__set_metric_name(TWorkloadMetricType::QUERY_TIME);
    query_time.__set_op(TCompareOperator::GREATER);
    query_time.__set_value("100");
    TWorkloadAction action;
    action.__set_action(TWorkloadActionType::CANCEL_QUERY);
    auto make_topic = [&](int64_t id, const TWorkloadCondition& username) {
        TWorkloadSchedPolicy policy;
        policy.__set_id(id);
        policy.__set_name("by_user");
        policy.__set_version(1);
        policy.__set_priority(0);
        policy.__set_enabled(true);
        policy.__set_condition_list({query_time, username});
        policy.__set_action_list({action});
        TopicInfo topic;
        topic.__set_workload_sched_policy(policy);
        return topic;
    };

    TWorkloadCondition missing_op;
    missing_op.__set_metric_name(TWorkloadMetricType::USERNAME);
    missing_op.__set_value("alice");
    TWorkloadCondition valid = missing_op;
    valid.__set_op(TCompareOperator::EQUAL);
    TWorkloadCondition wrong_op = valid;
    wrong_op.__set_op(TCompareOperator::GREATER);
    TWorkloadCondition empty_value = valid;
    empty_value.__set_value("");

    listener.handle_topic_info({make_topic(1, wrong_op), make_topic(2, missing_op),
                                make_topic(3, empty_value), make_topic(4, valid)});

    const auto& policies = policy_mgr._id_policy_map;
    EXPECT_FALSE(policies.contains(1));
    EXPECT_FALSE(policies.contains(2));
    EXPECT_FALSE(policies.contains(3));
    const auto kept = policies.find(4);
    ASSERT_NE(kept, policies.end());
    WorkloadQueryInfo query {};
    query.metric_map[QUERY_TIME] = "101";
    EXPECT_FALSE(kept->second->is_match(&query));
    query.metric_map[USERNAME] = "alice";
    EXPECT_TRUE(kept->second->is_match(&query));
}

TEST(WorkloadUsernameConditionTest, WalReplayDoesNotMatchItsInternalAdmin) {
    StreamLoadContext replay(nullptr, QuerySource::GROUP_COMMIT_LOAD);
    StreamLoadContext client(nullptr);
    for (auto* ctx : {&replay, &client}) {
        ctx->auth.user = "admin";
        ctx->wal_id = 42;
        WorkloadQueryInfo info {};
        info.set_username(ctx->query_source, ctx->auth.user);
        EXPECT_EQ(info.metric_map.contains(USERNAME), ctx == &client);
    }
}

TEST(WorkloadUsernameConditionTest, SharedGroupCommitHasNoPolicyUsername) {
    std::vector<std::unique_ptr<WorkloadCondition>> conditions;
    conditions.push_back(std::make_unique<WorkloadConditionUsername>(EQUAL, "admin"));
    std::vector<std::unique_ptr<WorkloadAction>> actions;
    actions.push_back(std::make_unique<WorkloadActionCancelQuery>());
    WorkloadSchedPolicy policy;
    policy.init(1, "admin_only", 0, true, 0, {}, std::move(conditions), std::move(actions));
    for (auto source : {QuerySource::INTERNAL_FRONTEND, QuerySource::STREAM_LOAD,
                        QuerySource::GROUP_COMMIT_LOAD}) {
        WorkloadQueryInfo query {};
        query.set_username(source, "admin");
        EXPECT_EQ(policy.is_match(&query), source != QuerySource::GROUP_COMMIT_LOAD);
    }
}

TEST(WorkloadUsernameConditionTest, FragmentIdentityDrivesSchedulerMatching) {
    // Initialize only the services needed to register and release real query contexts.
    RuntimeQueryStatisticsMgr query_stats;
    vectorized::SpillStreamManager spill_mgr({});
    auto spill_status = spill_mgr.init();
    Defer stop_spill {[&] { spill_mgr.stop(); }};
    ASSERT_TRUE(spill_status.ok()) << spill_status;
    ASSERT_NE(spill_mgr.get_spill_io_thread_pool(), nullptr);

    // QueryContext releases its tracing state through the global ExecEnv.
    auto& global_tracer = ExecEnv::GetInstance()->_pipeline_tracer_ctx;
    const bool install_tracer = !global_tracer;
    if (install_tracer) {
        global_tracer = std::make_unique<pipeline::PipelineTracerContext>();
    }
    Defer restore_tracer {[&] {
        if (install_tracer) {
            global_tracer.reset();
        }
    }};

    ExecEnv env;
    env._runtime_query_statistics_mgr = &query_stats;
    env._spill_stream_mgr = &spill_mgr;
    Defer detach_services {[&] {
        env._runtime_query_statistics_mgr = nullptr;
        env._spill_stream_mgr = nullptr;
    }};
    FragmentMgr fragment_mgr(&env);
    Defer stop_fragments {[&] { fragment_mgr.stop(); }};

    TWorkloadCondition username;
    username.__set_metric_name(TWorkloadMetricType::USERNAME);
    username.__set_op(TCompareOperator::EQUAL);
    username.__set_value("admin");
    std::vector<std::unique_ptr<WorkloadCondition>> conditions;
    conditions.push_back(WorkloadConditionFactory::create_workload_condition(&username));
    ASSERT_NE(conditions.front(), nullptr);
    std::vector<std::unique_ptr<WorkloadAction>> actions;
    actions.push_back(std::make_unique<WorkloadActionCancelQuery>());
    WorkloadSchedPolicy policy;
    policy.init(1, "admin_only", 0, true, 0, {}, std::move(conditions), std::move(actions));

    struct Case {
        QuerySource source;
        const char* fragment_user;
        const char* policy_user;
        bool matches;
    };
    const std::array cases = {Case {QuerySource::STREAM_LOAD, "admin", "admin", true},
                              Case {QuerySource::STREAM_LOAD, "alice", "alice", false},
                              Case {QuerySource::GROUP_COMMIT_LOAD, "admin", nullptr, false},
                              Case {QuerySource::STREAM_LOAD, nullptr, nullptr, false}};
    int64_t query_number = 0;
    for (const auto& test : cases) {
        SCOPED_TRACE(++query_number);
        TUniqueId query_id;
        query_id.__set_hi(17);
        query_id.__set_lo(query_number);
        TQueryOptions options;
        options.__set_query_type(TQueryType::LOAD);
        TNetworkAddress frontend;
        frontend.__set_hostname("127.0.0.1");
        frontend.__set_port(9020);
        TPipelineFragmentParams params;
        params.__set_query_id(query_id);
        params.__set_query_options(options);
        params.__set_coord(frontend);
        params.__set_current_connect_fe(frontend);
        params.__set_desc_tbl(TDescriptorTable());
        if (test.fragment_user != nullptr) {
            TResourceInfo resource;
            resource.__set_user(test.fragment_user);
            resource.__set_group("");
            params.__set_resource_info(resource);
        }

        // StreamLoadExecutor bypasses fragment submission in BE_TEST. Enter at the real
        // FragmentMgr registration step with the fragment payload and its load source.
        std::shared_ptr<QueryContext> query;
        auto status =
                fragment_mgr._get_or_create_query_ctx(params, query_id, true, test.source, query);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_NE(query, nullptr);

        std::vector<WorkloadQueryInfo> snapshots;
        fragment_mgr.get_runtime_query_info(&snapshots);
        const auto snapshot =
                std::find_if(snapshots.begin(), snapshots.end(),
                             [&](const auto& info) { return info.tquery_id == query_id; });
        ASSERT_NE(snapshot, snapshots.end());
        const auto user = snapshot->metric_map.find(USERNAME);
        if (test.policy_user == nullptr) {
            EXPECT_EQ(user, snapshot->metric_map.end());
        } else {
            ASSERT_NE(user, snapshot->metric_map.end());
            EXPECT_EQ(user->second, test.policy_user);
        }
        EXPECT_EQ(policy.is_match(&*snapshot), test.matches);
    }
}

} // namespace doris
