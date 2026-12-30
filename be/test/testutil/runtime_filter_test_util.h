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

#pragma once

#include <gtest/gtest.h>

#include "exprs/runtime_filter.h"
#include "pipeline/dependency.h"
#include "runtime/exec_env.h"
#include "runtime/query_context.h"
#include "runtime/runtime_query_statistics_mgr.h"
#include "runtime/runtime_state.h"
#include "testutil/desc_tbl_builder.h"
#include "vec/columns/columns_number.h"
#include "vec/runtime/vdatetime_value.h"
#include "vec/spill/spill_stream_manager.h"

namespace doris::pipeline::test {

inline constexpr int SCAN_NODE = 5;
inline constexpr std::string_view BATCH = "2026-12-29 15:30:00";

inline uint64_t timestamp(std::string_view value) {
    DateV2Value<DateTimeV2ValueType> dt;
    EXPECT_TRUE(dt.from_date_str(value.data(), value.size(), 6)) << value;
    return dt.to_date_int_val();
}

inline TRuntimeFilterDesc descriptor(int id, TRuntimeFilterType::type type = TRuntimeFilterType::IN,
                                     bool cast = true, int slot_id = 0,
                                     PrimitiveType type_id = TYPE_DATETIMEV2, int scale = 0,
                                     bool nullable = true) {
    TExprNode slot;
    TSlotRef ref;
    ref.__set_slot_id(slot_id);
    ref.__set_tuple_id(0);
    slot.__set_node_type(TExprNodeType::SLOT_REF);
    slot.__set_type(create_type_desc(type_id, -1, scale));
    slot.__set_num_children(0);
    slot.__set_slot_ref(ref);
    slot.__set_is_nullable(nullable);
    TExpr probe;
    if (cast) {
        TExprNode widening;
        widening.__set_node_type(TExprNodeType::CAST_EXPR);
        widening.__set_type(create_type_desc(TYPE_DATETIMEV2, -1, 6));
        widening.__set_num_children(1);
        widening.__set_is_nullable(true);
        probe.nodes.push_back(widening);
    }
    probe.nodes.push_back(slot);
    TExpr build;
    ref.__set_slot_id(0);
    slot.__set_slot_ref(ref);
    slot.__set_type(probe.nodes.front().type);
    build.nodes.push_back(slot);
    TRuntimeFilterDesc desc;
    desc.__set_filter_id(id);
    desc.__set_expr_order(0);
    desc.__set_has_local_targets(true);
    desc.__set_has_remote_targets(false);
    desc.__set_is_broadcast_join(true);
    desc.__set_type(type);
    desc.__set_bloom_filter_size_bytes(4096);
    desc.__set_src_expr(build);
    desc.__set_planId_to_target_expr({{SCAN_NODE, probe}});
    return desc;
}

// Local producers, consumers and scan instances use the same managers as a pipeline task.
// No tablet or background scanner is needed to observe the generated storage conditions.
class RuntimeFilterTestBase : public testing::Test {
protected:
    void SetUp() override {
        auto status = _spill.init();
        ASSERT_TRUE(status.ok()) << status;
        _env._runtime_query_statistics_mgr = &_stats;
        _env._spill_stream_mgr = &_spill;
        auto& queue = ExecEnv::GetInstance()->_runtime_filter_timer_queue;
        if (!queue) {
            _timer_queue = std::make_unique<RuntimeFilterTimerQueue>();
            // The fixture drives readiness and timeout itself. Keep the normal registration
            // path, but do not let a background waiter race the simulated delivery order.
            _timer_queue->run();
            _timer_queue->stop();
            queue = _timer_queue.get();
        }
    }

    void TearDown() override {
        if (_timer_queue) {
            ExecEnv::GetInstance()->_runtime_filter_timer_queue = nullptr;
        }
        _env._runtime_query_statistics_mgr = nullptr;
        _env._spill_stream_mgr = nullptr;
        _spill.stop();
    }

    struct Instance {
        ObjectPool pool;
        DescriptorTbl* descs = nullptr;
        std::shared_ptr<QueryContext> query;
        std::unique_ptr<RuntimeState> state;
        std::unique_ptr<RuntimeFilterMgr> manager;
        RuntimeProfile profile {"test"};

        explicit Instance(ExecEnv* env, TQueryOptions options = {},
                          const std::vector<TupleDescBuilder::SlotType>& slots = {}) {
            options.__set_query_type(TQueryType::SELECT);
            options.__set_be_exec_version(BeExecVersionManager::get_newest_version());
            if (!options.__isset.runtime_filter_max_in_num) {
                options.__set_runtime_filter_max_in_num(2048);
            }
            // This fixture opens the consumer directly, without a scheduler waiting for late RFs.
            options.__set_runtime_filter_wait_time_ms(0);
            TNetworkAddress coord;
            coord.__set_hostname("127.0.0.1");
            coord.__set_port(9020);
            TUniqueId id;
            id.__set_lo(next_id++);
            query = QueryContext::create_shared(id, env, options, coord, false, true, coord,
                                                QuerySource::INTERNAL_FRONTEND);
            state = std::make_unique<RuntimeState>(id, id, 0, options, TQueryGlobals {}, env,
                                                   query.get());
            manager = std::make_unique<RuntimeFilterMgr>(
                    id, RuntimeFilterParamsContext::create(state.get()), query->query_mem_tracker,
                    false);
            state->set_runtime_filter_mgr(manager.get());
            DescriptorTblBuilder builder(&pool);
            TypeDescriptor type(TYPE_DATETIMEV2);
            type.scale = 0;
            auto& tuple = builder.declare_tuple();
            if (slots.empty()) {
                tuple << std::make_tuple(type, "row_date");
            }
            for (const auto& slot : slots) {
                tuple << slot;
            }
            descs = builder.build();
            state->set_desc_tbl(descs);
        }

        Status publish(const TRuntimeFilterDesc& desc,
                       const std::vector<uint64_t>& values = {timestamp(BATCH)}) {
            auto column = vectorized::ColumnDateTimeV2::create();
            for (auto value : values) {
                column->insert_value(value);
            }
            return publish_column(desc, std::move(column));
        }

        Status publish_column(const TRuntimeFilterDesc& desc, vectorized::ColumnPtr column) {
            std::shared_ptr<IRuntimeFilter> producer;
            RETURN_IF_ERROR(state->register_producer_runtime_filter(desc, &producer));
            producer->insert_batch(std::move(column), 0);
            return producer->publish(state.get(), false);
        }

    private:
        inline static std::atomic<int64_t> next_id = 1;
    };

    RuntimeQueryStatisticsMgr _stats;
    vectorized::SpillStreamManager _spill {{}};
    ExecEnv _env;
    std::unique_ptr<RuntimeFilterTimerQueue> _timer_queue;
};

} // namespace doris::pipeline::test
