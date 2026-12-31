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

#include "pipeline/common/runtime_filter_consumer.h"
#include "testutil/runtime_filter_test_util.h"
#include "vec/exprs/vexpr_context.h"

namespace doris::pipeline::test {

class RuntimeFilterTest : public RuntimeFilterTestBase {
protected:
    struct Consumer : Instance {
        RowDescriptor row;
        vectorized::VExprContextSPtrs conjuncts;
        RuntimeFilterConsumer consumer;

        Consumer(ExecEnv* env, const std::vector<TRuntimeFilterDesc>& filters)
                : Instance(env),
                  row(*descs, {0}, {false}),
                  consumer(SCAN_NODE, filters, row, conjuncts) {}

        Status init() {
            RETURN_IF_ERROR(consumer.init(state.get()));
            consumer._init_profile(&profile);
            consumer._prepare_rf_timer(&profile);
            return Status::OK();
        }
    };
};

TEST_F(RuntimeFilterTest, InitialBatchOffsets) {
    auto bounds = descriptor(40, TRuntimeFilterType::MIN_MAX);
    auto direct = descriptor(70, TRuntimeFilterType::IN, false);
    Consumer instance(&_env, {descriptor(10), descriptor(20), descriptor(30), bounds, direct});
    auto& consumer = instance.consumer;
    ASSERT_TRUE(instance.init().ok());
    vectorized::VExprContextSPtr prefix;
    ASSERT_TRUE(vectorized::VExpr::create_expr_tree(direct.src_expr, prefix).ok());
    ASSERT_TRUE(prefix->prepare(instance.state.get(), instance.row).ok());
    ASSERT_TRUE(prefix->open(instance.state.get()).ok());
    instance.conjuncts.push_back(prefix);
    // Not ready, ignored and disabled all append zero roots.
    auto& ctxs = consumer._runtime_filter_ctxs;
    ctxs[1].runtime_filter->set_ignored();
    ctxs[1].runtime_filter->signal();
    ctxs[2].runtime_filter->set_disabled();
    ctxs[2].runtime_filter->signal();
    ASSERT_TRUE(instance.publish(bounds).ok());
    ASSERT_TRUE(instance.publish(direct).ok());
    InitialRfBatch batch;
    batch.record_outcomes = true;
    auto st = consumer._acquire_runtime_filter(&batch);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(3, batch.outcomes.size());
    EXPECT_EQ(10, batch.outcomes[0].filter_id);
    EXPECT_EQ("Timeout", batch.outcomes[0].reason);
    EXPECT_EQ("Ignored", batch.outcomes[1].reason);
    EXPECT_EQ("Disabled", batch.outcomes[2].reason);
    EXPECT_EQ(1, batch.base);
    ASSERT_EQ(2, batch.entries.size());
    ASSERT_EQ(3, batch.roots.size());
    EXPECT_EQ(0, batch.binding_misses);
    const auto& first = batch.entries[0];
    EXPECT_EQ(3, first.desc_idx);
    EXPECT_EQ(40, first.filter_id);
    EXPECT_EQ(0, first.begin);
    EXPECT_EQ(2, first.end);
    const auto& second = batch.entries[1];
    EXPECT_EQ(4, second.desc_idx);
    EXPECT_EQ(70, second.filter_id);
    EXPECT_EQ(2, second.begin);
    EXPECT_EQ(3, second.end);
    ASSERT_EQ(4, instance.conjuncts.size());
    EXPECT_EQ(prefix, instance.conjuncts.front());
    for (size_t i = 0; i < batch.roots.size(); ++i) {
        EXPECT_EQ(batch.roots[i], instance.conjuncts[batch.base + i]->root());
    }
    ASSERT_TRUE(instance.publish(descriptor(10)).ok());
    int arrived = 0;
    ASSERT_TRUE(consumer.try_append_late_arrival_runtime_filter(&arrived).ok());
    EXPECT_EQ(5, arrived);
    EXPECT_EQ(5, instance.conjuncts.size());
    EXPECT_EQ(3, batch.roots.size());
}

TEST_F(RuntimeFilterTest, InitialBatchAllZero) {
    Consumer instance(&_env, {descriptor(1), descriptor(2)});
    ASSERT_TRUE(instance.init().ok());
    InitialRfBatch batch;
    ASSERT_TRUE(instance.consumer._acquire_runtime_filter(&batch).ok());
    EXPECT_TRUE(batch.entries.empty());
    EXPECT_TRUE(batch.roots.empty());
    EXPECT_TRUE(instance.conjuncts.empty());
    EXPECT_EQ(0, batch.binding_misses);
}

TEST_F(RuntimeFilterTest, InitialBatchBindingMismatch) {
    auto bounds = descriptor(1, TRuntimeFilterType::MIN_MAX);
    auto in = descriptor(2);
    for (bool wrong_id : {true, false}) {
        Consumer instance(&_env, {bounds, in});
        ASSERT_TRUE(instance.init().ok());
        ASSERT_TRUE(instance.publish(bounds).ok());
        ASSERT_TRUE(instance.publish(in).ok());
        InitialRfBatch batch;
        auto& consumer = instance.consumer;
        if (wrong_id) {
            consumer._runtime_filter_descs.front().filter_id = 99;
        }
        ASSERT_TRUE(consumer._acquire_runtime_filter(&batch).ok());
        ASSERT_EQ(3, instance.conjuncts.size());
        if (!wrong_id) {
            std::swap(instance.conjuncts[0], instance.conjuncts[1]);
            batch.verify(consumer._runtime_filter_descs, instance.conjuncts);
        }
        EXPECT_EQ(2, batch.binding_misses);
        ASSERT_EQ(1, batch.entries.size());
        EXPECT_EQ(in.filter_id, batch.entries.front().filter_id);
        EXPECT_EQ(2, batch.entries.front().begin);
    }
}

TEST_F(RuntimeFilterTest, InitialBatchAppendError) {
    auto first = descriptor(1);
    auto invalid = descriptor(2);
    invalid.planId_to_target_expr.at(SCAN_NODE).nodes.back().slot_ref.slot_id = 99;
    Consumer instance(&_env, {first, invalid});
    ASSERT_TRUE(instance.init().ok());
    ASSERT_TRUE(instance.publish(first).ok());
    ASSERT_TRUE(instance.publish(invalid).ok());
    InitialRfBatch batch;
    auto status = instance.consumer._acquire_runtime_filter(&batch);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("slot descriptor 99"));
    EXPECT_EQ(1, instance.conjuncts.size());
    EXPECT_TRUE(batch.entries.empty());
    EXPECT_TRUE(batch.roots.empty());
}

TEST_F(RuntimeFilterTest, MissingTailPreservesVerifiedPrefix) {
    auto in = descriptor(1);
    auto bounds = descriptor(2, TRuntimeFilterType::MIN_MAX);
    Consumer instance(&_env, {in, bounds});
    ASSERT_TRUE(instance.init().ok());
    ASSERT_TRUE(instance.publish(in).ok());
    ASSERT_TRUE(instance.publish(bounds).ok());
    InitialRfBatch batch;
    auto& consumer = instance.consumer;
    ASSERT_TRUE(consumer._acquire_runtime_filter(&batch).ok());
    ASSERT_EQ(3, instance.conjuncts.size());
    instance.conjuncts.pop_back();
    batch.verify(consumer._runtime_filter_descs, instance.conjuncts);
    EXPECT_EQ(2, batch.binding_misses);
    ASSERT_EQ(1, batch.entries.size());
    EXPECT_EQ(in.filter_id, batch.entries[0].filter_id);
}

} // namespace doris::pipeline::test
