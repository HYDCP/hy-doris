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

#include "pipeline/exec/datetimev2_rf_pushdown.h"

#include <future>
#include <random>

#include "exprs/hybrid_set.h"
#include "gen_cpp/internal_service.pb.h"
#include "olap/predicate_creator.h"
#include "pipeline/exec/olap_scan_operator.h"
#include "pipeline/query_cache/query_cache.h"
#include "testutil/runtime_filter_test_util.h"
#include "util/defer_op.h"
#include "vec/columns/column_nullable.h"
#include "vec/columns/predicate_column.h"
#include "vec/common/arena.h"
#include "vec/data_types/data_type_time_v2.h"
#include "vec/exprs/vcast_expr.h"
#include "vec/exprs/vdirect_in_predicate.h"
#include "vec/exprs/vliteral.h"

namespace doris::pipeline::test {

class DateTimeV2RfPushdownTest : public RuntimeFilterTestBase {
protected:
    using Range = DateTimeV2RfPushdown::Range;
    using DateTime = Range::CppType;

    static TQueryOptions enabled() {
        TQueryOptions options;
        options.__set_enable_olap_datetimev2_rf_pushdown(true);
        return options;
    }

    struct Scan : Instance {
        using Instance::Instance;
        std::unique_ptr<OlapScanOperatorX> op;
        std::unique_ptr<OlapScanLocalState> local;

        Status init(const std::vector<TRuntimeFilterDesc>& descs_in, bool key = false,
                    TKeysType::type model = TKeysType::DUP_KEYS, bool mow = false,
                    TPushAggOp::type agg = TPushAggOp::NONE, const TQueryCacheParam& cache = {},
                    const std::vector<TScanRangeParams>& ranges = {}) {
            TPlanNode node;
            node.__set_node_id(SCAN_NODE);
            node.__set_node_type(TPlanNodeType::OLAP_SCAN_NODE);
            node.__set_row_tuples({0});
            node.__set_nullable_tuples({false});
            node.__set_limit(-1);
            node.__set_runtime_filters(descs_in);
            node.__set_push_down_agg_type_opt(agg);
            TOlapScanNode olap;
            olap.__set_tuple_id(0);
            olap.__set_keyType(model);
            olap.__set_enable_unique_key_merge_on_write(mow);
            if (key) {
                olap.__set_key_column_name({"row_date"});
                olap.__set_key_column_type({TPrimitiveType::DATETIMEV2});
            }
            node.__set_olap_scan_node(olap);
            op = std::make_unique<OlapScanOperatorX>(&pool, node, 0, *descs, 1, cache);
            RETURN_IF_ERROR(op->init(node, state.get()));
            RETURN_IF_ERROR(op->open(state.get()));
            local = std::make_unique<OlapScanLocalState>(state.get(), op.get());
            LocalStateInfo info {&profile, ranges, nullptr, {}, 0};
            return local->init(state.get(), info);
        }

        Status open() { return local->open(state.get()); }

        Status acquire() { return local->_acquire_runtime_filter(local->_initial_rf_batch()); }

        Status run(const TRuntimeFilterDesc& desc, const std::vector<uint64_t>& values,
                   bool key = false) {
            RETURN_IF_ERROR(init({desc}, key));
            RETURN_IF_ERROR(publish(desc, values));
            return open();
        }

        void check_profile(int candidates, int applied, std::string_view reason = {},
                           int missed = 0) const {
            auto* profile = local->profile();
            auto check = [&](const char* name, int64_t expected, int level = 1) {
                auto* counter = profile->get_counter(name);
                ASSERT_NE(nullptr, counter) << name;
                EXPECT_EQ(level, counter->level()) << name;
                EXPECT_EQ(expected, counter->value()) << name;
            };
            check("DateTimeV2RFCandidates", candidates);
            check("DateTimeV2RFApplied", applied);
            check("DateTimeV2RFSkipped", candidates - applied);
            check("DateTimeV2RFBindingMiss", missed, 2);
            auto* timer = profile->get_counter("DateTimeV2RFDeriveTime");
            ASSERT_NE(nullptr, timer);
            EXPECT_EQ(1, timer->level());
            const auto* text = profile->get_info_string("DateTimeV2RFSkipReasons");
            EXPECT_EQ(reason, text ? *text : std::string());
            EXPECT_TRUE(local->_initial_filters.roots.empty());
            EXPECT_TRUE(local->_initial_filters.entries.empty());
        }

        const ColumnValueRange<TYPE_DATETIMEV2>& range() const {
            return std::get<ColumnValueRange<TYPE_DATETIMEV2>>(
                    local->_colname_to_value_range.at("row_date"));
        }
    };
};

TEST_F(DateTimeV2RfPushdownTest, OriginalConsumerPath) {
    for (bool cast : {false, true}) {
        SCOPED_TRACE(cast);
        Scan scan(&_env);
        auto desc = descriptor(1, TRuntimeFilterType::IN, cast);
        auto status = scan.init({desc});
        ASSERT_TRUE(status.ok()) << status;
        status = scan.publish(desc);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_TRUE(scan.local->_runtime_filter_ctxs.front().runtime_filter->is_ready());
        status = scan.open();
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_TRUE(scan.local->_runtime_filter_ctxs.front().apply_mark);
        if (cast) {
            ASSERT_EQ(1, scan.local->_conjuncts.size());
            auto root = scan.local->_conjuncts.front()->root();
            ASSERT_TRUE(root->is_rf_wrapper());
            auto pred = root->get_impl();
            ASSERT_TRUE(dynamic_cast<vectorized::VDirectInPredicate*>(pred.get()));
            auto probe = pred->children().front();
            ASSERT_TRUE(dynamic_cast<vectorized::VCastExpr*>(probe.get()));
            EXPECT_EQ(6, probe->type().scale);
            EXPECT_EQ(0, probe->children().front()->type().scale);
            EXPECT_TRUE(scan.range().is_whole_value_range());
            EXPECT_TRUE(scan.local->_olap_filters.empty());
        } else {
            ASSERT_TRUE(scan.range().is_fixed_value_range());
            ASSERT_EQ(1, scan.local->_olap_filters.size());
            EXPECT_EQ("*=", scan.local->_olap_filters.front().condition_op);
            EXPECT_EQ(BATCH, scan.local->_olap_filters.front().condition_values.at(0));
        }
    }
}

TEST_F(DateTimeV2RfPushdownTest, SessionGate) {
    for (int flag : {1, -1, 0, 1}) {
        TQueryOptions options;
        if (flag >= 0) {
            options.__set_enable_olap_datetimev2_rf_pushdown(flag == 1);
        } else {
            options.__isset.enable_olap_datetimev2_rf_pushdown = false;
        }
        Scan scan(&_env, options);
        ASSERT_TRUE(scan.init({descriptor(1)}).ok());
        EXPECT_EQ(flag == 1, scan.local->_initial_rf_batch() != nullptr);
        ASSERT_TRUE(scan.publish(descriptor(1)).ok());
        ASSERT_TRUE(scan.open().ok());
        scan.check_profile(flag == 1, flag == 1);
        EXPECT_EQ(flag == 1, scan.range().is_fixed_value_range());
    }
}

TEST_F(DateTimeV2RfPushdownTest, CacheMissHitAndForceRefresh) {
    auto* env = ExecEnv::GetInstance();
    QueryCache cache(1024 * 1024, 1);
    auto* previous = std::exchange(env->_query_cache, &cache);
    auto tracker = std::exchange(
            env->_query_cache_mem_tracker,
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::CACHE, "TestQueryCache"));
    Defer restore {[&] {
        env->_query_cache = previous;
        env->_query_cache_mem_tracker = tracker;
    }};
    TQueryCacheParam param;
    param.__set_digest("query-cache");
    param.__set_tablet_to_range({{401, "test"}});
    TPaloScanRange tablet;
    tablet.__set_tablet_id(401);
    tablet.__set_version("9");
    std::vector<TScanRangeParams> ranges(1);
    ranges.front().scan_range.__set_palo_scan_range(tablet);
    std::string key;
    int64_t version = 0;
    ASSERT_TRUE(QueryCache::build_cache_key(ranges, param, &key, &version).ok());

    for (auto [cached, refresh] : {std::pair {false, false}, {true, false}, {true, true}}) {
        QueryCacheHandle hit;
        ASSERT_EQ(cached, cache.lookup(key, version, &hit));
        Scan scan(&_env, enabled());
        param.__set_force_refresh_query_cache(refresh);
        ASSERT_TRUE(scan.init({descriptor(1)}, false, TKeysType::DUP_KEYS, false, TPushAggOp::NONE,
                              param, ranges)
                            .ok());
        EXPECT_EQ(cached && !refresh, scan.local->_scan_ranges.empty());
        EXPECT_EQ(nullptr, scan.local->_initial_rf_batch());
        ASSERT_TRUE(scan.publish(descriptor(1)).ok());
        ASSERT_TRUE(scan.acquire().ok());
        ASSERT_TRUE(scan.local->_process_conjuncts(scan.state.get()).ok());
        scan.check_profile(0, 0);
        EXPECT_TRUE(scan.range().is_whole_value_range());
        if (!cached) {
            CacheResult result;
            cache.insert(key, version, result, {0}, 16);
        }
    }
}

TEST_F(DateTimeV2RfPushdownTest, WholeSecondInAndStoragePredicate) {
    const auto batch = timestamp(BATCH);
    for (bool common : {true, false}) {
        for (bool key : {true, false}) {
            auto options = enabled();
            options.__set_enable_common_expr_pushdown(common);
            Scan scan(&_env, options);
            auto status =
                    scan.run(descriptor(7, TRuntimeFilterType::IN_OR_BLOOM), {batch, batch}, key);
            ASSERT_TRUE(status.ok()) << status;
            scan.check_profile(1, 1);
            EXPECT_EQ(common ? 1 : 0, scan.local->_common_expr_ctxs_push_down.size());
            EXPECT_EQ(common ? 0 : 1, scan.local->_conjuncts.size());
            const auto& old = scan.local->_slot_id_to_value_range.at(0).second;
            EXPECT_TRUE(std::get<Range>(old).is_whole_value_range());
            if (key) {
                EXPECT_EQ(1, scan.local->_scan_keys.size());
                EXPECT_NE(std::string::npos, scan.local->_scan_keys.debug_string().find(BATCH));
                EXPECT_TRUE(scan.local->_olap_filters.empty());
                EXPECT_FALSE(scan.local->_colname_to_value_range.contains("row_date"));
            } else {
                EXPECT_EQ(0, scan.local->_scan_keys.size());
                ASSERT_EQ(1, scan.local->_olap_filters.size());
                const auto& filter = scan.local->_olap_filters.front();
                EXPECT_EQ("row_date", filter.column_name);
                EXPECT_EQ("*=", filter.condition_op);
                EXPECT_TRUE(filter.marked_by_runtime_filter);
                ASSERT_EQ(1, filter.condition_values.size());
                EXPECT_EQ(BATCH, filter.condition_values[0]);
                TabletColumn column;
                column.set_type(FieldType::OLAP_FIELD_TYPE_DATETIMEV2);
                column.set_frac(0);
                vectorized::Arena arena;
                std::unique_ptr<ColumnPredicate> predicate(
                        parse_to_predicate(column, 0, filter, &arena));
                ASSERT_NE(nullptr, predicate);
                EXPECT_EQ(PredicateType::EQ, predicate->type());
                // Storage predicates evaluate the column created by Schema for predicate reads.
                auto data = vectorized::PredicateColumnType<TYPE_DATETIMEV2>::create();
                for (auto value : {timestamp("2026-12-29 15:15:00"), batch, batch,
                                   timestamp("2026-12-29 15:30:01")}) {
                    data->get_data().push_back(DateTime(value));
                }
                uint16_t sel[] = {0, 1, 2, 3};
                EXPECT_EQ(2, predicate->evaluate(*data, sel, 4));
                EXPECT_EQ(1, sel[0]);
                EXPECT_EQ(2, sel[1]);
            }
        }
    }
}

TEST_F(DateTimeV2RfPushdownTest, AtomicInAndLimits) {
    const auto batch = timestamp(BATCH);
    const auto previous = timestamp("2026-12-29 15:15:00");
    auto options = enabled();
    options.__set_max_pushdown_conditions_per_column(2);
    for (auto us : {1, 500000, 999999}) {
        for (auto values : {std::vector<uint64_t> {batch, batch + us},
                            std::vector<uint64_t> {batch + us, batch}}) {
            Scan scan(&_env, options);
            ASSERT_TRUE(scan.run(descriptor(3), values).ok());
            scan.check_profile(1, 0, "Fractional=1");
            EXPECT_TRUE(scan.range().is_whole_value_range());
            EXPECT_FALSE(scan.range().get_marked_by_runtime_filter());
        }
    }
    Scan exact(&_env, options);
    ASSERT_TRUE(exact.run(descriptor(1), {batch, previous, batch}).ok());
    exact.check_profile(1, 1);
    EXPECT_EQ(2, exact.range().get_fixed_value_size());
    Scan over(&_env, options);
    ASSERT_TRUE(over.run(descriptor(2), {previous, batch, batch + 1}).ok());
    over.check_profile(1, 0, "Oversize=1");
    EXPECT_TRUE(over.range().is_whole_value_range());
    Scan empty(&_env, options);
    ASSERT_TRUE(empty.run(descriptor(4), {}).ok());
    empty.check_profile(1, 0, "EmptySet=1");
    EXPECT_TRUE(empty.range().is_whole_value_range());
    options.__set_max_scan_key_num(1);
    Scan key(&_env, options);
    ASSERT_TRUE(key.run(descriptor(5), {previous, batch}, true).ok());
    key.check_profile(1, 1);
    ASSERT_EQ(1, key.local->_olap_filters.size());
    EXPECT_EQ(2, key.local->_olap_filters[0].condition_values.size());
}

TEST_F(DateTimeV2RfPushdownTest, MinMaxDirectionsAndPrecision) {
    const auto low = timestamp("2024-02-29 23:59:59");
    const auto high = timestamp("2024-03-01 00:00:00");
    for (auto kind : {TMinMaxRuntimeFilterType::MIN, TMinMaxRuntimeFilterType::MAX,
                      TMinMaxRuntimeFilterType::MIN_MAX}) {
        auto desc = descriptor(5, TRuntimeFilterType::MIN_MAX);
        desc.__set_min_max_type(kind);
        Scan scan(&_env, enabled());
        auto st = scan.run(desc, {high, low});
        ASSERT_TRUE(st.ok()) << st;
        const int count = kind == TMinMaxRuntimeFilterType::MIN_MAX ? 2 : 1;
        scan.check_profile(count, count);
        ASSERT_EQ(count, scan.local->_olap_filters.size());
        for (const auto& cond : scan.local->_olap_filters) {
            EXPECT_TRUE(cond.marked_by_runtime_filter);
            ASSERT_EQ(1, cond.condition_values.size());
            if (cond.condition_op == ">=") {
                EXPECT_NE(TMinMaxRuntimeFilterType::MAX, kind);
                EXPECT_EQ("2024-02-29 23:59:59", cond.condition_values[0]);
            } else {
                EXPECT_NE(TMinMaxRuntimeFilterType::MIN, kind);
                EXPECT_EQ("<=", cond.condition_op);
                EXPECT_EQ("2024-03-01 00:00:00", cond.condition_values[0]);
            }
        }
    }

    auto desc = descriptor(5, TRuntimeFilterType::MIN_MAX);
    for (uint64_t value : {low, high, timestamp("9999-12-31 23:59:59")}) {
        Scan equal(&_env, enabled());
        ASSERT_TRUE(equal.run(desc, {value}).ok());
        equal.check_profile(2, 2);
        ASSERT_EQ(1, equal.range().get_fixed_value_size());
        EXPECT_EQ(value, equal.range().get_fixed_value_set().begin()->to_date_int_val());
    }
    Scan fractional(&_env, enabled());
    ASSERT_TRUE(fractional.run(desc, {low, high + 123456}).ok());
    fractional.check_profile(2, 1, "Fractional=1");
    ASSERT_EQ(1, fractional.local->_olap_filters.size());
    EXPECT_EQ(">=", fractional.local->_olap_filters[0].condition_op);
    EXPECT_EQ(low, fractional.range().get_range_min_value().to_date_int_val());
    EXPECT_TRUE(fractional.range().is_high_value_maximum());
    Scan none(&_env, enabled());
    ASSERT_TRUE(none.run(desc, {low + 999999, high + 1}).ok());
    none.check_profile(2, 0, "Fractional=2");
    EXPECT_TRUE(none.range().is_whole_value_range());
}

TEST_F(DateTimeV2RfPushdownTest, DeclaredAndActualNullAwareness) {
    for (auto type : {TRuntimeFilterType::IN, TRuntimeFilterType::MIN_MAX}) {
        auto desc = descriptor(5, type);
        desc.__set_null_aware(true);
        Scan scan(&_env, enabled());
        ASSERT_TRUE(scan.run(desc, {timestamp(BATCH)}).ok());
        const int count = type == TRuntimeFilterType::IN ? 1 : 2;
        scan.check_profile(count, 0, count == 1 ? "NullAware=1" : "NullAware=2");
        EXPECT_TRUE(scan.range().is_whole_value_range());
    }

    for (bool null_only : {false, true}) {
        Scan scan(&_env, enabled());
        auto desc = descriptor(7);
        desc.__set_null_aware(true);
        ASSERT_TRUE(scan.init({desc}).ok());
        std::shared_ptr<IRuntimeFilter> producer;
        ASSERT_TRUE(scan.state->register_producer_runtime_filter(desc, &producer).ok());
        auto column = vectorized::ColumnDateTimeV2::create();
        auto null_map = vectorized::ColumnUInt8::create();
        column->insert_value(0);
        null_map->insert_value(1);
        if (!null_only) {
            column->insert_value(timestamp(BATCH));
            null_map->insert_value(0);
        }
        producer->insert_batch(
                vectorized::ColumnNullable::create(std::move(column), std::move(null_map)), 0);
        ASSERT_TRUE(producer->publish(scan.state.get(), false).ok());
        // Independently exercise the actual NULL_AWARE node even if the plan lost the flag.
        scan.local->_runtime_filter_descs[0].__set_null_aware(false);
        ASSERT_TRUE(scan.open().ok());
        scan.check_profile(1, 0, "NullAware=1");
        EXPECT_TRUE(scan.range().is_whole_value_range());
    }
}

TEST_F(DateTimeV2RfPushdownTest, RejectOtherProbeShapes) {
    auto candidate = [](const TRuntimeFilterDesc& desc) {
        return DateTimeV2RfPushdown::probe_slot(desc, SCAN_NODE) != nullptr;
    };
    EXPECT_TRUE(candidate(descriptor(1)));
    EXPECT_FALSE(candidate(descriptor(1, TRuntimeFilterType::IN, false)));
    EXPECT_EQ(nullptr, DateTimeV2RfPushdown::probe_slot(descriptor(1), SCAN_NODE + 1));
    for (auto [from, to] : {std::pair {0, 3}, {3, 6}, {6, 0}, {0, 0}, {6, 6}}) {
        auto desc = descriptor(1);
        auto& nodes = desc.planId_to_target_expr.at(SCAN_NODE).nodes;
        nodes[0].type = create_type_desc(TYPE_DATETIMEV2, -1, to);
        nodes[1].type = create_type_desc(TYPE_DATETIMEV2, -1, from);
        EXPECT_FALSE(candidate(desc));
    }
    auto desc = descriptor(1);
    auto& nodes = desc.planId_to_target_expr.at(SCAN_NODE).nodes;
    nodes[1].type = create_type_desc(TYPE_DATETIME);
    EXPECT_FALSE(candidate(desc));
    nodes[1].type = create_type_desc(TYPE_DATETIMEV2, -1, 0);
    nodes[0].node_type = TExprNodeType::FUNCTION_CALL;
    EXPECT_FALSE(candidate(desc));
    nodes[0].node_type = TExprNodeType::CAST_EXPR;
    TExprNode outer = nodes[0];
    nodes.insert(nodes.begin(), outer);
    EXPECT_FALSE(candidate(desc));
    Scan direct(&_env, enabled());
    ASSERT_TRUE(direct.run(descriptor(2, TRuntimeFilterType::IN, false), {timestamp(BATCH)}).ok());
    direct.check_profile(0, 0);
    EXPECT_TRUE(direct.range().is_fixed_value_range());
}

TEST_F(DateTimeV2RfPushdownTest, TableModelsAndAggregateSafety) {
    for (auto [model, mow] : {std::pair {TKeysType::DUP_KEYS, false},
                              {TKeysType::UNIQUE_KEYS, true},
                              {TKeysType::UNIQUE_KEYS, false},
                              {TKeysType::AGG_KEYS, false}}) {
        for (bool key : {true, false}) {
            Scan scan(&_env, enabled());
            ASSERT_TRUE(scan.init({descriptor(1)}, key, model, mow).ok());
            ASSERT_TRUE(scan.publish(descriptor(1)).ok());
            ASSERT_TRUE(scan.open().ok());
            const bool safe = key || model == TKeysType::DUP_KEYS || mow;
            scan.check_profile(1, safe, safe ? "" : "UnsafeColumn=1");
        }
    }
    for (auto agg :
         {TPushAggOp::COUNT_ON_INDEX, TPushAggOp::MINMAX, TPushAggOp::COUNT, TPushAggOp::MIX}) {
        Scan scan(&_env, enabled());
        ASSERT_TRUE(scan.init({descriptor(1)}, false, TKeysType::DUP_KEYS, false, agg).ok());
        ASSERT_TRUE(scan.publish(descriptor(1)).ok());
        ASSERT_TRUE(scan.open().ok());
        const bool safe = agg == TPushAggOp::COUNT_ON_INDEX;
        scan.check_profile(1, safe, safe ? "" : "UnsafeColumn=1");
        EXPECT_EQ(safe, scan.range().is_fixed_value_range());
        if (safe) {
            ASSERT_EQ(1, scan.local->_olap_filters.size());
            const auto& filter = scan.local->_olap_filters.front();
            EXPECT_EQ("row_date", filter.column_name);
            EXPECT_EQ("*=", filter.condition_op);
            EXPECT_TRUE(filter.marked_by_runtime_filter);
            ASSERT_EQ(1, filter.condition_values.size());
            EXPECT_EQ(BATCH, filter.condition_values.front());
            ASSERT_EQ(1, scan.local->_conjuncts.size());
            const auto& root = scan.local->_conjuncts.front()->root();
            ASSERT_TRUE(root->is_rf_wrapper());
            EXPECT_NE(nullptr, dynamic_cast<vectorized::VCastExpr*>(
                                       root->get_impl()->children().front().get()));
        }
    }
}

TEST_F(DateTimeV2RfPushdownTest, SameColumnIntersectionAndEarlyEos) {
    auto direct = descriptor(1, TRuntimeFilterType::IN, false);
    auto widened = descriptor(2);
    for (bool reverse : {false, true}) {
        for (bool overlap : {false, true}) {
            auto descs = std::vector {direct, widened};
            if (reverse) {
                std::reverse(descs.begin(), descs.end());
            }
            Scan scan(&_env, enabled());
            ASSERT_TRUE(scan.init(descs).ok());
            auto values = std::vector {timestamp("2026-12-28 15:30:00"),
                                       timestamp("2026-12-29 15:15:00")};
            if (overlap) {
                values.push_back(timestamp(BATCH));
            }
            ASSERT_TRUE(scan.publish(direct, values).ok());
            ASSERT_TRUE(scan.publish(widened).ok());
            // Stop before preparing an empty scan list, which would itself cause EOS.
            ASSERT_TRUE(scan.local->_acquire_runtime_filter(scan.local->_initial_rf_batch()).ok());
            ASSERT_TRUE(scan.local->_process_conjuncts(scan.state.get()).ok());
            scan.check_profile(1, 1);
            EXPECT_EQ(!overlap, scan.local->_eos.load());
            EXPECT_EQ(!overlap, scan.range().is_empty_value_range());
            EXPECT_TRUE(scan.range().get_marked_by_runtime_filter());
            if (overlap) {
                ASSERT_EQ(1, scan.range().get_fixed_value_size());
                EXPECT_EQ(timestamp(BATCH),
                          scan.range().get_fixed_value_set().begin()->to_date_int_val());
            } else {
                EXPECT_EQ(nullptr, scan.local->_scan_dependency->is_blocked_by(nullptr));
                EXPECT_TRUE(scan.local->_olap_filters.empty());
            }
        }
    }
}

TEST_F(DateTimeV2RfPushdownTest, FirstSkipReasonSurvivesEarlyEos) {
    for (bool during_normalization : {true, false}) {
        SCOPED_TRACE(during_normalization);
        auto direct = descriptor(1, TRuntimeFilterType::IN, false);
        // A disjoint direct IN empties the range during normalization. A widened IN
        // empties the same range when the first eligible group is applied instead.
        auto disjoint = descriptor(2, TRuntimeFilterType::IN, !during_normalization);
        auto rejected = descriptor(3, TRuntimeFilterType::MIN_MAX);
        rejected.__set_null_aware(true);
        auto pending = descriptor(4);
        Scan scan(&_env, enabled());
        ASSERT_TRUE(scan.init({direct, disjoint, rejected, pending}).ok());
        ASSERT_TRUE(scan.publish(direct).ok());
        ASSERT_TRUE(scan.publish(disjoint, {timestamp("2026-12-29 15:15:00")}).ok());
        ASSERT_TRUE(scan.publish(rejected).ok());
        ASSERT_TRUE(scan.publish(pending).ok());
        ASSERT_TRUE(scan.acquire().ok());
        ASSERT_TRUE(scan.local->_process_conjuncts(scan.state.get()).ok());
        EXPECT_TRUE(scan.local->_eos.load());
        EXPECT_TRUE(scan.range().is_empty_value_range());
        EXPECT_EQ(nullptr, scan.local->_scan_dependency->is_blocked_by(nullptr));
        scan.check_profile(during_normalization ? 3 : 4, during_normalization ? 0 : 1,
                           "EarlyEos=1, NullAware=2");
    }
}

TEST_F(DateTimeV2RfPushdownTest, WireRoundTripAndSharedSetIsolation) {
    const auto desc = descriptor(5);
    Scan first(&_env, enabled());
    Scan second(&_env, enabled());
    ASSERT_TRUE(first.init({desc}).ok());
    ASSERT_TRUE(second.init({desc}).ok());
    const auto time = timestamp(BATCH);
    const auto before = timestamp("2026-12-28 15:30:00");
    const auto after = timestamp("2026-12-30 15:30:00");
    std::shared_ptr<IRuntimeFilter> producer;
    ASSERT_TRUE(first.state->register_producer_runtime_filter(desc, &producer).ok());
    auto data = vectorized::ColumnDateTimeV2::create();
    for (auto value : {before, time, after}) {
        data->insert_value(value);
    }
    producer->insert_batch(std::move(data), 0);
    PPublishFilterRequestV2 request;
    request.set_filter_id(desc.filter_id);
    request.mutable_query_id()->set_hi(1);
    request.mutable_query_id()->set_lo(2);
    ASSERT_TRUE(producer->serialize(&request).ok());
    PPublishFilterRequestV2 received;
    ASSERT_TRUE(received.ParseFromString(request.SerializeAsString()));
    UpdateRuntimeFilterParamsV2 params {&received, nullptr, TYPE_DATETIMEV2};
    std::shared_ptr<RuntimePredicateWrapper> shared;
    ASSERT_TRUE(IRuntimeFilter::create_wrapper(&params, &shared).ok());
    for (auto* scan : {&first, &second}) {
        auto& filter = scan->local->_runtime_filter_ctxs[0].runtime_filter;
        filter->update_filter(shared, 0, MonotonicMillis(), 0);
        ASSERT_TRUE(scan->acquire().ok());
    }
    auto get_set = [](Scan& scan) {
        return std::dynamic_pointer_cast<HybridSet<TYPE_DATETIMEV2>>(
                scan.local->_initial_filters.roots.at(0)->get_impl()->get_set_func());
    };
    auto set = get_set(first);
    ASSERT_NE(nullptr, set);
    ASSERT_EQ(set, get_set(second));
    ASSERT_EQ(3, set->size());
    auto allocations = set->_pool.size();
    auto derive = [&](Scan& scan, SQLFilterOp op) {
        DateTimeV2RfPushdown pushdown;
        scan.local->_collect_datetimev2_filters(pushdown);
        Range range("row_date", true, -1, 0);
        EXPECT_TRUE(range.add_range(op, DateTime(time)).ok());
        bool eos = false;
        auto lookup = [&](const SlotDescriptor&) { return &range; };
        EXPECT_TRUE(pushdown.apply(scan.local->_conjuncts, {}, lookup, 10, eos).ok());
        EXPECT_EQ(1, pushdown.applied());
        EXPECT_FALSE(eos);
        EXPECT_FALSE(range.get_marked_by_runtime_filter());
        return range.get_fixed_value_set();
    };
    auto future = std::async(std::launch::async, [&] { return derive(first, FILTER_LESS); });
    auto later = derive(second, FILTER_LARGER);
    EXPECT_EQ(std::set<DateTime> {DateTime(before)}, future.get());
    EXPECT_EQ(std::set<DateTime> {DateTime(after)}, later);

    // The same payload can be ready at open for one instance and arrive late for another.
    // Receiving it must not rebuild a scanner's already established storage range.
    Scan delayed(&_env, enabled());
    ASSERT_TRUE(delayed.init({desc}).ok());
    ASSERT_TRUE(delayed.open().ok());
    delayed.check_profile(0, 0);
    auto& consumer = delayed.local->_runtime_filter_ctxs[0].runtime_filter;
    consumer->update_filter(shared, 0, MonotonicMillis(), 0);
    int arrived = 0;
    ASSERT_TRUE(delayed.local->try_append_late_arrival_runtime_filter(&arrived).ok());
    ASSERT_EQ(1, arrived);
    ASSERT_EQ(1, delayed.local->_conjuncts.size());
    ASSERT_TRUE(delayed.local->_conjuncts.front()->root()->is_rf_wrapper());
    EXPECT_EQ(set, delayed.local->_conjuncts.front()->root()->get_impl()->get_set_func());
    EXPECT_TRUE(delayed.range().is_whole_value_range());
    delayed.check_profile(0, 0);
    EXPECT_EQ(allocations, set->_pool.size());
    EXPECT_EQ(3, set->size());
}

TEST_F(DateTimeV2RfPushdownTest, MissingDuplicateAndStaleRoots) {
    auto desc = descriptor(4, TRuntimeFilterType::MIN_MAX);
    for (int mode = 0; mode != 5; ++mode) {
        SCOPED_TRACE(mode);
        Scan scan(&_env, enabled());
        ASSERT_TRUE(scan.init({desc}).ok());
        ASSERT_TRUE(scan.publish(desc).ok());
        ASSERT_TRUE(scan.acquire().ok());
        auto& batch = scan.local->_initial_filters;
        ASSERT_EQ(2, batch.roots.size());
        if (mode == 0) {
            std::swap(batch.roots[0], batch.roots[1]);
        } else if (mode == 1) {
            batch.roots[1] = batch.roots[0];
        }
        DateTimeV2RfPushdown pushdown;
        scan.local->_collect_datetimev2_filters(pushdown);
        ASSERT_TRUE(scan.local->_normalize_conjuncts(scan.state.get()).ok());
        auto& live = scan.local->_conjuncts;
        ASSERT_EQ(2, live.size());
        if (mode == 2) {
            scan.local->_stale_expr_ctxs.push_back(live.back());
            live.pop_back();
        } else if (mode == 3) {
            scan.local->_common_expr_ctxs_push_down.push_back(live.back());
        } else if (mode == 4) {
            scan.local->_slot_id_to_value_range.clear();
        }
        ASSERT_TRUE(scan.local->_apply_datetimev2_filters(pushdown).ok());
        if (mode == 0) {
            EXPECT_EQ(2, pushdown.applied());
            EXPECT_TRUE(scan.range().is_fixed_value_range());
        } else {
            EXPECT_EQ(0, pushdown.applied());
            EXPECT_EQ(mode == 1 ? "InvalidStructure=2" : "PostNormalizeMismatch=2",
                      pushdown.skip_reasons());
            EXPECT_TRUE(scan.range().is_whole_value_range());
            EXPECT_FALSE(scan.range().get_marked_by_runtime_filter());
            EXPECT_FALSE(scan.local->_eos.load());
        }
    }
}

TEST_F(DateTimeV2RfPushdownTest, LateAndBloomDoNotSuppressIndependentBounds) {
    auto late = descriptor(1);
    auto adaptive = descriptor(2, TRuntimeFilterType::IN_OR_BLOOM);
    auto bounds = descriptor(3, TRuntimeFilterType::MIN_MAX);
    Scan scan(&_env, enabled());
    ASSERT_TRUE(scan.init({late, adaptive, bounds}).ok());
    std::shared_ptr<IRuntimeFilter> producer;
    ASSERT_TRUE(scan.state->register_producer_runtime_filter(adaptive, &producer).ok());
    ASSERT_TRUE(producer->init_bloom_filter(1).ok());
    ASSERT_TRUE(producer->change_to_bloom_filter().ok());
    auto column = vectorized::ColumnDateTimeV2::create();
    column->insert_value(timestamp(BATCH));
    producer->insert_batch(std::move(column), 0);
    ASSERT_TRUE(producer->publish(scan.state.get(), false).ok());
    ASSERT_TRUE(scan.publish(bounds).ok());
    ASSERT_TRUE(scan.open().ok());
    scan.check_profile(3, 2, "Bloom=1");
    ASSERT_EQ(1, scan.range().get_fixed_value_size());
    ASSERT_TRUE(scan.publish(late, {timestamp("2026-12-28 15:30:00")}).ok());
    int arrived = 0;
    ASSERT_TRUE(scan.local->try_append_late_arrival_runtime_filter(&arrived).ok());
    EXPECT_EQ(3, arrived);
    scan.check_profile(3, 2, "Bloom=1");
    EXPECT_EQ(1, scan.range().get_fixed_value_size());
}

TEST_F(DateTimeV2RfPushdownTest, OpenExitReleasesRoots) {
    class FailOnClone final : public vectorized::VLiteral {
    public:
        explicit FailOnClone(const TExprNode& node) : VLiteral(node) {}
        Status open(RuntimeState* state, vectorized::VExprContext* context,
                    FunctionContext::FunctionStateScope scope) override {
            if (scope == FunctionContext::THREAD_LOCAL) {
                return Status::InternalError("test clone failure");
            }
            return VLiteral::open(state, context, scope);
        }
    };
    Scan scan(&_env, enabled());
    ASSERT_TRUE(scan.init({descriptor(1)}).ok());
    ASSERT_TRUE(scan.publish(descriptor(1)).ok());
    TExprNode node;
    node.__set_node_type(TExprNodeType::BOOL_LITERAL);
    node.__set_type(create_type_desc(TYPE_BOOLEAN));
    TBoolLiteral value;
    value.__set_value(true);
    node.__set_bool_literal(value);
    auto ctx = vectorized::VExprContext::create_shared(std::make_shared<FailOnClone>(node));
    ASSERT_TRUE(ctx->prepare(scan.state.get(), scan.op->row_descriptor()).ok());
    ASSERT_TRUE(ctx->open(scan.state.get()).ok());
    scan.op->_stale_expr_ctxs.push_back(ctx);
    auto st = scan.open();
    ASSERT_FALSE(st.ok());
    EXPECT_NE(std::string::npos, st.to_string().find("test clone failure"));
    EXPECT_TRUE(scan.local->_initial_filters.entries.empty());
    EXPECT_TRUE(scan.local->_initial_filters.roots.empty());
    ASSERT_EQ(1, scan.local->_conjuncts.size());
    EXPECT_TRUE(scan.local->_conjuncts[0]->root()->is_rf_wrapper());
}

TEST_F(DateTimeV2RfPushdownTest, MinimumTimeAndAdjacentSecond) {
    const auto minimum = type_limit<DateTime>::min();
    const auto next = DateTime(timestamp("0000-01-01 00:00:01"));
    ASSERT_EQ(MIN_DATETIME_V2, minimum.to_date_int_val());
    ASSERT_LT(minimum.to_date_int_val(), next.to_date_int_val());
    for (bool nullable : {false, true}) {
        using RF = TRuntimeFilterType;
        using MM = TMinMaxRuntimeFilterType;
        for (auto [type, kind] : {std::pair {RF::IN, MM::MIN_MAX},
                                  {RF::MIN_MAX, MM::MIN},
                                  {RF::MIN_MAX, MM::MAX},
                                  {RF::MIN_MAX, MM::MIN_MAX}}) {
            SCOPED_TRACE(testing::Message()
                         << "nullable=" << nullable << " type=" << type << " kind=" << kind);
            auto desc = descriptor(1, type);
            if (type == RF::MIN_MAX) {
                desc.__set_min_max_type(kind);
            }
            desc.planId_to_target_expr.at(SCAN_NODE).nodes.back().__set_is_nullable(nullable);
            Scan scan(&_env, enabled());
            scan.descs->get_slot_descriptor(0)->_is_nullable = nullable;
            ASSERT_TRUE(scan.run(desc, {MIN_DATETIME_V2}).ok());
            const int roots = type == RF::MIN_MAX && kind == MM::MIN_MAX ? 2 : 1;
            scan.check_profile(roots, roots);
            EXPECT_FALSE(scan.range().contain_null());
            const auto& filters = scan.local->_olap_filters;
            if (kind == MM::MIN) {
                auto range = scan.range();
                EXPECT_TRUE(range.is_in_range(minimum));
                EXPECT_TRUE(range.is_in_range(next));
                if (nullable) {
                    ASSERT_EQ(1, filters.size());
                    EXPECT_EQ("is", filters[0].condition_op);
                    EXPECT_EQ(std::vector<std::string> {"not null"}, filters[0].condition_values);
                } else {
                    EXPECT_TRUE(filters.empty());
                }
            } else {
                // A closed interval [TYPE_MIN, TYPE_MIN] also becomes an IN condition.
                ASSERT_EQ(1, scan.range().get_fixed_value_size());
                EXPECT_TRUE(scan.range().get_fixed_value_set().contains(minimum));
                ASSERT_EQ(1, filters.size());
                EXPECT_EQ("*=", filters[0].condition_op);
                EXPECT_EQ(std::vector<std::string> {"0000-01-01 00:00:00"},
                          filters[0].condition_values);
                EXPECT_TRUE(filters[0].marked_by_runtime_filter);
            }
        }
    }
}

TEST_F(DateTimeV2RfPushdownTest, MinimumTimeContradictsStaticLowerBound) {
    for (bool nullable : {false, true}) {
        Scan scan(&_env, enabled());
        auto desc = descriptor(1, TRuntimeFilterType::MIN_MAX);
        desc.__set_min_max_type(TMinMaxRuntimeFilterType::MAX);
        desc.planId_to_target_expr.at(SCAN_NODE).nodes.back().__set_is_nullable(nullable);
        scan.descs->get_slot_descriptor(0)->_is_nullable = nullable;
        ASSERT_TRUE(scan.init({desc}).ok());
        ASSERT_TRUE(scan.publish(desc, {MIN_DATETIME_V2}).ok());
        ASSERT_TRUE(scan.acquire().ok());
        DateTimeV2RfPushdown pushdown;
        scan.local->_collect_datetimev2_filters(pushdown);
        ASSERT_TRUE(scan.local->_normalize_conjuncts(scan.state.get()).ok());
        auto& range = std::get<Range>(scan.local->_colname_to_value_range.at("row_date"));
        ASSERT_TRUE(range.add_range(FILTER_LARGER, type_limit<DateTime>::min()).ok());
        ASSERT_FALSE(range.is_empty_value_range());
        ASSERT_TRUE(scan.local->_apply_datetimev2_filters(pushdown).ok());
        EXPECT_EQ(1, pushdown.applied());
        EXPECT_TRUE(range.is_empty_value_range());
        EXPECT_FALSE(range.contain_null());
        EXPECT_FALSE(range.get_marked_by_runtime_filter());
        EXPECT_TRUE(scan.local->_eos.load());
        EXPECT_EQ(nullptr, scan.local->_scan_dependency->is_blocked_by(nullptr));
    }
}

TEST_F(DateTimeV2RfPushdownTest, StaticRangesAndRandomizedReference) {
    constexpr uint32_t seed = 208031;
    std::minstd_rand random(seed);
    const auto leap_start = timestamp("2024-02-29 00:00:00");
    const auto leap_end = timestamp("2024-02-29 23:59:59");
    const std::vector<uint64_t> domain = {timestamp("0001-01-01 00:00:00"),
                                          timestamp("2024-02-28 23:59:59"),
                                          leap_start,
                                          timestamp("2024-02-29 15:30:00"),
                                          leap_end,
                                          timestamp("2024-03-01 00:00:00"),
                                          timestamp("9999-12-31 23:59:59"),
                                          MIN_DATETIME_V2,
                                          timestamp("0000-01-01 00:00:01")};
    for (bool in : {false, true}) {
        for (bool fractional : {false, true}) {
            auto desc = descriptor(7, in ? TRuntimeFilterType::IN : TRuntimeFilterType::MIN_MAX);
            const uint64_t min = leap_start, max = leap_end + (fractional ? 1 : 0);
            Scan scan(&_env, enabled());
            ASSERT_TRUE(scan.init({desc}).ok());
            ASSERT_TRUE(scan.publish(desc, {min, max}).ok());
            ASSERT_TRUE(scan.acquire().ok());
            const auto& roots = scan.local->_initial_filters.roots;
            auto* slot = scan.descs->get_slot_descriptor(0);
            for (int trial = 0; trial < 128; ++trial) {
                SCOPED_TRACE(testing::Message() << "seed=" << seed << " trial=" << trial
                                                << " in=" << in << " fractional=" << fractional);
                uint64_t a = domain[random() % domain.size()];
                uint64_t b = domain[random() % domain.size()];
                if (a > b) {
                    std::swap(a, b);
                }
                Range r("row_date", true, -1, 0);
                const bool null_only = trial % 4 == 0;
                const bool fixed = trial % 4 == 1;
                const bool strict = trial % 4 == 2;
                if (null_only) {
                    r.set_contain_null(true);
                } else if (fixed) {
                    ASSERT_TRUE(r.add_fixed_value(DateTime(a)).ok());
                    ASSERT_TRUE(r.add_fixed_value(DateTime(b)).ok());
                } else {
                    ASSERT_TRUE(r.add_range(strict ? FILTER_LARGER : FILTER_LARGER_OR_EQUAL,
                                            DateTime(a))
                                        .ok());
                    ASSERT_TRUE(
                            r.add_range(strict ? FILTER_LESS : FILTER_LESS_OR_EQUAL, DateTime(b))
                                    .ok());
                }
                DateTimeV2RfPushdown pushdown;
                pushdown.collect(desc, slot, roots);
                bool eos = r.is_empty_value_range();
                ASSERT_TRUE(pushdown.apply(
                                            scan.local->_conjuncts, {},
                                            [&](const auto&) { return &r; }, 2, eos)
                                    .ok());
                const bool skip = in && fractional;
                bool nonempty = null_only && skip;
                EXPECT_EQ(nonempty, r.contain_null());
                for (auto value : domain) {
                    const bool original = !null_only && (fixed    ? (value == a || value == b)
                                                         : strict ? (a < value && value < b)
                                                                  : (a <= value && value <= b));
                    const bool allowed = in ? (skip || value == min || value == max)
                                            : (value >= min && (fractional || value <= max));
                    const bool actual = r.is_fixed_value_range()
                                                ? r.get_fixed_value_set().contains(DateTime(value))
                                                : r.is_in_range(DateTime(value));
                    EXPECT_EQ(original && allowed, actual) << value;
                    nonempty |= actual;
                }
                EXPECT_FALSE(r.get_marked_by_runtime_filter());
                EXPECT_EQ(r.is_empty_value_range(), eos);
                if (nonempty) {
                    EXPECT_FALSE(eos);
                }
            }
        }
    }
}

TEST_F(DateTimeV2RfPushdownTest, CollectUsesBoundConsumerDescriptor) {
    auto desc = descriptor(1);
    Scan scan(&_env, enabled());
    ASSERT_TRUE(scan.init({desc}).ok());
    ASSERT_TRUE(scan.publish(desc).ok());
    ASSERT_TRUE(scan.acquire().ok());
    // The parent plan is not the descriptor snapshot against which the batch was verified.
    scan.op->_runtime_filter_descs[0].__set_null_aware(true);
    ASSERT_TRUE(scan.local->_process_conjuncts(scan.state.get()).ok());
    scan.check_profile(1, 1);
    ASSERT_EQ(1, scan.range().get_fixed_value_size());
    EXPECT_EQ(timestamp(BATCH), scan.range().get_fixed_value_set().begin()->to_date_int_val());
}

TEST_F(DateTimeV2RfPushdownTest, BadMetadataAndBinding) {
    auto desc = descriptor(4);
    for (int mode = 0; mode < 5; ++mode) {
        SCOPED_TRACE(mode);
        Scan scan(&_env, enabled());
        ASSERT_TRUE(scan.init({desc}).ok());
        if (mode == 0) {
            scan.local->_runtime_filter_descs.front().filter_id = 9;
        } else if (mode == 1) {
            scan.op->_colname_to_slot_id.at("row_date") = 2;
        } else if (mode == 2) {
            scan.local->_runtime_filter_descs[0]
                    .planId_to_target_expr.at(SCAN_NODE)
                    .nodes.back()
                    .slot_ref.tuple_id = 22;
        } else if (mode == 3) {
            scan.local->_runtime_filter_descs[0].src_expr.nodes[0].type =
                    create_type_desc(TYPE_DATETIMEV2, -1, 3);
        } else {
            auto* tuple = scan.descs->get_tuple_descriptor(0);
            tuple->_slots.push_back(tuple->_slots.front());
        }
        ASSERT_TRUE(scan.publish(desc).ok());
        ASSERT_TRUE(scan.open().ok());
        if (mode == 0) {
            scan.check_profile(0, 0, "", 1);
        } else {
            scan.check_profile(1, 0, mode == 3 ? "UnsupportedType=1" : "UnsafeColumn=1");
        }
        EXPECT_TRUE(scan.range().is_whole_value_range());
    }
}

TEST_F(DateTimeV2RfPushdownTest, InvalidLiteralOrReversedPairSkipsWholeFilter) {
    for (bool null_literal : {true, false}) {
        Scan scan(&_env, enabled());
        auto desc = descriptor(1, TRuntimeFilterType::MIN_MAX);
        ASSERT_TRUE(scan.init({desc}).ok());
        ASSERT_TRUE(scan.publish(desc, {timestamp(BATCH), timestamp("2026-12-29 15:45:00")}).ok());
        ASSERT_TRUE(scan.acquire().ok());
        const auto roots = scan.local->_initial_filters.roots;
        ASSERT_EQ(2, roots.size());
        auto first = roots[0]->get_impl()->children();
        auto second = roots[1]->get_impl()->children();
        if (null_literal) {
            TExprNode node;
            node.__set_type(create_type_desc(TYPE_DATETIMEV2, -1, 6));
            node.__set_node_type(TExprNodeType::NULL_LITERAL);
            node.__set_is_nullable(true);
            second[1] = vectorized::VLiteral::create_shared(node);
        } else {
            std::swap(first[1], second[1]);
        }
        roots[0]->get_impl()->set_children(first);
        roots[1]->get_impl()->set_children(second);
        ASSERT_TRUE(scan.local->_process_conjuncts(scan.state.get()).ok());
        scan.check_profile(2, 0, null_literal ? "InvalidStructure=2" : "InvertedBounds=2");
        EXPECT_TRUE(scan.local->_olap_filters.empty());
        EXPECT_TRUE(scan.range().is_whole_value_range());
        EXPECT_FALSE(scan.local->_eos.load());
        ASSERT_EQ(2, scan.local->_conjuncts.size());
        for (size_t i = 0; i < roots.size(); ++i) {
            EXPECT_EQ(roots[i], scan.local->_conjuncts[i]->root());
        }
    }
}

TEST_F(DateTimeV2RfPushdownTest, AdaptiveResidualIsNotAnExactSet) {
    const auto batch = timestamp(BATCH);
    const auto prev = timestamp("2026-12-29 15:15:00");
    // Sample a fully matching block. The wrapper may then pass an entire nonmatching block.
    Scan scan(&_env);
    ASSERT_TRUE(scan.run(descriptor(7), {batch}).ok());
    ASSERT_EQ(1, scan.local->_conjuncts.size());
    auto* wrapper = dynamic_cast<vectorized::VRuntimeFilterWrapper*>(
            scan.local->_conjuncts[0]->root().get());
    ASSERT_NE(nullptr, wrapper);
    ASSERT_NE(nullptr, wrapper->_always_true_counter);
    for (auto value : {batch, prev}) {
        auto data = vectorized::ColumnDateTimeV2::create(2, value);
        vectorized::Block block;
        auto type = std::make_shared<vectorized::DataTypeDateTimeV2>(0);
        block.insert({vectorized::make_nullable(std::move(data)), vectorized::make_nullable(type),
                      "row_date"});
        auto status = vectorized::VExprContext::filter_block(scan.local->_conjuncts, &block, 1);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(2, block.rows());
        EXPECT_EQ(value == batch ? 0 : 2, wrapper->_always_true_counter->value());
    }
    Scan optimized(&_env, enabled());
    ASSERT_TRUE(optimized.run(descriptor(7), {batch}).ok());
    EXPECT_EQ(std::set<DateTime> {DateTime(batch)}, optimized.range().get_fixed_value_set());
    EXPECT_EQ(1, optimized.local->_conjuncts.size());
}

TEST_F(DateTimeV2RfPushdownTest, OppositeSessionFlagsAndNullableCast) {
    auto desc = descriptor(1);
    auto& probe = desc.planId_to_target_expr.at(SCAN_NODE).nodes;
    // MAX on the build side may be nullable even when the underlying scan column is not.
    probe.back().__set_is_nullable(false);
    Scan enabled_scan(&_env, enabled());
    Scan disabled_scan(&_env);
    for (auto* scan : {&enabled_scan, &disabled_scan}) {
        scan->descs->get_slot_descriptor(0)->_is_nullable = false;
        ASSERT_TRUE(scan->init({desc}).ok());
        ASSERT_TRUE(scan->publish(desc).ok());
    }
    auto future = std::async(std::launch::async, [&] { return enabled_scan.open(); });
    ASSERT_TRUE(disabled_scan.open().ok());
    ASSERT_TRUE(future.get().ok());
    disabled_scan.check_profile(0, 0);
    enabled_scan.check_profile(1, 1);
    EXPECT_TRUE(disabled_scan.range().is_whole_value_range());
    EXPECT_TRUE(enabled_scan.range().is_fixed_value_range());
    EXPECT_FALSE(enabled_scan.range().is_nullable_col());
}

} // namespace doris::pipeline::test
