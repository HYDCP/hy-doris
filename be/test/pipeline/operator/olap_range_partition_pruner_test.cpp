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

#include "pipeline/exec/olap_range_partition_pruner.h"

#include <cstring>
#include <future>

#include "exprs/hybrid_set.h"
#include "gen_cpp/internal_service.pb.h"
#include "olap/rowset/rowset_factory.h"
#include "olap/rowset/rowset_reader.h"
#include "olap/storage_engine.h"
#include "olap/tablet.h"
#include "olap/tablet_manager.h"
#include "pipeline/exec/olap_scan_operator.h"
#include "pipeline/query_cache/query_cache.h"
#include "testutil/runtime_filter_test_util.h"
#include "util/defer_op.h"
#include "vec/columns/column_nullable.h"
#include "vec/exprs/vliteral.h"
#include "vec/exprs/vslot_ref.h"
#include "vec/runtime/shared_hash_table_controller.h"

namespace doris::pipeline::test {
namespace {
TExprNode date_node(const std::string& text, int scale = 0, PrimitiveType type = TYPE_DATETIMEV2) {
    TExprNode node;
    node.__set_type(create_type_desc(type, -1, scale));
    node.__set_node_type(TExprNodeType::DATE_LITERAL);
    node.__set_num_children(0);
    TDateLiteral literal;
    literal.__set_value(text);
    node.__set_date_literal(literal);
    return node;
}

TExprNode integer_node(PrimitiveType type, int64_t value) {
    TExprNode node;
    node.__set_type(create_type_desc(type));
    node.__set_num_children(0);
    node.__set_node_type(TExprNodeType::INT_LITERAL);
    TIntLiteral literal;
    literal.__set_value(value);
    node.__set_int_literal(literal);
    return node;
}

TExprNode large_node(const std::string& text) {
    TExprNode node;
    node.__set_type(create_type_desc(TYPE_LARGEINT));
    node.__set_num_children(0);
    node.__set_node_type(TExprNodeType::LARGE_INT_LITERAL);
    TLargeIntLiteral literal;
    literal.__set_value(text);
    node.__set_large_int_literal(literal);
    return node;
}

TPartitionBoundary boundary(int id, const TExprNode& start, const TExprNode& end, int slot = 0) {
    TPartitionBoundary b;
    b.__set_partition_id(id);
    b.__set_slot_id(slot);
    b.__set_range_start(start);
    b.__set_range_end(end);
    return b;
}

TOlapScanNode daily_plan() {
    TOlapScanNode plan;
    plan.__set_tuple_id(0);
    plan.__set_keyType(TKeysType::DUP_KEYS);
    plan.__set_range_pruning_filter_ids({1});
    std::vector<TPartitionBoundary> bounds;
    for (int day = 27; day < 31; ++day) {
        auto midnight = [](int day) {
            return date_node(fmt::format("2026-12-{} 00:00:00", day), 3);
        };
        bounds.push_back(boundary(day, midnight(day), midnight(day + 1)));
    }
    plan.__set_partition_boundaries(bounds);
    return plan;
}
} // namespace

class OlapRangePartitionPrunerTest : public RuntimeFilterTestBase {
protected:
    bool accepts(PrimitiveType type, TPartitionBoundary b) {
        TypeDescriptor desc(type);
        desc.scale = 0;
        Instance instance(&_env, {}, {{desc, "p"}});
        auto plan = daily_plan();
        plan.__set_partition_boundaries({b});
        return OlapRangePartitionPruner(plan, *instance.descs->get_tuple_descriptor(0)).usable();
    }
};

TEST_F(OlapRangePartitionPrunerTest, RejectLossyAndMalformedDates) {
    const auto end = date_node("2026-12-30 00:00:00");
    for (const auto& text :
         {"2026-12-29 15:30:00.12", "2026-12-29 15:30:00.120000", "2026-12-29 00:00:00"}) {
        EXPECT_TRUE(accepts(TYPE_DATETIMEV2, boundary(1, date_node(text, 2), end))) << text;
    }
    for (const auto& text :
         {"2026-12-29 15:30:00.124", "2026-02-29 00:00:00", "2026-12-29 24:00:00",
          "2026-12-29 15:30:00.0000000", "26-12-29 00:00:00", "2026-12-29", "invalid"}) {
        EXPECT_FALSE(accepts(TYPE_DATETIMEV2, boundary(1, date_node(text, 2), end))) << text;
    }
    EXPECT_TRUE(accepts(TYPE_DATEV2, boundary(1, date_node("2024-02-29", 0, TYPE_DATEV2),
                                              date_node("2024-03-01", 0, TYPE_DATEV2))));
    EXPECT_FALSE(accepts(TYPE_DATEV2, boundary(1, date_node("26-12-14", 0, TYPE_DATEV2),
                                               date_node("2026-12-15", 0, TYPE_DATEV2))));
    EXPECT_FALSE(accepts(TYPE_DATEV2, boundary(1, date_node("2024-02-29", 0, TYPE_DATEV2), end)));
    EXPECT_FALSE(accepts(TYPE_DATETIMEV2, boundary(1, end, end)));
    auto b = daily_plan().partition_boundaries[0];
    b.__set_range_end_inclusive(true);
    EXPECT_FALSE(accepts(TYPE_DATETIMEV2, b));
    b.__set_range_end_inclusive(false);
    b.__set_list_values({});
    EXPECT_FALSE(accepts(TYPE_DATETIMEV2, b));
}

TEST_F(OlapRangePartitionPrunerTest, IntegerWidths) {
    EXPECT_TRUE(accepts(TYPE_TINYINT, boundary(1, integer_node(TYPE_TINYINT, -128),
                                               integer_node(TYPE_TINYINT, 127))));
    // Narrowing 260 to 4 before validation would make this look like a legal range.
    EXPECT_FALSE(accepts(TYPE_TINYINT, boundary(1, integer_node(TYPE_TINYINT, 0),
                                                integer_node(TYPE_TINYINT, 260))));
    for (auto type : {TYPE_TINYINT, TYPE_SMALLINT, TYPE_INT, TYPE_BIGINT}) {
        EXPECT_TRUE(accepts(type, boundary(1, integer_node(type, -1), integer_node(type, 1))));
        if (type != TYPE_BIGINT) {
            EXPECT_FALSE(accepts(
                    type, boundary(1, integer_node(type, INT64_MIN), integer_node(type, 1))));
            EXPECT_FALSE(accepts(
                    type, boundary(1, integer_node(type, 0), integer_node(type, INT64_MAX))));
        }
    }
    auto low = large_node("-170141183460469231731687303715884105728");
    auto high = large_node("170141183460469231731687303715884105727");
    EXPECT_TRUE(accepts(TYPE_LARGEINT, boundary(1, low, high)));
    for (const auto& value : {"170141183460469231731687303715884105728", "13x", "", "1.5", "-",
                              "-170141183460469231731687303715884105729"}) {
        EXPECT_FALSE(accepts(TYPE_LARGEINT, boundary(1, low, large_node(value)))) << value;
    }
}

TEST_F(OlapRangePartitionPrunerTest, MissingIdsAndOptionalScale) {
    Instance instance(&_env);
    auto plan = daily_plan();
    auto& bounds = plan.partition_boundaries;
    bounds[0].__isset.partition_id = false;
    bounds[1].__set_partition_id(-1);
    // Stale payloads behind unset Thrift fields must not affect the diagnostic.
    for (auto* node : {&bounds[2].range_start, &bounds[3].range_start}) {
        node->type.types.front().scalar_type.__set_scale(7);
    }
    bounds[2].range_start.type.types.front().scalar_type.__isset.scale = false;
    auto missing_scalar = bounds[3];
    missing_scalar.__set_partition_id(31);
    missing_scalar.range_start.type.types.front().__isset.scalar_type = false;
    bounds.push_back(missing_scalar);
    OlapRangePartitionPruner pruner(plan, *instance.descs->get_tuple_descriptor(0));
    EXPECT_FALSE(pruner.usable());
    EXPECT_EQ(1, pruner.boundary_errors().at("MissingPartition"));
    EXPECT_EQ(2, pruner.boundary_errors().at("BoundaryType"));
    EXPECT_EQ(1, pruner.boundary_errors().at("BoundaryScale"));
}

class OlapRfIntegrationTest : public RuntimeFilterTestBase {
protected:
    void SetUp() override {
        RuntimeFilterTestBase::SetUp();
        auto* env = ExecEnv::GetInstance();
        saved = std::move(env->_storage_engine);
        env->set_storage_engine(std::make_unique<StorageEngine>(EngineOptions {}));
        auto& engine = static_cast<StorageEngine&>(env->storage_engine());
        // Interleave partitions and vary versions to detect a permutation of any task vector.
        for (int bucket = 0; bucket < 4; ++bucket) {
            for (int day = 27; day < 31; ++day) {
                int64_t id = day * 10 + bucket;
                auto meta = std::make_shared<TabletMeta>();
                meta->_tablet_id = id;
                meta->set_tablet_uid({id, 0});
                ASSERT_TRUE(meta->set_partition_id(day).ok());
                meta->_schema = std::make_shared<TabletSchema>();
                auto tablet = std::make_shared<Tablet>(engine, meta, nullptr);
                auto rs = std::make_shared<RowsetMeta>();
                rs->set_tablet_id(id);
                rs->set_rowset_type(BETA_ROWSET);
                rs->set_rowset_state(VISIBLE);
                rs->set_version({0, id});
                rs->set_tablet_schema(meta->_schema);
                RowsetSharedPtr rowset;
                auto st = RowsetFactory::create_rowset(meta->_schema, "", rs, &rowset);
                ASSERT_TRUE(st.ok()) << st;
                tablet->_rs_version_map[{0, id}] = rowset;
                tablet->_timestamped_version_tracker.add_version({0, id});
                engine.tablet_manager()->_get_tablet_map(id)[id] = tablet;
                TPaloScanRange task;
                task.__set_tablet_id(id);
                task.__set_version(std::to_string(id));
                ranges.emplace_back().scan_range.__set_palo_scan_range(task);
            }
        }
    }

    void TearDown() override {
        ExecEnv::GetInstance()->set_storage_engine(std::move(saved));
        RuntimeFilterTestBase::TearDown();
    }

    std::unique_ptr<BaseStorageEngine> saved;
    std::vector<TScanRangeParams> ranges;

    struct Scan : Instance {
        using Instance::Instance;
        std::unique_ptr<OlapScanOperatorX> op;
        std::unique_ptr<OlapScanLocalState> local;

        Status init(const TOlapScanNode& plan, const std::vector<TRuntimeFilterDesc>& desc,
                    const std::vector<TScanRangeParams>& ranges, const TQueryCacheParam& cache = {},
                    const std::vector<TExpr>& predicates = {}) {
            TPlanNode node;
            node.__set_node_id(SCAN_NODE);
            node.__set_conjuncts(predicates);
            node.__set_node_type(TPlanNodeType::OLAP_SCAN_NODE);
            node.__set_row_tuples({0});
            node.__set_nullable_tuples({false});
            node.__set_limit(-1);
            node.__set_runtime_filters(desc);
            node.__set_olap_scan_node(plan);
            op = std::make_unique<OlapScanOperatorX>(&pool, node, 0, *descs, 1, cache);
            RETURN_IF_ERROR(op->init(node, state.get()));
            RETURN_IF_ERROR(op->open(state.get()));
            local = std::make_unique<OlapScanLocalState>(state.get(), op.get());
            LocalStateInfo info {&profile, ranges, nullptr, {}, 0};
            RETURN_IF_ERROR(local->init(state.get(), info));
            return local->prepare(state.get());
        }

        Status process() {
            RETURN_IF_ERROR(local->_acquire_runtime_filter(local->_initial_rf_batch()));
            return local->_process_conjuncts(state.get());
        }

        void expect_counts(int filters, int partitions, int tablets) {
            auto* profile = local->profile();
            auto check = [&](const char* name, int expected) {
                auto* counter = profile->get_counter(name);
                ASSERT_NE(nullptr, counter) << name;
                EXPECT_EQ(1, counter->level()) << name;
                EXPECT_EQ(expected, counter->value()) << name;
            };
            check("RangePruningFiltersApplied", filters);
            check("PartitionsPrunedByRuntimeFilter", partitions);
            check("TabletsPrunedByRuntimeFilter", tablets);
            EXPECT_EQ(16, profile->get_counter("TabletNum")->value());
            EXPECT_EQ(1, profile->get_counter("RuntimeFilterPartitionPruneTime")->level());
            EXPECT_TRUE(local->_initial_filters.entries.empty());
            EXPECT_TRUE(local->_initial_filters.outcomes.empty());
            EXPECT_TRUE(local->_initial_filters.roots.empty());
        }

        void expect_reason(std::string_view reason) {
            auto* text = local->profile()->get_info_string("RangePruningSkipReason");
            ASSERT_NE(nullptr, text);
            EXPECT_NE(std::string::npos, text->find(reason)) << *text;
        }
    };
};

TEST_F(OlapRfIntegrationTest, StablePreparedTaskCompaction) {
    for (bool cast : {true, false}) {
        for (auto type : {TRuntimeFilterType::IN, TRuntimeFilterType::MIN_MAX,
                          TRuntimeFilterType::IN_OR_BLOOM}) {
            Scan scan(&_env);
            auto desc = descriptor(1, type, cast);
            desc.__set_null_aware(false);
            auto st = scan.init(daily_plan(), {desc}, ranges);
            ASSERT_TRUE(st.ok()) << st;
            ASSERT_TRUE(scan.publish(desc).ok());
            auto& local = *scan.local;
            ASSERT_EQ(16, local._read_sources.size());
            auto first_kept = local._read_sources[2].rs_splits.at(0).rs_reader;
            st = scan.process();
            ASSERT_TRUE(st.ok()) << st;
            scan.expect_counts(1, 0, 0);
            EXPECT_EQ(3, local._pruned_partitions.size());
            ASSERT_TRUE(local._compact_scan_tasks().ok());
            scan.expect_counts(1, 3, 12);
            ASSERT_EQ(4, local._scan_ranges.size());
            ASSERT_EQ(4, local._tablets.size());
            ASSERT_EQ(4, local._read_sources.size());
            EXPECT_EQ(first_kept, local._read_sources[0].rs_splits.at(0).rs_reader);
            for (int i = 0; i < 4; ++i) {
                EXPECT_EQ(290 + i, local._scan_ranges[i]->tablet_id);
                EXPECT_EQ(290 + i, local._tablets[i].version);
                EXPECT_EQ(290 + i, local._tablets[i].tablet->tablet_id());
            }
            EXPECT_TRUE(local._pruned_partitions.empty());
        }
    }
}

TEST_F(OlapRfIntegrationTest, EndExclusiveAndAllTasksRemoved) {
    Scan scan(&_env);
    auto desc = descriptor(1);
    ASSERT_TRUE(scan.init(daily_plan(), {desc}, ranges).ok());
    ASSERT_TRUE(scan.publish(desc, {timestamp("2026-12-31 00:00:00")}).ok());
    auto st = scan.local->open(scan.state.get());
    ASSERT_TRUE(st.ok()) << st;
    scan.expect_counts(1, 4, 16);
    EXPECT_TRUE(scan.local->_eos.load());
    EXPECT_TRUE(scan.local->_scan_dependency->ready());
    EXPECT_TRUE(scan.local->_tablets.empty());
    EXPECT_TRUE(scan.local->_read_sources.empty());
    EXPECT_TRUE(scan.local->_scan_ranges.empty());
    EXPECT_TRUE(scan.local->_pruned_partitions.empty());
}

TEST_F(OlapRfIntegrationTest, SignedIntegerEndpointMembership) {
    auto plan = daily_plan();
    for (auto& b : plan.partition_boundaries) {
        int start = (b.partition_id - 29) * 10;
        b.__set_range_start(integer_node(TYPE_INT, start));
        b.__set_range_end(integer_node(TYPE_INT, start + 10));
    }
    for (auto kind : {TRuntimeFilterType::IN, TRuntimeFilterType::MIN_MAX}) {
        for (int value : {-21, -20, -11, -10, -1, 0, 9, 10, 19, 20}) {
            Scan scan(&_env, {}, {{TypeDescriptor(TYPE_INT), "p"}});
            auto desc = descriptor(1, kind, false, 0, TYPE_INT);
            desc.__set_null_aware(false);
            ASSERT_TRUE(scan.init(plan, {desc}, ranges).ok());
            auto values = vectorized::ColumnInt32::create();
            values->insert_value(value);
            ASSERT_TRUE(scan.publish_column(desc, std::move(values)).ok());
            ASSERT_TRUE(scan.process().ok());
            scan.expect_counts(1, 0, 0);
            for (int id = 27; id <= 30; ++id) {
                const auto start = (id - 29) * 10;
                EXPECT_EQ(value < start || value >= start + 10,
                          scan.local->_pruned_partitions.contains(id))
                        << value << " in " << id;
            }
        }
    }
}

TEST_F(OlapRfIntegrationTest, OneSidedAndMicrosecondBounds) {
    for (auto kind : {TMinMaxRuntimeFilterType::MIN, TMinMaxRuntimeFilterType::MAX,
                      TMinMaxRuntimeFilterType::MIN_MAX}) {
        Scan scan(&_env);
        auto desc = descriptor(1, TRuntimeFilterType::MIN_MAX);
        desc.__set_min_max_type(kind);
        desc.__set_null_aware(false);
        ASSERT_TRUE(scan.init(daily_plan(), {desc}, ranges).ok());
        ASSERT_TRUE(scan.publish(desc, {timestamp("2026-12-29 00:00:00"),
                                        timestamp("2026-12-29 23:59:59.999999")})
                            .ok());
        ASSERT_TRUE(scan.process().ok());
        scan.expect_counts(1, 0, 0);
        for (int id = 27; id <= 30; ++id) {
            EXPECT_EQ((id < 29 && kind != TMinMaxRuntimeFilterType::MAX) ||
                              (id > 29 && kind != TMinMaxRuntimeFilterType::MIN),
                      scan.local->_pruned_partitions.contains(id));
        }
    }
}

TEST_F(OlapRfIntegrationTest, InvertedBoundsDoNotChangeScanSemantics) {
    const auto low = timestamp(BATCH);
    const auto high = timestamp("2026-12-29 15:45:00");
    for (bool cast : {false, true}) {
        for (bool pushdown : {false, true}) {
            if (!cast && pushdown) {
                continue; // A1 only accepts a widening cast.
            }
            for (bool pruning : {false, true}) {
                SCOPED_TRACE(testing::Message()
                             << "cast=" << cast << " A1=" << pushdown << " pruning=" << pruning);
                TQueryOptions opts;
                opts.__set_enable_olap_datetimev2_rf_pushdown(pushdown);
                Scan scan(&_env, opts);
                auto plan = daily_plan();
                if (!pruning) {
                    plan.__isset.partition_boundaries = plan.__isset.range_pruning_filter_ids =
                            false;
                }
                auto desc = descriptor(1, TRuntimeFilterType::MIN_MAX, cast);
                desc.__set_null_aware(false);
                ASSERT_TRUE(scan.init(plan, {desc}, ranges).ok());
                ASSERT_TRUE(scan.publish(desc, {low, high}).ok());
                auto& local = *scan.local;
                const auto start = local._conjuncts.size();
                auto* batch = local._initial_rf_batch();
                ASSERT_EQ(pruning || pushdown, batch != nullptr);
                ASSERT_TRUE(local._acquire_runtime_filter(batch).ok());
                // With both optimizations off, only the normal conjuncts receive the RF.
                ASSERT_EQ(start + 2, local._conjuncts.size());
                vectorized::VExprSPtr ge;
                vectorized::VExprSPtr le;
                for (size_t i = start; i < start + 2; ++i) {
                    auto root = std::dynamic_pointer_cast<vectorized::VRuntimeFilterWrapper>(
                            local._conjuncts[i]->root());
                    ASSERT_TRUE(root);
                    auto impl = root->get_impl();
                    ASSERT_EQ(2, impl->children().size());
                    auto probe = impl->children()[0];
                    if (cast) {
                        ASSERT_EQ(TExprNodeType::CAST_EXPR, probe->node_type());
                        ASSERT_EQ(1, probe->children().size());
                        probe = probe->children().front();
                    }
                    auto slot = std::dynamic_pointer_cast<vectorized::VSlotRef>(probe);
                    ASSERT_TRUE(slot);
                    ASSERT_EQ(0, slot->slot_id());
                    ASSERT_TRUE(root->op() == TExprOpcode::GE || root->op() == TExprOpcode::LE);
                    (root->op() == TExprOpcode::GE ? ge : le) = impl;
                }
                ASSERT_TRUE(ge && le);
                auto ge_args = ge->children();
                auto le_args = le->children();
                std::swap(ge_args[1], le_args[1]);
                ge->set_children(ge_args);
                le->set_children(le_args);
                auto expect_literal = [](const auto& expr, uint64_t expected) {
                    auto literal =
                            std::dynamic_pointer_cast<vectorized::VLiteral>(expr->children()[1]);
                    ASSERT_TRUE(literal);
                    const auto bytes = literal->get_column_ptr()->get_data_at(0);
                    uint64_t actual;
                    ASSERT_EQ(sizeof(actual), bytes.size);
                    std::memcpy(&actual, bytes.data, sizeof(actual));
                    EXPECT_EQ(expected, actual);
                };
                expect_literal(ge, high);
                expect_literal(le, low);

                ASSERT_TRUE(local._process_conjuncts(scan.state.get()).ok());
                const auto& range = std::get<ColumnValueRange<TYPE_DATETIMEV2>>(
                        local._colname_to_value_range.at("row_date"));
                EXPECT_EQ(!cast, range.is_empty_value_range());
                EXPECT_EQ(!cast, local._eos.load());
                if (cast) {
                    EXPECT_TRUE(range.is_whole_value_range());
                    EXPECT_EQ(start + 2, local._conjuncts.size());
                } else {
                    EXPECT_TRUE(local._scan_dependency->ready());
                }
                EXPECT_TRUE(local._pruned_partitions.empty());
                EXPECT_EQ(16, local._scan_ranges.size());
                scan.expect_counts(0, 0, 0);
                auto* profile = local.profile();
                EXPECT_EQ(0, profile->get_counter("DateTimeV2RFApplied")->value());
                const auto* a = profile->get_info_string("DateTimeV2RFSkipReasons");
                const auto* p = profile->get_info_string("RangePruningSkipReason");
                EXPECT_EQ(pushdown ? "InvertedBounds=2" : "", a ? *a : std::string());
                EXPECT_EQ(pruning ? "InvertedBounds=1" : "", p ? *p : std::string());
            }
        }
    }
}

TEST_F(OlapRfIntegrationTest, DirectDateTimePrecisionsAndCombinedIds) {
    for (int scale : {0, 3, 6}) {
        TypeDescriptor type(TYPE_DATETIMEV2);
        type.scale = scale;
        Scan scan(&_env, {}, {{type, "p"}});
        auto plan = daily_plan();
        plan.__set_range_pruning_filter_ids({1, 2});
        auto a = descriptor(1, TRuntimeFilterType::IN, false, 0, TYPE_DATETIMEV2, scale);
        auto b = descriptor(2, TRuntimeFilterType::MIN_MAX, false, 0, TYPE_DATETIMEV2, scale);
        ASSERT_TRUE(scan.init(plan, {a, b}, ranges).ok());
        auto batch = timestamp(BATCH) + (scale == 0 ? 0 : scale == 3 ? 123000 : 123456);
        ASSERT_TRUE(scan.publish(a, {batch, timestamp("2026-12-30 00:00:00")}).ok());
        ASSERT_TRUE(scan.publish(b, {batch}).ok());
        ASSERT_TRUE(scan.process().ok());
        scan.expect_counts(2, 0, 0);
        EXPECT_EQ(3, scan.local->_pruned_partitions.size());
        EXPECT_FALSE(scan.local->_pruned_partitions.contains(29));
        ASSERT_TRUE(scan.local->_compact_scan_tasks().ok());
        scan.expect_counts(2, 3, 12);
    }
}

TEST_F(OlapRfIntegrationTest, InvalidEntriesAndIncompletePlans) {
    for (int scenario = 0; scenario < 7; ++scenario) {
        auto plan = daily_plan();
        switch (scenario) {
        case 0:
            plan.__isset.range_pruning_filter_ids = false;
            break;
        case 1:
            plan.__isset.partition_boundaries = false;
            break;
        case 2:
            plan.__set_range_pruning_filter_ids({});
            break;
        case 3:
            plan.__set_range_pruning_filter_ids({2});
            break;
        case 4:
            plan.partition_boundaries[0].__set_slot_id(2);
            break;
        case 5:
            plan.partition_boundaries[0].range_end.date_literal.value = "bad";
            break;
        case 6: {
            auto extra = plan.partition_boundaries[1];
            extra.__set_partition_id(27);
            plan.partition_boundaries.push_back(extra);
            break;
        }
        }
        Scan scan(&_env);
        auto desc = descriptor(1);
        ASSERT_TRUE(scan.init(plan, {desc}, ranges).ok());
        ASSERT_TRUE(scan.publish(desc).ok());
        ASSERT_TRUE(scan.process().ok());
        if (scenario <= 2) {
            EXPECT_EQ(nullptr, scan.local->profile()->get_info_string("RangePruningSkipReason"));
        } else {
            scan.expect_reason(scenario == 3   ? "MissingDescriptor=1"
                               : scenario == 4 ? "SlotConflict=1"
                               : scenario == 5 ? "BoundaryDate=1"
                                               : "ConflictingBoundary=1");
        }
        EXPECT_EQ(scenario >= 5 ? 2 : 0, scan.local->_pruned_partitions.size());
        EXPECT_FALSE(scan.local->_pruned_partitions.contains(27));
        scan.expect_counts(scenario >= 5 ? 1 : 0, 0, 0);
    }
}

TEST_F(OlapRfIntegrationTest, NoPruningBatchWithoutPreparedTasks) {
    auto desc = descriptor(1);
    Scan empty(&_env);
    ASSERT_TRUE(empty.init(daily_plan(), {desc}, {}).ok());
    EXPECT_EQ(nullptr, empty.local->_initial_rf_batch());
    EXPECT_FALSE(empty.local->_initial_filters.record_outcomes);

    Scan pending(&_env);
    ASSERT_TRUE(pending.init(daily_plan(), {desc}, ranges).ok());
    // Simulate prepare returning while cloud tablets are still in flight.
    pending.local->_prepared = false;
    EXPECT_EQ(nullptr, pending.local->_initial_rf_batch());
    EXPECT_FALSE(pending.local->_initial_filters.record_outcomes);
}

TEST_F(OlapRfIntegrationTest, PartialBoundaryErrorsSurviveAcquisitionFailureAndTimeout) {
    auto plan = daily_plan();
    plan.partition_boundaries.front().range_start.date_literal.value = "bad";
    auto desc = descriptor(1);
    Scan timeout(&_env);
    ASSERT_TRUE(timeout.init(plan, {desc}, ranges).ok());
    ASSERT_TRUE(timeout.process().ok());
    timeout.expect_reason("BoundaryDate=1");
    timeout.expect_reason("Timeout=1");
    timeout.expect_counts(0, 0, 0);

    Scan failed(&_env);
    desc.planId_to_target_expr.at(SCAN_NODE).nodes.back().slot_ref.slot_id = 99;
    ASSERT_TRUE(failed.init(plan, {desc}, ranges).ok());
    ASSERT_TRUE(failed.publish(desc).ok());
    auto status = failed.local->open(failed.state.get());
    ASSERT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("slot descriptor 99")) << status;
    failed.expect_reason("BoundaryDate=1");
    failed.expect_counts(0, 0, 0);
}

TEST_F(OlapRfIntegrationTest, WideningRequiresWholeSecondEndpoints) {
    auto plan = daily_plan();
    for (auto& b : plan.partition_boundaries) {
        b.range_start.date_literal.value += ".001";
    }
    // One invalid scale in the index and one RF with no eligible remaining range.
    plan.partition_boundaries.front().range_start.type.types.front().scalar_type.__set_scale(7);
    for (bool cast : {true, false}) {
        Scan scan(&_env);
        auto desc = descriptor(1, TRuntimeFilterType::IN, cast);
        ASSERT_TRUE(scan.init(plan, {desc}, ranges).ok());
        ASSERT_TRUE(scan.publish(desc).ok());
        ASSERT_TRUE(scan.process().ok());
        scan.expect_reason(cast ? "BoundaryScale=2" : "BoundaryScale=1");
        scan.expect_counts(cast ? 0 : 1, 0, 0);
        EXPECT_EQ(cast ? 0 : 2, scan.local->_pruned_partitions.size());
        EXPECT_FALSE(scan.local->_pruned_partitions.contains(27));
        EXPECT_FALSE(scan.local->_pruned_partitions.contains(29));
    }
}

TEST_F(OlapRfIntegrationTest, AmbiguousIdIncludesZeroAppendDescriptor) {
    Scan scan(&_env);
    auto desc = descriptor(1);
    ASSERT_TRUE(scan.init(daily_plan(), {desc, descriptor(2)}, ranges).ok());
    ASSERT_TRUE(scan.publish(desc).ok());
    auto& local = *scan.local;
    ASSERT_TRUE(local._acquire_runtime_filter(local._initial_rf_batch()).ok());
    // Simulate a duplicate ID without registering the same consumer twice.
    auto& batch = local._initial_filters;
    ASSERT_EQ(1, batch.entries.size());
    ASSERT_EQ(1, batch.outcomes.size());
    local._runtime_filter_descs.back().filter_id = 1;
    batch.outcomes.back().filter_id = 1;
    ASSERT_TRUE(local._process_conjuncts(scan.state.get()).ok());
    scan.expect_counts(0, 0, 0);
    EXPECT_TRUE(local._pruned_partitions.empty());
    auto* reason = local.profile()->get_info_string("RangePruningSkipReason");
    ASSERT_NE(nullptr, reason);
    EXPECT_EQ("AmbiguousId=1", *reason);
}

TEST_F(OlapRfIntegrationTest, BindingAndZeroRootDiagnostics) {
    Scan scan(&_env);
    auto desc = descriptor(1, TRuntimeFilterType::MIN_MAX);
    auto plan = daily_plan();
    plan.__set_range_pruning_filter_ids({1, 2, 3});
    ASSERT_TRUE(scan.init(plan, {desc, descriptor(2), descriptor(3)}, ranges).ok());
    ASSERT_TRUE(scan.publish(desc).ok());
    auto& local = *scan.local;
    ASSERT_TRUE(local._acquire_runtime_filter(local._initial_rf_batch()).ok());
    auto& batch = local._initial_filters;
    ASSERT_EQ(2, batch.outcomes.size());
    // Current producers emit roots and update_state converts NOT_READY to TIME_OUT.
    // Inject the two fallback outcomes to exercise only their aggregation.
    batch.outcomes[0].reason = "NoExpr";
    batch.outcomes[1].reason = "NotReadyAtAcquire";
    ASSERT_EQ(2, local._conjuncts.size());
    std::swap(local._conjuncts[0], local._conjuncts[1]);
    batch.verify(local._consumer_filter_descs(), local._conjuncts);
    ASSERT_EQ(2, batch.binding_misses);
    ASSERT_TRUE(local._process_conjuncts(scan.state.get()).ok());
    scan.expect_reason("BindingMismatch=1");
    scan.expect_reason("NoExpr=1");
    scan.expect_reason("NotReadyAtAcquire=1");
    scan.expect_counts(0, 0, 0);
    EXPECT_TRUE(local._pruned_partitions.empty());
}

TEST_F(OlapRfIntegrationTest, MissingAndEmptyProbeTargets) {
    for (bool missing : {true, false}) {
        Scan scan(&_env);
        auto desc = descriptor(1);
        ASSERT_TRUE(scan.init(daily_plan(), {desc}, ranges).ok());
        ASSERT_TRUE(scan.publish(desc).ok());
        auto& local = *scan.local;
        ASSERT_TRUE(local._acquire_runtime_filter(local._initial_rf_batch()).ok());
        auto& targets = local._runtime_filter_descs.front().planId_to_target_expr;
        if (missing) {
            targets.erase(SCAN_NODE);
        } else {
            targets.at(SCAN_NODE).nodes.clear();
        }
        ASSERT_TRUE(local._process_conjuncts(scan.state.get()).ok());
        scan.expect_reason("TargetMismatch=1");
        scan.expect_counts(0, 0, 0);
        EXPECT_TRUE(local._pruned_partitions.empty());
    }
}

TEST_F(OlapRfIntegrationTest, EmptyAndUnsupportedInSets) {
    for (bool fixed : {true, false}) {
        Scan scan(&_env);
        auto desc = descriptor(1);
        ASSERT_TRUE(scan.init(daily_plan(), {desc}, ranges).ok());
        ASSERT_TRUE(scan.publish(desc, {}).ok());
        if (fixed) {
            using Value = DateV2Value<DateTimeV2ValueType>;
            auto set = std::make_shared<HybridSet<TYPE_DATETIMEV2, FixedContainer<Value, 1>>>();
            Value value {timestamp(BATCH)};
            set->insert(&value);
            auto& rf = scan.local->_runtime_filter_ctxs.front().runtime_filter;
            rf->get_shared_context_ref()->hybrid_set = set;
        }
        ASSERT_TRUE(scan.process().ok());
        scan.expect_reason(fixed ? "UnsupportedSet=1" : "EmptySet=1");
        scan.expect_counts(0, 0, 0);
        EXPECT_TRUE(scan.local->_pruned_partitions.empty());
    }
}

TEST_F(OlapRfIntegrationTest, RejectInvalidPreparedMappingBeforeMoving) {
    for (int scenario = 0; scenario < 3; ++scenario) {
        Scan scan(&_env);
        auto desc = descriptor(1);
        ASSERT_TRUE(scan.init(daily_plan(), {desc}, ranges).ok());
        ASSERT_TRUE(scan.publish(desc).ok());
        ASSERT_TRUE(scan.process().ok());
        auto& local = *scan.local;
        if (scenario == 0) {
            local._scan_ranges.back()->version += "x";
        } else if (scenario == 1) {
            local._scan_ranges.back()->tablet_id++;
        } else {
            local._read_sources.pop_back();
        }
        EXPECT_FALSE(local._compact_scan_tasks().ok());
        EXPECT_EQ(270, local._scan_ranges.front()->tablet_id);
        EXPECT_EQ(270, local._tablets.front().version);
        EXPECT_TRUE(local._pruned_partitions.empty());
        scan.expect_counts(1, 0, 0);
    }
}

TEST_F(OlapRfIntegrationTest, NoLatePruning) {
    Scan scan(&_env);
    auto desc = descriptor(1);
    ASSERT_TRUE(scan.init(daily_plan(), {desc}, ranges).ok());
    ASSERT_TRUE(scan.process().ok());
    scan.expect_reason("Timeout=1");
    ASSERT_TRUE(scan.publish(desc).ok());
    int arrived = 0;
    ASSERT_TRUE(scan.local->try_append_late_arrival_runtime_filter(&arrived).ok());
    EXPECT_EQ(1, arrived);
    scan.expect_counts(0, 0, 0);
    EXPECT_TRUE(scan.local->_pruned_partitions.empty());
}

TEST_F(OlapRfIntegrationTest, SignedThresholdAndSharedSet) {
    // Send an actual two-key IN independently of the receiver's limit; otherwise
    // the producer may disable the filter before we can test the consumer.
    const auto desc = descriptor(1);
    Instance sender(&_env);
    std::shared_ptr<IRuntimeFilter> producer;
    ASSERT_TRUE(sender.state->register_producer_runtime_filter(desc, &producer).ok());
    auto data = vectorized::ColumnDateTimeV2::create();
    data->insert_value(timestamp(BATCH));
    data->insert_value(timestamp("2026-12-28 15:15:00"));
    producer->insert_batch(std::move(data), 0);
    PPublishFilterRequestV2 request;
    request.set_filter_id(desc.filter_id);
    request.mutable_query_id()->set_hi(1);
    request.mutable_query_id()->set_lo(2);
    ASSERT_TRUE(producer->serialize(&request).ok());
    UpdateRuntimeFilterParamsV2 params {&request, nullptr, TYPE_DATETIMEV2};
    std::shared_ptr<RuntimePredicateWrapper> shared;
    ASSERT_TRUE(IRuntimeFilter::create_wrapper(&params, &shared).ok());
    std::vector<std::unique_ptr<Scan>> scans;
    std::shared_ptr<HybridSet<TYPE_DATETIMEV2>> original;
    for (int limit : {-1, 0, 1, 2, 1024}) {
        TQueryOptions options;
        options.__set_runtime_filter_max_in_num(limit);
        auto& scan = *scans.emplace_back(std::make_unique<Scan>(&_env, options));
        ASSERT_TRUE(scan.init(daily_plan(), {desc}, ranges).ok());
        ASSERT_EQ(limit, scan.state->runtime_filter_max_in_num());
        scan.local->_runtime_filter_ctxs.front().runtime_filter->update_filter(
                shared, 0, MonotonicMillis(), 0);
        ASSERT_TRUE(scan.local->_acquire_runtime_filter(scan.local->_initial_rf_batch()).ok());
        const auto& batch = scan.local->_initial_filters;
        ASSERT_EQ(1, batch.roots.size());
        auto set = std::dynamic_pointer_cast<HybridSet<TYPE_DATETIMEV2>>(
                batch.roots[0]->get_impl()->get_set_func());
        ASSERT_NE(nullptr, set);
        ASSERT_EQ(2, set->size());
        if (original) {
            ASSERT_EQ(original, set);
        }
        original = set;
    }
    // A1 has a separate maximum M. Its two-key derivation remains legal for K>N.
    TQueryOptions joint;
    joint.__set_enable_olap_datetimev2_rf_pushdown(true);
    joint.__set_runtime_filter_max_in_num(1);
    joint.__set_max_pushdown_conditions_per_column(1024);
    auto& both = *scans.emplace_back(std::make_unique<Scan>(&_env, joint));
    ASSERT_TRUE(both.init(daily_plan(), {desc}, ranges).ok());
    ASSERT_EQ(1024, both.op->_max_pushdown_conditions_per_column);
    ASSERT_EQ(1, both.state->runtime_filter_max_in_num());
    both.local->_runtime_filter_ctxs.front().runtime_filter->update_filter(shared, 0,
                                                                           MonotonicMillis(), 0);
    ASSERT_TRUE(both.local->_acquire_runtime_filter(both.local->_initial_rf_batch()).ok());
    ASSERT_EQ(1, both.local->_initial_filters.roots.size());
    ASSERT_EQ(original, both.local->_initial_filters.roots[0]->get_impl()->get_set_func());
    const auto allocations = original->_pool.size();
    std::vector<std::future<Status>> results;
    for (const auto& scan : scans) {
        results.push_back(std::async(std::launch::async, [s = scan.get()] {
            return s->local->_process_conjuncts(s->state.get());
        }));
    }
    for (size_t i = 0; i < scans.size(); ++i) {
        ASSERT_TRUE(results[i].get().ok());
        auto& scan = *scans[i];
        int n = scan.state->runtime_filter_max_in_num();
        scan.expect_counts(n >= 2, 0, 0);
        if (n < 2) {
            scan.expect_reason(n <= 0 ? "DisabledInLimit=1" : "Oversize=1");
        }
        EXPECT_EQ(n >= 2 ? 2 : 0, scan.local->_pruned_partitions.size());
    }
    EXPECT_EQ(1, both.local->profile()->get_counter("DateTimeV2RFApplied")->value());
    ASSERT_EQ(1, both.local->_olap_filters.size());
    EXPECT_EQ(2, both.local->_olap_filters.front().condition_values.size());
    EXPECT_EQ(allocations, original->_pool.size());
    EXPECT_EQ(2, original->size());
}

TEST_F(OlapRfIntegrationTest, NullAwarePartitionAndFractionalInput) {
    for (bool null_only : {false, true}) {
        Scan scan(&_env);
        auto plan = daily_plan();
        plan.partition_boundaries[0].__isset.range_start = false;
        auto desc = descriptor(1);
        desc.__set_null_aware(true);
        ASSERT_TRUE(scan.init(plan, {desc}, ranges).ok());
        auto values = vectorized::ColumnDateTimeV2::create();
        auto nulls = vectorized::ColumnUInt8::create();
        values->insert_value(0);
        nulls->insert_value(1);
        if (!null_only) {
            values->insert_value(timestamp("2026-12-29 15:30:00.000001"));
            nulls->insert_value(0);
        }
        ASSERT_TRUE(scan.publish_column(desc, vectorized::ColumnNullable::create(std::move(values),
                                                                                 std::move(nulls)))
                            .ok());
        ASSERT_TRUE(scan.process().ok());
        scan.expect_counts(1, 0, 0);
        EXPECT_FALSE(scan.local->_pruned_partitions.contains(27));
        EXPECT_EQ(null_only, scan.local->_pruned_partitions.contains(29));
        EXPECT_EQ(null_only ? 3 : 2, scan.local->_pruned_partitions.size());
        ASSERT_TRUE(scan.local->_compact_scan_tasks().ok());
        scan.expect_counts(1, null_only ? 3 : 2, null_only ? 12 : 8);
        if (null_only) {
            ASSERT_EQ(4, scan.local->_scan_ranges.size());
            ASSERT_EQ(4, scan.local->_tablets.size());
            ASSERT_EQ(4, scan.local->_read_sources.size());
            for (int i = 0; i < 4; ++i) {
                EXPECT_EQ(270 + i, scan.local->_scan_ranges[i]->tablet_id);
                EXPECT_EQ(270 + i, scan.local->_tablets[i].tablet->tablet_id());
            }
        }
    }
}

TEST_F(OlapRfIntegrationTest, CacheDigestBlocksBothConsumers) {
    auto* env = ExecEnv::GetInstance();
    QueryCache cache(1024 * 1024, 1);
    auto* previous = std::exchange(env->_query_cache, &cache);
    auto tracker = std::exchange(
            env->_query_cache_mem_tracker,
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::CACHE, "RangeCacheTest"));
    Defer restore {[&] {
        env->_query_cache = previous;
        env->_query_cache_mem_tracker = tracker;
    }};
    TQueryCacheParam param;
    param.__set_digest("partition-cache");
    param.__set_tablet_to_range({{270, "test"}});
    std::vector<TScanRangeParams> tasks {ranges.front()};
    std::string key;
    int64_t version = 0;
    ASSERT_TRUE(QueryCache::build_cache_key(tasks, param, &key, &version).ok());
    for (auto [hit, refresh] : {std::pair {false, false}, {true, false}, {true, true}}) {
        param.__set_force_refresh_query_cache(refresh);
        TQueryOptions options;
        options.__set_enable_olap_datetimev2_rf_pushdown(true);
        Scan scan(&_env, options);
        auto desc = descriptor(1);
        ASSERT_TRUE(scan.init(daily_plan(), {desc}, tasks, param).ok());
        ASSERT_EQ(hit && !refresh, scan.local->_scan_ranges.empty());
        ASSERT_EQ(nullptr, scan.local->_initial_rf_batch());
        ASSERT_TRUE(scan.publish(desc).ok());
        ASSERT_TRUE(scan.process().ok());
        scan.expect_reason("QueryCache=1");
        EXPECT_TRUE(scan.local->_pruned_partitions.empty());
        EXPECT_EQ(0, scan.local->_prune_filters->value());
        if (!hit) {
            CacheResult result;
            cache.insert(key, version, result, {0}, 16);
        }
    }
}

TEST_F(OlapRfIntegrationTest, StaticAndScanKeyEosBeforeCompaction) {
    auto predicate = [](TExprOpcode::type op, int value) {
        TExprNode cmp;
        cmp.__set_type(create_type_desc(TYPE_BOOLEAN));
        cmp.__set_opcode(op);
        cmp.__set_child_type(TPrimitiveType::INT);
        cmp.__set_num_children(2);
        cmp.__set_is_nullable(false);
        cmp.__set_node_type(TExprNodeType::BINARY_PRED);
        TFunction fn;
        TFunctionName name;
        name.__set_function_name(op == TExprOpcode::GT ? "gt" : "lt");
        fn.__set_name(name);
        fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
        fn.__set_ret_type(cmp.type);
        fn.__set_has_var_args(false);
        auto slot = descriptor(2, TRuntimeFilterType::IN, false, 0, TYPE_INT, 0, false)
                            .planId_to_target_expr.at(SCAN_NODE)
                            .nodes.front();
        fn.__set_arg_types({slot.type, slot.type});
        cmp.__set_fn(fn);
        auto literal = integer_node(TYPE_INT, value);
        literal.__set_is_nullable(false);
        TExpr expr;
        expr.__set_nodes({cmp, slot, literal});
        return expr;
    };
    for (bool full_open : {false, true}) {
        for (bool key_eos : {true, false}) {
            TypeDescriptor type(TYPE_DATETIMEV2);
            type.scale = 0;
            Scan scan(&_env, {}, {{TypeDescriptor(TYPE_INT), "k"}, {type, "p"}});
            scan.descs->get_slot_descriptor(0)->_is_nullable = false;
            auto plan = daily_plan();
            plan.__set_key_column_name({"k"});
            plan.__set_key_column_type({TPrimitiveType::INT});
            for (auto& b : plan.partition_boundaries) {
                b.__set_slot_id(1);
            }
            auto desc = descriptor(1, TRuntimeFilterType::IN, true, 1);
            auto st = scan.init(
                    plan, {desc}, ranges, {},
                    {predicate(TExprOpcode::GT, 1), predicate(TExprOpcode::LT, key_eos ? 2 : 1)});
            ASSERT_TRUE(st.ok()) << st;
            ASSERT_TRUE(scan.publish(desc).ok());
            if (!full_open) {
                ASSERT_TRUE(scan.local->PipelineXLocalState<>::open(scan.state.get()).ok());
            }
            auto status = full_open ? scan.local->open(scan.state.get()) : scan.process();
            ASSERT_TRUE(status.ok()) << status;
            scan.expect_counts(1, 0, 0);
            EXPECT_TRUE(scan.local->_eos.load());
            EXPECT_TRUE(scan.local->_scan_dependency->ready());
            EXPECT_TRUE(scan.local->_pruned_partitions.empty());
            EXPECT_EQ(16, scan.local->_tablets.size());
            // Only the scan-key path consumes the exact first key. The original
            // slot range is still nonempty at the end of normalization for (1,2).
            EXPECT_EQ(key_eos, !scan.local->_colname_to_value_range.contains("k"));
            EXPECT_EQ(!key_eos, std::get<ColumnValueRange<TYPE_INT>>(
                                        scan.local->_slot_id_to_value_range.at(0).second)
                                        .is_empty_value_range());
        }
    }
}

TEST_F(OlapRfIntegrationTest, IndependentFlagsAndEarlyEos) {
    for (bool pushdown : {false, true}) {
        for (bool pruning : {false, true}) {
            TQueryOptions options;
            options.__set_enable_olap_datetimev2_rf_pushdown(pushdown);
            Scan scan(&_env, options);
            auto plan = daily_plan();
            plan.__isset.partition_boundaries = pruning;
            auto desc = descriptor(1);
            ASSERT_TRUE(scan.init(plan, {desc}, ranges).ok());
            ASSERT_TRUE(scan.publish(desc).ok());
            ASSERT_EQ(pruning || pushdown, scan.local->_initial_rf_batch() != nullptr);
            ASSERT_TRUE(scan.process().ok());
            scan.expect_counts(pruning, 0, 0);
            EXPECT_EQ(pruning ? 3 : 0, scan.local->_pruned_partitions.size());
            EXPECT_EQ(pushdown, scan.local->profile()->get_counter("DateTimeV2RFApplied")->value());
        }
    }
    for (bool full_open : {false, true}) {
        TQueryOptions options;
        options.__set_enable_olap_datetimev2_rf_pushdown(true);
        Scan scan(&_env, options);
        auto desc = descriptor(1);
        auto other = descriptor(2, TRuntimeFilterType::IN, false);
        ASSERT_TRUE(scan.init(daily_plan(), {desc, other}, ranges).ok());
        ASSERT_TRUE(scan.publish(desc).ok());
        ASSERT_TRUE(scan.publish(other, {timestamp("2026-12-29 15:15:00")}).ok());
        auto status = full_open ? scan.local->open(scan.state.get()) : scan.process();
        ASSERT_TRUE(status.ok()) << status;
        scan.expect_counts(1, 0, 0);
        EXPECT_TRUE(scan.local->_eos.load());
        EXPECT_TRUE(scan.local->_scan_dependency->ready());
        EXPECT_TRUE(scan.local->_pruned_partitions.empty());
    }
}

TEST_F(OlapRfIntegrationTest, EmptyScanStillAllowsStorageDerivation) {
    TQueryOptions options;
    options.__set_enable_olap_datetimev2_rf_pushdown(true);
    Scan scan(&_env, options);
    auto desc = descriptor(1);
    ASSERT_TRUE(scan.init(daily_plan(), {desc}, {}).ok());
    ASSERT_TRUE(scan.publish(desc).ok());
    auto& local = *scan.local;
    auto* batch = local._initial_rf_batch();
    ASSERT_NE(nullptr, batch);
    EXPECT_FALSE(batch->record_outcomes);
    ASSERT_TRUE(local._acquire_runtime_filter(batch).ok());
    ASSERT_TRUE(local._process_conjuncts(scan.state.get()).ok());
    EXPECT_EQ(1, local.profile()->get_counter("DateTimeV2RFApplied")->value());
    EXPECT_EQ(0, local._prune_filters->value());
    EXPECT_TRUE(local._pruned_partitions.empty());
}

TEST_F(OlapRfIntegrationTest, JointDifferentLimitsAndFractionalValues) {
    for (int scenario = 0; scenario < 4; ++scenario) {
        TQueryOptions options;
        options.__set_enable_olap_datetimev2_rf_pushdown(true);
        options.__set_max_pushdown_conditions_per_column(scenario == 0 ? 1 : 1024);
        options.__set_runtime_filter_max_in_num(1024);
        Scan scan(&_env, options);
        bool min_max = scenario == 3;
        auto desc = descriptor(1, min_max ? TRuntimeFilterType::MIN_MAX : TRuntimeFilterType::IN);
        ASSERT_TRUE(scan.init(daily_plan(), {desc}, ranges).ok());
        const auto second = timestamp(min_max ? "2026-12-29 15:45:00" : "2026-12-28 15:15:00");
        std::vector<uint64_t> values {timestamp(BATCH), second + (scenario ? 123456 : 0)};
        if (scenario == 2) {
            std::reverse(values.begin(), values.end());
        }
        ASSERT_TRUE(scan.publish(desc, values).ok());
        ASSERT_TRUE(scan.process().ok());
        scan.expect_counts(1, 0, 0);
        EXPECT_EQ(min_max ? 3 : 2, scan.local->_pruned_partitions.size());
        EXPECT_FALSE(scan.local->_pruned_partitions.contains(29));
        EXPECT_EQ(min_max, scan.local->_pruned_partitions.contains(28));
        auto* profile = scan.local->profile();
        EXPECT_EQ(min_max ? 2 : 1, profile->get_counter("DateTimeV2RFCandidates")->value());
        EXPECT_EQ(min_max, profile->get_counter("DateTimeV2RFApplied")->value());
        const auto* reason = profile->get_info_string("DateTimeV2RFSkipReasons");
        ASSERT_NE(nullptr, reason);
        EXPECT_EQ(scenario ? "Fractional=1" : "Oversize=1", *reason);
    }
}

TEST_F(OlapRfIntegrationTest, DisjointSlotsAndNodeBypass) {
    for (bool bad_slot : {false, true}) {
        TypeDescriptor type(TYPE_DATETIMEV2);
        type.scale = 0;
        TQueryOptions options;
        options.__set_enable_olap_datetimev2_rf_pushdown(true);
        Scan scan(&_env, options, {{type, "p"}, {type, "event_time"}});
        auto plan = daily_plan();
        if (bad_slot) {
            plan.partition_boundaries.back().__set_slot_id(1);
        }
        auto a = descriptor(1, TRuntimeFilterType::IN, false);
        auto b = descriptor(2, TRuntimeFilterType::IN, true, 1);
        ASSERT_TRUE(scan.init(plan, {b, a}, ranges).ok());
        ASSERT_TRUE(scan.publish(a).ok());
        ASSERT_TRUE(scan.publish(b, {timestamp("2026-12-28 15:15:00")}).ok());
        ASSERT_TRUE(scan.process().ok());
        scan.expect_counts(!bad_slot, 0, 0);
        EXPECT_EQ(bad_slot ? 0 : 3, scan.local->_pruned_partitions.size());
        EXPECT_FALSE(scan.local->_pruned_partitions.contains(29));
        EXPECT_EQ(1, scan.local->profile()->get_counter("DateTimeV2RFApplied")->value());
        if (bad_slot) {
            scan.expect_reason("SlotConflict=1");
        }
    }
}

TEST_F(OlapRfIntegrationTest, JointNullSafeAndEarlyEos) {
    TQueryOptions options;
    options.__set_enable_olap_datetimev2_rf_pushdown(true);
    auto plan = daily_plan();
    plan.partition_boundaries[0].__isset.range_start = false;
    Scan scan(&_env, options);
    auto desc = descriptor(1);
    desc.__set_null_aware(true);
    ASSERT_TRUE(scan.init(plan, {desc}, ranges).ok());
    auto values = vectorized::ColumnDateTimeV2::create();
    auto nulls = vectorized::ColumnUInt8::create();
    for (uint64_t value : {uint64_t(0), timestamp(BATCH)}) {
        values->insert_value(value);
        nulls->insert_value(value == 0);
    }
    ASSERT_TRUE(scan.publish_column(desc, vectorized::ColumnNullable::create(std::move(values),
                                                                             std::move(nulls)))
                        .ok());
    ASSERT_TRUE(scan.local->_acquire_runtime_filter(scan.local->_initial_rf_batch()).ok());
    const auto& roots = scan.local->_initial_filters.roots;
    ASSERT_EQ(1, roots.size());
    ASSERT_EQ(TExprNodeType::NULL_AWARE_IN_PRED, roots[0]->node_type());
    ASSERT_TRUE(roots[0]->get_impl()->get_set_func()->contain_null());
    ASSERT_TRUE(scan.local->_process_conjuncts(scan.state.get()).ok());
    EXPECT_FALSE(scan.local->_eos.load());
    EXPECT_FALSE(scan.local->_pruned_partitions.contains(27));
    EXPECT_FALSE(scan.local->_pruned_partitions.contains(29));
    const auto* reason = scan.local->profile()->get_info_string("DateTimeV2RFSkipReasons");
    ASSERT_NE(nullptr, reason);
    EXPECT_EQ("NullAware=1", *reason);
    ASSERT_TRUE(scan.local->_compact_scan_tasks().ok());
    scan.expect_counts(1, 2, 8);
    EXPECT_EQ(0, scan.local->profile()->get_counter("DateTimeV2RFApplied")->value());

    // No matching partition. A1 can still derive a nonempty storage range.
    Scan outside(&_env, options);
    auto ordinary = descriptor(1);
    ASSERT_TRUE(outside.init(daily_plan(), {ordinary}, ranges).ok());
    ASSERT_TRUE(outside.publish(ordinary, {timestamp("2026-12-31 00:00:00")}).ok());
    ASSERT_TRUE(outside.local->open(outside.state.get()).ok());
    outside.expect_counts(1, 4, 16);
    EXPECT_EQ(1, outside.local->profile()->get_counter("DateTimeV2RFApplied")->value());
    EXPECT_TRUE(outside.local->_eos.load());
    EXPECT_TRUE(outside.local->_scan_dependency->ready());
}

TEST_F(OlapRfIntegrationTest, SameSlotWithTwoIndependentFilters) {
    auto direct = descriptor(1, TRuntimeFilterType::IN, false);
    auto widened = descriptor(2);
    for (bool overlap : {false, true}) {
        std::vector<uint64_t> keys {timestamp("2026-12-28 15:30:00"),
                                    timestamp("2026-12-29 15:15:00")};
        if (overlap) {
            keys.push_back(timestamp(BATCH));
        }
        for (bool reverse : {false, true}) {
            for (bool prune : {false, true}) {
                for (bool derive : {false, true}) {
                    SCOPED_TRACE(fmt::format("overlap={} reverse={} prune={} derive={}", overlap,
                                             reverse, prune, derive));
                    TQueryOptions options;
                    options.__set_enable_olap_datetimev2_rf_pushdown(derive);
                    options.__set_runtime_filter_max_in_num(1024);
                    options.__set_max_pushdown_conditions_per_column(1024);
                    Scan scan(&_env, options);
                    auto plan = daily_plan();
                    if (prune) {
                        plan.__set_range_pruning_filter_ids({1, 2});
                    } else {
                        plan.__isset.partition_boundaries = false;
                        plan.__isset.range_pruning_filter_ids = false;
                    }
                    std::vector<TRuntimeFilterDesc> filters {direct, widened};
                    if (reverse) {
                        std::reverse(filters.begin(), filters.end());
                    }
                    ASSERT_TRUE(scan.init(plan, filters, ranges).ok());
                    ASSERT_TRUE(scan.publish(direct, keys).ok());
                    ASSERT_TRUE(scan.publish(widened).ok());
                    ASSERT_TRUE(scan.process().ok());
                    auto* profile = scan.local->profile();
                    EXPECT_EQ(derive, profile->get_counter("DateTimeV2RFCandidates")->value());
                    EXPECT_EQ(derive, profile->get_counter("DateTimeV2RFApplied")->value());
                    EXPECT_EQ(0, profile->get_counter("DateTimeV2RFSkipped")->value());
                    scan.expect_counts(prune ? 2 : 0, 0, 0);
                    // Both filters intersect the 29th, even when no instant is common.
                    // Only storage derivation can establish the empty range before compaction.
                    bool eos = derive && !overlap;
                    EXPECT_EQ(eos, scan.local->_eos.load());
                    if (eos) {
                        EXPECT_TRUE(scan.local->_scan_dependency->ready());
                    }
                    if (prune && !eos) {
                        ASSERT_EQ(3, scan.local->_pruned_partitions.size());
                        ASSERT_FALSE(scan.local->_pruned_partitions.contains(29));
                        ASSERT_TRUE(scan.local->_compact_scan_tasks().ok());
                        scan.expect_counts(2, 3, 12);
                        ASSERT_EQ(4, scan.local->_scan_ranges.size());
                        for (int i = 0; i < 4; ++i) {
                            EXPECT_EQ(290 + i, scan.local->_scan_ranges[i]->tablet_id);
                        }
                    } else {
                        EXPECT_EQ(16, scan.local->_scan_ranges.size());
                    }
                    EXPECT_TRUE(scan.local->_pruned_partitions.empty());
                }
            }
        }
    }
}

} // namespace doris::pipeline::test
