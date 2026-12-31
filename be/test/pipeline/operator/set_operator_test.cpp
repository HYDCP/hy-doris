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

#include <gen_cpp/DataSinks_types.h>
#include <gen_cpp/PlanNodes_types.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <any>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <exception>
#include <fstream>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/exception.h"
#include "cpp/sync_point.h"
#include "pipeline/exec/set_probe_sink_operator.h"
#include "pipeline/exec/set_sink_operator.h"
#include "pipeline/exec/set_source_operator.h"
#include "runtime/runtime_state.h"
#include "testutil/desc_tbl_builder.h"
#include "util/defer_op.h"
#include "util/thrift_util.h"
#include "vec/columns/column_const.h"
#include "vec/columns/column_decimal.h"
#include "vec/columns/column_dummy.h"
#include "vec/columns/column_nothing.h"
#include "vec/columns/column_nullable.h"
#include "vec/columns/column_string.h"
#include "vec/columns/column_vector.h"
#include "vec/columns/columns_number.h"
#include "vec/common/hash_table/hash_table_set_build.h"
#include "vec/common/hash_table/hash_table_set_probe.h"
#include "vec/data_types/data_type_array.h"
#include "vec/data_types/data_type_nothing.h"
#include "vec/data_types/data_type_nullable.h"
#include "vec/data_types/data_type_number.h"
#include "vec/data_types/data_type_string.h"
#include "vec/exprs/vexpr.h"
#include "vec/exprs/vexpr_context.h"
#include "vec/exprs/vslot_ref.h"

namespace doris::pipeline {
namespace {
using namespace vectorized;

template <typename StringColumn = ColumnString>
Block strings(const std::vector<std::string>& values, bool nullable = false) {
    auto data = StringColumn::create();
    for (const auto& value : values) {
        data->insert_data(value.data(), value.size());
    }
    ColumnPtr column = std::move(data);
    DataTypePtr type = std::make_shared<DataTypeString>();
    if (nullable) {
        column = make_nullable(column, false);
        type = make_nullable(type);
    }
    Block result;
    result.insert({column, type, "v"});
    return result;
}

// Keep callbacks local to a single synchronous fixture. Never throw while SyncPoint
// is running a callback. The test points that allow exceptions rethrow afterwards.
struct SetTestPoints {
    SyncPoint* sync = SyncPoint::get_instance();
    bool enabled = sync->get_enable();
    std::deque<SyncPoint::CallbackGuard> guards;

    SetTestPoints() { sync->enable_processing(); }
    ~SetTestPoints() {
        guards.clear();
        if (!enabled) {
            sync->disable_processing();
        }
    }

    void on(const char* name, std::function<void(std::vector<std::any>&&)> callback) {
        sync->set_call_back(name, std::move(callback), &guards.emplace_back());
    }

    void count(const char* name, size_t& calls) {
        on(name, [&calls](auto&&) { ++calls; });
    }
};

struct WideCalls {
    size_t merges = 0;
    size_t restores = 0;
    size_t keys = 0;
    size_t releases = 0;
    size_t copies = 0;
    SetTestPoints points;

    WideCalls() {
        points.count("SetBuild::merge_wide", merges);
        points.count("SetBuild::restore_string", restores);
        points.count("SetBuild::init_wide_keys", keys);
        points.count("SetBuild::release_temp", releases);
        points.count("SetBuild::copy_wide", copies);
    }

    void expect_bypassed() const {
        EXPECT_EQ(0, merges);
        EXPECT_EQ(0, restores);
        EXPECT_EQ(0, keys);
        EXPECT_EQ(0, releases);
        EXPECT_EQ(0, copies);
    }
};

Block nullable_strings(const std::vector<std::string>& values, size_t null_row) {
    auto block = strings(values);
    auto& slot = block.get_by_position(0);
    auto flags = ColumnUInt8::create(values.size(), 0);
    flags->get_data()[null_row] = 1;
    slot.column = ColumnNullable::create(slot.column, std::move(flags));
    slot.type = make_nullable(slot.type);
    return block;
}

void expect_cancelled(const Status& status, const std::string& reason) {
    EXPECT_TRUE(status.is<ErrorCode::CANCELLED>()) << status.to_string();
    EXPECT_NE(std::string::npos, status.to_string().find(reason));
}

// Exercise the real sink and source with one slot, without starting a pipeline task.
template <bool intersect>
struct SetFixture {
    ObjectPool pool;
    RuntimeProfile profile {"Set"};
    SetSharedState shared;
    Dependency probe_ready {1, 0, "probe"};
    TPlanNode plan;
    DescriptorTbl* desc = nullptr;
    std::unique_ptr<SetSinkOperatorX<intersect>> sink;
    std::unique_ptr<SetSourceOperatorX<intersect>> source;
    RuntimeState state;

    Status init(std::optional<bool> guard = false, bool nullable = false, bool literal = false,
                size_t children = 2, int64_t limit = -1) {
        if (guard.has_value()) {
            state._query_options.__set_enable_set_operation_build_guard(*guard);
        }
        DescriptorTblBuilder builder(&pool);
        builder.declare_tuple() << TypeDescriptor(TYPE_STRING);
        desc = builder.build();
        // The test descriptor builder makes every slot nullable by default.
        desc->get_slot_descriptor(0)->_is_nullable = nullable;
        state.set_desc_tbl(desc);
        plan.node_type = intersect ? TPlanNodeType::INTERSECT_NODE : TPlanNodeType::EXCEPT_NODE;
        plan.limit = limit;
        plan.row_tuples = {0};
        plan.nullable_tuples = {false};
        auto& expressions = intersect ? plan.intersect_node.result_expr_lists
                                      : plan.except_node.result_expr_lists;

        TExprNode node;
        node.num_children = 0;
        node.type = TypeDescriptor(TYPE_STRING).to_thrift();
        node.__set_is_nullable(nullable);
        node.node_type = literal ? TExprNodeType::STRING_LITERAL : TExprNodeType::SLOT_REF;
        if (literal) {
            TStringLiteral value;
            value.value = "constant";
            node.__set_string_literal(value);
        } else {
            TSlotRef slot;
            slot.slot_id = 0;
            node.__set_slot_ref(slot);
        }
        TExpr expr;
        expr.nodes.push_back(node);
        expressions.assign(children, {expr});

        source = std::make_unique<SetSourceOperatorX<intersect>>(&pool, plan, -1, *desc);
        state.resize_op_id_to_local_state(-2);
        LocalStateInfo source_info {&profile, {}, &shared, {}, 0};
        RETURN_IF_ERROR(source->setup_local_state(&state, source_info));
        sink = std::make_unique<SetSinkOperatorX<intersect>>(0, -2, &pool, plan, *desc);
        RETURN_IF_ERROR(sink->init(plan, &state));
        RETURN_IF_ERROR(VExpr::prepare(sink->_child_exprs, &state, source->row_desc()));
        RETURN_IF_ERROR(VExpr::open(sink->_child_exprs, &state));
        LocalSinkStateInfo sink_info {0, &profile, 0, &shared, {}, {}};
        RETURN_IF_ERROR(sink->setup_local_state(&state, sink_info));
        shared.probe_finished_children_dependency[1] = &probe_ready;
        for (size_t i = 1; i < children; ++i) {
            shared.child_exprs_lists[i] = shared.child_exprs_lists[0];
        }
        RETURN_IF_ERROR(local().open(&state));
        return source->get_local_state(&state).open(&state);
    }

    SetSinkLocalState<intersect>& local() { return sink->get_local_state(&state); }

    Status push(Block& block, bool eos) { return sink->sink(&state, &block, eos); }

    template <typename Context = SetMethodOneString>
    Status probe(const Block& block) {
        SetProbeSinkLocalState<intersect> probe_state(nullptr, &state);
        probe_state._shared_state = &shared;
        probe_state._probe_columns = {block.get_by_position(0).column.get()};
        HashTableProbe<Context, intersect> probe_table(&probe_state, block.rows());
        return probe_table.mark_data_in_hashtable(std::get<Context>(*shared.hash_table_variants));
    }

    void expect_unpublished() {
        EXPECT_EQ(0, local()._mutable_block.columns());
        EXPECT_EQ(0, shared.build_block.columns());
        EXPECT_FALSE(probe_ready.ready());
    }

    void check_output(std::vector<std::string> expected, int batch_size) {
        state._query_options.batch_size = batch_size;
        bool eos = false;
        Block output;
        std::vector<std::string> actual;
        for (size_t calls = 0; !eos && calls <= expected.size(); ++calls) {
            if (output.columns()) {
                output.clear_column_data();
            }
            ASSERT_TRUE(source->get_block(&state, &output, &eos).ok());
            ASSERT_LE(output.rows(), batch_size);
            const auto& column = *output.get_by_position(0).column;
            for (size_t i = 0; i < output.rows(); ++i) {
                actual.emplace_back(column.is_null_at(i) ? "<NULL>"
                                                         : column.get_data_at(i).to_string());
            }
        }
        EXPECT_TRUE(eos);
        std::sort(actual.begin(), actual.end());
        EXPECT_EQ(expected, actual);
    }
};

template <bool intersect>
void check_batches(bool empty_eos, std::optional<bool> guard) {
    SetFixture<intersect> f;
    ASSERT_TRUE(f.init(guard).ok());
    auto first = strings({"A", "B", "C"});
    auto last = strings({"D", "E"});
    Block empty;
    auto& ctx = std::get<SetMethodOneString>(*f.shared.hash_table_variants);
    ASSERT_TRUE(f.push(first, false).ok());
    EXPECT_EQ(0, ctx.hash_table->size());
    EXPECT_FALSE(f.probe_ready.ready());
    EXPECT_EQ(0, f.shared.build_block.rows());
    ASSERT_TRUE(f.push(last, !empty_eos).ok());
    if (empty_eos) {
        EXPECT_EQ(0, ctx.hash_table->size());
        EXPECT_FALSE(f.probe_ready.ready());
        ASSERT_TRUE(f.push(empty, true).ok());
    }
    EXPECT_TRUE(f.probe_ready.ready());
    EXPECT_EQ(5, f.shared.build_block.rows());
    EXPECT_EQ(5, ctx.hash_table->size());
    EXPECT_EQ(0, f.local()._mutable_block.columns());
    EXPECT_EQ(guard.has_value() && !*guard, f.local()._wide_allowed);
    EXPECT_EQ(0, f.local()._wide_string_converted_cols->value());
    EXPECT_EQ(0, f.local()._wide_serialized_key_rows->value());
    if constexpr (intersect) {
        ASSERT_TRUE(f.probe(strings({"A"})).ok());
        f.check_output({"A"}, 1);
    } else {
        ASSERT_TRUE(f.probe(strings({"A", "B", "D", "E"})).ok());
        f.check_output({"C"}, 2);
    }
}

TEST(SetOperatorTest, PublishOnlyAtEos) {
    for (auto guard : std::vector<std::optional<bool>> {false, true, std::nullopt}) {
        for (bool empty_eos : {false, true}) {
            check_batches<true>(empty_eos, guard);
            check_batches<false>(empty_eos, guard);
        }
    }
}

TEST(SetOperatorTest, EmptyInputAndBuildModes) {
    for (auto guard : std::vector<std::optional<bool>> {false, true, std::nullopt}) {
        for (bool literal : {false, true}) {
            SetFixture<false> f;
            ASSERT_TRUE(f.init(guard, false, literal).ok());
            EXPECT_EQ(guard, f.state.set_operation_build_guard());
            const auto* mode = f.local()._profile->get_info_string("SetBuildMode");
            ASSERT_NE(nullptr, mode);
            EXPECT_EQ(!guard.has_value() ? "GUARD_MISSING"
                      : *guard           ? "GUARD_SESSION"
                      : literal          ? "COMPAT_EXPR"
                                         : "NORMAL",
                      *mode);
            Block empty;
            ASSERT_TRUE(f.push(empty, true).ok());
            EXPECT_EQ(nullptr, f.local()._profile->get_info_string("SetWideMergeEligible"));
            EXPECT_TRUE(f.probe_ready.ready());
            f.check_output({}, 1);
        }
    }
    SetFixture<true> f;
    ASSERT_TRUE(f.init().ok());
    Block empty;
    ASSERT_TRUE(f.push(empty, true).ok());
    f.check_output({}, 1);
}

TEST(SetOperatorTest, GuardWireFromFe) {
    // Run SetOperationBuildGuardTest first with the same fresh path. Do not
    // substitute C++-generated data when Java wire evidence is unavailable.
    const char* path = std::getenv("DORIS_SET_GUARD_WIRE_FILE");
    if (!path || !*path) {
        GTEST_SKIP() << "Missing DORIS_SET_GUARD_WIRE_FILE from FE";
    }
    std::ifstream file(path, std::ios::binary);
    ASSERT_TRUE(file.is_open());
    std::vector<uint8_t> bytes((std::istreambuf_iterator<char>(file)),
                               std::istreambuf_iterator<char>());
    ASSERT_LE(bytes.size(), std::numeric_limits<uint32_t>::max());
    const std::vector<std::optional<bool>> states {std::nullopt, false, true};
    size_t offset = 0;
    for (auto report : states) {
        for (auto pushdown : states) {
            for (auto guard : states) {
                for (bool rebound : {false, true}) {
                    SCOPED_TRACE(testing::Message()
                                 << "wire offset=" << offset << ", rebound=" << rebound);
                    ASSERT_LT(offset, bytes.size());
                    uint32_t size = static_cast<uint32_t>(bytes.size() - offset);
                    SetFixture<false> f;
                    auto& options = f.state._query_options;
                    ASSERT_TRUE(
                            deserialize_thrift_msg(bytes.data() + offset, &size, false, &options)
                                    .ok());
                    ASSERT_GT(size, 0);
                    // Each raw binary BOOL takes a type byte, a 16-bit id and one value byte.
                    if (!rebound) {
                        EXPECT_EQ(1 + 4 * (report.has_value() + pushdown.has_value() +
                                           guard.has_value()),
                                  size);
                    }
                    offset += size;
                    EXPECT_EQ(report.has_value(),
                              options.__isset.report_query_statistics_to_coordinator);
                    if (report.has_value()) {
                        EXPECT_EQ(*report, options.report_query_statistics_to_coordinator);
                    }
                    ASSERT_EQ(guard, f.state.set_operation_build_guard());
                    ASSERT_TRUE(f.init(std::nullopt).ok()); // Keep all decoded options intact.
                    const auto* mode = f.local()._profile->get_info_string("SetBuildMode");
                    ASSERT_NE(nullptr, mode);
                    EXPECT_EQ(!guard.has_value() ? "GUARD_MISSING"
                              : *guard           ? "GUARD_SESSION"
                                                 : "NORMAL",
                              *mode);
                }
            }
        }
    }
    EXPECT_EQ(bytes.size(), offset);
}

TEST(SetOperatorTest, DISABLED_OrdinaryStringAppendPastIntMax) {
    // COMPAT_EXPR uses ordinary merge. Seed only the offsets, then exercise the
    // actual append across INT_MAX without constructing a billion-entry hash table.
    SetFixture<false> f;
    ASSERT_TRUE(f.init(false, false, true).ok());
    auto first = strings({""});
    ASSERT_TRUE(f.push(first, false).ok());
    ASSERT_FALSE(f.local()._wide_allowed);
    auto& data = assert_cast<ColumnString&>(*f.local()._mutable_block.mutable_columns()[0]);
    const size_t limit = std::numeric_limits<int>::max();
    data.get_offsets().reserve(limit + 2);
    data.insert_many_defaults(limit - 1);
    auto tail = strings({"x", "y"});
    ASSERT_TRUE(f.push(tail, false).ok());
    ASSERT_EQ(limit + 2, data.size());
    EXPECT_EQ("y", data.get_data_at(limit + 1).to_string());
    data.sanity_check();
    EXPECT_FALSE(f.probe_ready.ready());
}

TEST(SetOperatorTest, BuildLimits) {
    using Local = SetSinkLocalState<true>;
    constexpr size_t max_rows = std::numeric_limits<uint32_t>::max();
    for (size_t rows : {max_rows / 2, max_rows / 2 + 1, max_rows}) {
        ASSERT_TRUE(Local::_check_rows(rows - 1, 1).ok());
        EXPECT_TRUE(Local::_check_rows(rows, max_rows - rows).ok());
        EXPECT_FALSE(Local::_check_rows(rows, max_rows - rows + 1).ok());
        ColumnRawPtrs raw;
        RuntimeState state;
        HashTableBuild<SetMethodOneString, true> build(&state, rows, raw, &state);
        EXPECT_EQ(rows, build._rows);
        RowRefListWithFlags ref(rows - 1);
        EXPECT_EQ(rows - 1, ref.row_num);
    }
    constexpr size_t limit = 1ULL << 32;
    for (auto guard : std::vector<std::optional<bool>> {true, std::nullopt}) {
        SetFixture<true> f;
        ASSERT_TRUE(f.init(guard).ok());
        // Keep the logical size small while simulating allocations at the guard boundary.
        auto input = strings({"A", "BC"});
        const auto logical_bytes = input.bytes();
        ASSERT_TRUE(f.push(input, false).ok());
        EXPECT_TRUE(f.local()._check_build_size(limit - 1).ok());
        for (size_t allocated : {limit, limit + 1}) {
            const auto status = f.local()._check_build_size(allocated);
            ASSERT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << status.to_string();
            const auto message = status.to_string();
            const auto mode = guard.has_value() ? "mode=GUARD_SESSION" : "mode=GUARD_MISSING";
            const auto sizes = "rows=2, allocated_bytes=" + std::to_string(allocated) +
                               ", limit=" + std::to_string(limit) +
                               ", logical_bytes=" + std::to_string(logical_bytes) + ".";
            EXPECT_NE(std::string::npos, message.find(mode)) << message;
            EXPECT_NE(std::string::npos, message.find(sizes)) << message;
        }
    }
}

TEST(SetOperatorTest, NullableAlignmentAndUnsupportedSlots) {
    const auto saved = config::string_overflow_size;
    Defer restore([&] { config::string_overflow_size = saved; });
    config::string_overflow_size = 10;
    for (bool guard : {false, true}) {
        SetFixture<false> f;
        ASSERT_TRUE(f.init(guard, true).ok());
        auto a = strings({"123456789", ""}, true);
        auto b = strings({"1234567890", "12345678901", ""});
        auto c = strings({"", ""});
        auto& slot = c.get_by_position(0);
        slot.column = make_nullable(slot.column, true);
        slot.type = make_nullable(slot.type);
        ASSERT_TRUE(f.push(a, false).ok());
        ASSERT_TRUE(f.push(b, false).ok());
        ASSERT_FALSE(b.get_by_position(0).column->is_nullable());
        ASSERT_TRUE(f.push(b, false).ok());
        ASSERT_TRUE(f.push(c, true).ok());
        EXPECT_EQ(!guard, f.local()._wide_allowed);
        EXPECT_EQ(0, f.local()._wide_string_converted_cols->value());
        EXPECT_EQ(0, f.local()._wide_serialized_key_rows->value());
        f.check_output({"", "123456789", "1234567890", "12345678901", "<NULL>"}, 2);
    }

    for (bool extra : {true, false}) {
        WideCalls calls;
        SetFixture<false> f;
        ASSERT_TRUE(f.init().ok());
        auto block = strings({"A", "B"});
        if (extra) {
            auto array = std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>());
            auto data = array->create_column();
            data->insert_many_defaults(2);
            block.insert({std::move(data), array, "unused"});
        }
        ASSERT_TRUE(f.push(block, false).ok());
        EXPECT_EQ(!extra, f.local()._wide_allowed);
        ASSERT_TRUE(f.push(block, true).ok());
        EXPECT_EQ(0, f.local()._wide_string_converted_cols->value());
        EXPECT_EQ(0, f.local()._wide_serialized_key_rows->value());
        f.check_output({"A", "B"}, 1);
        EXPECT_EQ(extra ? 0 : 1, calls.merges);
        EXPECT_EQ(0, calls.restores);
        EXPECT_EQ(0, calls.keys);
        EXPECT_EQ(0, calls.releases);
        EXPECT_EQ(0, calls.copies);
    }
    SetFixture<false> expr;
    ASSERT_TRUE(expr.init(false, false, true).ok());
    auto values = strings({"a", "b"});
    ASSERT_TRUE(expr.push(values, false).ok());
    EXPECT_FALSE(expr.local()._wide_allowed);
    ASSERT_TRUE(expr.push(values, true).ok());
    expr.check_output({"constant"}, 1);
}

template <bool intersect>
void check_const_batches(std::optional<bool> guard, bool null_constant) {
    SetFixture<intersect> f;
    ASSERT_TRUE(f.init(guard, true).ok());
    WideCalls calls;
    auto first = nullable_strings({"A", ""}, 1);
    auto second = strings({"B"});
    auto third = null_constant ? nullable_strings({""}, 0) : strings({"A"}, true);
    for (auto* batch : {&second, &third}) {
        auto& column = batch->get_by_position(0).column;
        column = ColumnConst::create(column, 2);
    }
    ASSERT_TRUE(f.push(first, false).ok());
    ASSERT_TRUE(f.push(second, false).ok());
    ASSERT_TRUE(f.push(third, true).ok());
    ASSERT_EQ(6, f.shared.build_block.rows());
    const auto& built = *f.shared.build_block.get_by_position(0).column;
    for (size_t i = 0; i < 6; ++i) {
        EXPECT_EQ(i == 1 || (null_constant && i >= 4), built.is_null_at(i));
    }
    EXPECT_TRUE(is_column_const(*second.get_by_position(0).column));
    EXPECT_TRUE(is_column_const(*third.get_by_position(0).column));
    EXPECT_EQ(null_constant, third.get_by_position(0).column->is_null_at(1));
    auto probe = nullable_strings({"A", "B", ""}, 2);
    ASSERT_TRUE(f.template probe<SetSerializedHashTableContext>(probe).ok());
    if constexpr (intersect) {
        f.check_output({"<NULL>", "A", "B"}, 2);
    } else {
        f.check_output({}, 1);
    }
    if (guard == false) {
        EXPECT_EQ(2, calls.merges);
        EXPECT_EQ(0, f.local()._wide_string_converted_cols->value());
        EXPECT_EQ(0, f.local()._wide_serialized_key_rows->value());
    } else {
        calls.expect_bypassed();
    }
}

TEST(SetOperatorTest, ConstNullableBatchesAndMultiColumnReject) {
    for (auto guard : std::vector<std::optional<bool>> {false, true, std::nullopt}) {
        for (bool null_constant : {false, true}) {
            check_const_batches<true>(guard, null_constant);
            check_const_batches<false>(guard, null_constant);
        }
    }

    SetFixture<true> f;
    ASSERT_TRUE(f.init().ok());
    auto first = strings({"A", "B"});
    auto extra = nullable_strings({"X", ""}, 1).get_by_position(0);
    extra.name = "extra";
    first.insert(extra);
    ASSERT_TRUE(f.push(first, false).ok());
    ASSERT_TRUE(f.local()._wide_allowed);
    auto next = strings({"ok", "ok"});
    auto bad = strings<ColumnString64>({"bad"}, true).get_by_position(0);
    bad.column = ColumnConst::create(bad.column, 2);
    bad.name = "extra";
    next.insert(bad);
    auto status = f.push(next, true);
    EXPECT_TRUE(status.is<ErrorCode::INTERNAL_ERROR>());
    EXPECT_NE(std::string::npos, status.to_string().find("column 1"));
    const auto& columns = f.local()._mutable_block.mutable_columns();
    const auto& key = assert_cast<const ColumnString&>(*columns[0]);
    const auto& other = assert_cast<const ColumnNullable&>(*columns[1]);
    EXPECT_EQ(2, key.size());
    EXPECT_EQ(2, key.get_chars().size());
    EXPECT_EQ(2, other.size());
    EXPECT_EQ(1, assert_cast<const ColumnString&>(other.get_nested_column()).get_chars().size());
    ASSERT_EQ(2, other.get_null_map_data().size());
    EXPECT_FALSE(other.is_null_at(0));
    EXPECT_TRUE(other.is_null_at(1));
    EXPECT_FALSE(f.probe_ready.ready());
    EXPECT_EQ(0, f.shared.build_block.columns());
}

TEST(SetOperatorTest, GuardBypassesInjectedMergeFailure) {
    for (auto guard : std::vector<std::optional<bool>> {false, true, std::nullopt}) {
        SetFixture<false> f;
        ASSERT_TRUE(f.init(guard, true).ok());
        auto batch = strings({"A", "B"}, true);
        ASSERT_TRUE(f.push(batch, false).ok());
        SetTestPoints points;
        points.on("SetBuild::merge_wide", [](auto&& args) {
            *std::any_cast<std::exception_ptr*>(args.at(0)) =
                    std::make_exception_ptr(std::bad_alloc());
        });
        if (guard == false) {
            EXPECT_THROW((void)f.push(batch, true), std::bad_alloc);
            EXPECT_EQ(2, f.local()._mutable_block.rows());
            EXPECT_EQ(0, f.shared.build_block.columns());
            EXPECT_FALSE(f.probe_ready.ready());
        } else {
            ASSERT_TRUE(f.push(batch, true).ok());
            f.check_output({"A", "B"}, 1);
        }
    }
}

TEST(SetOperatorTest, GuardDoesNotNarrowPreexistingWideInput) {
    // The guard prevents Set from creating a wide column. An already-wide key
    // still requires the matching serializer and source reader, even with no probe rows.
    for (auto guard : std::vector<std::optional<bool>> {true, std::nullopt}) {
        SetFixture<false> f;
        ASSERT_TRUE(f.init(guard, true).ok());
        WideCalls calls;
        auto input = strings<ColumnString64>({"A", "B", "A"}, true);
        ASSERT_TRUE(f.push(input, true).ok());
        EXPECT_FALSE(f.local()._wide_allowed);
        f.check_output({"A", "B"}, 1);
        EXPECT_EQ(0, calls.merges);
        EXPECT_EQ(0, calls.restores);
        EXPECT_EQ(1, calls.keys);
        EXPECT_EQ(1, calls.releases);
        EXPECT_EQ(2, calls.copies);
    }
}

TEST(SetOperatorTest, RejectInconsistentBatchesBeforeAppend) {
    for (bool nullable : {false, true}) {
        SetFixture<true> f;
        ASSERT_TRUE(f.init(false, nullable).ok());
        auto first = strings({"A"}, nullable);
        auto second = strings({"B"});
        auto third = strings<ColumnString64>({"C"}, nullable);
        for (auto* batch : {&first, &second, &third}) {
            auto& col = batch->get_by_position(0).column;
            col = ColumnConst::create(col, 2);
        }
        ASSERT_TRUE(f.push(first, false).ok());
        ASSERT_TRUE(f.push(second, false).ok());
        ASSERT_TRUE(f.local()._wide_allowed);
        ASSERT_TRUE(is_column_const(*second.get_by_position(0).column));
        ASSERT_FALSE(f.push(third, true).ok());
        EXPECT_EQ(4, f.local()._mutable_block.rows());
        EXPECT_EQ(0, f.shared.build_block.rows());
        EXPECT_FALSE(f.probe_ready.ready());

        SetFixture<true> wide;
        ASSERT_TRUE(wide.init(false, nullable).ok());
        auto initial = strings<ColumnString64>({"A"}, nullable);
        ASSERT_TRUE(wide.push(initial, false).ok());
        EXPECT_FALSE(wide.local()._wide_allowed);
    }
    SetFixture<false> f;
    ASSERT_TRUE(f.init().ok());
    auto plain = strings({"A"});
    auto wrapped = strings({"B"}, true);
    ASSERT_TRUE(f.push(plain, false).ok());
    EXPECT_FALSE(f.push(wrapped, true).ok());
    EXPECT_EQ(1, f.local()._mutable_block.rows());
    EXPECT_FALSE(f.probe_ready.ready());

    SetFixture<true> nothing;
    ASSERT_TRUE(nothing.init().ok());
    auto extra = strings({"A"});
    extra.insert({ColumnNothing::create(1), std::make_shared<DataTypeNothing>(), "unused"});
    ASSERT_TRUE(nothing.push(extra, false).ok());
    EXPECT_FALSE(nothing.local()._wide_allowed);
}

TEST(SetOperatorTest, RestorePreservesSharedOwners) {
    RuntimeState state;
    for (int share = 0; share < 4; ++share) {
        auto input = nullable_strings({"A", "", "C"}, 1);
        auto& column = input.get_by_position(0).column;
        auto& src = assert_cast<const ColumnNullable&>(*column);
        ColumnPtr retained;
        if (share == 1) {
            retained = column;
        } else if (share == 2) {
            retained = src.get_nested_column_ptr();
        } else if (share == 3) {
            retained = src.get_null_map_column_ptr();
        }
        ASSERT_TRUE(SetSinkOperatorX<true>::_restore_string(column, &state).ok());
        const auto& restored = assert_cast<const ColumnNullable&>(*column);
        EXPECT_TRUE(restored.get_nested_column().is_column_string64());
        EXPECT_EQ("C", restored.get_data_at(2).to_string());
        EXPECT_TRUE(restored.is_null_at(1));
        if (share == 1 || share == 2) {
            EXPECT_EQ("A", retained->get_data_at(0).to_string());
            EXPECT_EQ("C", retained->get_data_at(2).to_string());
        } else if (share == 3) {
            EXPECT_EQ(1, assert_cast<const ColumnUInt8&>(*retained).get_data()[1]);
        }
    }

    auto broken = ColumnString::create();
    broken->insert_data("AB", 2);
    broken->get_offsets()[0] = 1;
    ColumnPtr column = std::move(broken);
    EXPECT_FALSE(SetSinkOperatorX<true>::_restore_string(column, &state).ok());
    auto valid = strings({"A"});
    state.cancel(Status::Cancelled("cancel Set restore"));
    EXPECT_FALSE(
            SetSinkOperatorX<true>::_restore_string(valid.get_by_position(0).column, &state).ok());
}

TEST(SetOperatorTest, WideSourceCopiesSelectedRows) {
    for (bool nullable : {true, false}) {
        SetFixture<false> f;
        ASSERT_TRUE(f.init(false, nullable).ok());
        auto block = nullable ? nullable_strings({"A", "", "C", ""}, 3) : strings({"A", "", "C"});
        ASSERT_TRUE(f.push(block, true).ok());
        auto& slot = f.shared.build_block.get_by_position(f.shared.build_col_idx.at(0));
        ASSERT_TRUE(SetSinkOperatorX<false>::_restore_string(slot.column, &f.state).ok());
        auto& local = f.source->get_local_state(&f.state);
        Block output;
        f.source->_create_mutable_cols(local, &output);
        int count = 0;
        for (int row : {2, 0, 1}) {
            RowRefListWithFlags ref(row);
            f.source->_add_result_columns(local, ref, count);
        }
        EXPECT_EQ(3, count);
        if (nullable) {
            RowRefListWithFlags ref(3);
            f.source->_add_result_columns(local, ref, count);
            ASSERT_EQ(4, count);
        }
        const auto& result = *local._mutable_cols[0];
        EXPECT_EQ("C", result.get_data_at(0).to_string());
        EXPECT_EQ("A", result.get_data_at(1).to_string());
        EXPECT_EQ("", result.get_data_at(2).to_string());
        EXPECT_FALSE(result.is_null_at(2));
        if (nullable) {
            EXPECT_TRUE(result.is_null_at(3));
        }
        EXPECT_FALSE(nullable ? assert_cast<const ColumnNullable&>(result)
                                        .get_nested_column()
                                        .is_column_string64()
                              : result.is_column_string64());
    }
}

// Drop the first result without assuming a particular hash iteration order.
class SkipFirst final : public VExpr {
public:
    SkipFirst() : VExpr(TypeDescriptor(TYPE_BOOLEAN), false, false) {}
    const std::string& expr_name() const override { return name; }
    bool is_constant() const override { return false; }
    Status execute(VExprContext*, Block* block, int* id) override {
        auto mask = ColumnUInt8::create();
        for (size_t i = 0; i < block->rows(); ++i) {
            mask->insert_value(!seen.empty());
            seen.push_back(block->get_by_position(0).column->get_data_at(i).to_string());
        }
        *id = static_cast<int>(block->columns());
        block->insert({std::move(mask), std::make_shared<DataTypeUInt8>(), name});
        return Status::OK();
    }

    const std::string name = "skip_first";
    std::vector<std::string> seen;
};

TEST(SetOperatorTest, SourceFilterAndLimit) {
    for (int batch_size : {1, 2, 3}) {
        SetFixture<false> f;
        ASSERT_TRUE(f.init(false, false, false, 2, 1).ok());
        auto predicate = std::make_shared<SkipFirst>();
        auto ctx = std::make_shared<VExprContext>(predicate);
        ASSERT_TRUE(ctx->prepare(&f.state, f.source->row_desc()).ok());
        ASSERT_TRUE(ctx->open(&f.state).ok());
        f.source->get_local_state(&f.state).conjuncts().push_back(ctx);
        auto input = strings<ColumnString64>({"A", "B", "C"});
        ASSERT_TRUE(f.push(input, true).ok());
        f.state._query_options.batch_size = batch_size;
        Block output;
        bool eos = false;
        ASSERT_TRUE(f.source->get_block(&f.state, &output, &eos).ok());
        if (batch_size == 1) {
            EXPECT_EQ(0, output.rows());
            ASSERT_FALSE(eos);
            output.clear_column_data();
            ASSERT_TRUE(f.source->get_block(&f.state, &output, &eos).ok());
        }
        ASSERT_TRUE(eos);
        ASSERT_EQ(1, output.rows());
        ASSERT_EQ(1, output.columns());
        ASSERT_EQ(std::max(2, batch_size), predicate->seen.size());
        EXPECT_EQ(predicate->seen[1], output.get_by_position(0).column->get_data_at(0).to_string());
    }
}

void expect_released(const SetSerializedHashTableContext& ctx) {
    EXPECT_EQ(nullptr, ctx.keys);
    EXPECT_EQ(0, ctx.stored_keys.capacity());
    EXPECT_EQ(0, ctx.hash_values.capacity());
    EXPECT_EQ(0, ctx.arena.used_size());
}

// Use an already-wide column to isolate the two arenas without allocating a 4 GiB build.
void check_wide_key_arenas(size_t num_rows, size_t payload, bool composite, bool repeated) {
    const std::string label = std::string(composite ? "composite" : "single") +
                              (repeated ? "_repeated" : "_distinct");
    SCOPED_TRACE(label);
    auto values = ColumnString64::create();
    {
        std::string value(payload, 'x');
        for (size_t i = 0; i < num_rows; ++i) {
            value[0] = static_cast<char>('a' + (repeated ? 0 : i));
            values->insert_data(value.data(), value.size());
        }
    }
    ColumnPtr nullable =
            ColumnNullable::create(std::move(values), ColumnUInt8::create(num_rows, 0));
    auto numbers = ColumnInt32::create(num_rows, 7);
    ColumnRawPtrs keys {nullable.get()};
    if (composite) {
        keys.push_back(numbers.get());
    }
    const size_t key_bytes =
            sizeof(UInt8) + sizeof(uint32_t) + payload + (composite ? sizeof(Int32) : 0);
    const size_t distinct = repeated ? 1 : num_rows;
    RuntimeState state;
    Arena persistent;
    SetSerializedHashTableContext ctx;
    size_t temporary_bytes = 0;
    size_t head_bytes = 0;
    SetTestPoints points;
    points.on("SetBuild::after_hash", [&](auto&&) {
        // All rows have been encoded, including duplicates. Insertion uses a separate arena.
        ASSERT_EQ(num_rows, ctx.stored_keys.size());
        EXPECT_GE(ctx.arena.used_size(), num_rows * key_bytes);
        ASSERT_NE(nullptr, ctx.arena.head);
        ASSERT_NE(nullptr, ctx.arena.head->prev);
        temporary_bytes = ctx.arena.size();
        head_bytes = ctx.arena.head->size();
    });
    HashTableBuild<SetSerializedHashTableContext, true> insert(&state, num_rows, keys, &state);
    ASSERT_TRUE(insert(ctx, persistent, nullptr).ok());
    EXPECT_EQ(distinct, ctx.hash_table->size());
    EXPECT_EQ(distinct * key_bytes, persistent.used_size());
    expect_released(ctx);
    EXPECT_LT(ctx.arena.size(), temporary_bytes);
    EXPECT_GE(head_bytes, key_bytes);
    EXPECT_EQ(head_bytes, ctx.arena.size());

    // These capacities exclude the hash table and vectors. Measure query peak separately.
    ::testing::Test::RecordProperty(label + "_temporary_bytes", std::to_string(temporary_bytes));
    ::testing::Test::RecordProperty(label + "_retained_bytes", std::to_string(ctx.arena.size()));
    ::testing::Test::RecordProperty(label + "_persistent_bytes", std::to_string(persistent.size()));
}

TEST(SetOperatorTest, WideKeyArenaRetention) {
    for (bool composite : {false, true}) {
        for (bool repeated : {false, true}) {
            check_wide_key_arenas(16, 8192, composite, repeated);
        }
    }
}

TEST(SetOperatorTest, DISABLED_OversizedWideKeyArenaRetention) {
    // 128 MiB changes Arena's growth policy. A single larger key can leave a larger head.
    check_wide_key_arenas(1, 129ULL << 20, true, false);
}

// This zero-byte key follows a real wide string. It observes actual serialization
// progress without changing the number of bytes charged to the polling interval.
class SerializationObserver final : public COWHelper<IColumnDummy, SerializationObserver> {
public:
    using Handler = std::function<void(size_t)>;
    SerializationObserver(size_t rows, Handler handler) : _handler(std::move(handler)) {
        resize(rows);
    }
    const char* get_family_name() const override { return "SerializationObserver"; }
    MutableColumnPtr clone_dummy(size_t rows) const override {
        return SerializationObserver::create(rows, _handler);
    }
    StringRef serialize_value_into_arena(size_t i, Arena&, const char*& begin) const override {
        _handler(i);
        return {begin, 0};
    }

private:
    Handler _handler;
};

enum class StopAt { BYTE_LIMIT, LAST_ROW, HASH_ENTRY, HASH_RETURN, EXCEPTION };

void check_serialization_failure(StopAt stop, bool collect) {
    RuntimeState state;
    Arena persistent;
    SetSerializedHashTableContext ctx;
    RuntimeProfile::Counter rows(TUnit::UNIT);
    auto input = ColumnString64::create();
    // Two length prefixes plus their payloads reach exactly 64 MiB.
    const std::string value(stop == StopAt::BYTE_LIMIT ? (32ULL << 20) - sizeof(uint32_t) : 8192,
                            'v');
    input->insert_data(value.data(), value.size());
    input->insert_data(value.data(), value.size());
    input->insert_data("z", 1);
    size_t encoded = 0;
    size_t allocated = 0;
    auto callback = SerializationObserver::create(3, [&](size_t i) {
        ++encoded;
        allocated = ctx.arena.size();
        if (i == 1 && stop == StopAt::EXCEPTION) {
            throw doris::Exception(ErrorCode::INTERNAL_ERROR, "Set serialization failure");
        }
        if ((stop == StopAt::BYTE_LIMIT && i == 1) || (stop == StopAt::LAST_ROW && i == 2)) {
            state.cancel(Status::Cancelled("cancel while serializing"));
        }
    });
    ColumnRawPtrs columns {input.get(), callback.get()};
    HashTableBuild<SetSerializedHashTableContext, true> insert(&state, input->size(), columns,
                                                               &state);
    size_t hash_entries = 0;
    size_t hash_returns = 0;
    size_t inserts = 0;
    size_t releases = 0;
    SetTestPoints points;
    // The shared hash loop does not poll. Cancel just after the pre-check to
    // verify that a pending cancellation is observed before counting or inserting.
    points.on("SetBuild::before_hash", [&](auto&&) {
        ++hash_entries;
        if (stop == StopAt::HASH_ENTRY) {
            state.cancel(Status::Cancelled("cancel at hash entry"));
        }
    });
    points.count("SetBuild::first_insert", inserts);
    points.count("SetBuild::release_temp", releases);
    points.on("SetBuild::after_hash", [&](auto&&) {
        ++hash_returns;
        EXPECT_EQ(3, ctx.hash_values.size());
        if (stop == StopAt::HASH_RETURN) {
            state.cancel(Status::Cancelled("cancel after hash"));
        }
    });
    auto run = [&] { return insert(ctx, persistent, collect ? &rows : nullptr); };
    if (stop == StopAt::EXCEPTION) {
        EXPECT_THROW((void)run(), doris::Exception);
    } else if (stop == StopAt::HASH_ENTRY) {
        expect_cancelled(run(), "cancel at hash entry");
    } else {
        expect_cancelled(run(), stop == StopAt::HASH_RETURN ? "cancel after hash"
                                                            : "cancel while serializing");
    }
    EXPECT_EQ(stop == StopAt::BYTE_LIMIT || stop == StopAt::EXCEPTION ? 2 : 3, encoded);
    EXPECT_EQ(stop == StopAt::HASH_ENTRY || stop == StopAt::HASH_RETURN ? 1 : 0, hash_entries);
    EXPECT_EQ(hash_entries, hash_returns);
    EXPECT_EQ(0, inserts);
    EXPECT_EQ(0, ctx.hash_table->size());
    EXPECT_EQ(0, rows.value());
    EXPECT_EQ(1, releases);
    expect_released(ctx);
    EXPECT_LT(ctx.arena.size(), allocated); // clear() keeps the head chunk.
}

TEST(SetOperatorTest, WideKeyFailuresReleasePartialState) {
    for (bool collect : {true, false}) {
        for (auto stop :
             {StopAt::LAST_ROW, StopAt::HASH_ENTRY, StopAt::HASH_RETURN, StopAt::EXCEPTION}) {
            check_serialization_failure(stop, collect);
        }
    }
}

TEST(SetOperatorTest, DISABLED_WideKeyByteCancellation) {
    check_serialization_failure(StopAt::BYTE_LIMIT, true);
    check_serialization_failure(StopAt::BYTE_LIMIT, false);
}

TEST(SetOperatorTest, CancelAfterFirstOffset) {
    RuntimeState state;
    auto data = ColumnString::create();
    data->insert_many_defaults(CHECK_FRECUENCY + 1);
    ColumnPtr column = std::move(data);
    ColumnPtr retained = column;
    size_t progress = 0;
    SetTestPoints points;
    points.on("SetBuild::first_offset", [&](auto&&) {
        ++progress;
        state.cancel(Status::Cancelled("cancel during restore"));
    });
    expect_cancelled(SetSinkOperatorX<true>::_restore_string(column, &state),
                     "cancel during restore");
    EXPECT_EQ(1, progress);
    EXPECT_EQ(CHECK_FRECUENCY + 1, retained->size());
    EXPECT_FALSE(retained->is_column_string64());
}

TEST(SetOperatorTest, CancelAfterPartialInsert) {
    // The artificial wide column isolates the serialized build. Guarded fixtures
    // receive ordinary 32-bit columns and exercise only the shared insertion loop.
    std::vector<std::string> values;
    values.reserve(CHECK_FRECUENCY + 1);
    for (size_t i = 0; i <= CHECK_FRECUENCY; ++i) {
        values.push_back(std::to_string(i));
    }
    for (auto guard : std::vector<std::optional<bool>> {false, true, std::nullopt}) {
        const bool wide = guard == false;
        SetFixture<false> f;
        ASSERT_TRUE(f.init(guard, true).ok());
        auto input = wide ? strings<ColumnString64>(values, true) : strings(values, true);
        auto& ctx = std::get<SetSerializedHashTableContext>(*f.shared.hash_table_variants);
        SetTestPoints points;
        size_t first = 0;
        points.on("SetBuild::first_insert", [&](auto&&) {
            first = ctx.hash_table->size();
            f.state.cancel(Status::Cancelled("cancel during insert"));
        });
        expect_cancelled(f.push(input, true), "cancel during insert");
        EXPECT_EQ(1, first);
        EXPECT_EQ(CHECK_FRECUENCY, ctx.hash_table->size());
        EXPECT_EQ(wide ? values.size() : 0, f.local()._wide_serialized_key_rows->value());
        f.expect_unpublished();
        if (wide) {
            expect_released(ctx);
        }
    }
}

TEST(SetOperatorTest, InsertionExceptionDoesNotPublish) {
    SetFixture<false> f;
    ASSERT_TRUE(f.init(false, true).ok());
    auto input = strings<ColumnString64>({"a", "b"}, true);
    auto& ctx = std::get<SetSerializedHashTableContext>(*f.shared.hash_table_variants);
    SetTestPoints points;
    points.on("SetBuild::first_insert", [](auto&& args) {
        *std::any_cast<std::exception_ptr*>(args.at(0)) = std::make_exception_ptr(std::bad_alloc());
    });
    // A direct sink call has no pipeline scheduler exception boundary.
    EXPECT_THROW((void)f.push(input, true), std::bad_alloc);
    EXPECT_EQ(1, ctx.hash_table->size());
    f.expect_unpublished();
    expect_released(ctx);
}

TEST(SetOperatorTest, WideSerializedMatchesBothProbeEncodings) {
    const auto saved = config::pre_serialize_keys_limit_bytes;
    Defer restore([&] { config::pre_serialize_keys_limit_bytes = saved; });
    constexpr size_t bytes = 1 << 20;
    const std::string value(bytes, 'v');
    auto narrow = ColumnString::create();
    narrow->insert_default();
    narrow->insert_data(value.data(), value.size());
    auto flags = ColumnUInt8::create();
    flags->insert_value(1);
    flags->insert_value(0);
    ColumnPtr probe = ColumnNullable::create(std::move(narrow), std::move(flags));
    ColumnPtr build = probe;
    RuntimeState restore_state;
    ASSERT_TRUE(SetSinkOperatorX<true>::_restore_string(build, &restore_state).ok());
    ColumnRawPtrs build_columns {build.get()};
    ColumnRawPtrs probe_columns {probe.get()};
    const int64_t threshold = probe->get_max_row_byte_size() * probe->size();
    ASSERT_EQ(2097162, threshold);
    for (bool collect : {true, false}) {
        config::pre_serialize_keys_limit_bytes = 1LL << 33;
        RuntimeState state;
        Arena persistent;
        SetSerializedHashTableContext ctx;
        RuntimeProfile::Counter rows(TUnit::UNIT);
        HashTableBuild<SetSerializedHashTableContext, true> insert(&state, 2, build_columns,
                                                                   &state);
        ASSERT_TRUE(insert(ctx, persistent, collect ? &rows : nullptr).ok());
        EXPECT_EQ(collect ? 2 : 0, rows.value());
        expect_released(ctx);
        ASSERT_EQ(2, ctx.hash_table->size());
        EXPECT_GT(persistent.used_size(), bytes);
        for (auto limit : {threshold, threshold - 1}) {
            config::pre_serialize_keys_limit_bytes = limit;
            ctx.init_serialized_keys(probe_columns, 2);
            SetSerializedHashTableContext::State getter(probe_columns);
            Arena reference;
            for (size_t i = 0; i < 2; ++i) {
                auto encoded =
                        ctx.serialize_keys_to_pool_contiguous(i, 1, build_columns, reference);
                EXPECT_EQ(encoded.size, ctx.keys[i].size);
                EXPECT_EQ(encoded.to_string(), ctx.keys[i].to_string());
                auto found = ctx.find(getter, i);
                ASSERT_TRUE(found.is_found());
                auto it = found.get_mapped().begin();
                EXPECT_EQ(i, it->row_num);
            }
        }
        ASSERT_NE(nullptr, ctx.keys);
        ASSERT_GT(ctx.arena.used_size(), 0);
        state.cancel(Status::Cancelled("cancel Set serialization"));
        EXPECT_FALSE(insert(ctx, persistent, collect ? &rows : nullptr).ok());
        expect_released(ctx);
        EXPECT_EQ(2, ctx.hash_table->size());
    }
}

TEST(SetOperatorTest, WideMixedKeysMatchBothProbeEncodings) {
    const auto saved = config::pre_serialize_keys_limit_bytes;
    Defer restore([&] { config::pre_serialize_keys_limit_bytes = saved; });
    auto ints = ColumnInt32::create();
    auto decimals = ColumnDecimal64::create(0, 2);
    // Vary only one component at a time, including NULL versus the empty string.
    for (int value : {1, 1, 2, 1, 1}) {
        ints->insert_value(value);
    }
    for (int value : {-42, -42, -42, 42, -42}) {
        decimals->insert_value(Decimal64(value));
    }
    auto block = nullable_strings({"", "", "", "", "payload"}, 0);
    ColumnPtr narrow = block.get_by_position(0).column;
    auto wide = narrow;
    RuntimeState state;
    ASSERT_TRUE(SetSinkOperatorX<true>::_restore_string(wide, &state).ok());
    ColumnRawPtrs build {ints.get(), decimals.get(), wide.get()};
    ColumnRawPtrs probe {ints.get(), decimals.get(), narrow.get()};
    const size_t n = block.rows();
    int64_t threshold = 0;
    for (const auto* column : probe) {
        threshold += static_cast<int64_t>(column->get_max_row_byte_size() * n);
    }
    ASSERT_EQ(120, threshold);
    Arena persistent;
    SetSerializedHashTableContext ctx;
    RuntimeProfile::Counter rows(TUnit::UNIT);
    HashTableBuild<SetSerializedHashTableContext, true> insert(&state, n, build, &state);
    config::pre_serialize_keys_limit_bytes = 1LL << 33;
    ASSERT_TRUE(insert(ctx, persistent, &rows).ok());
    expect_released(ctx);
    ASSERT_EQ(n, rows.value());
    ASSERT_EQ(n, ctx.hash_table->size());
    for (auto limit : {threshold, threshold - 1}) {
        config::pre_serialize_keys_limit_bytes = limit;
        ctx.init_serialized_keys(probe, n);
        SetSerializedHashTableContext::State getter(probe);
        Arena reference;
        for (size_t i = 0; i < n; ++i) {
            auto key = ctx.serialize_keys_to_pool_contiguous(i, build.size(), build, reference);
            ASSERT_EQ(key.to_string(), ctx.keys[i].to_string());
            auto found = ctx.find(getter, i);
            ASSERT_TRUE(found.is_found());
            auto it = found.get_mapped().begin();
            EXPECT_EQ(i, it->row_num);
        }
    }
}

TEST(SetOperatorTest, WideKeysSurviveProbeAndShrink) {
    SetFixture<true> f;
    ASSERT_TRUE(f.init(false, true, false, 3).ok());
    Dependency last_ready(2, 0, "last probe");
    f.shared.probe_finished_children_dependency[2] = &last_ready;
    const std::string a(8192, 'a');
    const std::string b(32768, 'b');
    const std::string c(131072, 'c');
    auto input = strings<ColumnString64>({a, a, b, c}, true);
    ASSERT_TRUE(f.push(input, true).ok());
    auto& ctx = std::get<SetSerializedHashTableContext>(*f.shared.hash_table_variants);
    expect_released(ctx);
    EXPECT_EQ(3, ctx.hash_table->size());
    ASSERT_TRUE(f.probe<SetSerializedHashTableContext>(strings({a, b}, true)).ok());
    EXPECT_FALSE(last_ready.ready());
    SetProbeSinkOperatorX<true> probe(1, -3, &f.pool, f.plan, *f.desc);
    SetProbeSinkLocalState<true> local(&probe, &f.state);
    local._shared_state = &f.shared;
    probe._finalize_probe(local);
    EXPECT_TRUE(last_ready.ready());
    ASSERT_EQ(2, ctx.hash_table->size());
    ASSERT_TRUE(f.probe<SetSerializedHashTableContext>(strings({b, c}, true)).ok());
    f.check_output({b}, 1);
}

TEST(SetOperatorTest, FailedExtractionDoesNotPublishOrWakeProbe) {
    for (bool guard : {true, false}) {
        SetFixture<false> f;
        ASSERT_TRUE(f.init(guard).ok());
        auto input = strings({"A"});
        ASSERT_TRUE(f.push(input, false).ok());
        auto slot = std::static_pointer_cast<VSlotRef>(f.sink->_child_exprs.front()->root());
        slot->_column_id = 1;
        Block empty;
        ASSERT_FALSE(f.push(empty, true).ok());
        EXPECT_EQ(0, f.local()._mutable_block.columns());
        EXPECT_EQ(0, f.shared.build_block.columns());
        EXPECT_FALSE(f.probe_ready.ready());
    }
}

TEST(SetOperatorTest, CancelledBuildReturnsError) {
    SetFixture<false> f;
    ASSERT_TRUE(f.init().ok());
    auto input = strings({"A", "B"});
    f.state.cancel(Status::Cancelled("cancel Set insert"));
    // Enter below the sink's initial cancellation check to exercise the visitor.
    EXPECT_FALSE(f.sink->_process_build_block(f.local(), input, &f.state).ok());
    EXPECT_EQ(0, std::get<SetMethodOneString>(*f.shared.hash_table_variants).hash_table->size());
}

constexpr size_t value_bytes = 1024 * 1024;

std::string large_value(size_t row) {
    const auto tag = std::to_string(100000 + row);
    return tag + std::string(value_bytes - 2 * tag.size(), 'x') + tag;
}

Block large_batch(size_t start, size_t count, bool nullable) {
    auto data = ColumnString::create();
    for (size_t i = start; i < start + count; ++i) {
        const auto value = large_value(i);
        data->insert_data(value.data(), value.size());
    }
    Block block;
    ColumnPtr column = std::move(data);
    DataTypePtr type = std::make_shared<DataTypeString>();
    if (nullable) {
        column = make_nullable(column, false);
        type = make_nullable(type);
    }
    block.insert({column, type, "v"});
    return block;
}

// Run only in an isolated, memory-sized BE UT process. A single case can retain
// the build column, serialized keys and the output batch at the same time.
void check_large_result(bool nullable, int batch_size, size_t total) {
    SetFixture<false> f;
    ASSERT_TRUE(f.init(false, nullable).ok());
    for (size_t start = 0; start < total; start += 128) {
        auto batch = large_batch(start, std::min<size_t>(128, total - start), nullable);
        ASSERT_TRUE(f.push(batch, false).ok());
        ASSERT_FALSE(f.probe_ready.ready());
    }
    Block empty;
    ASSERT_TRUE(f.push(empty, true).ok());
    EXPECT_EQ(1, f.local()._wide_string_converted_cols->value());
    EXPECT_EQ(nullable ? total : 0, f.local()._wide_serialized_key_rows->value());
    if (nullable) {
        const auto& ctx = std::get<SetSerializedHashTableContext>(*f.shared.hash_table_variants);
        expect_released(ctx);
        ASSERT_EQ(total, ctx.hash_table->size());
    }
    const auto& slot = f.shared.build_block.get_by_position(f.shared.build_col_idx.at(0));
    const auto& data = assert_cast<const ColumnString64&>(
            nullable ? assert_cast<const ColumnNullable&>(*slot.column).get_nested_column()
                     : *slot.column);
    for (size_t row = 4096; row < total; row += 4096) {
        EXPECT_EQ(row * value_bytes, data.get_offsets()[row - 1]);
        ASSERT_EQ(large_value(row), data.get_data_at(row).to_string());
    }
    f.state._query_options.batch_size = batch_size;
    std::vector<bool> seen(total);
    bool eos = false;
    do {
        Block output;
        Status st = Status::OK();
        ASSIGN_STATUS_IF_CATCH_EXCEPTION(st = f.source->get_block(&f.state, &output, &eos), st);
        if (batch_size >= 4096) {
            ASSERT_TRUE(st.is<ErrorCode::STRING_OVERFLOW_IN_VEC_ENGINE>()) << st.to_string();
            return;
        }
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_TRUE(eos || output.rows() > 0);
        const auto& col = *output.get_by_position(0).column;
        for (size_t i = 0; i < output.rows(); ++i) {
            auto value = col.get_data_at(i);
            ASSERT_EQ(value_bytes, value.size);
            size_t row = std::stoul(std::string(value.data, 6)) - 100000;
            ASSERT_LT(row, total);
            ASSERT_FALSE(seen[row]);
            seen[row] = true;
            ASSERT_EQ(large_value(row), value.to_string());
        }
    } while (!eos);
    EXPECT_EQ(total, std::count(seen.begin(), seen.end(), true));
}

TEST(SetOperatorTest, DISABLED_TotalAllocationCrossesLimitBeforeTail) {
    for (bool empty_eos : {false, true}) {
        SetFixture<true> f;
        ASSERT_TRUE(f.init().ok());
        auto& ctx = std::get<SetMethodOneString>(*f.shared.hash_table_variants);
        for (size_t start = 0; start < 2200; start += 128) {
            auto batch = large_batch(start, std::min<size_t>(128, 2200 - start), false);
            auto extra = batch.get_by_position(0);
            extra.name = "unused";
            batch.insert(extra);
            ASSERT_TRUE(f.push(batch, false).ok());
        }
        ASSERT_GE(f.local()._mutable_block.allocated_bytes(), 1ULL << 32);
        ASSERT_EQ(0, ctx.hash_table->size());
        ASSERT_FALSE(f.probe_ready.ready());
        auto tail = strings({large_value(0), "tail"});
        auto extra = tail.get_by_position(0);
        extra.name = "unused";
        tail.insert(extra);
        ASSERT_TRUE(f.push(tail, !empty_eos).ok());
        if (empty_eos) {
            EXPECT_EQ(0, ctx.hash_table->size());
            Block empty;
            ASSERT_TRUE(f.push(empty, true).ok());
        }
        EXPECT_TRUE(f.probe_ready.ready());
        ASSERT_EQ(2201, ctx.hash_table->size());
        EXPECT_EQ(0, f.local()._wide_string_converted_cols->value());
        ASSERT_TRUE(f.probe(strings({large_value(0), large_value(2199), "tail"})).ok());
        f.check_output({large_value(0), large_value(2199), "tail"}, 2);
    }
}

TEST(SetOperatorTest, DISABLED_WideOutputOverflow) {
    check_large_result(false, 4096, 4210);
}

TEST(SetOperatorTest, DISABLED_WideOutputSmallBatches) {
    check_large_result(false, 128, 4210);
}

TEST(SetOperatorTest, DISABLED_WideNullableNonDefaultThresholds) {
    const auto saved_size = config::string_overflow_size;
    const auto saved_limit = config::pre_serialize_keys_limit_bytes;
    Defer restore([&] {
        config::string_overflow_size = saved_size;
        config::pre_serialize_keys_limit_bytes = saved_limit;
    });
    config::string_overflow_size = 1LL << 33;
    config::pre_serialize_keys_limit_bytes = 1LL << 33;
    check_large_result(true, 128, 4210);
}

TEST(SetOperatorTest, DISABLED_TwoOffsetWraps) {
    check_large_result(false, 128, 8193);
}

TEST(SetOperatorTest, DISABLED_TwoWrapsWithNullAndEmpty) {
    SetFixture<true> f;
    ASSERT_TRUE(f.init(false, true).ok());
    // Insert markers in addition to the 8193 full values. Replacing a value
    // would shift the next wrap and invalidate the expected byte positions.
    auto markers = nullable_strings({"", ""}, 1);
    for (size_t i = 0; i < 8192; i += 128) {
        auto batch = large_batch(i, 128, true);
        ASSERT_TRUE(f.push(batch, false).ok());
        if ((i + 128) % 4096 == 0) {
            ASSERT_TRUE(f.push(markers, false).ok());
        }
    }
    auto tail = large_batch(8192, 1, true);
    ASSERT_TRUE(f.push(tail, true).ok());
    const auto& column = assert_cast<const ColumnNullable&>(
            *f.shared.build_block.get_by_position(f.shared.build_col_idx.at(0)).column);
    const auto& wide = assert_cast<const ColumnString64&>(column.get_nested_column());
    ASSERT_EQ(8197, wide.size());
    for (size_t wrap : {1, 2}) {
        const size_t pos = wrap * 4096 - 1 + (wrap - 1) * 2;
        for (size_t i = pos; i <= pos + 2; ++i) {
            EXPECT_EQ(wrap * (1ULL << 32), wide.get_offsets()[i]);
            EXPECT_EQ(i == pos + 2, column.is_null_at(i));
        }
        EXPECT_EQ(large_value(wrap * 4096 - 1), wide.get_data_at(pos).to_string());
        EXPECT_EQ(large_value(wrap * 4096), wide.get_data_at(pos + 3).to_string());
    }
    EXPECT_EQ(8193 * value_bytes, wide.get_offsets().back());
    ASSERT_TRUE(f.probe<SetSerializedHashTableContext>(markers).ok());
    f.check_output({"", "<NULL>"}, 1);
}

TEST(SetOperatorTest, DISABLED_SecondRestoreFailureDoesNotPublish) {
    enum class Failure { BAD_OFFSET, ALLOCATION, CANCEL };
    for (auto failure : {Failure::BAD_OFFSET, Failure::ALLOCATION, Failure::CANCEL}) {
        SetFixture<false> f;
        ASSERT_TRUE(f.init().ok());
        for (size_t i = 0; i < 4097; i += 128) {
            auto batch = large_batch(i, std::min<size_t>(128, 4097 - i), false);
            auto second = batch.get_by_position(0);
            second.name = "extra";
            batch.insert(second);
            ASSERT_TRUE(f.push(batch, false).ok());
        }
        ASSERT_TRUE(f.local()._wide_allowed);
        auto& pending = f.local()._mutable_block;
        auto& other = assert_cast<ColumnString&>(*pending.get_column_by_position(1));
        ASSERT_EQ(4097 * value_bytes, other.get_chars().size());
        if (failure == Failure::BAD_OFFSET) {
            // Corrupt the accumulated offset only after all appends have succeeded.
            --other.get_offsets().back();
        }
        size_t restores = 0;
        SetTestPoints points;
        points.on("SetBuild::restore_string", [&](auto&& args) {
            if (++restores == 2) {
                if (failure == Failure::ALLOCATION) {
                    *std::any_cast<std::exception_ptr*>(args.at(0)) =
                            std::make_exception_ptr(std::bad_alloc());
                } else if (failure == Failure::CANCEL) {
                    f.state.cancel(Status::Cancelled("cancel second restore"));
                }
            }
        });
        Block empty;
        if (failure == Failure::ALLOCATION) {
            EXPECT_THROW((void)f.push(empty, true), std::bad_alloc);
        } else {
            const auto status = f.push(empty, true);
            if (failure == Failure::CANCEL) {
                expect_cancelled(status, "cancel second restore");
            } else {
                EXPECT_TRUE(status.is<ErrorCode::INTERNAL_ERROR>());
                EXPECT_NE(std::string::npos,
                          status.to_string().find("Invalid Set build string offsets"));
            }
        }
        EXPECT_EQ(2, restores);
        EXPECT_EQ(0, f.local()._wide_string_converted_cols->value());
        EXPECT_EQ(0,
                  std::get<SetMethodOneString>(*f.shared.hash_table_variants).hash_table->size());
        f.expect_unpublished();
    }
}

TEST(SetOperatorTest, DISABLED_GuardStopsBeforePublication) {
    // Same batches for all three modes, stopping at the first rejection.
    for (auto guard : std::vector<std::optional<bool>> {false, true, std::nullopt}) {
        SetFixture<true> f;
        ASSERT_TRUE(f.init(guard, true).ok());
        WideCalls calls;
        bool rejected = false;
        for (size_t i = 0; i < 4210; i += 128) {
            auto batch = large_batch(i, std::min<size_t>(128, 4210 - i), true);
            auto status = f.push(batch, false);
            if (guard != false && f.local()._mutable_block.allocated_bytes() >= (1ULL << 32)) {
                ASSERT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << status.to_string();
                ASSERT_NE(std::string::npos, status.to_string().find("Set build guard"));
                const auto logical = std::to_string(f.local()._mutable_block.bytes());
                EXPECT_NE(std::string::npos,
                          status.to_string().find("logical_bytes=" + logical + "."));
                rejected = true;
                break;
            }
            ASSERT_TRUE(status.ok()) << status.to_string();
        }
        if (guard != false) {
            ASSERT_TRUE(rejected);
            EXPECT_FALSE(f.local()._wide_allowed);
            EXPECT_FALSE(f.probe_ready.ready());
            EXPECT_EQ(0, f.shared.build_block.columns());
            EXPECT_EQ(0, std::get<SetSerializedHashTableContext>(*f.shared.hash_table_variants)
                                 .hash_table->size());
            EXPECT_EQ(0, f.local()._wide_string_converted_cols->value());
            EXPECT_EQ(0, f.local()._wide_serialized_key_rows->value());
            calls.expect_bypassed();
            continue;
        }
        Block empty;
        ASSERT_TRUE(f.push(empty, true).ok());
        ASSERT_TRUE(f.probe<SetSerializedHashTableContext>(large_batch(4096, 1, true)).ok());
        f.check_output({large_value(4096)}, 1);
        EXPECT_GT(calls.merges, 0);
        EXPECT_EQ(1, calls.restores);
        EXPECT_EQ(1, calls.keys);
        EXPECT_EQ(1, calls.releases);
        EXPECT_EQ(1, calls.copies);
    }
}

TEST(SetOperatorTest, DISABLED_GuardPreservesMergeOverflowError) {
    SetFixture<false> f;
    ASSERT_TRUE(f.init(true).ok());
    for (size_t start = 0; start < 1536; start += 128) {
        auto batch = large_batch(start, 128, false);
        ASSERT_TRUE(f.push(batch, false).ok());
    }
    ASSERT_LT(f.local()._mutable_block.allocated_bytes(), 1ULL << 32);
    auto last = large_batch(1536, 2560, false);
    const auto status = f.push(last, true);
    EXPECT_TRUE(status.is<ErrorCode::STRING_OVERFLOW_IN_VEC_ENGINE>());
    EXPECT_FALSE(f.probe_ready.ready());
    EXPECT_EQ(0, f.shared.build_block.rows());
}

} // namespace
} // namespace doris::pipeline
