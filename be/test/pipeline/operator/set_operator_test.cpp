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
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/exception.h"
#include "pipeline/exec/set_probe_sink_operator.h"
#include "pipeline/exec/set_sink_operator.h"
#include "pipeline/exec/set_source_operator.h"
#include "runtime/runtime_state.h"
#include "testutil/desc_tbl_builder.h"
#include "util/defer_op.h"
#include "vec/columns/column_const.h"
#include "vec/columns/column_nothing.h"
#include "vec/columns/column_nullable.h"
#include "vec/columns/column_string.h"
#include "vec/common/hash_table/hash_table_set_build.h"
#include "vec/common/hash_table/hash_table_set_probe.h"
#include "vec/data_types/data_type_array.h"
#include "vec/data_types/data_type_nothing.h"
#include "vec/data_types/data_type_nullable.h"
#include "vec/data_types/data_type_number.h"
#include "vec/data_types/data_type_string.h"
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
                size_t children = 2) {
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
        plan.limit = -1;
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
        EXPECT_TRUE(f.local()._check_build_size(limit - 1).ok());
        EXPECT_FALSE(f.local()._check_build_size(limit).ok());
        EXPECT_FALSE(f.local()._check_build_size(limit + 1).ok());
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
    }
    SetFixture<false> expr;
    ASSERT_TRUE(expr.init(false, false, true).ok());
    auto values = strings({"a", "b"});
    ASSERT_TRUE(expr.push(values, false).ok());
    EXPECT_FALSE(expr.local()._wide_allowed);
    ASSERT_TRUE(expr.push(values, true).ok());
    expr.check_output({"constant"}, 1);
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
        auto input = strings({"A", "", "C"}, true);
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
        EXPECT_FALSE(restored.is_null_at(1));
        if (share == 1 || share == 2) {
            EXPECT_EQ("A", retained->get_data_at(0).to_string());
            EXPECT_EQ("C", retained->get_data_at(2).to_string());
        } else if (share == 3) {
            EXPECT_EQ(0, assert_cast<const ColumnUInt8&>(*retained).get_data()[1]);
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
        auto block = strings({"A", "", "C"}, nullable);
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
        const auto& result = *local._mutable_cols[0];
        EXPECT_EQ("C", result.get_data_at(0).to_string());
        EXPECT_EQ("A", result.get_data_at(1).to_string());
        EXPECT_EQ("", result.get_data_at(2).to_string());
        EXPECT_FALSE(nullable ? assert_cast<const ColumnNullable&>(result)
                                        .get_nested_column()
                                        .is_column_string64()
                              : result.is_column_string64());
    }
}

void expect_released(const SetSerializedHashTableContext& ctx) {
    EXPECT_EQ(nullptr, ctx.keys);
    EXPECT_EQ(0, ctx.stored_keys.capacity());
    EXPECT_EQ(0, ctx.hash_values.capacity());
    EXPECT_EQ(0, ctx.arena.used_size());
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
                EXPECT_EQ(i, found.get_mapped().begin()->row_num);
            }
        }
        state.cancel(Status::Cancelled("cancel Set serialization"));
        EXPECT_FALSE(insert(ctx, persistent, collect ? &rows : nullptr).ok());
        expect_released(ctx);
        EXPECT_EQ(2, ctx.hash_table->size());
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

TEST(SetOperatorTest, DISABLED_GuardStopsBeforePublication) {
    for (auto guard : std::vector<std::optional<bool>> {true, std::nullopt}) {
        SetFixture<false> f;
        ASSERT_TRUE(f.init(guard, true).ok());
        for (size_t start = 0; start < 2048; start += 128) {
            auto input = large_batch(start, 128, true);
            const auto status = f.push(input, false);
            const auto bytes = f.local()._mutable_block.allocated_bytes();
            if (bytes >= (1ULL << 32)) {
                ASSERT_NE(std::string::npos, status.to_string().find("Set build guard"));
                break;
            }
            ASSERT_TRUE(status.ok());
        }
        EXPECT_GE(f.local()._mutable_block.allocated_bytes(), 1ULL << 32);
        EXPECT_FALSE(f.local()._wide_allowed);
        EXPECT_FALSE(f.probe_ready.ready());
        EXPECT_EQ(0, f.shared.build_block.rows());
        EXPECT_EQ(0, std::get<SetSerializedHashTableContext>(*f.shared.hash_table_variants)
                             .hash_table->size());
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
