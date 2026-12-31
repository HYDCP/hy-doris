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

#include "set_sink_operator.h"

#include <algorithm>
#include <limits>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

#include "pipeline/exec/operator.h"
#include "vec/columns/column_const.h"
#include "vec/columns/column_nullable.h"
#include "vec/columns/column_string.h"
#include "vec/common/assert_cast.h"
#include "vec/common/hash_table/hash_table_set_build.h"
#include "vec/core/materialize_block.h"
#include "vec/data_types/data_type_nullable.h"

namespace doris::pipeline {

namespace {

// Inspect the storage type only. In particular, Const(Nullable(String)) must lose
// both wrappers before checking the offset width. Never read a wrapped offset here.
const vectorized::IColumn& physical_column(const vectorized::IColumn& column) {
    const auto& data =
            vectorized::is_column_const(column)
                    ? assert_cast<const vectorized::ColumnConst&>(column).get_data_column()
                    : column;
    return data.is_nullable()
                   ? assert_cast<const vectorized::ColumnNullable&>(data).get_nested_column()
                   : data;
}

bool needs_wide_offsets(const vectorized::IColumn& column) {
    const auto& data = physical_column(column);
    return data.is_column_string() &&
           assert_cast<const vectorized::ColumnString&>(data).get_chars().size() >
                   std::numeric_limits<uint32_t>::max();
}

bool can_merge_wide(const vectorized::MutableColumns& columns) {
    bool has_string = false;
    // All columns are appended, including slots not referenced by the Set keys.
    for (const auto& column : columns) {
        const auto& data = physical_column(*column);
        if (data.is_column_string() && !data.is_column_string64()) {
            has_string = true;
        } else if (!data.is_numeric() && !data.is_column_decimal()) {
            return false;
        }
    }
    return has_string;
}

Status append_batch(vectorized::MutableBlock& pending, vectorized::Block& input, bool wide) {
    if (pending.columns() != input.columns()) {
        return Status::InternalError("Set build column count changed from {} to {}",
                                     pending.columns(), input.columns());
    }

    // merge() supports Nullable(T) <- T. merge_ignore_overflow() requires identical
    // wrappers, so align only the mismatched slots in a shallow copy of the input.
    std::optional<vectorized::Block> aligned;
    for (size_t i = 0; i < input.columns(); ++i) {
        const auto& dst = pending.get_datatype_by_position(i);
        const auto& src = input.get_by_position(i);
        if (!dst->equals(*src.type)) {
            if (!dst->is_nullable() || src.type->is_nullable() ||
                !vectorized::remove_nullable(dst)->equals(*src.type)) {
                return Status::InternalError("Set build column {} changed type from {} to {}", i,
                                             dst->get_name(), src.type->get_name());
            }
            if (wide) {
                if (!aligned) {
                    aligned.emplace(input);
                }
                auto& slot = aligned->get_by_position(i);
                slot.column = vectorized::make_nullable(src.column, false);
                slot.type = dst;
            }
        }
        if (wide && pending.get_column_by_position(i)->is_column_string()) {
            const auto& data = physical_column(*src.column);
            if (!data.is_column_string() || data.is_column_string64()) {
                return Status::InternalError("Set build column {} requires 32-bit string offsets",
                                             i);
            }
        }
    }
    if (wide) {
#ifdef BE_TEST
        vectorized::set_build_test_point("SetBuild::merge_wide");
#endif
        return pending.merge_ignore_overflow(aligned ? *aligned : input);
    }
    return pending.merge(input);
}

} // namespace

template <bool is_intersect>
const char* SetSinkLocalState<is_intersect>::_build_mode_name() const {
    switch (_build_mode) {
    case SetBuildMode::NORMAL:
        return "NORMAL";
    case SetBuildMode::COMPAT_EXPR:
        return "COMPAT_EXPR";
    case SetBuildMode::GUARD_SESSION:
        return "GUARD_SESSION";
    case SetBuildMode::GUARD_MISSING:
        return "GUARD_MISSING";
    }
    __builtin_unreachable();
}

template <bool is_intersect>
Status SetSinkLocalState<is_intersect>::_check_rows(size_t accumulated, size_t incoming) {
    constexpr size_t max_rows = std::numeric_limits<uint32_t>::max();
    if (incoming > max_rows - accumulated) {
        return Status::NotSupported("set operator do not support build table rows over:{}",
                                    max_rows);
    }
    return Status::OK();
}

template <bool is_intersect>
Status SetSinkLocalState<is_intersect>::_check_build_size(size_t bytes) const {
    constexpr size_t BUILD_BLOCK_MAX_SIZE = 4ULL * 1024 * 1024 * 1024;
    if (bytes >= BUILD_BLOCK_MAX_SIZE) {
        return Status::NotSupported(
                "Set build guard: mode={}, node={}, rows={}, allocated_bytes={}, limit={}, "
                "logical_bytes={}. The limit applies to allocated_bytes.",
                _build_mode_name(), _parent->node_id(), _mutable_block.rows(), bytes,
                BUILD_BLOCK_MAX_SIZE, _mutable_block.bytes());
    }
    return Status::OK();
}

template <bool is_intersect>
Status SetSinkLocalState<is_intersect>::_append_block(vectorized::Block& input) {
    const size_t rows = _mutable_block.rows();
    RETURN_IF_ERROR(_check_rows(rows, input.rows()));
    if (rows == 0) {
        RETURN_IF_ERROR(_mutable_block.merge(input));
        // Freeze the policy after the first non-empty batch. Once offsets wrap,
        // switching back to ordinary merge would read an invalid prefix.
        _wide_allowed = _build_mode == SetBuildMode::NORMAL &&
                        can_merge_wide(_mutable_block.mutable_columns());
        _profile->add_info_string("SetWideMergeEligible", _wide_allowed ? "true" : "false");
    } else {
        RETURN_IF_ERROR(append_batch(_mutable_block, input, _wide_allowed));
    }
    if (_build_mode == SetBuildMode::GUARD_SESSION || _build_mode == SetBuildMode::GUARD_MISSING) {
        return _check_build_size(_mutable_block.allocated_bytes());
    }
    return Status::OK();
}

template <bool is_intersect>
Status SetSinkOperatorX<is_intersect>::sink(RuntimeState* state, vectorized::Block* in_block,
                                            bool eos) {
    RETURN_IF_CANCELLED(state);
    auto& local_state = get_local_state(state);
    SCOPED_TIMER(local_state.exec_time_counter());
    COUNTER_UPDATE(local_state.rows_input_counter(), static_cast<int64_t>(in_block->rows()));

    if (in_block->rows() != 0) {
        SCOPED_TIMER(local_state._merge_block_timer);
        RETURN_IF_ERROR(local_state._append_block(*in_block));
    }
    if (!eos) {
        return Status::OK();
    }

    // Every RowRef indexes the same block. Publish it only after building succeeds.
    SCOPED_TIMER(local_state._build_timer);
    auto block = local_state._mutable_block.to_block();
    local_state._mutable_block.clear();
    RETURN_IF_ERROR(_process_build_block(local_state, block, state));
    auto& shared = *local_state._shared_state;
    shared.build_block = std::move(block);
    if constexpr (is_intersect) {
        shared.valid_element_in_hash_tbl = 0;
    } else {
        std::visit(
                [&](auto& ctx) {
                    if constexpr (!std::is_same_v<std::decay_t<decltype(ctx)>, std::monostate>) {
                        shared.valid_element_in_hash_tbl = ctx.hash_table->size();
                    }
                },
                *shared.hash_table_variants);
    }
    shared.probe_finished_children_dependency[_cur_child_id + 1]->set_ready();
    if (_child_quantity == 1) {
        local_state._dependency->set_ready_to_read();
    }
    return Status::OK();
}

template <bool is_intersect>
Status SetSinkOperatorX<is_intersect>::_restore_string(vectorized::ColumnPtr& column,
                                                       RuntimeState* state) {
    using namespace vectorized;
#ifdef BE_TEST
    set_build_test_point("SetBuild::restore_string");
#endif
    // Mutate recursively before taking any references to the nested column or null map.
    auto owner = IColumn::mutate(std::move(column));
    auto* nullable = owner->is_nullable() ? &assert_cast<ColumnNullable&>(*owner) : nullptr;
    auto& src = assert_cast<ColumnString&>(nullable ? nullable->get_nested_column() : *owner);
    const auto& offsets = src.get_offsets();
    auto wide = ColumnString64::create();
    auto& ends = wide->get_offsets();
    ends.resize(offsets.size());
    // Individual input strings fit in UInt32. Unsigned deltas recover each length
    // even when the cumulative offset has wrapped more than once.
    uint32_t prev = 0;
    uint64_t total = 0;
    for (size_t i = 0; i < offsets.size(); ++i) {
        if (i % CHECK_FRECUENCY == 0) {
            RETURN_IF_CANCELLED(state);
        }
        const uint32_t cur = offsets[i];
        total += static_cast<uint32_t>(cur - prev);
        ends[i] = total;
        prev = cur;
#ifdef BE_TEST
        if (i == 0) {
            TEST_SYNC_POINT("SetBuild::first_offset");
        }
#endif
    }
    if (total != src.get_chars().size()) {
        return Status::InternalError("Invalid Set build string offsets: expected {} bytes, got {}",
                                     src.get_chars().size(), total);
    }
    std::swap(wide->get_chars(), src.get_chars());
    if (nullable) {
        column = ColumnNullable::create(std::move(wide), nullable->get_null_map_column_ptr(false));
    } else {
        column = std::move(wide);
    }
    return Status::OK();
}

template <bool is_intersect>
Status SetSinkOperatorX<is_intersect>::_process_build_block(
        SetSinkLocalState<is_intersect>& local_state, vectorized::Block& block,
        RuntimeState* state) {
    size_t rows = block.rows();
    if (rows == 0) {
        return Status::OK();
    }

    vectorized::materialize_block_inplace(block);
    if (local_state._wide_allowed) {
        int64_t converted = 0;
        for (auto& slot : block) {
            if (needs_wide_offsets(*slot.column)) {
                RETURN_IF_ERROR(_restore_string(slot.column, state));
                ++converted;
            }
        }
        COUNTER_SET(local_state._wide_string_converted_cols, converted);
    }
    vectorized::ColumnRawPtrs raw_ptrs(_child_exprs.size());
    RETURN_IF_ERROR(_extract_build_column(local_state, block, raw_ptrs, rows));

    return std::visit(
            [&](auto&& arg) -> Status {
                using HashTableCtxType = std::decay_t<decltype(arg)>;
                if constexpr (!std::is_same_v<HashTableCtxType, std::monostate>) {
                    vectorized::HashTableBuild<HashTableCtxType, is_intersect>
                            hash_table_build_process(&local_state, rows, raw_ptrs, state);
                    return hash_table_build_process(arg, local_state._arena,
                                                    local_state._wide_serialized_key_rows);
                } else {
                    LOG(FATAL) << "FATAL: uninited hash table";
                    __builtin_unreachable();
                }
            },
            *local_state._shared_state->hash_table_variants);
}

template <bool is_intersect>
Status SetSinkOperatorX<is_intersect>::_extract_build_column(
        SetSinkLocalState<is_intersect>& local_state, vectorized::Block& block,
        vectorized::ColumnRawPtrs& raw_ptrs, size_t& rows) {
    std::vector<int> result_locs(_child_exprs.size(), -1);
    bool is_all_const = true;

    for (size_t i = 0; i < _child_exprs.size(); ++i) {
        RETURN_IF_ERROR(_child_exprs[i]->execute(&block, &result_locs[i]));
        is_all_const &= is_column_const(*block.get_by_position(result_locs[i]).column);
    }
    rows = is_all_const ? 1 : rows;

    for (size_t i = 0; i < _child_exprs.size(); ++i) {
        int result_col_id = result_locs[i];

        if (is_all_const) {
            block.get_by_position(result_col_id).column =
                    assert_cast<const vectorized::ColumnConst&>(
                            *block.get_by_position(result_col_id).column)
                            .get_data_column_ptr();
        } else {
            block.get_by_position(result_col_id).column =
                    block.get_by_position(result_col_id).column->convert_to_full_column_if_const();
        }
        // Do make nullable should not change the origin column and type in origin block
        // which may cause coredump problem
        if (local_state._shared_state->build_not_ignore_null[i]) {
            auto column_ptr = make_nullable(block.get_by_position(result_col_id).column, false);
            block.insert(
                    {column_ptr, make_nullable(block.get_by_position(result_col_id).type), ""});
            result_col_id = block.columns() - 1;
        }

        raw_ptrs[i] = block.get_by_position(result_col_id).column.get();
        DCHECK_GE(result_col_id, 0);
        local_state._shared_state->build_col_idx.insert({i, result_col_id});
    }
    return Status::OK();
}

template <bool is_intersect>
Status SetSinkLocalState<is_intersect>::init(RuntimeState* state, LocalSinkStateInfo& info) {
    RETURN_IF_ERROR(PipelineXSinkLocalState<SetSharedState>::init(state, info));
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_init_timer);
    _merge_block_timer = ADD_TIMER(_profile, "MergeBlocksTime");
    _build_timer = ADD_TIMER(_profile, "BuildTime");
    auto& parent = _parent->cast<Parent>();
    _shared_state->probe_finished_children_dependency[parent._cur_child_id] = _dependency;
    DCHECK(parent._cur_child_id == 0);
    auto& child_exprs_lists = _shared_state->child_exprs_lists;
    DCHECK(child_exprs_lists.empty() || child_exprs_lists.size() == parent._child_quantity);
    if (child_exprs_lists.empty()) {
        child_exprs_lists.resize(parent._child_quantity);
    }
    _child_exprs.resize(parent._child_exprs.size());
    for (size_t i = 0; i < _child_exprs.size(); i++) {
        RETURN_IF_ERROR(parent._child_exprs[i]->clone(state, _child_exprs[i]));
    }
    // Only an explicit false opts into wide builds. Older FEs omit this field.
    const auto guard = state->set_operation_build_guard();
    if (!guard.has_value()) {
        _build_mode = SetBuildMode::GUARD_MISSING;
    } else if (*guard) {
        _build_mode = SetBuildMode::GUARD_SESSION;
    } else {
        // Arbitrary expressions may assume ColumnString even after materialization.
        const bool slots =
                std::all_of(_child_exprs.begin(), _child_exprs.end(),
                            [](const auto& expr) { return expr->root()->is_slot_ref(); });
        _build_mode = slots ? SetBuildMode::NORMAL : SetBuildMode::COMPAT_EXPR;
    }
    _profile->add_info_string("SetBuildMode", _build_mode_name());
    _wide_string_converted_cols = ADD_COUNTER(_profile, "WideStringConvertedCols", TUnit::UNIT);
    _wide_serialized_key_rows = ADD_COUNTER(_profile, "WideSerializedKeyRows", TUnit::UNIT);
    child_exprs_lists[parent._cur_child_id] = _child_exprs;
    _shared_state->child_quantity = parent._child_quantity;
    return Status::OK();
}

template <bool is_intersect>
Status SetSinkLocalState<is_intersect>::open(RuntimeState* state) {
    SCOPED_TIMER(exec_time_counter());
    SCOPED_TIMER(_open_timer);
    RETURN_IF_ERROR(PipelineXSinkLocalState<SetSharedState>::open(state));

    auto& parent = _parent->cast<Parent>();
    DCHECK(parent._cur_child_id == 0);
    auto& child_exprs_lists = _shared_state->child_exprs_lists;
    _shared_state->build_not_ignore_null.resize(child_exprs_lists[parent._cur_child_id].size());
    _shared_state->hash_table_variants = std::make_unique<SetHashTableVariants>();

    for (const auto& ctl : child_exprs_lists) {
        for (int i = 0; i < ctl.size(); ++i) {
            _shared_state->build_not_ignore_null[i] =
                    _shared_state->build_not_ignore_null[i] || ctl[i]->root()->is_nullable();
        }
    }
    _shared_state->hash_table_init();
    return Status::OK();
}

template <bool is_intersect>
Status SetSinkOperatorX<is_intersect>::init(const TPlanNode& tnode, RuntimeState* state) {
    Base::_name = "SET_SINK_OPERATOR";
    const std::vector<std::vector<TExpr>>* result_texpr_lists;

    // Create result_expr_ctx_lists_ from thrift exprs.
    if (tnode.node_type == TPlanNodeType::type::INTERSECT_NODE) {
        result_texpr_lists = &(tnode.intersect_node.result_expr_lists);
    } else if (tnode.node_type == TPlanNodeType::type::EXCEPT_NODE) {
        result_texpr_lists = &(tnode.except_node.result_expr_lists);
    } else {
        return Status::NotSupported("Not Implemented, Check The Operation Node.");
    }

    const auto& texpr = (*result_texpr_lists)[_cur_child_id];
    RETURN_IF_ERROR(vectorized::VExpr::create_expr_trees(texpr, _child_exprs));

    return Status::OK();
}

template <bool is_intersect>
Status SetSinkOperatorX<is_intersect>::open(RuntimeState* state) {
    RETURN_IF_ERROR(Base::open(state));
    RETURN_IF_ERROR(vectorized::VExpr::prepare(_child_exprs, state, _child->row_desc()));
    return vectorized::VExpr::open(_child_exprs, state);
}

template class SetSinkLocalState<true>;
template class SetSinkLocalState<false>;
template class SetSinkOperatorX<true>;
template class SetSinkOperatorX<false>;

} // namespace doris::pipeline
