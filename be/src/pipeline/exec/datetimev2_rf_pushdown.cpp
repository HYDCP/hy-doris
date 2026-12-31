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

#include <algorithm>
#include <cstring>
#include <unordered_map>

#include "exprs/hybrid_set.h"
#include "pipeline/exec/olap_rf_predicate.h"
#include "runtime/descriptors.h"
#include "vec/exprs/vexpr_context.h"
#include "vec/exprs/vliteral.h"

namespace doris::pipeline {
namespace {

using DateTime = DateV2Value<DateTimeV2ValueType>;
using Root = DateTimeV2RfPushdown::Root;
using Op = TExprOpcode;

bool read_bound(const Root& root, DateTime& value) {
    const auto& literal =
            static_cast<const vectorized::VLiteral&>(*root->get_impl()->children()[1]);
    const auto& col = literal.get_column_ptr();
    if (col->size() != 1 || col->is_null_at(0)) {
        return false;
    }
    const auto bytes = col->get_data_at(0);
    uint64_t encoded;
    if (bytes.size != sizeof(encoded)) {
        return false;
    }
    std::memcpy(&encoded, bytes.data, sizeof(encoded));
    value = DateTime(encoded);
    return value.is_valid_date();
}

} // namespace

const TSlotRef* DateTimeV2RfPushdown::probe_slot(const TRuntimeFilterDesc& desc, int node_id) {
    bool widening = false;
    const auto* node = olap_rf::probe_slot_node(desc, node_id, widening);
    return node && widening ? &node->slot_ref : nullptr;
}

void DateTimeV2RfPushdown::collect(const TRuntimeFilterDesc& desc, const SlotDescriptor* slot,
                                   std::span<const Root> roots,
                                   std::optional<std::string_view> checked) {
    _candidates += roots.size();
    auto& group = _groups.emplace_back();
    group.slot = slot;
    group.count = roots.size();
    if (!slot) {
        group.skip_reason = "UnsafeColumn";
        return;
    }
    group.skip_reason = checked ? *checked : olap_rf::validate_group(desc, *slot, roots, true);
    // Null-safe equality is eligible for range pruning, but never for storage derivation.
    // For malformed groups, keep UnsupportedType first. Otherwise any null-aware root
    // takes precedence over Bloom or a structural error, independent of root order.
    if (group.skip_reason != "UnsupportedType" &&
        ((desc.__isset.null_aware && desc.null_aware) ||
         std::any_of(roots.begin(), roots.end(), [](const auto& root) {
             auto node = root->get_impl()->node_type();
             return node == TExprNodeType::NULL_AWARE_IN_PRED ||
                    node == TExprNodeType::NULL_AWARE_BINARY_PRED;
         }))) {
        group.skip_reason = "NullAware";
    }
    if (group.skip_reason.empty()) {
        for (size_t i = 0; i < roots.size(); ++i) {
            group.roots[i] = roots[i];
            group.ops[i] = roots[i]->op();
        }
    }
}

Status DateTimeV2RfPushdown::_apply_in(const Group& group, Range& target, int max_conditions) {
    auto set = std::dynamic_pointer_cast<HybridSet<TYPE_DATETIMEV2>>(
            group.roots[0]->get_impl()->get_set_func());
    if (!set) {
        ++_skipped["UnsupportedType"];
    } else if (set->contain_null()) {
        ++_skipped["NullAware"];
    } else if (set->size() == 0) {
        ++_skipped["EmptySet"];
    } else if (set->size() > max_conditions) {
        ++_skipped["Oversize"];
    } else {
        auto values = Range::create_empty_column_value_range(
                target.column_name(), target.is_nullable_col(), target.precision(), target.scale());
        // HybridSet::begin() allocates in the shared pool. Read the immutable inner set directly.
        auto* inner = set->get_inner_set();
        for (const auto& value : *inner) {
            if (!value.is_valid_date()) {
                ++_skipped["InvalidStructure"];
                return Status::OK();
            }
            if (value.microsecond() != 0) {
                ++_skipped["Fractional"];
                return Status::OK();
            }
            RETURN_IF_ERROR(values.add_fixed_value(value));
        }
        // Only publish a complete set. A partial IN would discard matching rows.
        const bool rf_only = target.get_marked_by_runtime_filter() || target.is_whole_value_range();
        target.intersection(values);
        target.mark_runtime_filter_predicate(rf_only);
        ++_applied;
    }
    return Status::OK();
}

Status DateTimeV2RfPushdown::_apply_bounds(const Group& group, Range& target) {
    std::array<DateTime, 2> bounds;
    for (size_t i = 0; i < group.count; ++i) {
        if (!read_bound(group.roots[i], bounds[i])) {
            _skipped["InvalidStructure"] += group.count;
            return Status::OK();
        }
    }
    // The producer may emit LE before GE. Validate the pair at scale 6 before using either side.
    if (group.count == 2) {
        const size_t lower = group.ops[0] == Op::GE ? 0 : 1;
        if (bounds[lower] > bounds[1 - lower]) {
            _skipped["InvertedBounds"] += 2;
            return Status::OK();
        }
    }
    for (size_t i = 0; i < group.count; ++i) {
        if (target.is_empty_value_range()) {
            ++_skipped["EarlyEos"];
        } else if (bounds[i].microsecond() != 0) {
            ++_skipped["Fractional"];
        } else {
            const bool rf_only =
                    target.get_marked_by_runtime_filter() || target.is_whole_value_range();
            const auto op = group.ops[i] == Op::GE ? FILTER_LARGER_OR_EQUAL : FILTER_LESS_OR_EQUAL;
            RETURN_IF_ERROR(target.add_range(op, bounds[i]));
            target.mark_runtime_filter_predicate(rf_only);
            ++_applied;
        }
    }
    return Status::OK();
}

Status DateTimeV2RfPushdown::apply(const vectorized::VExprContextSPtrs& conjuncts,
                                   const vectorized::VExprContextSPtrs& common,
                                   const Lookup& lookup, int max_conditions, bool& eos) {
    // Normalize may move a wrapper to common. A stale or duplicated root cannot be used.
    std::unordered_map<const vectorized::VExpr*, size_t> visible;
    if (!eos) {
        for (const auto& group : _groups) {
            if (group.skip_reason.empty()) {
                for (size_t i = 0; i < group.count; ++i) {
                    visible.emplace(group.roots[i].get(), 0);
                }
            }
        }
        for (const auto* list : {&conjuncts, &common}) {
            for (const auto& ctx : *list) {
                auto it = visible.find(ctx->root().get());
                if (it != visible.end()) {
                    ++it->second;
                }
            }
        }
    }
    for (const auto& group : _groups) {
        // EOS only explains candidates that had not already been rejected during collect().
        if (eos || !group.skip_reason.empty()) {
            _skipped[group.skip_reason.empty() ? "EarlyEos" : group.skip_reason] += group.count;
            continue;
        }
        auto* target = lookup(*group.slot);
        bool matches = target && target->scale() == 0 &&
                       target->precision() == group.slot->type().precision &&
                       target->column_name() == group.slot->col_name() &&
                       target->is_nullable_col() == group.slot->is_nullable();
        for (size_t i = 0; matches && i < group.count; ++i) {
            const auto& root = group.roots[i];
            matches = visible.at(root.get()) == 1 && root->op() == group.ops[i] &&
                      olap_rf::valid_predicate(root, *group.slot, group.ops[i], true);
        }
        if (!matches) {
            _skipped["PostNormalizeMismatch"] += group.count;
            continue;
        }
        if (group.ops[0] == Op::FILTER_IN) {
            RETURN_IF_ERROR(_apply_in(group, *target, max_conditions));
        } else {
            RETURN_IF_ERROR(_apply_bounds(group, *target));
        }
        eos = target->is_empty_value_range();
    }
    return Status::OK();
}

std::string DateTimeV2RfPushdown::skip_reasons() const {
    std::string result;
    for (const auto& [name, count] : _skipped) {
        if (!result.empty()) {
            result += ", ";
        }
        result += fmt::format("{}={}", name, count);
    }
    return result;
}

} // namespace doris::pipeline
