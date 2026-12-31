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

#include <algorithm>
#include <cstring>
#include <limits>
#include <type_traits>

#include "exprs/hybrid_set.h"
#include "olap/base_tablet.h"
#include "pipeline/common/runtime_filter_consumer.h"
#include "pipeline/exec/olap_rf_predicate.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "util/string_parser.hpp"
#include "vec/exprs/vliteral.h"
#include "vec/runtime/vdatetime_value.h"

namespace doris::pipeline {
namespace {
using Key = __int128;
using Root = vectorized::VRuntimeFilterPtr;
using Roots = std::span<const Root>;

template <typename F>
auto dispatch(PrimitiveType type, F&& fn) {
    switch (type) {
    case TYPE_TINYINT:
        return fn.template operator()<TYPE_TINYINT>();
    case TYPE_SMALLINT:
        return fn.template operator()<TYPE_SMALLINT>();
    case TYPE_INT:
        return fn.template operator()<TYPE_INT>();
    case TYPE_BIGINT:
        return fn.template operator()<TYPE_BIGINT>();
    case TYPE_LARGEINT:
        return fn.template operator()<TYPE_LARGEINT>();
    case TYPE_DATEV2:
        return fn.template operator()<TYPE_DATEV2>();
    case TYPE_DATETIMEV2:
        return fn.template operator()<TYPE_DATETIMEV2>();
    default:
        __builtin_unreachable(); // restricted by the index constructor
    }
}

bool digit(char c) {
    return c >= '0' && c <= '9';
}

// A permissive date parser can, for instance, expand a two-digit year or round a
// fraction into the following day. Reject noncanonical input before using its value.
template <PrimitiveType type>
bool decode_date(std::string_view s, int scale, Key& key) {
    constexpr bool datetime = type == TYPE_DATETIMEV2;
    constexpr std::string_view layout = datetime ? "0000-00-00 00:00:00" : "0000-00-00";
    if (s.size() != layout.size() &&
        !(datetime && s.size() >= 21 && s.size() <= 26 && s[19] == '.')) {
        return false;
    }
    for (size_t i = 0; i < layout.size(); ++i) {
        if (layout[i] == '0' ? !digit(s[i]) : s[i] != layout[i]) {
            return false;
        }
    }
    auto number = [&](size_t start, size_t length) {
        uint32_t n = 0;
        for (auto c : s.substr(start, length)) {
            n = n * 10 + c - '0';
        }
        return n;
    };
    uint32_t micros = 0;
    if constexpr (datetime) {
        for (size_t i = 20; i < 26; ++i) {
            char c = i < s.size() ? s[i] : '0';
            if (!digit(c) || (i - 20 >= scale && c != '0')) {
                return false;
            }
            micros = micros * 10 + c - '0';
        }
    }
    typename PrimitiveTypeTraits<type>::CppType value;
    if (!value.from_date_str(s.data(), s.size(), scale) || !value.is_valid_date() ||
        value.year() != number(0, 4) || value.month() != number(5, 2) ||
        value.day() != number(8, 2)) {
        return false;
    }
    if constexpr (datetime) {
        if (value.hour() != number(11, 2) || value.minute() != number(14, 2) ||
            value.second() != number(17, 2) || value.microsecond() != micros) {
            return false;
        }
    }
    key = value.to_date_int_val();
    return true;
}

template <PrimitiveType type>
std::string_view decode(const TExprNode& node, std::optional<Key>& out) {
    using T = typename PrimitiveTypeTraits<type>::CppType;
    int scale = 0;
    if constexpr (type == TYPE_DATETIMEV2) {
        if (node.type.types.size() != 1 || !node.type.types.front().__isset.scalar_type ||
            !node.type.types.front().scalar_type.__isset.scale) {
            return "BoundaryType";
        }
        scale = node.type.types.front().scalar_type.scale;
        if (scale < 0 || scale > 6) {
            return "BoundaryScale";
        }
    }
    if (node.num_children != 0 || !olap_rf::matches(node.type, type, scale)) {
        return "BoundaryType";
    }
    if constexpr (type == TYPE_DATEV2 || type == TYPE_DATETIMEV2) {
        if (node.node_type != TExprNodeType::DATE_LITERAL || !node.__isset.date_literal) {
            return "BoundaryLiteral";
        }
        Key key;
        if (!decode_date<type>(node.date_literal.value, scale, key)) {
            return "BoundaryDate";
        }
        out = key;
    } else if constexpr (type == TYPE_LARGEINT) {
        if (node.node_type != TExprNodeType::LARGE_INT_LITERAL || !node.__isset.large_int_literal) {
            return "BoundaryLiteral";
        }
        const auto& text = node.large_int_literal.value;
        const size_t sign = !text.empty() && text[0] == '-';
        if (text.size() == sign || !std::all_of(text.begin() + sign, text.end(), digit)) {
            return "BoundaryInteger";
        }
        StringParser::ParseResult status;
        Key key = StringParser::string_to_int<Key>(text.data(), text.size(), &status);
        if (status != StringParser::PARSE_SUCCESS) {
            return "BoundaryOverflow";
        }
        out = key;
    } else {
        if (node.node_type != TExprNodeType::INT_LITERAL || !node.__isset.int_literal) {
            return "BoundaryLiteral";
        }
        const auto key = node.int_literal.value;
        if (key < std::numeric_limits<T>::lowest() || key > std::numeric_limits<T>::max()) {
            return "BoundaryOverflow";
        }
        out = key;
    }
    return {};
}

template <PrimitiveType type>
Key minimum() {
    if constexpr (type == TYPE_DATEV2) {
        return MIN_DATE_V2;
    } else if constexpr (type == TYPE_DATETIMEV2) {
        return MIN_DATETIME_V2;
    } else {
        return std::numeric_limits<typename PrimitiveTypeTraits<type>::CppType>::lowest();
    }
}

struct Filter {
    std::optional<Key> lower;
    std::optional<Key> upper;
    std::vector<Key> keys;
    bool in = false;
    bool accepts_null = false;
    std::string_view error;

    bool intersects(const std::optional<Key>& start, const std::optional<Key>& end,
                    bool nullable) const {
        if (nullable && accepts_null) {
            return true;
        }
        if (in) {
            auto it = start ? std::lower_bound(keys.begin(), keys.end(), *start) : keys.begin();
            return it != keys.end() && (!end || *it < *end);
        }
        // MIN/MAX are inclusive. Partition end is always exclusive.
        return !(end && lower && *end <= *lower) && !(start && upper && *start > *upper);
    }
};

template <PrimitiveType type>
std::optional<Key> key_of(const typename PrimitiveTypeTraits<type>::CppType& value) {
    if constexpr (type == TYPE_DATEV2 || type == TYPE_DATETIMEV2) {
        if (!value.is_valid_date()) {
            return std::nullopt;
        }
        return value.to_date_int_val();
    } else {
        return value;
    }
}

template <PrimitiveType type>
std::optional<Key> read_literal(const Root& root) {
    const auto& literal =
            static_cast<const vectorized::VLiteral&>(*root->get_impl()->children()[1]);
    const auto& col = literal.get_column_ptr();
    if (!col || col->size() != 1 || col->is_null_at(0)) {
        return std::nullopt;
    }
    auto data = col->get_data_at(0);
    using T = typename PrimitiveTypeTraits<type>::CppType;
    using Raw = typename PrimitiveTypeTraits<type>::StorageFieldType;
    Raw raw;
    if (data.size != sizeof(raw)) {
        return std::nullopt;
    }
    std::memcpy(&raw, data.data, sizeof(raw));
    return key_of<type>(T(raw));
}

template <PrimitiveType type>
Status read_filter(RuntimeState* state, const TRuntimeFilterDesc& desc, Roots roots,
                   Filter& filter) {
    const auto& root = roots.front();
    auto skip = [&](std::string_view reason) {
        filter.error = reason;
        return Status::OK();
    };
    bool null_node = root->node_type() == TExprNodeType::NULL_AWARE_IN_PRED ||
                     root->node_type() == TExprNodeType::NULL_AWARE_BINARY_PRED;
    if (null_node && desc.__isset.null_aware && !desc.null_aware) {
        return skip("NullMismatch");
    }
    filter.accepts_null = null_node;
    if (root->op() == TExprOpcode::FILTER_IN) {
        auto set = std::dynamic_pointer_cast<HybridSet<type>>(root->get_impl()->get_set_func());
        if (!set) {
            return skip("UnsupportedSet");
        }
        const int limit = state->runtime_filter_max_in_num();
        if (limit <= 0 || set->size() > limit) {
            return skip(limit <= 0 ? "DisabledInLimit" : "Oversize");
        }
        if (set->contain_null() != null_node) {
            return skip("NullMismatch");
        }
        if (set->size() == 0 && !null_node) {
            return skip("EmptySet");
        }
        filter.in = true;
        // Do not call HybridSet::begin(): it allocates in a shared ObjectPool.
        filter.keys.reserve(set->size());
        for (const auto& value : *set->get_inner_set()) {
            if ((filter.keys.size() & 1023) == 0) {
                RETURN_IF_CANCELLED(state);
            }
            auto key = key_of<type>(value);
            if (!key) {
                return skip("InvalidValue");
            }
            filter.keys.push_back(*key);
        }
        std::sort(filter.keys.begin(), filter.keys.end());
    } else {
        for (const auto& bound : roots) {
            if (bound->node_type() != root->node_type()) {
                return skip("NullMismatch");
            }
            auto key = read_literal<type>(bound);
            if (!key) {
                return skip("InvalidValue");
            }
            (bound->op() == TExprOpcode::GE ? filter.lower : filter.upper) = *key;
        }
        if (filter.lower && filter.upper && *filter.lower > *filter.upper) {
            return skip("InvalidStructure");
        }
    }
    // Single-sided predicates from NLJ are ordinary comparisons. For equality
    // keep the possible NULL partition when a legacy descriptor lacks the flag.
    if (!desc.__isset.null_aware && (filter.in || roots.size() == 2)) {
        filter.accepts_null = true;
    }
    return Status::OK();
}
} // namespace

OlapRangePartitionPruner::OlapRangePartitionPruner(const TOlapScanNode& plan,
                                                   const TupleDescriptor& tuple) {
    // Validate the single-slot invariant before trusting any entry, including
    // duplicate boundaries. A conflicting slot invalidates the entire mapping.
    std::optional<int> slot_id;
    for (const auto& b : plan.partition_boundaries) {
        if (b.__isset.slot_id) {
            if (slot_id && *slot_id != b.slot_id) {
                ++_errors["SlotConflict"];
                return;
            }
            slot_id = b.slot_id;
        }
    }
    for (const auto* slot : tuple.slots()) {
        if (slot_id && slot->id() == *slot_id) {
            if (_slot || slot->parent() != plan.tuple_id || !slot->is_materialized() ||
                !slot->need_materialize()) {
                _slot = nullptr;
                break;
            }
            _slot = slot;
        }
    }
    if (!_slot) {
        ++_errors["InvalidSlot"];
        return;
    }
    const auto& type = _slot->type();
    if (!((is_int_or_bool(type.type) && type.type != TYPE_BOOLEAN) || type.type == TYPE_DATEV2 ||
          (type.type == TYPE_DATETIMEV2 && type.scale >= 0 && type.scale <= 6))) {
        ++_errors["UnsupportedType"];
        return;
    }
    std::unordered_set<int64_t> rejected;
    for (const auto& b : plan.partition_boundaries) {
        if (!b.__isset.partition_id || b.partition_id <= 0) {
            // Without an ID we cannot deduplicate by partition. Report once per scan node.
            _errors["MissingPartition"] = 1;
            continue;
        }
        if (rejected.contains(b.partition_id)) {
            continue;
        }
        Range range;
        auto parse = [&]() -> std::string_view {
            if (!b.__isset.slot_id || b.__isset.list_values || b.range_end_inclusive ||
                (!b.__isset.range_start && !b.__isset.range_end)) {
                return "InvalidBoundary";
            }
            return dispatch(type.type, [&]<PrimitiveType T>() -> std::string_view {
                if (b.__isset.range_start) {
                    if (auto error = decode<T>(b.range_start, range.lower); !error.empty()) {
                        return error;
                    }
                }
                if (b.__isset.range_end) {
                    if (auto error = decode<T>(b.range_end, range.upper); !error.empty()) {
                        return error;
                    }
                }
                if (range.lower && range.upper && *range.lower >= *range.upper) {
                    return "UnorderedBoundary";
                }
                range.may_contain_null =
                        _slot->is_nullable() && (!range.lower || *range.lower == minimum<T>());
                if constexpr (T == TYPE_DATETIMEV2) {
                    auto whole = [](const std::optional<Key>& endpoint) {
                        return !endpoint ||
                               DateV2Value<DateTimeV2ValueType>(static_cast<uint64_t>(*endpoint))
                                               .microsecond() == 0;
                    };
                    range.whole_seconds = whole(range.lower) && whole(range.upper);
                }
                return {};
            });
        };
        auto error = parse();
        if (error.empty()) {
            auto [it, inserted] = _ranges.emplace(b.partition_id, range);
            if (inserted || (it->second.lower == range.lower && it->second.upper == range.upper)) {
                continue;
            }
            error = "ConflictingBoundary";
        }
        _ranges.erase(b.partition_id);
        rejected.insert(b.partition_id);
        ++_errors[error];
    }
}

Status OlapRangePartitionPruner::evaluate(RuntimeState* state, const std::set<int32_t>& allowed,
                                          std::span<const TRuntimeFilterDesc> descriptors,
                                          const InitialRfBatch& batch,
                                          std::span<const olap_rf::PredicateView> views,
                                          std::span<const TabletWithVersion> tablets,
                                          Decision& result) const {
    DCHECK(usable());
    // Include zero-append and failed bindings when checking for ambiguous IDs.
    std::unordered_map<int, size_t> unique;
    for (size_t i = 0; i < descriptors.size(); ++i) {
        int id = descriptors[i].filter_id;
        if (allowed.contains(id)) {
            auto [it, inserted] = unique.emplace(id, i);
            if (!inserted) {
                it->second = descriptors.size();
            }
        }
    }
    for (auto id : allowed) {
        auto it = unique.find(id);
        if (it == unique.end()) {
            ++result.skipped["MissingDescriptor"];
        } else if (it->second == descriptors.size()) {
            ++result.skipped["AmbiguousId"];
        }
    }
    for (const auto& outcome : batch.outcomes) {
        if (outcome.desc_idx >= descriptors.size()) {
            continue;
        }
        int id = descriptors[outcome.desc_idx].filter_id;
        auto it = unique.find(id);
        if (it != unique.end() && it->second == outcome.desc_idx) {
            ++result.skipped[id == outcome.filter_id ? outcome.reason : "BindingMismatch"];
        }
    }
    Partitions candidates;
    for (const auto& task : tablets) {
        RETURN_IF_CANCELLED(state);
        if (!task.tablet) {
            return Status::InternalError("Missing prepared OLAP tablet");
        }
        auto id = task.tablet->partition_id();
        if (_ranges.contains(id)) {
            candidates.insert(id);
        }
    }

    Roots roots = batch.roots;
    DCHECK_EQ(views.size(), batch.entries.size());
    for (size_t i = 0; i < batch.entries.size() && result.excluded.size() < candidates.size();
         ++i) {
        const auto& entry = batch.entries[i];
        auto it = unique.find(entry.filter_id);
        if (it == unique.end() || it->second != entry.desc_idx) {
            continue;
        }
        const auto& desc = descriptors[entry.desc_idx];
        const auto& type = _slot->type();
        const auto& view = views[i];
        const auto* node = view.slot_node;
        if (!node || view.slot != _slot || node->slot_ref.tuple_id != _slot->parent() ||
            (node->slot_ref.__isset.col_unique_id &&
             node->slot_ref.col_unique_id != _slot->col_unique_id()) ||
            !olap_rf::matches(node->type, type.type, type.scale)) {
            ++result.skipped["TargetMismatch"];
            continue;
        }
        if (!view.error.empty()) {
            ++result.skipped[view.error];
            continue;
        }
        auto group = roots.subspan(entry.begin, entry.end - entry.begin);
        Filter filter;
        RETURN_IF_CANCELLED(state);
        RETURN_IF_ERROR(dispatch(type.type, [&]<PrimitiveType T>() {
            return read_filter<T>(state, desc, group, filter);
        }));
        if (!filter.error.empty()) {
            ++result.skipped[filter.error];
            continue;
        }
        bool applied = false;
        size_t visited = 0;
        for (auto id : candidates) {
            if ((visited++ & 1023) == 0) {
                RETURN_IF_CANCELLED(state);
            }
            const auto& range = _ranges.at(id);
            if (result.excluded.contains(id) || (view.widening && !range.whole_seconds)) {
                continue;
            }
            applied = true;
            if (!filter.intersects(range.lower, range.upper, range.may_contain_null)) {
                result.excluded.insert(id);
            }
        }
        if (applied) {
            ++result.applied;
        } else {
            ++result.skipped["BoundaryScale"];
        }
    }
    return Status::OK();
}

} // namespace doris::pipeline
