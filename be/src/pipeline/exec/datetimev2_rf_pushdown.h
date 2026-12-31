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

#include <array>
#include <functional>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "exec/olap_common.h"
#include "vec/exprs/vruntimefilter_wrapper.h"

namespace doris {
class SlotDescriptor;
class TRuntimeFilterDesc;
class TSlotRef;
} // namespace doris

namespace doris::pipeline {

// Per-open candidate state. Never rewrites a runtime filter or a shared expression.
class DateTimeV2RfPushdown {
public:
    using Range = ColumnValueRange<TYPE_DATETIMEV2>;
    using Root = vectorized::VRuntimeFilterPtr;
    using Lookup = std::function<Range*(const SlotDescriptor&)>;

    static const TSlotRef* probe_slot(const TRuntimeFilterDesc& desc, int node_id);

    // Called before normalization. A null slot denotes a target unsafe for storage pushdown.
    void collect(const TRuntimeFilterDesc& desc, const SlotDescriptor* slot,
                 std::span<const Root> roots,
                 std::optional<std::string_view> checked = std::nullopt);

    // Only residual predicates that survived normalization may contribute a constraint.
    Status apply(const vectorized::VExprContextSPtrs& conjuncts,
                 const vectorized::VExprContextSPtrs& common, const Lookup& lookup,
                 int max_conditions, bool& eos);

    size_t candidates() const { return _candidates; }
    size_t applied() const { return _applied; }
    std::string skip_reasons() const;

private:
    struct Group {
        const SlotDescriptor* slot;
        size_t count;
        std::string_view skip_reason;
        std::array<Root, 2> roots;
        std::array<TExprOpcode::type, 2> ops;
    };

    Status _apply_in(const Group& group, Range& target, int max_conditions);
    Status _apply_bounds(const Group& group, Range& target);

    std::vector<Group> _groups;
    size_t _candidates = 0;
    size_t _applied = 0;
    std::map<std::string_view, size_t> _skipped;
};

} // namespace doris::pipeline
