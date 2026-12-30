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

#include <map>
#include <optional>
#include <set>
#include <span>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/status.h"
#include "runtime/primitive_type.h"

namespace doris {
class RuntimeState;
class SlotDescriptor;
class TOlapScanNode;
class TRuntimeFilterDesc;
class TupleDescriptor;
struct TabletWithVersion;
} // namespace doris

namespace doris::pipeline {
namespace olap_rf {
struct PredicateView;
}
struct InitialRfBatch;

// The parent operator owns this immutable index. Never share decisions between instances.
class OlapRangePartitionPruner {
public:
    using Partitions = std::unordered_set<int64_t>;
    using Reasons = std::map<std::string_view, size_t>;
    struct Decision {
        Partitions excluded;
        size_t applied = 0;
        Reasons skipped;
    };

    OlapRangePartitionPruner(const TOlapScanNode& plan, const TupleDescriptor& tuple);
    bool usable() const { return _slot && !_ranges.empty(); }
    const Reasons& boundary_errors() const { return _errors; }

    Status evaluate(RuntimeState* state, int node_id, const std::set<int32_t>& allowed,
                    std::span<const TRuntimeFilterDesc> descriptors, const InitialRfBatch& batch,
                    std::span<const olap_rf::PredicateView> views,
                    std::span<const TabletWithVersion> tablets, Decision& result) const;

private:
    // All supported integer and packed DateV2 types embed losslessly in signed 128 bits.
    struct Range {
        std::optional<__int128> lower;
        std::optional<__int128> upper;
        bool may_contain_null = false;
        bool whole_seconds = true;
    };
    const SlotDescriptor* _slot = nullptr;
    std::unordered_map<int64_t, Range> _ranges;
    Reasons _errors;
};
} // namespace doris::pipeline
