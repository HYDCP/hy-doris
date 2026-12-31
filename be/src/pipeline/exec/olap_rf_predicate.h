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

#include <span>
#include <string_view>

#include "runtime/primitive_type.h"
#include "vec/exprs/vruntimefilter_wrapper.h"

namespace doris {
class SlotDescriptor;
class TExprNode;
class TRuntimeFilterDesc;
class TTypeDesc;
} // namespace doris

namespace doris::pipeline::olap_rf {

// Match scalar type and scale, independently of the outer Nullable wrapper.
bool matches(const TTypeDesc& type, PrimitiveType expected, int scale);
// Borrow the validated SLOT_REF node (including its type) from the consumer descriptor.
const TExprNode* probe_slot_node(const TRuntimeFilterDesc& desc, int node_id, bool& widening);
bool valid_predicate(const vectorized::VRuntimeFilterPtr& root, const SlotDescriptor& slot,
                     TExprOpcode::type op, bool widening);

// One borrowed view per verified nonempty slice. This does not own the roots or their values.
struct PredicateView {
    const TExprNode* slot_node = nullptr;
    const SlotDescriptor* slot = nullptr;
    bool widening = false;
    std::string_view error;
};

// Validate all roots of a single, already bound descriptor before consuming any values.
std::string_view validate_group(const TRuntimeFilterDesc& desc, const SlotDescriptor& slot,
                                std::span<const vectorized::VRuntimeFilterPtr> roots,
                                bool widening);

} // namespace doris::pipeline::olap_rf
