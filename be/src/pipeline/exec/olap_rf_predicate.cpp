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

#include "pipeline/exec/olap_rf_predicate.h"

#include "gen_cpp/PlanNodes_types.h"
#include "runtime/descriptors.h"
#include "vec/exprs/vcast_expr.h"
#include "vec/exprs/vdirect_in_predicate.h"
#include "vec/exprs/vectorized_fn_call.h"
#include "vec/exprs/vliteral.h"
#include "vec/exprs/vslot_ref.h"

namespace doris::pipeline::olap_rf {

bool matches(const TTypeDesc& type, PrimitiveType expected, int scale) {
    if (type.types.size() != 1) {
        return false;
    }
    const auto& node = type.types.front();
    return node.type == TTypeNodeType::SCALAR && node.__isset.scalar_type &&
           node.scalar_type.type == to_thrift(expected) &&
           (expected != TYPE_DATETIMEV2 ||
            (node.scalar_type.__isset.scale && node.scalar_type.scale == scale));
}

const TExprNode* probe_slot_node(const TRuntimeFilterDesc& desc, int node_id, bool& widening) {
    auto it = desc.planId_to_target_expr.find(node_id);
    if (it == desc.planId_to_target_expr.end()) {
        return nullptr;
    }
    const auto& nodes = it->second.nodes;
    if (nodes.size() != 1 && nodes.size() != 2) {
        return nullptr;
    }
    const auto& slot = nodes.back();
    if (slot.node_type != TExprNodeType::SLOT_REF || slot.num_children != 0 ||
        !slot.__isset.slot_ref) {
        return nullptr;
    }
    widening = nodes.size() == 2;
    if (widening) {
        const auto& cast = nodes.front();
        if (cast.node_type != TExprNodeType::CAST_EXPR || cast.num_children != 1 ||
            !matches(cast.type, TYPE_DATETIMEV2, 6) || !matches(slot.type, TYPE_DATETIMEV2, 0)) {
            return nullptr;
        }
    }
    return &slot;
}

using Op = TExprOpcode;

bool valid_predicate(const vectorized::VRuntimeFilterPtr& root, const SlotDescriptor& slot,
                     Op::type op, bool widening) {
    const auto impl = root->get_impl();
    if (impl->op() != op || impl->node_type() != root->node_type() ||
        impl->children().size() != (op == Op::FILTER_IN ? 1 : 2)) {
        return false;
    }
    const auto& type = slot.type();
    auto same_type = [&](const TypeDescriptor& actual, int scale) {
        return actual.type == type.type && (type.type != TYPE_DATETIMEV2 || actual.scale == scale);
    };
    const auto& probe = impl->children().front();
    if (widening && (!dynamic_cast<vectorized::VCastExpr*>(probe.get()) ||
                     !same_type(probe->type(), 6) || probe->children().size() != 1)) {
        return false;
    }
    auto* ref = dynamic_cast<vectorized::VSlotRef*>(widening ? probe->children().front().get()
                                                             : probe.get());
    if (!ref || ref->slot_id() != slot.id() || !same_type(ref->type(), type.scale)) {
        return false;
    }
    const auto node = impl->node_type();
    if (op == Op::FILTER_IN) {
        return (node == TExprNodeType::IN_PRED || node == TExprNodeType::NULL_AWARE_IN_PRED) &&
               dynamic_cast<vectorized::VDirectInPredicate*>(impl.get());
    }
    const auto& literal = impl->children()[1];
    return (node == TExprNodeType::BINARY_PRED || node == TExprNodeType::NULL_AWARE_BINARY_PRED) &&
           dynamic_cast<vectorized::VectorizedFnCall*>(impl.get()) &&
           impl->fn().name.function_name == (op == Op::GE ? "ge" : "le") &&
           dynamic_cast<vectorized::VLiteral*>(literal.get()) &&
           same_type(literal->type(), widening ? 6 : type.scale);
}

std::string_view validate_group(const TRuntimeFilterDesc& desc, const SlotDescriptor& slot,
                                std::span<const vectorized::VRuntimeFilterPtr> roots,
                                bool widening) {
    const auto& type = slot.type();
    if ((widening && (type.type != TYPE_DATETIMEV2 || type.scale != 0)) ||
        desc.src_expr.nodes.empty() ||
        !matches(desc.src_expr.nodes.front().type, type.type, widening ? 6 : type.scale)) {
        return "UnsupportedType";
    }
    int lower = 0;
    int upper = 0;
    int in = 0;
    for (const auto& root : roots) {
        const auto node = root->get_impl()->node_type();
        if (node == TExprNodeType::BLOOM_PRED) {
            return "Bloom";
        }
        const auto op = root->op();
        if ((op != Op::GE && op != Op::LE && op != Op::FILTER_IN) ||
            !valid_predicate(root, slot, op, widening)) {
            return "InvalidStructure";
        }
        lower += op == Op::GE;
        upper += op == Op::LE;
        in += op == Op::FILTER_IN;
    }
    if (desc.type == TRuntimeFilterType::IN || desc.type == TRuntimeFilterType::IN_OR_BLOOM) {
        if (roots.size() != 1 || in != 1) {
            return "InvalidStructure";
        }
    } else if (desc.type == TRuntimeFilterType::MIN_MAX) {
        const auto kind =
                desc.__isset.min_max_type ? desc.min_max_type : TMinMaxRuntimeFilterType::MIN_MAX;
        if (in != 0 || !((kind == TMinMaxRuntimeFilterType::MIN && lower == 1 && upper == 0) ||
                         (kind == TMinMaxRuntimeFilterType::MAX && lower == 0 && upper == 1) ||
                         (kind == TMinMaxRuntimeFilterType::MIN_MAX && lower == 1 && upper == 1))) {
            return "InvalidStructure";
        }
    } else {
        return "UnsupportedType";
    }
    return {};
}

} // namespace doris::pipeline::olap_rf
