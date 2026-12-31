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

package org.apache.doris.planner;

import org.apache.doris.analysis.CastExpr;
import org.apache.doris.analysis.DateLiteral;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.LargeIntLiteral;
import org.apache.doris.analysis.LiteralExpr;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.thrift.TExprNode;
import org.apache.doris.thrift.TExprNodeType;
import org.apache.doris.thrift.TOlapScanNode;
import org.apache.doris.thrift.TPartitionBoundary;
import org.apache.doris.thrift.TRuntimeFilterType;

import com.google.common.collect.BoundType;
import com.google.common.collect.Range;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Capture the exact partition IDs and probe slots while Nereids still holds the table locks. */
final class OlapRangePruningPlanner {
    private OlapRangePruningPlanner() {
    }

    static final class Snapshot {
        private final Map<Integer, String> targets;
        private final List<TPartitionBoundary> boundaries;

        private Snapshot(Map<Integer, String> targets, List<TPartitionBoundary> boundaries) {
            this.targets = targets;
            this.boundaries = Collections.unmodifiableList(boundaries);
        }

        void writeTo(TOlapScanNode node) {
            node.setRangePruningFilterIds(new HashSet<>(targets.keySet()));
            node.setPartitionBoundaries(boundaries);
        }

        String explain() {
            return "RangePruningFilterIds: " + targets + ", boundaries=" + boundaries.size();
        }
    }

    static Snapshot plan(OlapScanNode scan, int maxPartitions) {
        // Bound the work before deduplication or encoding. Never send a truncated snapshot.
        Collection<Long> selected = scan.getSelectedPartitionIds();
        if (maxPartitions <= 0 || selected.isEmpty() || selected.size() > maxPartitions) {
            return null;
        }
        OlapTable table = scan.getOlapTable();
        if (scan.getRuntimeFilters().isEmpty() || table.getType() != TableType.OLAP
                || scan.getSelectedIndexId() != table.getBaseIndexId()) {
            return null;
        }
        PartitionInfo info = table.getPartitionInfo();
        if (info.getType() != PartitionType.RANGE || info.getPartitionColumns().size() != 1
                || info.enableAutomaticPartition()) {
            return null;
        }
        Column column = info.getPartitionColumns().get(0);
        // RangePartitionDesc records ordinary RANGE(k) as an unbound SlotRef(k).
        // Older metadata may omit it. Never infer a range for a transformed key.
        List<Expr> expressions = info.getPartitionExprs();
        if (!expressions.isEmpty()) {
            if (expressions.size() != 1 || !(expressions.get(0) instanceof SlotRef)) {
                return null;
            }
            SlotRef key = (SlotRef) expressions.get(0);
            if (key.getOriginTableName() != null || !column.getName().equalsIgnoreCase(key.getColumnName())) {
                return null;
            }
        }
        Type type = column.getType();
        if (!(type.isIntegerType() || type.isLargeIntType() || type.isDateV2OrDateTimeV2())) {
            return null;
        }
        SlotDescriptor slot = partitionSlot(scan.getTupleDesc(), table, column);
        if (slot == null) {
            return null;
        }
        Map<Integer, String> targets = new TreeMap<>();
        Set<Integer> seen = new HashSet<>();
        for (RuntimeFilter filter : scan.getRuntimeFilters()) {
            int id = filter.getFilterId().asInt();
            if (!seen.add(id)) {
                targets.remove(id);
                continue;
            }
            String kind = targetKind(scan, filter, slot);
            if (kind != null) {
                targets.put(id, kind);
            }
        }
        if (targets.isEmpty()) {
            return null;
        }

        List<TPartitionBoundary> boundaries = new ArrayList<>();
        Map<Long, PartitionItem> formal = info.getIdToItem(false);
        Set<Long> visited = new HashSet<>();
        for (long id : selected) {
            if (!visited.add(id)) {
                continue;
            }
            if (table.isTemporaryPartition(id)) {
                return null;
            }
            PartitionItem item = formal.get(id);
            if (item instanceof RangePartitionItem) {
                TPartitionBoundary boundary = encode(id, slot.getId().asInt(), type,
                        ((RangePartitionItem) item).getItems());
                if (boundary != null) {
                    boundaries.add(boundary);
                }
            }
        }
        return boundaries.isEmpty() ? null : new Snapshot(targets, boundaries);
    }

    private static SlotDescriptor partitionSlot(TupleDescriptor tuple, OlapTable table, Column key) {
        if (tuple.getTable() != table) {
            return null;
        }
        SlotDescriptor result = null;
        for (SlotDescriptor slot : tuple.getSlots()) {
            Column column = slot.getColumn();
            if (column == null || !slot.isMaterialized() || slot.isInvalid() || slot.getParent() != tuple) {
                continue;
            }
            // Legacy schemas may have no assigned column IDs. Require a unique base column in this tuple.
            if (key.getUniqueId() >= 0 && column.getUniqueId() >= 0) {
                if (key.getUniqueId() != column.getUniqueId()) {
                    continue;
                }
            } else if (!key.getName().equalsIgnoreCase(column.getName())
                    || table.getColumn(key.getName()) != column) {
                continue;
            }
            if (result != null || !sameType(slot.getType(), key.getType())) {
                return null;
            }
            result = slot;
        }
        return result;
    }

    private static String targetKind(OlapScanNode scan, RuntimeFilter filter, SlotDescriptor slot) {
        TRuntimeFilterType type = filter.getType();
        if (type != TRuntimeFilterType.IN && type != TRuntimeFilterType.IN_OR_BLOOM
                && type != TRuntimeFilterType.MIN_MAX) {
            return null;
        }
        Expr target = null;
        for (RuntimeFilter.RuntimeFilterTarget ref : filter.getTargets()) {
            if (ref.node.getId().equals(scan.getId())) {
                if (target != null || ref.node != scan) {
                    return null;
                }
                target = ref.expr;
            }
        }
        if (target == null || !sameType(filter.getSrcExpr().getType(), target.getType())) {
            return null;
        }
        boolean cast = target instanceof CastExpr;
        if (cast) {
            if (target.getChildren().size() != 1 || !target.getType().isDatetimeV2() || scale(target.getType()) != 6
                    || !slot.getType().isDatetimeV2() || scale(slot.getType()) != 0) {
                return null;
            }
            target = target.getChild(0);
        }
        if (!(target instanceof SlotRef) || ((SlotRef) target).getDesc() != slot
                || !sameType(target.getType(), slot.getType())) {
            return null;
        }
        return cast ? "DATETIMEV2(0->6)" : "SlotRef";
    }

    private static int scale(Type type) {
        return ((ScalarType) type).getScalarScale();
    }

    private static boolean sameType(Type a, Type b) {
        return a.getPrimitiveType() == b.getPrimitiveType() && (!a.isDatetimeV2() || scale(a) == scale(b));
    }

    static TPartitionBoundary encode(long id, int slot, Type type, Range<PartitionKey> range) {
        if ((range.hasLowerBound() && (range.lowerBoundType() != BoundType.CLOSED
                || range.lowerEndpoint().getKeys().size() != 1))
                || (range.hasUpperBound() && (range.upperBoundType() != BoundType.OPEN
                || range.upperEndpoint().getKeys().size() != 1))) {
            return null;
        }
        TPartitionBoundary boundary = new TPartitionBoundary();
        boundary.setPartitionId(id);
        boundary.setSlotId(slot);
        if (range.hasLowerBound() && !range.lowerEndpoint().isMinValue()) {
            TExprNode start = endpoint(range.lowerEndpoint().getKeys().get(0), type);
            if (start == null) {
                return null;
            }
            boundary.setRangeStart(start);
        }
        if (range.hasUpperBound() && !range.upperEndpoint().isMaxValue()) {
            TExprNode end = endpoint(range.upperEndpoint().getKeys().get(0), type);
            if (end == null) {
                return null;
            }
            boundary.setRangeEnd(end);
        }
        return boundary.isSetRangeStart() || boundary.isSetRangeEnd() ? boundary : null;
    }

    // DateLiteral.toThrift rounds the literal in place. Never serialize the catalog object itself.
    static TExprNode endpoint(LiteralExpr original, Type columnType) {
        Type type = original.getType();
        if (type.getPrimitiveType() != columnType.getPrimitiveType()
                || (type.isDatetimeV2() && (scale(type) < 0 || scale(type) > 6))) {
            return null;
        }
        Expr copy = original.clone();
        List<TExprNode> nodes = copy.treeToThrift().getNodes();
        if (nodes.size() != 1) {
            return null;
        }
        TExprNode node = nodes.get(0);
        if (node.num_children != 0 || !type.toThrift().equals(node.type) || !sameType(type, copy.getType())) {
            return null;
        }
        if (original instanceof IntLiteral && type.isIntegerType() && node.node_type == TExprNodeType.INT_LITERAL
                && node.isSetIntLiteral() && node.int_literal.value == original.getLongValue()) {
            return node;
        }
        if (original instanceof LargeIntLiteral && type.isLargeIntType()
                && node.node_type == TExprNodeType.LARGE_INT_LITERAL && node.isSetLargeIntLiteral()
                && original.getStringValue().equals(node.large_int_literal.value)) {
            return node;
        }
        if (original instanceof DateLiteral && type.isDateV2OrDateTimeV2()
                && node.node_type == TExprNodeType.DATE_LITERAL && node.isSetDateLiteral()) {
            DateLiteral value = (DateLiteral) original;
            try {
                if (sameTime(value, (DateLiteral) copy)
                        && sameTime(value, new DateLiteral(node.date_literal.value, type))) {
                    return node;
                }
            } catch (AnalysisException invalidDate) {
                return null;
            }
        }
        return null;
    }

    private static boolean sameTime(DateLiteral a, DateLiteral b) {
        return a.getYear() == b.getYear() && a.getMonth() == b.getMonth() && a.getDay() == b.getDay()
                && a.getHour() == b.getHour() && a.getMinute() == b.getMinute() && a.getSecond() == b.getSecond()
                && a.getMicrosecond() == b.getMicrosecond();
    }
}
