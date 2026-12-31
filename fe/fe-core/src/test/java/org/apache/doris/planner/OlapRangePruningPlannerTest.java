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
import org.apache.doris.analysis.RangePartitionDesc;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RangePartitionInfo;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.Type;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TExprNode;
import org.apache.doris.thrift.TExprNodeType;
import org.apache.doris.thrift.TOlapScanNode;
import org.apache.doris.thrift.TRuntimeFilterType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Range;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;

class OlapRangePruningPlannerTest {
    private static final Type SECONDS = ScalarType.createDatetimeV2Type(0);
    private static final Type MICROS = ScalarType.createDatetimeV2Type(6);

    private static PartitionKey key(int day, long micros) {
        PartitionKey key = new PartitionKey();
        key.pushColumn(new DateLiteral(2026, 12, day, 0, 0, 0, micros,
                ScalarType.createDatetimeV2Type(2)), PrimitiveType.DATETIMEV2);
        return key;
    }

    @Test
    void losslessEndpoints() throws Exception {
        PartitionKey start = key(28, 120000);
        PartitionKey end = key(29, 124000);
        DateLiteral original = (DateLiteral) end.getKeys().get(0);
        for (int i = 0; i < 2; ++i) {
            TExprNode node = OlapRangePruningPlanner.endpoint(start.getKeys().get(0), SECONDS);
            Assertions.assertEquals(TExprNodeType.DATE_LITERAL, node.node_type);
            Assertions.assertEquals(0, node.num_children);
            Assertions.assertEquals(2, node.type.types.get(0).scalar_type.scale);
            Assertions.assertEquals("2026-12-28 00:00:00.12", node.date_literal.value);
            Assertions.assertNull(OlapRangePruningPlanner.encode(1, 2, SECONDS, Range.closedOpen(start, end)));
            Assertions.assertNull(OlapRangePruningPlanner.encode(1, 2, SECONDS, Range.atLeast(end)));
            Assertions.assertEquals(124000, original.getMicrosecond());
        }
        Assertions.assertNotNull(OlapRangePruningPlanner.encode(1, 2, SECONDS, Range.lessThan(start)));
        Assertions.assertNull(OlapRangePruningPlanner.encode(1, 2, SECONDS, Range.all()));
        Assertions.assertNull(OlapRangePruningPlanner.encode(1, 2, SECONDS, Range.atMost(start)));
        Assertions.assertNull(OlapRangePruningPlanner.endpoint(new IntLiteral(1, Type.BIGINT), Type.INT));
        Assertions.assertEquals(Long.MIN_VALUE, OlapRangePruningPlanner.endpoint(
                new IntLiteral(Long.MIN_VALUE, Type.BIGINT), Type.BIGINT).int_literal.value);
        String huge = "170141183460469231731687303715884105727";
        Assertions.assertEquals(huge, OlapRangePruningPlanner.endpoint(
                new LargeIntLiteral(huge), Type.LARGEINT).large_int_literal.value);
    }

    private static RuntimeFilter filter(OlapScanNode scan, int id, Expr expr) {
        RuntimeFilter rf = Mockito.mock(RuntimeFilter.class);
        Mockito.when(rf.getFilterId()).thenReturn(new RuntimeFilterId(id));
        Mockito.when(rf.getType()).thenReturn(TRuntimeFilterType.IN_OR_BLOOM);
        Mockito.when(rf.getSrcExpr()).thenReturn(expr);
        Mockito.when(rf.getTargets()).thenReturn(
                ImmutableList.of(new RuntimeFilter.RuntimeFilterTarget(scan, expr, true, true)));
        return rf;
    }

    private static OlapScanNode newScan() throws Exception {
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getType()).thenReturn(TableType.OLAP);
        Mockito.when(table.getBaseIndexId()).thenReturn(10L);
        Column column = new Column("row_date", SECONDS);
        column.setUniqueId(7);
        RangePartitionDesc desc = new RangePartitionDesc(ImmutableList.of("ROW_DATE"), ImmutableList.of());
        RangePartitionInfo info = Mockito.spy((RangePartitionInfo) desc.toPartitionInfo(
                ImmutableList.of(column), Collections.emptyMap(), false));
        Assertions.assertTrue(info.getPartitionExprs().get(0) instanceof SlotRef);
        Mockito.when(table.getPartitionInfo()).thenReturn(info);
        RangePartitionItem item = new RangePartitionItem(Range.closedOpen(key(28, 0), key(29, 0)));
        info.getIdToItem(false).put(41L, item);
        TupleDescriptor tuple = new TupleDescriptor(new TupleId(0));
        tuple.setTable(table);
        SlotDescriptor slot = new SlotDescriptor(new SlotId(8), tuple);
        slot.setColumn(column);
        slot.setIsMaterialized(true);
        tuple.addSlot(slot);
        OlapScanNode scan = new OlapScanNode(new PlanNodeId(3), tuple, "scan");
        scan.useBaseIndexId();
        scan.setSelectedPartitionIds(ImmutableList.of(41L, 41L));
        return scan;
    }

    @Test
    void targetShapeAndSourceType() throws Exception {
        OlapScanNode scan = newScan();
        SlotRef direct = new SlotRef(scan.getTupleDesc().getSlots().get(0));
        RuntimeFilter rf = filter(scan, 18, direct);
        scan.runtimeFilters.add(rf);
        Assertions.assertNotNull(OlapRangePruningPlanner.plan(scan));
        Mockito.when(rf.getSrcExpr()).thenReturn(new IntLiteral(1, Type.INT));
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan));
        Mockito.when(rf.getSrcExpr()).thenReturn(new CastExpr(MICROS, direct, null));
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan));
        Mockito.when(rf.getSrcExpr()).thenReturn(direct);
        RuntimeFilter.RuntimeFilterTarget target = rf.getTargets().get(0);
        Mockito.when(rf.getTargets()).thenReturn(ImmutableList.of(target, target));
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan));

        CastExpr invalid = new CastExpr(MICROS, direct, null);
        invalid.addChild(direct);
        scan.runtimeFilters.set(0, filter(scan, 19, invalid));
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan));
    }

    @Test
    void explainOnlyShowsPruningForEnabledNonBriefPlans() throws Exception {
        try (AutoCloseConnectContext ctx = new AutoCloseConnectContext(new ConnectContext())) {
            ctx.connectContext.setStatementContext(new StatementContext());
            OlapScanNode scan = newScan();
            Partition partition = Mockito.mock(Partition.class);
            Mockito.when(partition.getName()).thenReturn("p41");
            Mockito.when(scan.getOlapTable().getPartition(41L)).thenReturn(partition);
            RuntimeFilter rf = filter(scan, 18, new SlotRef(scan.getTupleDesc().getSlots().get(0)));
            Mockito.when(rf.getExplainString(Mockito.eq(false), Mockito.anyBoolean(), Mockito.eq(scan.getId())))
                    .thenReturn("RF018");
            scan.runtimeFilters.add(rf);
            ctx.connectContext.getSessionVariable().setEnableOlapRuntimeFilterPartitionPrune(true);
            scan.finalizeForNereids();
            String normal = scan.getExplainString("", "", TExplainLevel.NORMAL);
            Assertions.assertTrue(normal.contains("RangePruningFilterIds: {18=SlotRef}, boundaries=1"));
            String brief = scan.getExplainString("", "", TExplainLevel.BRIEF);
            Assertions.assertTrue(brief.contains("RF018"));
            Assertions.assertFalse(brief.contains("RangePruningFilterIds"));
            ctx.connectContext.getSessionVariable().setEnableOlapRuntimeFilterPartitionPrune(false);
            scan.finalizeForNereids();
            Assertions.assertFalse(scan.getExplainString("", "", TExplainLevel.NORMAL)
                    .contains("RangePruningFilterIds"));
        }
    }

    @Test
    void frozenBaseIndexAndUnambiguousTargets() throws Exception {
        OlapScanNode scan = newScan();
        OlapTable table = scan.getOlapTable();
        RangePartitionInfo info = (RangePartitionInfo) table.getPartitionInfo();
        SlotDescriptor slot = scan.getTupleDesc().getSlots().get(0);
        SlotRef direct = new SlotRef(slot);
        RuntimeFilter cast = filter(scan, 19, new CastExpr(MICROS, direct, null));
        scan.runtimeFilters.add(cast);
        scan.runtimeFilters.add(filter(scan, 18, direct));
        OlapRangePruningPlanner.Snapshot snapshot = OlapRangePruningPlanner.plan(scan);
        Assertions.assertNotNull(snapshot);
        Assertions.assertEquals("RangePruningFilterIds: {18=SlotRef, 19=DATETIMEV2(0->6)}, boundaries=1",
                snapshot.explain());
        info.getIdToItem(false).put(89L, info.getIdToItem(false).remove(41L));
        scan.setSelectedPartitionIds(ImmutableList.of(89L));
        for (int i = 0; i < 2; ++i) {
            TOlapScanNode node = new TOlapScanNode();
            snapshot.writeTo(node);
            Assertions.assertEquals(ImmutableSet.of(18, 19), node.range_pruning_filter_ids);
            Assertions.assertEquals(41L, node.partition_boundaries.get(0).partition_id);
            Assertions.assertEquals(8, node.partition_boundaries.get(0).slot_id);
            Assertions.assertThrows(UnsupportedOperationException.class, () -> node.partition_boundaries.clear());
        }
        scan.runtimeFilters.add(cast);
        TOlapScanNode node = new TOlapScanNode();
        OlapRangePruningPlanner.plan(scan).writeTo(node);
        Assertions.assertEquals(ImmutableSet.of(18), node.range_pruning_filter_ids);
        Assertions.assertEquals(89L, node.partition_boundaries.get(0).partition_id);
        scan.setSelectedPartitionIds(ImmutableList.of(89L, 90L));
        Mockito.when(table.isTemporaryPartition(90L)).thenReturn(true);
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan));
        scan.setSelectedPartitionIds(ImmutableList.of(89L));
        scan.setSelectedIndexInfo(11, true, "");
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan));
        scan.useBaseIndexId();
        Mockito.when(table.getType()).thenReturn(TableType.MATERIALIZED_VIEW);
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan));
        Mockito.when(table.getType()).thenReturn(TableType.OLAP);
        Mockito.clearInvocations(info);
        Mockito.doReturn(true).when(info).enableAutomaticPartition();
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan));
        Mockito.verify(info, Mockito.never()).getPartitionExprs();
        Mockito.doReturn(false).when(info).enableAutomaticPartition();
        Mockito.doReturn(new ArrayList<>(ImmutableList.of(new SlotRef(null, "other"))))
                .when(info).getPartitionExprs();
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan));
        Mockito.doReturn(new ArrayList<>(ImmutableList.of(new CastExpr(MICROS, direct, null))))
                .when(info).getPartitionExprs();
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan));
        Mockito.doReturn(new ArrayList<Expr>()).when(info).getPartitionExprs();
        Assertions.assertNotNull(OlapRangePruningPlanner.plan(scan));
        slot.setNeedMaterialize(false);
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan));
    }
}
