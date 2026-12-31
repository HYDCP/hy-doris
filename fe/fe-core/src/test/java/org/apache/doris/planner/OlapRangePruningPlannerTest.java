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
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionItem;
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
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TExprNode;
import org.apache.doris.thrift.TExprNodeType;
import org.apache.doris.thrift.TOlapScanNode;
import org.apache.doris.thrift.TPartitionBoundary;
import org.apache.doris.thrift.TPlanNode;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.TRuntimeFilterDesc;
import org.apache.doris.thrift.TRuntimeFilterType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Range;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TCompactProtocol;
import org.apache.thrift.protocol.TProtocolFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

class OlapRangePruningPlannerTest {
    private static final Logger LOG = LogManager.getLogger(OlapRangePruningPlannerTest.class);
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
        return newScan(3);
    }

    private static OlapScanNode newScan(int nodeId) throws Exception {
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
        OlapScanNode scan = new OlapScanNode(new PlanNodeId(nodeId), tuple, "scan");
        scan.useBaseIndexId();
        scan.setSelectedPartitionIds(ImmutableList.of(41L, 41L));
        return scan;
    }

    private static PartitionKey midnight(LocalDate day) {
        PartitionKey key = new PartitionKey();
        key.pushColumn(new DateLiteral(day.getYear(), day.getMonthValue(), day.getDayOfMonth(),
                0, 0, 0, 0, SECONDS), PrimitiveType.DATETIMEV2);
        return key;
    }

    private static OlapScanNode dailyScan(int node, int count, int... ids) throws Exception {
        OlapScanNode scan = newScan(node);
        scan.setFragment(Mockito.mock(PlanFragment.class));
        OlapTable table = scan.getOlapTable();
        MaterializedIndexMeta meta = Mockito.mock(MaterializedIndexMeta.class);
        Mockito.when(meta.getKeysType()).thenReturn(KeysType.DUP_KEYS);
        Mockito.when(table.getIndexMetaByIndexId(10L)).thenReturn(meta);
        Mockito.when(table.getIndexNameById(10L)).thenReturn("fact");
        Mockito.when(table.getName()).thenReturn("fact");
        Mockito.when(table.getPartition(Mockito.anyLong())).thenAnswer(call -> {
            Partition part = Mockito.mock(Partition.class);
            Mockito.when(part.getName()).thenReturn("p" + call.getArgument(0, Long.class));
            return part;
        });
        Map<Long, PartitionItem> partitions = table.getPartitionInfo().getIdToItem(false);
        partitions.clear();
        List<Long> selected = new ArrayList<>();
        LocalDate first = LocalDate.of(2026, 12, 27);
        PartitionKey start = midnight(first);
        for (int i = 0; i < count; ++i) {
            PartitionKey end = midnight(first.plusDays(i + 1));
            selected.add(41L + i);
            partitions.put(41L + i, new RangePartitionItem(Range.closedOpen(start, end)));
            start = end;
        }
        scan.setSelectedPartitionIds(selected);
        for (int id : ids) {
            SlotRef direct = new SlotRef(scan.getTupleDesc().getSlots().get(0));
            Expr target = new CastExpr(MICROS, direct, null);
            RuntimeFilter rf = filter(scan, id, target);
            TRuntimeFilterDesc desc = new TRuntimeFilterDesc();
            desc.setFilterId(id);
            desc.setSrcExpr(target.treeToThrift());
            desc.putToPlanIdToTargetExpr(node, target.treeToThrift());
            desc.setType(TRuntimeFilterType.IN_OR_BLOOM);
            desc.setIsBroadcastJoin(true);
            desc.setHasLocalTargets(true);
            desc.setHasRemoteTargets(false);
            desc.setExprOrder(0);
            Mockito.when(rf.toThrift()).thenReturn(desc);
            Mockito.when(rf.getExplainString(Mockito.eq(false), Mockito.anyBoolean(), Mockito.eq(scan.getId())))
                    .thenReturn("RF" + id);
            scan.runtimeFilters.add(rf);
        }
        return scan;
    }

    private static TOlapScanNode finalizeScan(OlapScanNode scan, boolean admitted) {
        int nodeId = scan.getId().asInt();
        List<Long> selected = ImmutableList.copyOf(scan.getSelectedPartitionIds());
        RangePartitionInfo info = (RangePartitionInfo) scan.getOlapTable().getPartitionInfo();
        // The fixture itself accesses the partition map before the planner does.
        Mockito.clearInvocations(info);
        scan.finalizeForNereids();
        Mockito.verify(info, Mockito.times(admitted ? 1 : 0)).getIdToItem(false);

        TPlanNode node = scan.treeToThrift().nodes.get(0);
        Assertions.assertEquals(nodeId, node.node_id);
        Assertions.assertEquals(selected, scan.getSelectedPartitionIds());
        Assertions.assertEquals(scan.runtimeFilters.size(), node.runtime_filters.size());
        Set<Integer> ids = new HashSet<>();
        for (int i = 0; i < scan.runtimeFilters.size(); ++i) {
            TRuntimeFilterDesc rf = node.runtime_filters.get(i);
            RuntimeFilter original = scan.runtimeFilters.get(i);
            Assertions.assertEquals(original.getFilterId().asInt(), rf.filter_id);
            Assertions.assertEquals(ImmutableSet.of(nodeId), rf.planId_to_target_expr.keySet());
            Assertions.assertEquals(original.getSrcExpr().treeToThrift(), rf.planId_to_target_expr.get(nodeId));
            ids.add(rf.filter_id);
        }
        TOlapScanNode olap = node.olap_scan_node;
        Assertions.assertEquals(admitted, olap.isSetPartitionBoundaries());
        Assertions.assertEquals(admitted, olap.isSetRangePruningFilterIds());
        if (admitted) {
            Assertions.assertEquals(ids, olap.range_pruning_filter_ids);
            Assertions.assertEquals(new HashSet<>(selected).size(), olap.partition_boundaries.size());
            Set<Long> encoded = new HashSet<>();
            for (TPartitionBoundary boundary : olap.partition_boundaries) {
                encoded.add(boundary.partition_id);
                Assertions.assertEquals(8, boundary.slot_id);
                for (TExprNode bound : ImmutableList.of(boundary.range_start, boundary.range_end)) {
                    Assertions.assertEquals(TExprNodeType.DATE_LITERAL, bound.node_type);
                    Assertions.assertEquals(TPrimitiveType.DATETIMEV2, bound.type.types.get(0).scalar_type.type);
                    Assertions.assertEquals(0, bound.type.types.get(0).scalar_type.scale);
                    Assertions.assertTrue(bound.date_literal.value.endsWith(" 00:00:00"));
                }
            }
            Assertions.assertEquals(new HashSet<>(selected), encoded);
        }
        return olap;
    }

    private static void checkExplain(OlapScanNode scan, boolean admitted) {
        String normal = scan.getExplainString("", "", TExplainLevel.NORMAL);
        String brief = scan.getExplainString("", "", TExplainLevel.BRIEF);
        Assertions.assertEquals(admitted, normal.contains("RangePruningFilterIds"));
        Assertions.assertFalse(brief.contains("RangePruningFilterIds"));
        for (RuntimeFilter filter : scan.runtimeFilters) {
            String name = "RF" + filter.getFilterId().asInt();
            Assertions.assertTrue(normal.contains(name));
            Assertions.assertTrue(brief.contains(name));
        }
    }

    @Test
    void countCandidatesBeforeDeduplicationAndDoNotReusePreviousSnapshot() throws Exception {
        try (AutoCloseConnectContext ctx = new AutoCloseConnectContext(new ConnectContext())) {
            ctx.connectContext.setStatementContext(new StatementContext());
            SessionVariable vars = ctx.connectContext.getSessionVariable();
            vars.setEnableOlapRuntimeFilterPartitionPrune(true);
            vars.setOlapRuntimeFilterPartitionPruneMaxPartitions("2");
            for (int n = 0; n <= 3; ++n) {
                finalizeScan(dailyScan(3, n, 18), n == 1 || n == 2);
            }
            OlapScanNode duplicate = dailyScan(3, 1, 18);
            duplicate.setSelectedPartitionIds(ImmutableList.of(41L, 41L));
            vars.setOlapRuntimeFilterPartitionPruneMaxPartitions("1");
            finalizeScan(duplicate, false);
            vars.setOlapRuntimeFilterPartitionPruneMaxPartitions("2");
            finalizeScan(duplicate, true);

            OlapScanNode scan = dailyScan(3, 4, 18);
            for (String limit : new String[] {"4", "3", "4", "0"}) {
                vars.setOlapRuntimeFilterPartitionPruneMaxPartitions(limit);
                boolean admitted = "4".equals(limit);
                finalizeScan(scan, admitted);
                checkExplain(scan, admitted);
            }
            vars.setOlapRuntimeFilterPartitionPruneMaxPartitions("4");
            vars.setEnableOlapRuntimeFilterPartitionPrune(false);
            finalizeScan(scan, false);
            checkExplain(scan, false);
        }
    }

    @Test
    void forwardedLimitAndPerScanIndependence() throws Exception {
        try (AutoCloseConnectContext ctx = new AutoCloseConnectContext(new ConnectContext())) {
            ctx.connectContext.setStatementContext(new StatementContext());
            SessionVariable vars = ctx.connectContext.getSessionVariable();
            vars.setEnableOlapRuntimeFilterPartitionPrune(true);
            String name = SessionVariable.OLAP_RUNTIME_FILTER_PARTITION_PRUNE_MAX_PARTITIONS;
            OlapScanNode one = dailyScan(1, 1, 17);
            for (int limit : new int[] {0, -1, 1}) {
                vars.setForwardedSessionVariables(Collections.singletonMap(name, Integer.toString(limit)));
                Assertions.assertEquals(limit, vars.getOlapRuntimeFilterPartitionPruneMaxPartitions());
                finalizeScan(one, limit == 1);
            }
            vars.setOlapRuntimeFilterPartitionPruneMaxPartitions("2");
            OlapScanNode small = dailyScan(3, 2, 18);
            OlapScanNode large = dailyScan(4, 4, 19);
            for (OlapScanNode scan : ImmutableList.of(small, large, large, small)) {
                finalizeScan(scan, scan == small);
                checkExplain(scan, scan == small);
            }
        }
    }

    private static void compareSize(int n, int limit, TOlapScanNode off, TOlapScanNode on) throws Exception {
        boolean admitted = n <= limit;
        for (TProtocolFactory protocol : ImmutableList.of(new TCompactProtocol.Factory(),
                new TBinaryProtocol.Factory())) {
            TSerializer serializer = new TSerializer(protocol);
            int before = serializer.serialize(off).length;
            int after = serializer.serialize(on).length;
            LOG.info("DATETIMEV2(0) partitions={}, limit={}, protocol={}, off={}, on={}, delta={}",
                    n, limit, protocol.getClass().getName(), before, after, after - before);
            if (admitted) {
                Assertions.assertTrue(after > before);
            } else {
                Assertions.assertEquals(before, after);
            }
        }
        TOlapScanNode withoutPruning = on.deepCopy();
        withoutPruning.unsetPartitionBoundaries();
        withoutPruning.unsetRangePruningFilterIds();
        Assertions.assertEquals(off, withoutPruning);
    }

    @Test
    void serializedDailyBoundariesAtDefaultLimit() throws Exception {
        try (AutoCloseConnectContext ctx = new AutoCloseConnectContext(new ConnectContext())) {
            ctx.connectContext.setStatementContext(new StatementContext());
            SessionVariable vars = ctx.connectContext.getSessionVariable();
            for (int n = 4095; n <= 4097; ++n) {
                OlapScanNode scan = dailyScan(3, n, 18, 19);
                vars.setOlapRuntimeFilterPartitionPruneMaxPartitions("4096");
                vars.setEnableOlapRuntimeFilterPartitionPrune(false);
                TOlapScanNode off = finalizeScan(scan, false);
                vars.setEnableOlapRuntimeFilterPartitionPrune(true);
                compareSize(n, 4096, off, finalizeScan(scan, n <= 4096));
                if (n == 4097) {
                    vars.setOlapRuntimeFilterPartitionPruneMaxPartitions("4097");
                    compareSize(n, 4097, off, finalizeScan(scan, true));
                }
            }
        }
    }

    @Test
    void targetShapeAndSourceType() throws Exception {
        OlapScanNode scan = newScan();
        SlotRef direct = new SlotRef(scan.getTupleDesc().getSlots().get(0));
        RuntimeFilter rf = filter(scan, 18, direct);
        scan.runtimeFilters.add(rf);
        Assertions.assertNotNull(OlapRangePruningPlanner.plan(scan, 2));
        Mockito.when(rf.getSrcExpr()).thenReturn(new IntLiteral(1, Type.INT));
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan, 2));
        Mockito.when(rf.getSrcExpr()).thenReturn(new CastExpr(MICROS, direct, null));
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan, 2));
        Mockito.when(rf.getSrcExpr()).thenReturn(direct);
        RuntimeFilter.RuntimeFilterTarget target = rf.getTargets().get(0);
        Mockito.when(rf.getTargets()).thenReturn(ImmutableList.of(target, target));
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan, 2));

        CastExpr invalid = new CastExpr(MICROS, direct, null);
        invalid.addChild(direct);
        scan.runtimeFilters.set(0, filter(scan, 19, invalid));
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan, 2));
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
        OlapRangePruningPlanner.Snapshot snapshot = OlapRangePruningPlanner.plan(scan, 2);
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
        OlapRangePruningPlanner.plan(scan, 2).writeTo(node);
        Assertions.assertEquals(ImmutableSet.of(18), node.range_pruning_filter_ids);
        Assertions.assertEquals(89L, node.partition_boundaries.get(0).partition_id);
        scan.setSelectedPartitionIds(ImmutableList.of(89L, 90L));
        Mockito.when(table.isTemporaryPartition(90L)).thenReturn(true);
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan, 2));
        scan.setSelectedPartitionIds(ImmutableList.of(89L));
        scan.setSelectedIndexInfo(11, true, "");
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan, 2));
        scan.useBaseIndexId();
        Mockito.when(table.getType()).thenReturn(TableType.MATERIALIZED_VIEW);
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan, 2));
        Mockito.when(table.getType()).thenReturn(TableType.OLAP);
        Mockito.clearInvocations(info);
        Mockito.doReturn(true).when(info).enableAutomaticPartition();
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan, 2));
        Mockito.verify(info, Mockito.never()).getPartitionExprs();
        Mockito.doReturn(false).when(info).enableAutomaticPartition();
        Mockito.doReturn(new ArrayList<>(ImmutableList.of(new SlotRef(null, "other"))))
                .when(info).getPartitionExprs();
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan, 2));
        Mockito.doReturn(new ArrayList<>(ImmutableList.of(new CastExpr(MICROS, direct, null))))
                .when(info).getPartitionExprs();
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan, 2));
        Mockito.doReturn(new ArrayList<Expr>()).when(info).getPartitionExprs();
        Assertions.assertNotNull(OlapRangePruningPlanner.plan(scan, 2));
        slot.setNeedMaterialize(false);
        Assertions.assertNull(OlapRangePruningPlanner.plan(scan, 2));
    }
}
