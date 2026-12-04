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

package org.apache.doris.statistics;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.common.util.PropertyAnalyzer.AutoAnalyzeMode;
import org.apache.doris.statistics.util.StatisticsUtil;

import java.util.List;
import java.util.Objects;

/** A request to replace one persisted sample with full table-level statistics for the same column. */
final class SampleStatsRepair {
    final StatisticsCacheKey key;
    final long indexId;
    private final int schemaVersion;
    private final int columnId;
    private final ColStatsData sample;
    final long createdNanos = System.nanoTime();
    // Written only by the collector thread while the request is out of the queue.
    int retries;

    SampleStatsRepair(ColStatsData sample, long indexId, int schemaVersion, int columnId) {
        StatsId id = sample.statsId;
        this.key = new StatisticsCacheKey(id.catalogId, id.dbId, id.tblId, id.idxId, id.colId);
        this.indexId = indexId;
        this.schemaVersion = schemaVersion;
        this.columnId = columnId;
        this.sample = sample;
    }

    static SampleStatsRepair forSample(ColStatsData sample, OlapTable table) {
        StatsId id = sample.statsId;
        table.readLock();
        try {
            long indexId = id.idxId == -1 ? table.getBaseIndexId() : id.idxId;
            MaterializedIndexMeta index = table.getIndexMetaByIndexId(indexId);
            Column column = index == null ? null : index.getColumnByName(id.colId);
            return column == null ? null
                    : new SampleStatsRepair(sample, indexId, index.getSchemaVersion(), column.getUniqueId());
        } finally {
            table.readUnlock();
        }
    }

    static boolean supports(TableIf table) {
        return table instanceof OlapTable && table.getType() == TableType.OLAP && !table.isTemporary();
    }

    boolean isCurrent(TableIf table, AnalysisManager manager) {
        if (!StatisticsUtil.enableAutoAnalyzeSampleRepair() || !supports(table)
                || !Env.getCurrentEnv().isMaster() || !hasSameColumn((OlapTable) table)) {
            return false;
        }
        TableStatsMeta tableStats = manager.findTableStatsStatus(key.tableId);
        if (tableStats != null && tableStats.userInjected) {
            return false;
        }
        List<ResultRow> rows = StatisticsRepository.loadColStats(key.catalogId, key.dbId, key.tableId,
                key.idxId, key.colName);
        return rows.size() == 1 && matches(new ColStatsData(rows.get(0))) && hasSameColumn((OlapTable) table)
                && StatisticsUtil.enableAutoAnalyzeSampleRepair();
    }

    private boolean hasSameColumn(OlapTable table) {
        table.readLock();
        try {
            if (!table.autoAnalyzeEnabled() || table.getAutoAnalyzeMode() != AutoAnalyzeMode.DEFAULT
                    || (key.idxId == -1 && table.getBaseIndexId() != indexId)) {
                return false;
            }
            MaterializedIndexMeta index = table.getIndexMetaByIndexId(indexId);
            Column column = index == null || index.getSchemaVersion() != schemaVersion
                    ? null : index.getColumnByName(key.colName);
            return column != null && column.getUniqueId() == columnId
                    && !StatisticsUtil.isUnsupportedType(column.getType());
        } finally {
            table.readUnlock();
        }
    }

    boolean matches(ColStatsData current) {
        return current.count == sample.count && current.ndv == sample.ndv && current.nullCount == sample.nullCount
                && current.dataSizeInBytes == sample.dataSizeInBytes
                && Objects.equals(current.minLit, sample.minLit)
                && Objects.equals(current.maxLit, sample.maxLit)
                && Objects.equals(current.updateTime, sample.updateTime);
    }
}
