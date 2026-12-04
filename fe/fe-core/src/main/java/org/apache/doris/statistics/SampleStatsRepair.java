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

    SampleStatsRepair(ColStatsData sample, OlapTable table, Column column) {
        StatsId id = sample.statsId;
        this.key = new StatisticsCacheKey(id.catalogId, id.dbId, id.tblId, id.idxId, id.colId);
        this.indexId = id.idxId == -1 ? table.getBaseIndexId() : id.idxId;
        MaterializedIndexMeta index = table.getIndexMetaByIndexId(indexId);
        this.schemaVersion = index == null ? -1 : index.getSchemaVersion();
        this.columnId = column.getUniqueId();
        this.sample = sample;
    }

    static boolean supports(TableIf table) {
        return table instanceof OlapTable && table.getType() == TableType.OLAP && !table.isTemporary();
    }

    boolean isCurrent(TableIf table, AnalysisManager manager) {
        if (!supports(table) || !Env.getCurrentEnv().isMaster() || !table.autoAnalyzeEnabled()) {
            return false;
        }
        OlapTable olapTable = (OlapTable) table;
        if (olapTable.getAutoAnalyzeMode() != AutoAnalyzeMode.DEFAULT
                || (key.idxId == -1 && olapTable.getBaseIndexId() != indexId)) {
            return false;
        }
        MaterializedIndexMeta index = olapTable.getIndexMetaByIndexId(indexId);
        Column column = index == null || index.getSchemaVersion() != schemaVersion
                ? null : index.getColumnByName(key.colName);
        if (column == null || column.getUniqueId() != columnId || StatisticsUtil.isUnsupportedType(column.getType())) {
            return false;
        }
        TableStatsMeta tableStats = manager.findTableStatsStatus(key.tableId);
        if (tableStats != null && tableStats.userInjected) {
            return false;
        }
        List<ResultRow> rows = StatisticsRepository.loadColStats(key.catalogId, key.dbId, key.tableId,
                key.idxId, key.colName);
        return rows.size() == 1 && matches(new ColStatsData(rows.get(0)));
    }

    boolean matches(ColStatsData current) {
        return current.count == sample.count && current.ndv == sample.ndv && current.nullCount == sample.nullCount
                && current.dataSizeInBytes == sample.dataSizeInBytes
                && Objects.equals(current.minLit, sample.minLit)
                && Objects.equals(current.maxLit, sample.maxLit)
                && Objects.equals(current.updateTime, sample.updateTime);
    }
}
