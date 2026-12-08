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

import org.apache.commons.codec.digest.DigestUtils;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** A request to replace one persisted sample with full table-level statistics for the same column. */
final class SampleStatsRepair {
    private static final int SOURCE_CHECK_TIMEOUT_SECONDS = 5;

    enum SourceStatus {
        CURRENT,
        REPLACED,
        UNKNOWN
    }

    final StatisticsCacheKey key;
    final StatisticsCacheKey columnKey;
    final long indexId;
    private final int schemaVersion;
    private final int columnId;
    private final ColStatsData sample;
    final long firstSeenMillis;

    SampleStatsRepair(ColStatsData sample, long indexId, int schemaVersion, int columnId) {
        this(sample, indexId, schemaVersion, columnId, System.currentTimeMillis());
    }

    SampleStatsRepair(ColStatsData sample, long indexId, int schemaVersion, int columnId, long firstSeenMillis) {
        StatsId id = sample.statsId;
        this.key = new StatisticsCacheKey(id.catalogId, id.dbId, id.tblId, id.idxId, id.colId);
        this.columnKey = new StatisticsCacheKey(id.catalogId, id.dbId, id.tblId, indexId, id.colId);
        this.indexId = indexId;
        this.schemaVersion = schemaVersion;
        this.columnId = columnId;
        this.sample = sample;
        this.firstSeenMillis = firstSeenMillis;
    }

    String sourceSignature() {
        return DigestUtils.sha256Hex(indexId + ":" + schemaVersion + ":" + columnId + ":" + sample.toSQL(true));
    }

    static SampleStatsRepair forSample(ColStatsData sample, OlapTable table) {
        table.readLock();
        try {
            return forSampleUnderReadLock(sample, table);
        } finally {
            table.readUnlock();
        }
    }

    static SampleStatsRepair forSampleUnderReadLock(ColStatsData sample, OlapTable table) {
        StatsId id = sample.statsId;
        long indexId = id.idxId == -1 ? table.getBaseIndexId() : id.idxId;
        MaterializedIndexMeta index = table.getIndexMetaByIndexId(indexId);
        Column column = index == null ? null : index.getColumnByName(id.colId);
        return column == null ? null
                : new SampleStatsRepair(sample, indexId, index.getSchemaVersion(), column.getUniqueId());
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
        List<ResultRow> rows = StatisticsRepository.loadColStatsForRepair(
                key.catalogId, key.dbId, key.tableId, key.idxId, key.colName, SOURCE_CHECK_TIMEOUT_SECONDS);
        return rows.size() == 1 && matches(new ColStatsData(rows.get(0))) && hasSameColumn((OlapTable) table)
                && StatisticsUtil.enableAutoAnalyzeSampleRepair();
    }

    private boolean hasSameColumn(OlapTable table) {
        table.readLock();
        try {
            return table.autoAnalyzeEnabled() && table.getAutoAnalyzeMode() == AutoAnalyzeMode.DEFAULT
                    && matchesColumn(table);
        } finally {
            table.readUnlock();
        }
    }

    private boolean matchesColumn(OlapTable table) {
        if (key.idxId == -1 && table.getBaseIndexId() != indexId) {
            return false;
        }
        MaterializedIndexMeta index = table.getIndexMetaByIndexId(indexId);
        Column column = index == null || index.getSchemaVersion() != schemaVersion
                ? null : index.getColumnByName(key.colName);
        return column != null && column.getUniqueId() == columnId
                && !StatisticsUtil.isUnsupportedType(column.getType());
    }

    SourceStatus checkSource(TableIf table, int timeoutSeconds) {
        if (!supports(table)) {
            return SourceStatus.REPLACED;
        }
        OlapTable olapTable = (OlapTable) table;
        if (!olapTable.tryReadLock(0, TimeUnit.NANOSECONDS)) {
            return SourceStatus.UNKNOWN;
        }
        try {
            if (!matchesColumn(olapTable)) {
                return SourceStatus.REPLACED;
            }
        } finally {
            olapTable.readUnlock();
        }
        List<ResultRow> rows = StatisticsRepository.loadColStatsForRepair(
                key.catalogId, key.dbId, key.tableId, key.idxId, key.colName, timeoutSeconds);
        if (rows.isEmpty()) {
            return SourceStatus.REPLACED;
        }
        if (rows.size() != 1) {
            return SourceStatus.UNKNOWN;
        }
        return matches(new ColStatsData(rows.get(0))) ? SourceStatus.CURRENT : SourceStatus.REPLACED;
    }

    boolean matches(ColStatsData current) {
        return current.count == sample.count && current.ndv == sample.ndv && current.nullCount == sample.nullCount
                && current.dataSizeInBytes == sample.dataSizeInBytes
                && Objects.equals(current.minLit, sample.minLit)
                && Objects.equals(current.maxLit, sample.maxLit)
                && Objects.equals(current.updateTime, sample.updateTime);
    }

    boolean sameSource(SampleStatsRepair other) {
        return indexId == other.indexId && schemaVersion == other.schemaVersion
                && columnId == other.columnId && matches(other.sample);
    }
}
