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
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.PropertyAnalyzer.AutoAnalyzeMode;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.statistics.util.StatisticsUtil;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.function.LongSupplier;

/** Rediscovers repair sources from the existing statistics metadata, on the job appender thread. */
final class SampleRepairRecovery {
    private static final Logger LOG = LogManager.getLogger(SampleRepairRecovery.class);
    private static final int METADATA_BATCH_SIZE = 128;
    private static final int LOOKUP_TIMEOUT_SECONDS = 2;
    // A transaction submitted by the old Master can still be in the process of becoming visible.
    private static final long MASTER_GRACE_NANOS = TimeUnit.MINUTES.toNanos(1);

    private final LongSupplier nanoTime;
    private long epoch = Long.MIN_VALUE;
    private long epochStartNanos;
    private Iterator<TableStatsMeta> tables = Collections.emptyIterator();
    private Iterator<Pair<String, String>> columns = Collections.emptyIterator();
    private TableStatsMeta tableStats;

    SampleRepairRecovery() {
        this(System::nanoTime);
    }

    SampleRepairRecovery(LongSupplier nanoTime) {
        this.nanoTime = nanoTime;
    }

    void recover(AnalysisManager manager, Iterable<TableStatsMeta> tableMetadata, long observedEpoch) {
        long now = nanoTime.getAsLong();
        if (epoch != observedEpoch) {
            epoch = observedEpoch;
            epochStartNanos = now;
            tables = tableMetadata.iterator();
            columns = Collections.emptyIterator();
            tableStats = null;
        }
        SampleRepairQueue queue = manager.getSampleRepairQueue();
        if (now - epochStartNanos < MASTER_GRACE_NANOS || !queue.hasCapacity()) {
            return;
        }
        // Budget both table and column traversal, including tables without any repair sources.
        for (int visited = 0; visited < METADATA_BATCH_SIZE; visited++) {
            if (!columns.hasNext()) {
                if (!tables.hasNext()) {
                    tables = tableMetadata.iterator();
                    tableStats = null;
                    return;
                }
                tableStats = tables.next();
                if (tableStats.ctlId == InternalCatalog.INTERNAL_CATALOG_ID && !tableStats.userInjected) {
                    columns = tableStats.analyzeColumns().iterator();
                }
            } else if (inspectColumn(manager, queue, tableStats, columns.next(), observedEpoch)) {
                // Limit the appender to one internal statistics lookup per pass.
                return;
            }
        }
    }

    private boolean inspectColumn(AnalysisManager manager, SampleRepairQueue queue, TableStatsMeta metadata,
            Pair<String, String> column, long observedEpoch) {
        ColStatsMeta columnStats = metadata.findColumnStatsMeta(column.first, column.second);
        if (columnStats == null || metadata.userInjected) {
            return false;
        }
        String signature = columnStats.sampleRepairSource;
        if (signature == null) {
            return false;
        }
        TableIf candidate;
        try {
            candidate = StatisticsUtil.findTable(metadata.ctlId, metadata.dbId, metadata.tblId);
        } catch (RuntimeException e) {
            LOG.debug("Could not resolve table {} for sample repair", metadata.tblId, e);
            return false;
        }
        if (!SampleStatsRepair.supports(candidate)) {
            return false;
        }
        OlapTable table = (OlapTable) candidate;
        long indexId;
        long statisticsIndexId;
        if (!table.tryReadLock(0, TimeUnit.NANOSECONDS)) {
            return false;
        }
        try {
            if (!table.autoAnalyzeEnabled() || table.getAutoAnalyzeMode() != AutoAnalyzeMode.DEFAULT) {
                return false;
            }
            Long resolvedIndex = table.getIndexIdByName(column.first);
            MaterializedIndexMeta index = resolvedIndex == null ? null : table.getIndexMetaByIndexId(resolvedIndex);
            Column sourceColumn = index == null ? null : index.getColumnByName(column.second);
            if (sourceColumn == null || StatisticsUtil.isUnsupportedType(sourceColumn.getType())) {
                return false;
            }
            indexId = resolvedIndex;
            statisticsIndexId = indexId == table.getBaseIndexId() ? -1 : indexId;
        } finally {
            table.readUnlock();
        }
        StatisticsCacheKey columnKey = new StatisticsCacheKey(metadata.ctlId, metadata.dbId,
                metadata.tblId, indexId, column.second);
        if (queue.isTracked(columnKey)) {
            return false;
        }
        try {
            List<ResultRow> rows = StatisticsRepository.loadColStatsForRepair(metadata.ctlId, metadata.dbId,
                    metadata.tblId, statisticsIndexId, column.second, LOOKUP_TIMEOUT_SECONDS);
            if (rows.size() == 1) {
                ColStatsData sample = new ColStatsData(rows.get(0));
                if (sample.isInconsistentAllNullSample() && table.tryReadLock(0, TimeUnit.NANOSECONDS)) {
                    SampleStatsRepair repair;
                    try {
                        repair = SampleStatsRepair.forSampleUnderReadLock(sample, table);
                    } finally {
                        table.readUnlock();
                    }
                    if (repair != null && repair.columnKey.equals(columnKey)
                            && signature.equals(repair.sourceSignature())) {
                        offerIfCurrent(manager, queue, metadata, column, signature, repair, observedEpoch);
                    }
                }
            }
        } catch (RuntimeException e) {
            LOG.debug("Could not recover sample repair for {}", columnKey, e);
        }
        return true;
    }

    private void offerIfCurrent(AnalysisManager manager, SampleRepairQueue queue, TableStatsMeta metadata,
            Pair<String, String> column, String signature, SampleStatsRepair repair, long observedEpoch) {
        // Let a live publisher reserve its candidate first. The lookup above stays outside this lock.
        Lock publishLock = manager.getStatisticsPublishLock(metadata.tblId);
        if (!publishLock.tryLock()) {
            return;
        }
        try {
            ColStatsMeta current = metadata.findColumnStatsMeta(column.first, column.second);
            if (manager.findTableStatsStatus(metadata.tblId) == metadata && !metadata.userInjected
                    && current != null && signature.equals(current.sampleRepairSource)) {
                queue.offerRecovered(repair, observedEpoch);
            }
        } finally {
            publishLock.unlock();
        }
    }
}
