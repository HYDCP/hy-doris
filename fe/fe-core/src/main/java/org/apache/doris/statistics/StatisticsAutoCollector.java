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

import org.apache.doris.analysis.TableName;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.MasterDaemon;
import org.apache.doris.common.util.PropertyAnalyzer.AutoAnalyzeMode;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.persist.TableStatsDeletionLog;
import org.apache.doris.statistics.AnalysisInfo.AnalysisMethod;
import org.apache.doris.statistics.AnalysisInfo.JobType;
import org.apache.doris.statistics.AnalysisInfo.ScheduleType;
import org.apache.doris.statistics.util.StatisticsUtil;

import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

public class StatisticsAutoCollector extends MasterDaemon {

    private static final Logger LOG = LogManager.getLogger(StatisticsAutoCollector.class);
    protected final AnalysisTaskExecutor analysisTaskExecutor;
    private final LongSupplier nanoTime;
    private long nextSampleRepairNanos;
    // Waited flag. Wait once when FE started for TabletStatMgr has received BE report at least once.
    // This couldn't guarantee getRowCount will return up-to-date value,
    // but could reduce the chance to get wrong row count. e.g. 0 after FE restart.
    private boolean waited = false;

    public StatisticsAutoCollector() {
        this(System::nanoTime);
    }

    @VisibleForTesting
    StatisticsAutoCollector(LongSupplier nanoTime) {
        super("Automatic Analyzer", TimeUnit.MINUTES.toMillis(Config.auto_check_statistics_in_minutes));
        this.nanoTime = nanoTime;
        nextSampleRepairNanos = nanoTime.getAsLong();
        this.analysisTaskExecutor = new AnalysisTaskExecutor(Config.auto_analyze_simultaneously_running_task_num,
                StatisticConstants.TASK_QUEUE_CAP, "Auto Analysis Job Executor");
    }

    @Override
    protected void runAfterCatalogReady() {
        if (!Env.getCurrentEnv().isMaster()) {
            return;
        }
        if (!StatisticsUtil.statsTblAvailable()) {
            LOG.info("Stats table not available, skip");
            return;
        }
        if (Env.isCheckpointThread()) {
            return;
        }
        if (waited) {
            collect();
        } else {
            try {
                Thread.sleep((long) Config.tablet_stat_update_interval_second * 1000 * 2);
                waited = true;
            } catch (InterruptedException e) {
                LOG.info("Wait Sleep interrupted.", e);
            }
        }
    }

    protected void collect() {
        while (StatisticsUtil.canCollect()) {
            Pair<Entry<TableName, Set<Pair<String, String>>>, JobPriority> job;
            if (StatisticsUtil.enableAutoAnalyzeSampleRepair()) {
                AnalysisManager manager = Env.getServingEnv().getAnalysisManager();
                job = getHighOrMidJob(manager);
                if (job == null) {
                    SampleRepairQueue queue = manager.getSampleRepairQueue();
                    SampleRepairRecord repair = peekRunnableRepair(queue);
                    job = getLowJob(manager, repair == null ? Long.MAX_VALUE : repair.firstSeenMillis);
                    if (job == null) {
                        if (repair != null && tryRunSampleRepair(manager, queue, repair)) {
                            continue;
                        }
                        // A concurrently disabled or superseded candidate cannot block ordinary work.
                        job = getJob();
                    }
                }
            } else {
                job = getJob();
            }
            if (job == null) {
                LOG.info("No auto analyze jobs to process.");
                break;
            }
            try {
                TableName tblName = job.first.getKey();
                TableIf table = StatisticsUtil.findTable(tblName.getCtl(), tblName.getDb(), tblName.getTbl());
                if (!supportAutoAnalyze(table)) {
                    continue;
                }
                processOneJob(table, job.first.getValue(), job.second);
            } catch (Exception e) {
                LOG.warn("Failed to analyze table {} with columns [{}]", job.first.getKey().getTbl(),
                        job.first.getValue().stream().map(Pair::toString).collect(Collectors.joining(",")), e);
            }
        }
    }

    private SampleRepairRecord peekRunnableRepair(SampleRepairQueue queue) {
        return nanoTime.getAsLong() - nextSampleRepairNanos < 0 ? null : queue.peekReady();
    }

    @VisibleForTesting
    boolean tryRunSampleRepair(AnalysisManager manager, SampleRepairQueue queue, SampleRepairRecord queued) {
        SampleStatsRepair repair = queued.repair;
        StatisticsCacheKey key = repair.key;
        TableIf table;
        try {
            table = StatisticsUtil.findTable(key.catalogId, key.dbId, key.tableId);
        } catch (RuntimeException e) {
            // findTable throws when the catalog, database or table no longer exists.
            LOG.info("Automatic sample repair skipped for missing table, {}", key);
            queue.invalidate(queued);
            return true;
        }
        SampleRepairRecord claim = null;
        AnalysisInfo job = null;
        try {
            AnalysisManager.StatisticsPublication publication = manager.captureStatisticsPublication(key.tableId);
            if (!repair.isCurrent(table, manager)) {
                if (!StatisticsUtil.enableAutoAnalyzeSampleRepair()) {
                    return false;
                }
                LOG.info("Automatic sample repair skipped because the source is superseded or disabled, {}", key);
                queue.invalidate(queued);
                return true;
            }
            OlapTable olapTable = (OlapTable) table;
            String indexName;
            olapTable.readLock();
            try {
                indexName = olapTable.getIndexNameById(repair.indexId);
            } finally {
                olapTable.readUnlock();
            }
            if (indexName == null) {
                LOG.info("Automatic sample repair skipped for missing index, {}", key);
                queue.invalidate(queued);
                return true;
            }
            Set<Pair<String, String>> columns = new HashSet<>(
                    Collections.singleton(Pair.of(indexName, key.colName)));
            job = createAnalyzeJobForTbl(table, columns, JobPriority.LOW, AnalysisMethod.FULL,
                    table.getRowCount(), manager.findTableStatsStatus(key.tableId),
                    StatisticsUtil.getOlapTableVersion(olapTable), AutoAnalyzeMode.FULL, false);
            claim = queue.claim(queued);
            if (claim == null) {
                return false;
            }
            if (!queue.ownsClaim(claim)) {
                queue.complete(claim, SampleRepairRecord.State.INVALID);
                return false;
            }
            job.statisticsPublication = publication;
            job.sampleRepair = repair;
            job.sampleRepairClaim = claim;
            if (!StatisticsUtil.enableAutoAnalyzeSampleRepair()) {
                queue.complete(claim, SampleRepairRecord.State.RETRY_WAIT);
                return false;
            }
            // Full repairs share the automatic executor and at most one starts per collection interval.
            deferNextRepair();
            LOG.info("Starting automatic sample repair, job {}, {}", job.jobId, key);
            executeSystemAnalysisJob(job);
        } catch (InterruptedException e) {
            // The executor may still be running this claim after the collector is interrupted.
            if (claim != null) {
                queue.markInterrupted(claim);
            }
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception e) {
            LOG.warn("Automatic sample repair failed for {}", repair.key, e);
            deferNextRepair();
            if (claim == null) {
                queue.failValidation(queued);
            }
        }
        if (claim != null) {
            queue.complete(claim, repairOutcome(job));
        }
        return true;
    }

    private SampleRepairRecord.State repairOutcome(AnalysisInfo job) {
        if (job.sampleRepairCancelled) {
            return SampleRepairRecord.State.CANCELLED;
        }
        if (job.state == AnalysisState.FINISHED) {
            return SampleRepairRecord.State.SUCCEEDED;
        }
        return job.suppressSampleRepairRetry && StatisticsUtil.enableAutoAnalyzeSampleRepair()
                ? SampleRepairRecord.State.INVALID : SampleRepairRecord.State.RETRY_WAIT;
    }

    private void deferNextRepair() {
        nextSampleRepairNanos = nanoTime.getAsLong()
                + TimeUnit.MINUTES.toNanos(Math.max(1, Config.auto_check_statistics_in_minutes));
    }

    protected Pair<Entry<TableName, Set<Pair<String, String>>>, JobPriority> getJob() {
        AnalysisManager manager = Env.getServingEnv().getAnalysisManager();
        Pair<Entry<TableName, Set<Pair<String, String>>>, JobPriority> job = getHighOrMidJob(manager);
        if (job != null) {
            return job;
        }
        job = getLowJob(manager, Long.MAX_VALUE);
        return job != null ? job : fetchJobFromMap(manager.veryLowPriorityJobs)
                .map(entry -> Pair.of(entry, JobPriority.VERY_LOW)).orElse(null);
    }

    private Pair<Entry<TableName, Set<Pair<String, String>>>, JobPriority> getHighOrMidJob(AnalysisManager manager) {
        Optional<Entry<TableName, Set<Pair<String, String>>>> job = fetchJobFromMap(manager.highPriorityJobs);
        if (job.isPresent()) {
            return Pair.of(job.get(), JobPriority.HIGH);
        }
        return fetchJobFromMap(manager.midPriorityJobs).map(entry -> Pair.of(entry, JobPriority.MID)).orElse(null);
    }

    private Pair<Entry<TableName, Set<Pair<String, String>>>, JobPriority> getLowJob(
            AnalysisManager manager, long latestMillis) {
        Entry<TableName, Set<Pair<String, String>>> entry = Env.getServingEnv().getStatisticsJobAppender()
                .pollLowJob(manager.lowPriorityJobs, latestMillis);
        return entry == null ? null : Pair.of(entry, JobPriority.LOW);
    }

    protected Optional<Map.Entry<TableName, Set<Pair<String, String>>>> fetchJobFromMap(
            Map<TableName, Set<Pair<String, String>>> jobMap) {
        synchronized (jobMap) {
            Optional<Map.Entry<TableName, Set<Pair<String, String>>>> first = jobMap.entrySet().stream().findFirst();
            first.ifPresent(entry -> jobMap.remove(entry.getKey()));
            return first;
        }
    }

    protected void processOneJob(TableIf table, Set<Pair<String, String>> columns, JobPriority priority)
            throws DdlException {
        AutoAnalyzeMode mode = StatisticsUtil.getAutoAnalyzeMode(table);
        boolean enablePartition = mode != AutoAnalyzeMode.SAMPLE && StatisticsUtil.enablePartitionAnalyze();
        AnalysisMethod analysisMethod;
        if (mode == AutoAnalyzeMode.SAMPLE) {
            analysisMethod = AnalysisMethod.SAMPLE;
        } else if (mode == AutoAnalyzeMode.FULL || (enablePartition && table.isPartitionedTable())) {
            analysisMethod = AnalysisMethod.FULL;
        } else {
            long hugeTableSize = StatisticsUtil.getHugeTableLowerBoundSizeInBytes();
            analysisMethod = hugeTableSize == 0 || table.getDataSize(true) >= hugeTableSize
                    ? AnalysisMethod.SAMPLE : AnalysisMethod.FULL;
        }
        boolean isSampleAnalyze = analysisMethod.equals(AnalysisMethod.SAMPLE);
        OlapTable olapTable = table instanceof OlapTable ? (OlapTable) table : null;
        AnalysisManager manager = Env.getServingEnv().getAnalysisManager();
        AnalysisManager.StatisticsPublication publication = manager.captureStatisticsPublication(table.getId());
        TableStatsMeta tableStatsStatus = manager.findTableStatsStatus(table.getId());
        // The sample readiness check may remove statistics from an empty table.
        if (isSampleAnalyze && (!table.autoAnalyzeEnabled()
                || (tableStatsStatus != null && tableStatsStatus.userInjected))) {
            return;
        }
        long rowCount = table.getRowCount();
        if (!readyToSample(table, rowCount, manager, tableStatsStatus, isSampleAnalyze)) {
            return;
        }
        appendAllColumns(table, columns);
        long olapTableVersion = StatisticsUtil.getOlapTableVersion(olapTable);
        columns = columns.stream()
                .filter(c -> StatisticsUtil.needAnalyzeColumn(table, c, mode, enablePartition)
                        || StatisticsUtil.isLongTimeColumn(table, c, olapTableVersion))
                .filter(c -> olapTable == null || StatisticsUtil.canCollectColumn(
                        olapTable.getIndexMetaByIndexId(olapTable.getIndexIdByName(c.first)).getColumnByName(c.second),
                        table, isSampleAnalyze, olapTable.getIndexIdByName(c.first)))
            .collect(Collectors.toSet());
        AnalysisInfo analyzeJob = createAnalyzeJobForTbl(table, columns, priority, analysisMethod,
                rowCount, tableStatsStatus, olapTableVersion, mode, enablePartition);
        if (analyzeJob == null) {
            return;
        }
        analyzeJob.statisticsPublication = publication;
        LOG.debug("Auto analyze mode {}, job: {}", mode.toPropertyValue(), analyzeJob);
        try {
            executeSystemAnalysisJob(analyzeJob);
        } catch (Exception e) {
            StringJoiner stringJoiner = new StringJoiner(",", "[", "]");
            for (Pair<String, String> pair : columns) {
                stringJoiner.add(pair.toString());
            }
            LOG.warn("Fail to auto analyze table {}, columns [{}]", table.getName(), stringJoiner.toString());
        }
    }

    protected boolean readyToSample(TableIf table, long rowCount, AnalysisManager manager,
            TableStatsMeta tableStatsStatus, boolean isSample) {
        if (!isSample) {
            return true;
        }
        OlapTable olapTable = table instanceof OlapTable ? (OlapTable) table : null;
        if (olapTable != null
                && olapTable.getRowCountForIndex(olapTable.getBaseIndexId(), true) == TableIf.UNKNOWN_ROW_COUNT) {
            LOG.info("Table {} row count is not fully reported, skip auto analyzing it.", olapTable.getName());
            return false;
        }
        // We don't auto analyze empty table to avoid all 0 stats.
        // Because all 0 is more dangerous than unknown stats when row count report is delayed.
        if (rowCount <= 0) {
            LOG.info("Table {} is empty, remove its old stats and skip auto analyze it.", table.getName());
            // Remove the table's old stats if exists.
            if (tableStatsStatus != null && !tableStatsStatus.isColumnsStatsEmpty()) {
                manager.removeTableStats(table.getId());
                Env.getCurrentEnv().getEditLog().logDeleteTableStats(new TableStatsDeletionLog(table.getId()));
                manager.dropStats(table, null);
            }
            return false;
        }
        return true;
    }

    // If partition changed (partition first loaded, partition dropped and so on), need re-analyze all columns.
    private void appendAllColumns(TableIf table, Set<Pair<String, String>> columns) {
        if (!(table instanceof OlapTable)) {
            return;
        }
        AnalysisManager manager = Env.getServingEnv().getAnalysisManager();
        TableStatsMeta tableStatsStatus = manager.findTableStatsStatus(table.getId());
        if (tableStatsStatus != null && tableStatsStatus.partitionChanged.get()) {
            OlapTable olapTable = (OlapTable) table;
            Set<String> allColumnPairs = olapTable.getSchemaAllIndexes(false).stream()
                    .filter(c -> !StatisticsUtil.isUnsupportedType(c.getType()))
                    .map(Column::getName)
                    .collect(Collectors.toSet());
            columns.addAll(olapTable.getColumnIndexPairs(allColumnPairs));
        }
    }

    protected boolean supportAutoAnalyze(TableIf tableIf) {
        if (tableIf == null) {
            return false;
        }
        return tableIf instanceof OlapTable
                || tableIf instanceof HMSExternalTable
                && ((HMSExternalTable) tableIf).getDlaType().equals(HMSExternalTable.DLAType.HIVE);
    }

    protected AnalysisInfo createAnalyzeJobForTbl(TableIf table, Set<Pair<String, String>> jobColumns,
            JobPriority priority, AnalysisMethod analysisMethod, long rowCount, TableStatsMeta tableStatsStatus,
            long version, AutoAnalyzeMode mode, boolean enablePartition) throws DdlException {
        if (jobColumns == null || jobColumns.isEmpty()) {
            return null;
        }
        long sampleRows = analysisMethod == AnalysisMethod.SAMPLE ? StatisticsUtil.getHugeTableSampleRows() : -1;
        if (mode == AutoAnalyzeMode.SAMPLE && sampleRows <= 0) {
            throw new DdlException("huge_table_default_sample_rows must be positive with auto_analyze_mode=sample");
        }
        LOG.info("Auto analyze table {} row count is {}", table.getName(), rowCount);
        StringJoiner stringJoiner = new StringJoiner(",", "[", "]");
        for (Pair<String, String> pair : jobColumns) {
            stringJoiner.add(pair.toString());
        }
        AnalysisInfo job = new AnalysisInfoBuilder()
                .setJobId(Env.getCurrentEnv().getNextId())
                .setCatalogId(table.getDatabase().getCatalog().getId())
                .setDBId(table.getDatabase().getId())
                .setTblId(table.getId())
                .setColName(stringJoiner.toString())
                .setJobColumns(jobColumns)
                .setAnalysisType(AnalysisInfo.AnalysisType.FUNDAMENTALS)
                .setAnalysisMethod(analysisMethod)
                .setPartitionNames(Collections.emptySet())
                .setForceFull(mode == AutoAnalyzeMode.FULL)
                .setSampleRows(sampleRows)
                .setScheduleType(ScheduleType.AUTOMATIC)
                .setState(AnalysisState.PENDING)
                .setTaskIds(new ArrayList<>())
                .setLastExecTimeInMs(System.currentTimeMillis())
                .setJobType(JobType.SYSTEM)
                .setTblUpdateTime(table.getUpdateTime())
                .setRowCount(rowCount)
                .setUpdateRows(tableStatsStatus == null ? 0 : tableStatsStatus.updatedRows.get())
                .setTableVersion(version)
                .setPriority(priority)
                .setPartitionUpdateRows(tableStatsStatus == null ? null : tableStatsStatus.partitionUpdateRows)
                .setEnablePartition(enablePartition)
                .build();
        job.sampleRepairAllowed = mode == AutoAnalyzeMode.DEFAULT && SampleStatsRepair.supports(table);
        return job;
    }

    // Analysis job created by the system
    @VisibleForTesting
    protected void executeSystemAnalysisJob(AnalysisInfo jobInfo)
            throws DdlException, ExecutionException, InterruptedException {
        Map<Long, BaseAnalysisTask> analysisTasks = new HashMap<>();
        AnalysisManager analysisManager = Env.getCurrentEnv().getAnalysisManager();
        analysisManager.createTaskForEachColumns(jobInfo, analysisTasks, false);
        analysisManager.constructJob(jobInfo, analysisTasks.values());
        analysisManager.registerSysJob(jobInfo, analysisTasks);
        Future<?>[] futures = new Future[analysisTasks.values().size()];
        int i = 0;
        for (BaseAnalysisTask task : analysisTasks.values()) {
            futures[i++] = analysisTaskExecutor.submitTask(task);
        }
        for (Future future : futures) {
            future.get();
        }
    }

    public boolean isReady() {
        return waited;
    }
}
