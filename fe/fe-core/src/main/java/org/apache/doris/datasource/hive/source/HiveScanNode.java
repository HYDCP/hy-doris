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

package org.apache.doris.datasource.hive.source;

import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.common.profile.PlanningDiagnostics;
import org.apache.doris.common.profile.PlanningDiagnostics.ScanWorkerProfile;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.ExternalSplitPreparation;
import org.apache.doris.datasource.FileQueryScanNode;
import org.apache.doris.datasource.FileSplit;
import org.apache.doris.datasource.FileSplitter;
import org.apache.doris.datasource.SplitAssignment;
import org.apache.doris.datasource.TableFormatType;
import org.apache.doris.datasource.hive.AcidInfo;
import org.apache.doris.datasource.hive.AcidInfo.DeleteDeltaInfo;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.datasource.hive.HiveMetaStoreCache;
import org.apache.doris.datasource.hive.HiveMetaStoreCache.FileCacheValue;
import org.apache.doris.datasource.hive.HiveMetaStoreClientHelper;
import org.apache.doris.datasource.hive.HivePartition;
import org.apache.doris.datasource.hive.HiveProperties;
import org.apache.doris.datasource.hive.HiveTransaction;
import org.apache.doris.datasource.hive.source.HiveSplit.HiveSplitCreator;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan.SelectedPartitions;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.PlanningDeadline;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.spi.Split;
import org.apache.doris.statistics.StatisticalType;
import org.apache.doris.thrift.TFileAttributes;
import org.apache.doris.thrift.TFileCompressType;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileTextScanRangeParams;
import org.apache.doris.thrift.TPushAggOp;
import org.apache.doris.thrift.TTableFormatFileDesc;
import org.apache.doris.thrift.TTransactionalHiveDeleteDeltaDesc;
import org.apache.doris.thrift.TTransactionalHiveDesc;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import lombok.Setter;
import org.apache.hadoop.hive.common.ValidWriteIdList;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

public class HiveScanNode extends FileQueryScanNode {
    private static final Logger LOG = LogManager.getLogger(HiveScanNode.class);

    protected final HMSExternalTable hmsTable;
    private HiveTransaction hiveTransaction = null;

    // will only be set in Nereids, for lagency planner, it should be null
    @Setter
    protected SelectedPartitions selectedPartitions = null;

    private boolean partitionInit = false;
    private final AtomicReference<UserException> batchException = new AtomicReference<>(null);
    private List<HivePartition> prunedPartitions;
    private final Semaphore splittersOnFlight = new Semaphore(NUM_SPLITTERS_ON_FLIGHT);
    private final AtomicInteger numSplitsPerPartition = new AtomicInteger(NUM_SPLITS_PER_PARTITION);

    public static final class SplitRequest {
        private final HMSExternalTable table;
        private final HiveMetaStoreCache cache;
        private final long generation;
        private final List<String> partitionNames;
        private final long totalPartitions;
        private final String sample;
        private final boolean countPushdown;
        private final int backendCount;
        private final int parallelism;
        private final int batchThreshold;
        private final long fileSplitSize;

        private SplitRequest(HMSExternalTable table, HiveMetaStoreCache cache, long generation,
                List<String> partitionNames, long totalPartitions, String sample, boolean countPushdown,
                int backendCount, int parallelism, int batchThreshold, long fileSplitSize) {
            this.table = table;
            this.cache = cache;
            this.generation = generation;
            this.partitionNames = partitionNames;
            this.totalPartitions = totalPartitions;
            this.sample = sample;
            this.countPushdown = countPushdown;
            this.backendCount = backendCount;
            this.parallelism = parallelism;
            this.batchThreshold = batchThreshold;
            this.fileSplitSize = fileSplitSize;
        }

        public boolean isCurrent() {
            return generation >= 0 && cache.getScanGeneration() == generation
                    && Env.getCurrentEnv().getExtMetaCacheMgr()
                            .getMetaStoreCacheIfPresent(table.getCatalog().getId()) == cache;
        }

        @Override
        public boolean equals(Object other) {
            if (!(other instanceof SplitRequest)) {
                return false;
            }
            SplitRequest request = (SplitRequest) other;
            return table == request.table && cache == request.cache && generation == request.generation
                    && partitionNames.equals(request.partitionNames) && totalPartitions == request.totalPartitions
                    && sample.equals(request.sample) && countPushdown == request.countPushdown
                    && backendCount == request.backendCount && parallelism == request.parallelism
                    && batchThreshold == request.batchThreshold && fileSplitSize == request.fileSplitSize;
        }

        @Override
        public int hashCode() {
            return Objects.hash(System.identityHashCode(table), System.identityHashCode(cache), generation,
                    partitionNames, totalPartitions, sample, countPushdown, backendCount, parallelism,
                    batchThreshold, fileSplitSize);
        }
    }

    public static final class PreparedSplits implements AutoCloseable {
        private final List<HivePartition> partitions;
        private final long totalPartitions;
        private final List<Split> splits;
        private final HiveSplitBatch batch;

        private PreparedSplits(List<HivePartition> partitions, long totalPartitions, List<Split> splits,
                HiveSplitBatch batch) {
            this.partitions = partitions;
            this.totalPartitions = totalPartitions;
            this.splits = splits;
            this.batch = batch;
        }

        @Override
        public void close() {
            if (batch != null) {
                batch.close();
            }
        }
    }

    private PreparedSplits preparedSplits;

    private boolean skipCheckingAcidVersionFile = false;

    /**
     * * External file scan node for Query Hive table
     * needCheckColumnPriv: Some of ExternalFileScanNode do not need to check column priv
     * eg: s3 tvf
     * These scan nodes do not have corresponding catalog/database/table info, so no need to do priv check
     */
    public HiveScanNode(PlanNodeId id, TupleDescriptor desc, boolean needCheckColumnPriv, SessionVariable sv) {
        this(id, desc, "HIVE_SCAN_NODE", StatisticalType.HIVE_SCAN_NODE, needCheckColumnPriv, sv);
    }

    public HiveScanNode(PlanNodeId id, TupleDescriptor desc, String planNodeName,
            StatisticalType statisticalType, boolean needCheckColumnPriv, SessionVariable sv) {
        super(id, desc, planNodeName, statisticalType, needCheckColumnPriv, sv);
        hmsTable = (HMSExternalTable) desc.getTable();
        brokerName = hmsTable.getCatalog().bindBrokerName();
    }

    @Override
    protected void doInitialize() throws UserException {
        super.doInitialize();

        if (hmsTable.isHiveTransactionalTable()) {
            this.hiveTransaction = new HiveTransaction(DebugUtil.printId(ConnectContext.get().queryId()),
                    ConnectContext.get().getQualifiedUser(), hmsTable, hmsTable.isFullAcidTable());
            Env.getCurrentHiveTransactionMgr().register(hiveTransaction);
            skipCheckingAcidVersionFile = sessionVariable.skipCheckingAcidVersionFile;
        }
    }

    public SplitRequest splitRequest(HiveMetaStoreCache cache, long generation) {
        // Partition names carry Hive's escaped partition values and are independent of planner IDs.
        List<String> partitionNames = selectedPartitions == null ? Collections.emptyList()
                : selectedPartitions.selectedPartitions.keySet().stream().sorted().collect(Collectors.toList());
        long totalPartitions = selectedPartitions == null ? 0 : selectedPartitions.totalPartitionNum;
        String sample = tableSample == null ? ""
                : tableSample.getSampleValue() + "/" + tableSample.isPercent() + "/" + tableSample.getSeek();
        return new SplitRequest(hmsTable, cache, generation, partitionNames, totalPartitions, sample,
                getPushDownAggNoGroupingOp() == TPushAggOp.COUNT,
                backendPolicy.numBackends(), sessionVariable.getParallelExecInstanceNum(),
                sessionVariable.getNumPartitionsInBatchMode(), sessionVariable.getFileSplitSize());
    }

    public PreparedSplits prepareSplits(SplitRequest request) throws UserException {
        ConnectContext context = ConnectContext.get();
        PlanningDeadline deadline = PlanningDeadline.forContext(context);
        ScanWorkerProfile profile = PlanningDiagnostics.captureScanWorkerProfile(context, splitTarget());
        Optional<MvccSnapshot> snapshot = MvccUtil.getSnapshotFromContext(hmsTable);
        SelectedPartitions selection = selectedPartitions;
        LoadedPartitions loaded = ExternalSplitPreparation.run(deadline,
                () -> profile.measure("hive_get_partition_details", "outside_lock",
                        () -> loadPartitions(hmsTable, request.cache, snapshot, selection)));
        recordGetPartitionsFinishTime(context);
        List<HivePartition> partitions = loaded.partitions;
        String bindBrokerName = hmsTable.getCatalog().bindBrokerName();
        if (isBatchScan(partitions, request.batchThreshold)) {
            Executor executor = Env.getCurrentEnv().getExtMetaCacheMgr().getScheduleExecutor();
            HiveSplitBatch batch = new HiveSplitBatch(partitions, executor, NUM_SPLITTERS_ON_FLIGHT,
                    partition -> splitFiles(request.cache, Collections.singletonList(partition),
                            bindBrokerName, request.backendCount, "async", profile));
            boolean prepared = false;
            try {
                ExternalSplitPreparation.run(deadline,
                        () -> profile.measure("hive_wait_first_split", "outside_lock", () -> {
                            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline.remainingNanos());
                            // Account for time spent loading partitions and waiting for a worker.
                            batch.prepare(Math.min(30_000L, Math.max(1L, remainingMs)), () -> false);
                            return null;
                        }));
                prepared = true;
                return new PreparedSplits(partitions, loaded.total, null, batch);
            } finally {
                if (!prepared) {
                    batch.close();
                }
            }
        }
        List<Split> splits = ExternalSplitPreparation.run(deadline, () -> splitFiles(request.cache, partitions,
                bindBrokerName, request.backendCount, "outside_lock", profile));
        return new PreparedSplits(partitions, loaded.total, splits, null);
    }

    public void usePreparedSplits(PreparedSplits prepared) {
        preparedSplits = prepared;
        partitionInit = true;
        prunedPartitions = prepared.partitions;
        totalPartitionNum = prepared.totalPartitions;
        selectedPartitionNum = prunedPartitions.size();
    }

    @Override
    public void finalizeForNereids() throws UserException {
        try {
            super.finalizeForNereids();
        } finally {
            // The scan ranges own the converted splits, and the assignment owns a running batch.
            preparedSplits = null;
        }
    }

    @Override
    protected void initializeSplitAssignment(SplitAssignment assignment) throws UserException {
        if (preparedSplits == null) {
            measureSplit("hive_wait_first_split", "in_lock", () -> {
                super.initializeSplitAssignment(assignment);
                return null;
            });
            return;
        }
        HiveSplitBatch batch = preparedSplits.batch;
        assignment.addCloseable(batch);
        List<Split> first = batch.firstBatch();
        if (first != null) {
            numSplitsPerPartition.accumulateAndGet(first.size(), Math::max);
        }
        assignment.initPrepared(first == null ? null : first.get(0));
    }

    private void streamPreparedSplits(SplitAssignment assignment, HiveSplitBatch batch) {
        CompletableFuture.runAsync(() -> {
            try {
                List<Split> splits = batch.firstBatch();
                while (splits != null && assignment.needMoreSplit()) {
                    numSplitsPerPartition.accumulateAndGet(splits.size(), Math::max);
                    assignment.addToQueue(splits);
                    splits = assignment.needMoreSplit() ? batch.nextBatch() : null;
                }
            } catch (Exception e) {
                if (assignment.needMoreSplit()) {
                    assignment.setException(new UserException("Failed to stream prepared Hive splits", e));
                }
            } finally {
                batch.close();
                assignment.finishSchedule();
            }
        });
    }

    private <T, E extends Exception> T measureSplit(String operation, String path,
            PlanningDiagnostics.ScanAction<T, E> action) throws E {
        return PlanningDiagnostics.scanOperation(ConnectContext.get(), operation,
                this::splitTarget, path, action);
    }

    private String splitTarget() {
        return hmsTable.getNameWithFullQualifiers() + " [scan " + getId().asInt() + "]";
    }

    protected List<HivePartition> getPartitions() throws AnalysisException {
        return measureSplit("hive_get_partition_details", "in_lock", this::loadPartitions);
    }

    private static final class LoadedPartitions {
        private final List<HivePartition> partitions;
        private final long total;

        private LoadedPartitions(List<HivePartition> partitions, long total) {
            this.partitions = partitions;
            this.total = total;
        }
    }

    private List<HivePartition> loadPartitions() throws AnalysisException {
        HiveMetaStoreCache cache = Env.getCurrentEnv().getExtMetaCacheMgr()
                .getMetaStoreCache((HMSExternalCatalog) hmsTable.getCatalog());
        LoadedPartitions loaded = loadPartitions(hmsTable, cache, MvccUtil.getSnapshotFromContext(hmsTable),
                selectedPartitions);
        this.totalPartitionNum = loaded.total;
        this.selectedPartitionNum = loaded.partitions.size();
        recordGetPartitionsFinishTime(ConnectContext.get());
        return loaded.partitions;
    }

    private static void recordGetPartitionsFinishTime(ConnectContext context) {
        if (context != null && context.getExecutor() != null) {
            context.getExecutor().getSummaryProfile().setGetPartitionsFinishTime();
        }
    }

    private static LoadedPartitions loadPartitions(HMSExternalTable table, HiveMetaStoreCache cache,
            Optional<MvccSnapshot> snapshot, SelectedPartitions selected) throws AnalysisException {
        if (table.getPartitionColumnTypes(snapshot).isEmpty()) {
            Table remoteTable = table.getRemoteTable();
            HivePartition dummyPartition = new HivePartition(table.getOrBuildNameMapping(), true,
                    remoteTable.getSd().getInputFormat(), remoteTable.getSd().getLocation(), null, Maps.newHashMap());
            return new LoadedPartitions(Collections.singletonList(dummyPartition), 1);
        }
        // Nereids has already selected the partitions to scan.
        if (selected == null) {
            throw new AnalysisException("Should use Nereids to prune partitions. "
                    + "set enable_fallback_to_original_planner=false and try again");
        }
        Collection<PartitionItem> partitionItems = Preconditions.checkNotNull(selected.selectedPartitions).values();
        List<List<String>> partitionValues = Lists.newArrayListWithCapacity(partitionItems.size());
        for (PartitionItem item : partitionItems) {
            partitionValues.add(((ListPartitionItem) item).getItems().get(0).getPartitionValuesAsStringListForHive());
        }
        return new LoadedPartitions(cache.getAllPartitionsWithCache(table, partitionValues),
                selected.totalPartitionNum);
    }

    @Override
    public List<Split> getSplits(int numBackends) throws UserException {
        if (preparedSplits != null) {
            return preparedSplits.splits;
        }
        long start = System.currentTimeMillis();
        try {
            if (!partitionInit) {
                prunedPartitions = getPartitions();
                partitionInit = true;
            }
            HiveMetaStoreCache cache = Env.getCurrentEnv().getExtMetaCacheMgr()
                    .getMetaStoreCache((HMSExternalCatalog) hmsTable.getCatalog());
            String bindBrokerName = hmsTable.getCatalog().bindBrokerName();
            List<Split> allFiles = splitFiles(cache, prunedPartitions, bindBrokerName, numBackends, "in_lock", null);
            if (ConnectContext.get().getExecutor() != null) {
                ConnectContext.get().getExecutor().getSummaryProfile().setGetPartitionFilesFinishTime();
            }
            if (LOG.isDebugEnabled()) {
                LOG.debug("get #{} files for table: {}.{}, cost: {} ms",
                        allFiles.size(), hmsTable.getDbName(), hmsTable.getName(),
                        (System.currentTimeMillis() - start));
            }
            return allFiles;
        } catch (Throwable t) {
            LOG.warn("get file split failed for table: {}", hmsTable.getName(), t);
            throw new UserException(
                "get file split failed for table: " + hmsTable.getName() + ", err: " + Util.getRootCauseMessage(t),
                t);
        }
    }

    @Override
    public void startSplit(int numBackends) {
        if (preparedSplits != null) {
            streamPreparedSplits(splitAssignment, preparedSplits.batch);
            return;
        }
        if (prunedPartitions.isEmpty()) {
            splitAssignment.finishSchedule();
            return;
        }
        HiveMetaStoreCache cache = Env.getCurrentEnv().getExtMetaCacheMgr()
                .getMetaStoreCache((HMSExternalCatalog) hmsTable.getCatalog());
        Executor scheduleExecutor = Env.getCurrentEnv().getExtMetaCacheMgr().getScheduleExecutor();
        ScanWorkerProfile profile = PlanningDiagnostics.captureScanWorkerProfile(ConnectContext.get(), splitTarget());
        String bindBrokerName = hmsTable.getCatalog().bindBrokerName();
        AtomicInteger numFinishedPartitions = new AtomicInteger(0);
        CompletableFuture.runAsync(() -> {
            for (HivePartition partition : prunedPartitions) {
                if (batchException.get() != null || splitAssignment.isStop()) {
                    break;
                }
                try {
                    splittersOnFlight.acquire();
                    CompletableFuture.runAsync(() -> {
                        try {
                            List<Split> allFiles = splitFiles(cache, Collections.singletonList(partition),
                                    bindBrokerName, numBackends, "async", profile);
                            if (allFiles.size() > numSplitsPerPartition.get()) {
                                numSplitsPerPartition.set(allFiles.size());
                            }
                            if (splitAssignment.needMoreSplit()) {
                                splitAssignment.addToQueue(allFiles);
                            }
                        } catch (Exception e) {
                            batchException.set(new UserException(e.getMessage(), e));
                        } finally {
                            splittersOnFlight.release();
                            if (batchException.get() != null) {
                                splitAssignment.setException(batchException.get());
                            }
                            if (numFinishedPartitions.incrementAndGet() == prunedPartitions.size()) {
                                splitAssignment.finishSchedule();
                            }
                        }
                    }, scheduleExecutor);
                } catch (Exception e) {
                    // When submitting a task, an exception will be thrown if the task pool(scheduleExecutor) is full
                    batchException.set(new UserException(e.getMessage(), e));
                    break;
                }
            }
            if (batchException.get() != null) {
                splitAssignment.setException(batchException.get());
            }
        });
    }

    @Override
    public boolean isBatchMode() {
        if (preparedSplits != null) {
            return preparedSplits.batch != null;
        }
        if (!partitionInit) {
            try {
                prunedPartitions = getPartitions();
            } catch (Exception e) {
                return false;
            }
            partitionInit = true;
        }
        return isBatchScan(prunedPartitions, sessionVariable.getNumPartitionsInBatchMode());
    }

    private static boolean isBatchScan(List<HivePartition> partitions, int threshold) {
        return threshold >= 0 && partitions.size() >= threshold;
    }

    @Override
    public int numApproximateSplits() {
        return numSplitsPerPartition.get() * prunedPartitions.size();
    }

    private List<Split> splitFiles(HiveMetaStoreCache cache, List<HivePartition> partitions, String bindBrokerName,
            int numBackends, String path, ScanWorkerProfile profile) throws IOException, UserException {
        PlanningDiagnostics.ScanAction<List<Split>, Exception> action = () -> {
            List<Split> splits = new ArrayList<>();
            getFileSplitByPartitions(cache, partitions, splits, bindBrokerName, numBackends, path, profile);
            return splits;
        };
        try {
            return profile == null ? measureSplit("hive_generate_splits", path, action)
                    : profile.measure("hive_generate_splits", path, action);
        } catch (IOException | UserException | RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new UserException("Failed to generate Hive splits", e);
        }
    }

    private void getFileSplitByPartitions(HiveMetaStoreCache cache, List<HivePartition> partitions,
            List<Split> allFiles, String bindBrokerName, int numBackends, String path, ScanWorkerProfile profile)
            throws IOException, UserException {
        List<FileCacheValue> fileCaches;
        if (hiveTransaction != null) {
            try {
                fileCaches = getFileSplitByTransaction(cache, partitions, bindBrokerName);
            } catch (Exception e) {
                // Release shared load (getValidWriteIds acquire Lock).
                // If no exception is throw, the lock will be released when `finalizeQuery()`.
                // TODO: merge HMSTransaction,HiveTransaction, HiveTransactionMgr,HiveTransactionManager
                // and redesign the logic of this code.
                Env.getCurrentHiveTransactionMgr().deregister(hiveTransaction.getQueryId());
                throw e;
            }
        } else {
            boolean withCache = Config.max_external_file_cache_num > 0;
            PlanningDiagnostics.ScanAction<List<FileCacheValue>, RuntimeException> listFiles =
                    () -> cache.getFilesByPartitions(partitions, withCache, partitions.size() > 1);
            fileCaches = profile == null ? measureSplit("hive_list_files", path, listFiles)
                    : profile.measure("hive_list_files", path, listFiles);
        }
        if (tableSample != null) {
            List<HiveMetaStoreCache.HiveFileStatus> hiveFileStatuses = selectFiles(fileCaches);
            splitAllFiles(allFiles, hiveFileStatuses);
            return;
        }

        /**
         * If the push down aggregation operator is COUNT,
         * we don't need to split the file because for parquet/orc format, only metadata is read.
         * If we split the file, we will read metadata of a file multiple times, which is not efficient.
         *
         * - Hive Full Acid Transactional Table may need merge on read, so do not apply this optimization.
         * - If the file format is not parquet/orc, eg, text, we need to split the file to increase the parallelism.
         */
        boolean needSplit = true;
        if (getPushDownAggNoGroupingOp() == TPushAggOp.COUNT
                && !(hmsTable.isHiveTransactionalTable() && hmsTable.isFullAcidTable())) {
            int totalFileNum = 0;
            for (FileCacheValue fileCacheValue : fileCaches) {
                if (fileCacheValue.getFiles() != null) {
                    totalFileNum += fileCacheValue.getFiles().size();
                }
            }
            int parallelNum = sessionVariable.getParallelExecInstanceNum();
            needSplit = FileSplitter.needSplitForCountPushdown(parallelNum, numBackends, totalFileNum);
        }
        for (HiveMetaStoreCache.FileCacheValue fileCacheValue : fileCaches) {
            if (fileCacheValue.getFiles() != null) {
                boolean isSplittable = fileCacheValue.isSplittable();
                for (HiveMetaStoreCache.HiveFileStatus status : fileCacheValue.getFiles()) {
                    allFiles.addAll(FileSplitter.splitFile(status.getPath(),
                            // set block size to Long.MAX_VALUE to avoid splitting the file.
                            getRealFileSplitSize(needSplit ? status.getBlockSize() : Long.MAX_VALUE),
                            status.getBlockLocations(), status.getLength(), status.getModificationTime(),
                            isSplittable, fileCacheValue.getPartitionValues(),
                            new HiveSplitCreator(fileCacheValue.getAcidInfo())));
                }
            }
        }
    }

    private void splitAllFiles(List<Split> allFiles,
                               List<HiveMetaStoreCache.HiveFileStatus> hiveFileStatuses) throws IOException {
        for (HiveMetaStoreCache.HiveFileStatus status : hiveFileStatuses) {
            allFiles.addAll(FileSplitter.splitFile(status.getPath(), getRealFileSplitSize(status.getBlockSize()),
                    status.getBlockLocations(), status.getLength(), status.getModificationTime(),
                    status.isSplittable(), status.getPartitionValues(),
                    new HiveSplitCreator(status.getAcidInfo())));
        }
    }

    private List<HiveMetaStoreCache.HiveFileStatus> selectFiles(List<FileCacheValue> inputCacheValue) {
        List<HiveMetaStoreCache.HiveFileStatus> fileList = Lists.newArrayList();
        long totalSize = 0;
        for (FileCacheValue value : inputCacheValue) {
            for (HiveMetaStoreCache.HiveFileStatus file : value.getFiles()) {
                file.setSplittable(value.isSplittable());
                file.setPartitionValues(value.getPartitionValues());
                file.setAcidInfo(value.getAcidInfo());
                fileList.add(file);
                totalSize += file.getLength();
            }
        }
        long sampleSize = 0;
        if (tableSample.isPercent()) {
            sampleSize = totalSize * tableSample.getSampleValue() / 100;
        } else {
            long estimatedRowSize = 0;
            for (Column column : hmsTable.getFullSchema()) {
                estimatedRowSize += column.getDataType().getSlotSize();
            }
            sampleSize = estimatedRowSize * tableSample.getSampleValue();
        }
        long selectedSize = 0;
        Collections.shuffle(fileList, new Random(tableSample.getSeek()));
        int index = 0;
        for (HiveMetaStoreCache.HiveFileStatus file : fileList) {
            selectedSize += file.getLength();
            index += 1;
            if (selectedSize >= sampleSize) {
                break;
            }
        }
        return fileList.subList(0, index);
    }

    private List<FileCacheValue> getFileSplitByTransaction(HiveMetaStoreCache cache, List<HivePartition> partitions,
                                                           String bindBrokerName) {
        for (HivePartition partition : partitions) {
            if (partition.getPartitionValues() == null || partition.getPartitionValues().isEmpty()) {
                // this is unpartitioned table.
                continue;
            }
            hiveTransaction.addPartition(partition.getPartitionName(hmsTable.getPartitionColumns()));
        }
        ValidWriteIdList validWriteIds = hiveTransaction.getValidWriteIds(
                ((HMSExternalCatalog) hmsTable.getCatalog()).getClient());
        return cache.getFilesByTransaction(partitions, validWriteIds,
            hiveTransaction.isFullAcid(), skipCheckingAcidVersionFile, hmsTable.getId());
    }

    @Override
    public List<String> getPathPartitionKeys() {
        return hmsTable.getRemoteTable().getPartitionKeys().stream()
                .map(FieldSchema::getName).filter(partitionKey -> !"".equals(partitionKey))
                .map(String::toLowerCase).collect(Collectors.toList());
    }

    @Override
    public TableIf getTargetTable() {
        return hmsTable;
    }

    @Override
    public TFileFormatType getFileFormatType() throws UserException {
        TFileFormatType type = null;
        Table table = hmsTable.getRemoteTable();
        String inputFormatName = table.getSd().getInputFormat();
        String hiveFormat = HiveMetaStoreClientHelper.HiveFileFormat.getFormat(inputFormatName);
        if (hiveFormat.equals(HiveMetaStoreClientHelper.HiveFileFormat.PARQUET.getDesc())) {
            type = TFileFormatType.FORMAT_PARQUET;
        } else if (hiveFormat.equals(HiveMetaStoreClientHelper.HiveFileFormat.ORC.getDesc())) {
            type = TFileFormatType.FORMAT_ORC;
        } else if (hiveFormat.equals(HiveMetaStoreClientHelper.HiveFileFormat.TEXT_FILE.getDesc())) {
            String serDeLib = table.getSd().getSerdeInfo().getSerializationLib();
            if (serDeLib.equals(HiveMetaStoreClientHelper.HIVE_JSON_SERDE)
                    || serDeLib.equals(HiveMetaStoreClientHelper.LEGACY_HIVE_JSON_SERDE)) {
                type = TFileFormatType.FORMAT_JSON;
            } else if (serDeLib.equals(HiveMetaStoreClientHelper.OPENX_JSON_SERDE)) {
                if (!sessionVariable.isReadHiveJsonInOneColumn()) {
                    type = TFileFormatType.FORMAT_JSON;
                } else if (sessionVariable.isReadHiveJsonInOneColumn()
                        && hmsTable.firstColumnIsString()) {
                    type = TFileFormatType.FORMAT_CSV_PLAIN;
                } else {
                    throw new UserException("You set read_hive_json_in_one_column = true, but the first column of "
                            + "table " + hmsTable.getName()
                            + " is not a string column.");
                }
            } else if (serDeLib.equals(HiveMetaStoreClientHelper.HIVE_TEXT_SERDE)) {
                type = TFileFormatType.FORMAT_TEXT;
            } else if (serDeLib.equals(HiveMetaStoreClientHelper.HIVE_OPEN_CSV_SERDE)) {
                type = TFileFormatType.FORMAT_CSV_PLAIN;
            } else if (serDeLib.equals(HiveMetaStoreClientHelper.HIVE_MULTI_DELIMIT_SERDE)) {
                type = TFileFormatType.FORMAT_TEXT;
            } else {
                throw new UserException("Unsupported hive table serde: " + serDeLib);
            }
        }
        return type;
    }


    @Override
    protected void setScanParams(TFileRangeDesc rangeDesc, Split split) {
        if (split instanceof  HiveSplit) {
            HiveSplit hiveSplit = (HiveSplit) split;
            if (hiveSplit.isACID()) {
                hiveSplit.setTableFormatType(TableFormatType.TRANSACTIONAL_HIVE);
                TTableFormatFileDesc tableFormatFileDesc = new TTableFormatFileDesc();
                tableFormatFileDesc.setTableFormatType(hiveSplit.getTableFormatType().value());
                AcidInfo acidInfo = (AcidInfo) hiveSplit.getInfo();
                TTransactionalHiveDesc transactionalHiveDesc = new TTransactionalHiveDesc();
                transactionalHiveDesc.setPartition(acidInfo.getPartitionLocation());
                List<TTransactionalHiveDeleteDeltaDesc> deleteDeltaDescs = new ArrayList<>();
                for (DeleteDeltaInfo deleteDeltaInfo : acidInfo.getDeleteDeltas()) {
                    TTransactionalHiveDeleteDeltaDesc deleteDeltaDesc = new TTransactionalHiveDeleteDeltaDesc();
                    deleteDeltaDesc.setDirectoryLocation(deleteDeltaInfo.getDirectoryLocation());
                    deleteDeltaDesc.setFileNames(deleteDeltaInfo.getFileNames());
                    deleteDeltaDescs.add(deleteDeltaDesc);
                }
                transactionalHiveDesc.setDeleteDeltas(deleteDeltaDescs);
                tableFormatFileDesc.setTransactionalHiveParams(transactionalHiveDesc);
                tableFormatFileDesc.setTableLevelRowCount(-1);
                rangeDesc.setTableFormatParams(tableFormatFileDesc);
            } else {
                TTableFormatFileDesc tableFormatFileDesc = new TTableFormatFileDesc();
                tableFormatFileDesc.setTableFormatType(TableFormatType.HIVE.value());
                tableFormatFileDesc.setTableLevelRowCount(-1);
                rangeDesc.setTableFormatParams(tableFormatFileDesc);
            }
        }
    }

    @Override
    protected Map<String, String> getLocationProperties() {
        return hmsTable.getBackendStorageProperties();
    }

    @Override
    protected TFileAttributes getFileAttributes() throws UserException {
        TFileAttributes fileAttributes = new TFileAttributes();
        Table table = hmsTable.getRemoteTable();
        // set skip header count
        // TODO: support skip footer count
        fileAttributes.setSkipLines(HiveProperties.getSkipHeaderCount(table));
        String serDeLib = table.getSd().getSerdeInfo().getSerializationLib();
        if (serDeLib.equals(HiveMetaStoreClientHelper.HIVE_TEXT_SERDE)
                || serDeLib.equals(HiveMetaStoreClientHelper.HIVE_MULTI_DELIMIT_SERDE)) {
            TFileTextScanRangeParams textParams = new TFileTextScanRangeParams();
            // set properties of LazySimpleSerDe and MultiDelimitSerDe
            // 1. set column separator (MultiDelimitSerDe supports multi-character delimiters)
            boolean supportMultiChar = serDeLib.equals(HiveMetaStoreClientHelper.HIVE_MULTI_DELIMIT_SERDE);
            textParams.setColumnSeparator(HiveProperties.getFieldDelimiter(table, supportMultiChar));
            // 2. set line delimiter
            textParams.setLineDelimiter(HiveProperties.getLineDelimiter(table));
            // 3. set mapkv delimiter
            textParams.setMapkvDelimiter(HiveProperties.getMapKvDelimiter(table));
            // 4. set collection delimiter
            textParams.setCollectionDelimiter(HiveProperties.getCollectionDelimiter(table));
            // 5. set escape delimiter
            HiveProperties.getEscapeDelimiter(table).ifPresent(d -> textParams.setEscape(d.getBytes()[0]));
            // 6. set null format
            textParams.setNullFormat(HiveProperties.getNullFormat(table));
            fileAttributes.setTextParams(textParams);
            fileAttributes.setHeaderType("");
            fileAttributes.setEnableTextValidateUtf8(
                    sessionVariable.enableTextValidateUtf8);
        } else if (serDeLib.equals(HiveMetaStoreClientHelper.HIVE_OPEN_CSV_SERDE)) {
            TFileTextScanRangeParams textParams = new TFileTextScanRangeParams();
            // set set properties of OpenCSVSerde
            // 1. set column separator
            textParams.setColumnSeparator(HiveProperties.getSeparatorChar(table));
            // 2. set line delimiter
            textParams.setLineDelimiter(HiveProperties.getLineDelimiter(table));
            // 3. set enclose char
            textParams.setEnclose(HiveProperties.getQuoteChar(table).getBytes()[0]);
            // 4. set escape char
            textParams.setEscape(HiveProperties.getEscapeChar(table).getBytes()[0]);
            // 5. set null format with empty string to make csv reader not use "\\N" to represent null
            textParams.setNullFormat("");
            fileAttributes.setTextParams(textParams);
            fileAttributes.setHeaderType("");
            if (textParams.isSetEnclose()) {
                fileAttributes.setTrimDoubleQuotes(true);
            }
            fileAttributes.setEnableTextValidateUtf8(
                    sessionVariable.enableTextValidateUtf8);
        } else if (serDeLib.equals(HiveMetaStoreClientHelper.HIVE_JSON_SERDE)) {
            TFileTextScanRangeParams textParams = new TFileTextScanRangeParams();
            textParams.setColumnSeparator("\t");
            textParams.setLineDelimiter("\n");
            fileAttributes.setTextParams(textParams);

            fileAttributes.setJsonpaths("");
            fileAttributes.setJsonRoot("");
            fileAttributes.setNumAsString(true);
            fileAttributes.setFuzzyParse(false);
            fileAttributes.setReadJsonByLine(true);
            fileAttributes.setStripOuterArray(false);
            fileAttributes.setHeaderType("");
        } else if (serDeLib.equals(HiveMetaStoreClientHelper.OPENX_JSON_SERDE)) {
            if (!sessionVariable.isReadHiveJsonInOneColumn()) {
                TFileTextScanRangeParams textParams = new TFileTextScanRangeParams();
                textParams.setColumnSeparator("\t");
                textParams.setLineDelimiter("\n");
                fileAttributes.setTextParams(textParams);

                fileAttributes.setJsonpaths("");
                fileAttributes.setJsonRoot("");
                fileAttributes.setNumAsString(true);
                fileAttributes.setFuzzyParse(false);
                fileAttributes.setReadJsonByLine(true);
                fileAttributes.setStripOuterArray(false);
                fileAttributes.setHeaderType("");

                fileAttributes.setOpenxJsonIgnoreMalformed(
                        Boolean.parseBoolean(HiveProperties.getOpenxJsonIgnoreMalformed(table)));
            } else if (sessionVariable.isReadHiveJsonInOneColumn()
                    && hmsTable.firstColumnIsString()) {
                TFileTextScanRangeParams textParams = new TFileTextScanRangeParams();
                textParams.setLineDelimiter("\n");
                textParams.setColumnSeparator("\n");
                //First, perform row splitting according to `\n`. When performing column splitting,
                // since there is no `\n`, only one column of data will be generated.
                fileAttributes.setTextParams(textParams);
                fileAttributes.setHeaderType("");
            } else {
                throw new UserException("You set read_hive_json_in_one_column = true, but the first column of table "
                        + hmsTable.getName()
                        + " is not a string column.");
            }
        } else {
            throw new UserException(
                    "unsupported hive table serde: " + serDeLib);
        }

        return fileAttributes;
    }

    @Override
    public boolean pushDownAggNoGrouping(FunctionCallExpr aggExpr) {

        String aggFunctionName = aggExpr.getFnName().getFunction();
        return aggFunctionName.equalsIgnoreCase("COUNT");
    }

    @Override
    public boolean pushDownAggNoGroupingCheckCol(FunctionCallExpr aggExpr, Column col) {
        return !col.isAllowNull();
    }

    @Override
    protected TFileCompressType getFileCompressType(FileSplit fileSplit) throws UserException {
        TFileCompressType compressType = super.getFileCompressType(fileSplit);
        // hadoop use lz4 blocked codec
        if (compressType == TFileCompressType.LZ4FRAME) {
            compressType = TFileCompressType.LZ4BLOCK;
        }
        return compressType;
    }
}


