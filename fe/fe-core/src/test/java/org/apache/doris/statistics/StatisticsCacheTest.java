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

import org.apache.doris.catalog.Env;
import org.apache.doris.common.ClientPool;
import org.apache.doris.common.GenericPool;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.system.Frontend;
import org.apache.doris.system.SystemInfoService.HostInfo;
import org.apache.doris.thrift.FrontendService;
import org.apache.doris.thrift.TInvalidateFollowerStatsCacheRequest;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.utframe.UtFrameUtils;

import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import mockit.Mock;
import mockit.MockUp;
import org.apache.thrift.TApplicationException;
import org.apache.thrift.transport.TTransportException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;

public class StatisticsCacheTest {

    private ConnectContext ctx;

    @BeforeEach
    public void setUp() throws Exception {
        if (ConnectContext.get() == null) {
            ctx = UtFrameUtils.createDefaultCtx();
        } else {
            ctx = ConnectContext.get();
        }
    }

    @Test
    public void testCatalogFailureInvalidatesOnlyRequestedKeysIncludingPendingLoads() {
        StatisticsCache cache = new StatisticsCache();
        AsyncLoadingCache<StatisticsCacheKey, ?> columns = Deencapsulation.getField(cache, "columnStatisticsCache");
        AsyncLoadingCache<PartitionColumnStatisticCacheKey, ?> partitions =
                Deencapsulation.getField(cache, "partitionColumnStatisticCache");
        cache.updateColStatsCache(1, 2, 3, -1, "c1", ColumnStatistic.UNKNOWN);
        cache.updateColStatsCache(1, 2, 3, -1, "c2", ColumnStatistic.UNKNOWN);
        cache.updatePartitionColStatsCache(1, 2, 3, -1, "p1", "c1", PartitionColumnStatistic.UNKNOWN);
        cache.updatePartitionColStatsCache(1, 2, 4, -1, "p1", "c1", PartitionColumnStatistic.UNKNOWN);
        PartitionColumnStatisticCacheKey pending = new PartitionColumnStatisticCacheKey(1, 2, 3, -1, "p2", "c1");
        partitions.put(pending, new CompletableFuture<>());

        cache.invalidateByKey(1, 2, 3, Collections.singleton("c1"), Collections.singleton("p1"));
        Assertions.assertEquals(2, columns.asMap().size());
        Assertions.assertEquals(2, partitions.asMap().size());
        Assertions.assertTrue(partitions.asMap().containsKey(pending));

        cache.invalidateByKey(1, 2, 3, Collections.singleton("c1"), null);
        Assertions.assertEquals(Collections.singleton(new StatisticsCacheKey(1, 2, 3, -1, "c2")),
                columns.asMap().keySet());
        Assertions.assertEquals(Collections.singleton(new PartitionColumnStatisticCacheKey(1, 2, 4, -1, "p1", "c1")),
                partitions.asMap().keySet());
    }

    @Test
    public void testOrderedInvalidationLeavesReplayedMetadataUntouched() throws Exception {
        AnalysisManager manager = Mockito.mock(AnalysisManager.class);
        TableStatsMeta replayed = new TableStatsMeta();
        Mockito.when(manager.findTableStatsStatus(3)).thenReturn(replayed);
        new MockUp<Env>() {
            @Mock
            public AnalysisManager getAnalysisManager() {
                return manager;
            }
        };
        FrontendServiceImpl frontend = new FrontendServiceImpl(null);
        TInvalidateFollowerStatsCacheRequest request = new TInvalidateFollowerStatsCacheRequest();
        request.key = GsonUtils.GSON.toJson(new InvalidateStatsTarget(1, 2, 3, null, null));
        frontend.invalidateStatsCache(request);
        Mockito.verify(manager).invalidateLocalStats(1, 2, 3, null, null, null);

        request.key = "{\"catalogId\":1,\"dbId\":2,\"tableId\":3}";
        frontend.invalidateStatsCache(request);
        Mockito.verify(manager).invalidateLocalStats(1, 2, 3, null, replayed, null);
    }

    @Test
    public void testRejectedFollowerUpdatesCompleteInOrderAndReleaseSlots() {
        StatisticsCache cache = new StatisticsCache();
        ThreadPoolExecutor executor = Deencapsulation.getField(cache, "followerUpdateExecutor");
        Semaphore slots = Deencapsulation.getField(cache, "asyncFollowerSlots");
        Map<?, ?> pending = Deencapsulation.getField(cache, "followerUpdates");
        int capacity = slots.availablePermits();
        executor.shutdown();

        List<String> delivered = new ArrayList<>();
        cache.orderFollowerUpdate(1, () -> delivered.add("direct")).dispatch();
        Assertions.assertEquals(Collections.singletonList("direct"), delivered);
        Assertions.assertEquals(capacity, slots.availablePermits());
        Assertions.assertTrue(pending.isEmpty());

        StatisticsCache.FollowerUpdate previous = cache.orderFollowerUpdate(1, () -> delivered.add("previous"));
        cache.orderFollowerUpdate(1, () -> delivered.add("deferred")).dispatch();
        Assertions.assertEquals(Collections.singletonList("direct"), delivered);
        Assertions.assertEquals(capacity - 1, slots.availablePermits());

        previous.run();
        Assertions.assertEquals(Arrays.asList("direct", "previous", "deferred"), delivered);
        Assertions.assertEquals(capacity, slots.availablePermits());
        Assertions.assertTrue(pending.isEmpty());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testColumnStatsBatchSkipsOnlyFollowersWithBrokenConnections() throws Exception {
        Frontend unavailable = new Frontend(FrontendNodeType.FOLLOWER, "unavailable", "unavailable", 9010);
        Frontend disconnected = new Frontend(FrontendNodeType.FOLLOWER, "disconnected", "disconnected", 9010);
        Frontend reachable = new Frontend(FrontendNodeType.FOLLOWER, "reachable", "reachable", 9010);
        new MockUp<Env>() {
            @Mock
            public HostInfo getSelfNode() {
                return new HostInfo("master", 9010);
            }

            @Mock
            public List<Frontend> getFrontends(FrontendNodeType nodeType) {
                return Arrays.asList(unavailable, disconnected, reachable);
            }
        };

        GenericPool<FrontendService.Client> pool = Mockito.mock(GenericPool.class);
        TNetworkAddress unavailableAddress = new TNetworkAddress(unavailable.getHost(), unavailable.getRpcPort());
        TNetworkAddress disconnectedAddress =
                new TNetworkAddress(disconnected.getHost(), disconnected.getRpcPort());
        TNetworkAddress reachableAddress = new TNetworkAddress(reachable.getHost(), reachable.getRpcPort());
        FrontendService.Client disconnectedClient = Mockito.mock(FrontendService.Client.class);
        FrontendService.Client reachableClient = Mockito.mock(FrontendService.Client.class);
        Mockito.when(pool.borrowObject(unavailableAddress))
                .thenThrow(new TTransportException(TTransportException.NOT_OPEN, "connection refused"));
        Mockito.when(pool.borrowObject(disconnectedAddress)).thenReturn(disconnectedClient);
        Mockito.when(disconnectedClient.updateStatsCache(Mockito.any()))
                .thenThrow(new TTransportException(TTransportException.TIMED_OUT, "read timed out"));
        Mockito.when(pool.borrowObject(reachableAddress)).thenReturn(reachableClient);
        Mockito.when(reachableClient.updateStatsCache(Mockito.any()))
                .thenThrow(new TApplicationException(TApplicationException.INTERNAL_ERROR, "invalid column"))
                .thenReturn(new TStatus(TStatusCode.OK));

        GenericPool<FrontendService.Client> originalPool = ClientPool.frontendPool;
        try {
            ClientPool.frontendPool = pool;
            StatisticsCache cache = new StatisticsCache();
            ColStatsData first = new ColStatsData(new StatsId("first", 1, 2, 3, -1, "first", null));
            ColStatsData second = new ColStatsData(new StatsId("second", 1, 2, 3, -1, "second", null));
            cache.sendColumnStatsToFollowers(Arrays.asList(first, second));
        } finally {
            ClientPool.frontendPool = originalPool;
        }

        Mockito.verify(pool).borrowObject(unavailableAddress);
        Mockito.verify(pool).borrowObject(disconnectedAddress);
        Mockito.verify(disconnectedClient).updateStatsCache(Mockito.any());
        Mockito.verify(pool).invalidateObject(disconnectedAddress, disconnectedClient);
        Mockito.verify(pool, Mockito.never()).returnObject(disconnectedAddress, disconnectedClient);
        Mockito.verify(reachableClient, Mockito.times(2)).updateStatsCache(Mockito.any());
        Mockito.verify(pool, Mockito.times(2)).returnObject(reachableAddress, reachableClient);
    }

    @Test
    public void testGetColumnStatisticsWithPlanWithUnknownColumnStats() {
        Assumptions.assumeTrue(ConnectContext.get() != null, "ConnectContext not available");

        boolean prevFlag = ConnectContext.get().getState().isPlanWithUnKnownColumnStats();
        ConnectContext.get().getState().setPlanWithUnKnownColumnStats(true);
        try {
            StatisticsCache cache = new StatisticsCache();
            ColumnStatistic stat = cache.getColumnStatistics(
                    1L, 1L, 1L, -1L, "col");
            Assertions.assertEquals(ColumnStatistic.UNKNOWN, stat,
                    "Expect UNKNOWN when plan has unknown column stats");
        } finally {
            ConnectContext.get().getState().setPlanWithUnKnownColumnStats(prevFlag);
        }
    }

    @Test
    public void testGetHistogramWithPlanWithUnknownColumnStats() {
        Assumptions.assumeTrue(ConnectContext.get() != null, "ConnectContext not available");

        boolean prevFlag = ConnectContext.get().getState().isPlanWithUnKnownColumnStats();
        ConnectContext.get().getState().setPlanWithUnKnownColumnStats(true);
        try {
            StatisticsCache cache = new StatisticsCache();
            // public getHistogram returns null when underlying optional is empty
            Histogram hist = cache.getHistogram(1L, 1L, 1L, "col");
            Assertions.assertNull(hist, "Expect null histogram when plan has unknown column stats");
        } finally {
            ConnectContext.get().getState().setPlanWithUnKnownColumnStats(prevFlag);
        }
    }

    @Test
    public void testGetPartitionColumnStatisticsWithPlanWithUnknownColumnStats() {
        Assumptions.assumeTrue(ConnectContext.get() != null, "ConnectContext not available");

        boolean prevFlag = ConnectContext.get().getState().isPlanWithUnKnownColumnStats();
        ConnectContext.get().getState().setPlanWithUnKnownColumnStats(true);
        try {
            StatisticsCache cache = new StatisticsCache();
            PartitionColumnStatistic pstat = cache.getPartitionColumnStatistics(
                    1L, 1L, 1L, -1L, "p", "col");
            Assertions.assertEquals(PartitionColumnStatistic.UNKNOWN, pstat,
                    "Expect UNKNOWN partition col stat when plan has unknown column stats");
        } finally {
            ConnectContext.get().getState().setPlanWithUnKnownColumnStats(prevFlag);
        }
    }
}
