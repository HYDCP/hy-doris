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

package org.apache.doris.datasource;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.metacache.MetaCache;
import org.apache.doris.datasource.test.TestExternalCatalog;
import org.apache.doris.datasource.test.TestExternalDatabase;
import org.apache.doris.datasource.test.TestExternalTable;

import com.github.benmanes.caffeine.cache.CacheLoader;
import com.google.common.util.concurrent.MoreExecutors;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class ExternalDatabaseResetTest {
    private static final int TIMEOUT_SECONDS = 5;

    @Test
    public void testResetPreservesNamesForLookupsUsingTheRetiredCache() {
        TestExternalCatalog catalog = Mockito.mock(TestExternalCatalog.class);
        catalog.useMetaCache = Optional.of(true);
        Mockito.when(catalog.getUseMetaCache()).thenCallRealMethod();
        Mockito.when(catalog.getId()).thenReturn(7L);
        Mockito.when(catalog.getName()).thenReturn("catalog");
        Mockito.when(catalog.getLowerCaseMetaNames()).thenReturn("true");
        Mockito.when(catalog.listTableNames(null, "db")).thenReturn(Collections.singletonList("OldOrders"))
                .thenReturn(Collections.singletonList("NewOrders"));
        Mockito.when(catalog.fromRemoteTableName(Mockito.eq("db"), Mockito.anyString())).thenReturn("orders");
        TestExternalDatabase db = new TestExternalDatabase(catalog, 1L, "db", "db") {
            @Override
            public void setLastUpdateTime(long lastUpdateTime) {
                // The table cache is installed, but initialization is still in progress.
                Assert.assertFalse(isTableCacheReset());
                super.setLastUpdateTime(lastUpdateTime);
            }
        };
        Assert.assertFalse(db.isTableCacheReset());
        long tableId = Util.genIdByName("catalog", "db", "orders");

        Env env = Mockito.mock(Env.class);
        ExternalMetaCacheMgr manager = Mockito.mock(ExternalMetaCacheMgr.class);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(manager);
        ExecutorService executor = MoreExecutors.newDirectExecutorService();
        try (MockedStatic<Env> currentEnv = Mockito.mockStatic(Env.class)) {
            currentEnv.when(Env::getCurrentEnv).thenReturn(env);
            List<MetaCache<TestExternalTable>> caches = new ArrayList<>();
            Mockito.when(manager.<TestExternalTable>buildMetaCache(Mockito.eq("db"), Mockito.any(), Mockito.any(),
                    Mockito.anyLong(), Mockito.any(), Mockito.any(), Mockito.isNull())).thenAnswer(call -> {
                        MetaCache<TestExternalTable> cache = new MetaCache<>("db", executor,
                                call.getArgument(1), call.getArgument(2), call.getArgument(3),
                                call.getArgument(4), call.getArgument(5), null);
                        caches.add(cache);
                        return cache;
                    });

            Assert.assertEquals(Collections.singleton("orders"), db.getTableNamesWithLock());
            MetaCache<TestExternalTable> retired = caches.get(0);

            Mockito.doAnswer(call -> {
                Assert.assertFalse(Thread.holdsLock(db));
                Assert.assertTrue(db.isTableCacheReset());
                Assert.assertEquals("NewOrders", db.getTableNullable("orders").getRemoteName());
                Assert.assertFalse(db.isTableCacheReset());
                return null;
            }).when(manager).invalidateDbCache(7L, "db");

            db.resetMetaToUninitialized();

            Mockito.verify(manager).invalidateDbCache(7L, "db");
            // Finish a lookup that captured the old cache before reset and still needs its remote name.
            TestExternalTable oldTable = retired.getMetaObj("orders", tableId).orElseThrow(AssertionError::new);
            Assert.assertEquals("OldOrders", oldTable.getRemoteName());
            Assert.assertEquals("NewOrders", db.getTableNullable(tableId).getRemoteName());
        } finally {
            executor.shutdown();
        }
    }

    @Test
    public void testObjectLoaderDoesNotAcquireDatabaseMonitor() throws Exception {
        try (ConcurrentCacheFixture fixture = new ConcurrentCacheFixture("Orders", false)) {
            Assert.assertEquals(Collections.singleton("orders"), fixture.db.getTableNamesWithLock());
            Future<TestExternalTable> lookup = fixture.submit(() -> fixture.db.getTableNullable("orders"));
            fixture.awaitObjectLoader();

            // Pause before the real loader's existence check, not in a remote list that may run after the DB lock.
            // The loader must finish while another thread still owns the database monitor.
            synchronized (fixture.db) {
                fixture.allowObjectLoader.countDown();
                Assert.assertEquals("Orders", lookup.get(TIMEOUT_SECONDS, TimeUnit.SECONDS).getRemoteName());
            }
        }
    }

    @Test
    public void testResetDoesNotWaitForInFlightObjectLoader() throws Exception {
        assertResetKeepsInFlightLookupInItsGeneration(false);
    }

    @Test
    public void testCaseInsensitiveLookupKeepsItsGenerationDuringReset() throws Exception {
        assertResetKeepsInFlightLookupInItsGeneration(true);
    }

    private void assertResetKeepsInFlightLookupInItsGeneration(boolean caseInsensitive) throws Exception {
        String oldRemoteName = caseInsensitive ? "Orders" : "OldOrders";
        String newRemoteName = caseInsensitive ? "ORDERS" : "NewOrders";
        String lookupName = caseInsensitive ? "oRdErS" : "orders";
        long tableId = Util.genIdByName("catalog", "db", "orders");
        try (ConcurrentCacheFixture fixture = new ConcurrentCacheFixture(oldRemoteName, caseInsensitive)) {
            Assert.assertEquals(Collections.singleton("orders"), fixture.db.getTableNamesWithLock());
            MetaCache<TestExternalTable> retired = fixture.caches.get(0);
            Future<TestExternalTable> lookup = fixture.submit(() -> fixture.db.getTableNullable(lookupName));
            fixture.awaitObjectLoader();

            fixture.remoteTableName.set(newRemoteName);
            Future<Void> reset = fixture.submit(() -> {
                fixture.db.resetMetaToUninitialized();
                return null;
            });
            reset.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            Assert.assertEquals("The old lookup must still be paused", 1L, fixture.allowObjectLoader.getCount());
            Assert.assertEquals(2, fixture.caches.size());
            Assert.assertNotSame(retired, fixture.caches.get(1));
            Mockito.verify(retired, Mockito.never()).invalidateAll();

            Assert.assertEquals(Collections.singleton("orders"), fixture.db.getTableNamesWithLock());
            Assert.assertNull(fixture.db.getTableNullable(tableId));
            TestExternalTable current = fixture.db.getTableNullable(lookupName);
            Assert.assertNotNull(current);
            Assert.assertEquals(newRemoteName, current.getRemoteName());

            fixture.allowObjectLoader.countDown();
            TestExternalTable old = lookup.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Assert.assertEquals(oldRemoteName, old.getRemoteName());
            Assert.assertNotSame(old, current);
            Assert.assertSame(current, fixture.db.getTableNullable(tableId));
            Assert.assertSame(current, fixture.db.getTableNullable(lookupName));
            // Mixed-case lookups must use the already populated per-generation mapping without another remote list.
            Mockito.verify(fixture.catalog, Mockito.times(2)).listTableNames(null, "db");
        }
    }

    private static class ConcurrentCacheFixture implements AutoCloseable {
        private final TestExternalCatalog catalog = Mockito.mock(TestExternalCatalog.class);
        private final Env env = Mockito.mock(Env.class);
        private final ExternalMetaCacheMgr manager = Mockito.mock(ExternalMetaCacheMgr.class);
        private final ExecutorService cacheExecutor = MoreExecutors.newDirectExecutorService();
        private final ExecutorService workers = Executors.newFixedThreadPool(2, task -> {
            Thread worker = new Thread(task, "external-db-reset-test");
            worker.setDaemon(true);
            return worker;
        });
        private final CountDownLatch objectLoaderEntered = new CountDownLatch(1);
        private final CountDownLatch allowObjectLoader = new CountDownLatch(1);
        private final List<MetaCache<TestExternalTable>> caches = new CopyOnWriteArrayList<>();
        private final AtomicInteger generation = new AtomicInteger();
        private final AtomicReference<String> remoteTableName;
        private final TestExternalDatabase db;
        private final MockedStatic<Env> currentEnv;

        private ConcurrentCacheFixture(String initialRemoteName, boolean caseInsensitive) {
            remoteTableName = new AtomicReference<>(initialRemoteName);
            catalog.useMetaCache = Optional.of(true);
            Mockito.when(catalog.getUseMetaCache()).thenCallRealMethod();
            Mockito.when(catalog.getId()).thenReturn(7L);
            Mockito.when(catalog.getName()).thenReturn("catalog");
            Mockito.when(catalog.getLowerCaseMetaNames()).thenReturn("true");
            Mockito.when(catalog.getOnlyTestLowerCaseTableNames()).thenReturn(caseInsensitive ? 2 : 0);
            Mockito.when(catalog.listTableNames(null, "db"))
                    .thenAnswer(call -> Collections.singletonList(remoteTableName.get()));
            Mockito.when(catalog.fromRemoteTableName(Mockito.eq("db"), Mockito.anyString())).thenAnswer(call ->
                    caseInsensitive ? call.<String>getArgument(1).toLowerCase(Locale.ROOT) : "orders");
            Mockito.when(env.getExtMetaCacheMgr()).thenReturn(manager);
            Mockito.when(manager.<TestExternalTable>buildMetaCache(Mockito.eq("db"), Mockito.any(), Mockito.any(),
                    Mockito.anyLong(), Mockito.any(), Mockito.any(), Mockito.isNull())).thenAnswer(call -> {
                        boolean firstGeneration = generation.getAndIncrement() == 0;
                        CacheLoader<String, Optional<TestExternalTable>> loader = call.getArgument(5);
                        CacheLoader<String, Optional<TestExternalTable>> pausingLoader = name -> {
                            if (firstGeneration) {
                                objectLoaderEntered.countDown();
                                Assert.assertTrue("Object loader was not released",
                                        allowObjectLoader.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                            }
                            return loader.load(name);
                        };
                        MetaCache<TestExternalTable> cache = Mockito.spy(new MetaCache<>("db", cacheExecutor,
                                call.getArgument(1), call.getArgument(2), call.getArgument(3),
                                call.getArgument(4), pausingLoader, null));
                        if (firstGeneration) {
                            // This is the reset-to-old-cache contract, not a full Caffeine deadlock reproduction.
                            Mockito.doThrow(new AssertionError("Reset must not invalidate the retired cache"))
                                    .when(cache).invalidateAll();
                        }
                        caches.add(cache);
                        return cache;
                    });
            db = new TestExternalDatabase(catalog, 1L, "db", "db");
            currentEnv = mockEnvironment();
        }

        private MockedStatic<Env> mockEnvironment() {
            MockedStatic<Env> mock = Mockito.mockStatic(Env.class);
            mock.when(Env::getCurrentEnv).thenReturn(env);
            return mock;
        }

        private <T> Future<T> submit(Callable<T> task) {
            return workers.submit(() -> {
                // Mockito static mocks are thread-local; each worker needs its own scope.
                try (MockedStatic<Env> ignored = mockEnvironment()) {
                    return task.call();
                }
            });
        }

        private void awaitObjectLoader() throws InterruptedException {
            Assert.assertTrue("Object loader was not entered",
                    objectLoaderEntered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        }

        @Override
        public void close() throws InterruptedException {
            allowObjectLoader.countDown();
            workers.shutdown();
            try {
                if (!workers.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                    workers.shutdownNow();
                    Assert.assertTrue("Cache lookup workers did not terminate",
                            workers.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                }
            } finally {
                cacheExecutor.shutdown();
                currentEnv.close();
            }
        }
    }
}
