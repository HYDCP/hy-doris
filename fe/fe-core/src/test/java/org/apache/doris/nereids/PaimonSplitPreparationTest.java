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

package org.apache.doris.nereids;

import org.apache.doris.catalog.OlapTable;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class PaimonSplitPreparationTest {
    @Test
    void writerRunsWhileSplitPreparationIsWaiting() throws Exception {
        OlapTable table = Mockito.spy(new OlapTable());
        Mockito.doReturn("internal.db.t").when(table).getNameWithFullQualifiers();
        OlapTable target = Mockito.spy(new OlapTable());
        Mockito.doReturn(123L).when(target).getId();
        Mockito.doReturn("internal.db.sink").when(target).getNameWithFullQualifiers();
        StatementContext statement = new StatementContext(null, null);
        StatementContext preview = statement.newExternalSplitPreview();
        preview.getTables().put(Arrays.asList("internal", "db", "t"), table);
        preview.getInsertTargetTables().put(Arrays.asList("internal", "db", "sink"), target);
        CountDownLatch splitStarted = new CountDownLatch(1);
        CountDownLatch finishSplit = new CountDownLatch(1);
        ExecutorService planner = Executors.newSingleThreadExecutor();
        try {
            Future<?> query = planner.submit(() -> {
                preview.collectExternalSplitRequests(() -> {
                    preview.lock();
                    Mockito.verify(table).tryReadLock(1, TimeUnit.MINUTES);
                    Mockito.verify(target).tryReadLock(1, TimeUnit.MINUTES);
                    Mockito.verify(table, Mockito.never()).readUnlock();
                    return null;
                });
                splitStarted.countDown();
                return finishSplit.await(10, TimeUnit.SECONDS);
            });
            Assertions.assertTrue(splitStarted.await(10, TimeUnit.SECONDS));
            Assertions.assertTrue(table.tryWriteLock(1, TimeUnit.SECONDS));
            try {
                Assertions.assertFalse(query.isDone());
                Assertions.assertTrue(target.tryWriteLock(1, TimeUnit.SECONDS));
                target.writeUnlock();
            } finally {
                table.writeUnlock();
            }
            finishSplit.countDown();
            Assertions.assertEquals(Boolean.TRUE, query.get(10, TimeUnit.SECONDS));
            Assertions.assertTrue(statement.getTables().isEmpty());
        } finally {
            finishSplit.countDown();
            planner.shutdownNow();
        }
    }

    @Test
    void failedPreviewReleasesItsReadLock() {
        OlapTable table = Mockito.spy(new OlapTable());
        Mockito.doReturn("internal.db.t").when(table).getNameWithFullQualifiers();
        StatementContext preview = new StatementContext(null, null).newExternalSplitPreview();
        preview.getTables().put(Arrays.asList("internal", "db", "t"), table);
        Assertions.assertThrows(IllegalStateException.class, () -> preview.collectExternalSplitRequests(() -> {
            preview.lock();
            throw new IllegalStateException("injected preview failure");
        }));
        Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
        table.writeUnlock();
    }
}
