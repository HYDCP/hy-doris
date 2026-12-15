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
import org.apache.doris.datasource.paimon.PaimonExternalCatalog;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.functions.executable.DateTimeAcquire;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.thrift.TQueryGlobals;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.Instant;
import java.util.Arrays;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class PaimonSplitPreparationTest {
    @Test
    void nestedSubqueriesVisitEachSourceAndPlanningHintOnce() {
        String inner = "select /*+ SET_VAR(enable_preload_external_metadata=true,"
                + "external_scan_split_outside_lock_mode='PAIMON') */ max(k) from pa.db.t";
        for (int depth : Arrays.asList(2, 5, 8, 10)) {
            String source = inner;
            for (int i = 0; i < depth; i++) {
                source = "select max(k) from pa.db.t where k = (" + source + ")";
            }
            ConnectContext connection = Mockito.mock(ConnectContext.class);
            Mockito.when(connection.getSessionVariable()).thenReturn(new SessionVariable());
            Mockito.when(connection.getExecutor()).thenReturn(Mockito.mock(StmtExecutor.class));
            PaimonExternalCatalog catalog = Mockito.mock(PaimonExternalCatalog.class);
            Mockito.when(catalog.getUseMetaCache()).thenReturn(Optional.of(true));
            Mockito.when(connection.getCatalog("pa")).thenReturn(catalog);
            StatementContext statement = Mockito.spy(new StatementContext(connection, null));
            String sql = "with s as (" + source + "), s2 as (select * from s) select * from s2";
            Assertions.assertTrue(NereidsPlanner.preparePaimonInsert(statement, new NereidsParser().parseSingle(sql)));
            Mockito.verify(connection, Mockito.times(depth + 1)).getCatalog("pa");
            Mockito.verify(connection, Mockito.never()).getCatalog(null);
            // Count discovery attempts, including duplicates that would have been ignored by markEarlySplitHint.
            Mockito.verify(statement).markEarlySplitHint(Mockito.any());
        }
    }

    @Test
    void insertChecksEveryCatalogBeforeApplyingHints() {
        ConnectContext connection = Mockito.mock(ConnectContext.class);
        SessionVariable session = new SessionVariable();
        Mockito.when(connection.getSessionVariable()).thenReturn(session);
        Mockito.when(connection.getExecutor()).thenReturn(Mockito.mock(StmtExecutor.class));
        PaimonExternalCatalog cached = Mockito.mock(PaimonExternalCatalog.class);
        PaimonExternalCatalog legacy = Mockito.mock(PaimonExternalCatalog.class);
        Mockito.when(connection.getCatalog("pa")).thenReturn(cached);
        Mockito.when(connection.getCatalog("legacy")).thenReturn(legacy);
        Mockito.when(cached.getUseMetaCache()).thenReturn(Optional.of(true));
        String sql = "select /*+ SET_VAR(external_scan_split_outside_lock_mode='PAIMON',"
                + "enable_preload_external_metadata=true) */ a.id from pa.db.t a join legacy.db.t b on a.id=b.id";
        for (Optional<Boolean> setting : Arrays.asList(Optional.of(false), Optional.<Boolean>empty())) {
            Mockito.when(legacy.getUseMetaCache()).thenReturn(setting);
            StatementContext statement = new StatementContext(connection, null);
            Assertions.assertFalse(NereidsPlanner.preparePaimonInsert(statement, new NereidsParser().parseSingle(sql)));
            Assertions.assertEquals(SessionVariable.ExternalScanSplitOutsideLockMode.OFF,
                    session.getExternalScanSplitOutsideLockMode());
        }
    }

    @Test
    void statementClockSurvivesRetryAcrossMidnightAndKeepsMicroseconds() {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext(null);
        context.setThreadLocalInfo();
        try {
            context.getSessionVariable().setTimeZone("Asia/Shanghai");
            StatementContext statement = new StatementContext(context, null);
            Instant beforeMidnight = Instant.parse("2026-12-04T15:59:59.123456Z");
            statement.pinStatementTime(beforeMidnight);
            StatementContext preview = statement.newExternalSplitPreview();
            statement.resetForPlanRetry();
            statement.pinStatementTime(beforeMidnight.plusSeconds(60));
            for (StatementContext pass : Arrays.asList(preview, statement)) {
                context.setStatementContext(pass);
                Assertions.assertEquals("2026-12-04", ((Literal) DateTimeAcquire.currentDate()).getStringValue());
                Assertions.assertEquals("2026-12-04 23:59:59.123456",
                        ((Literal) DateTimeAcquire.now(new IntegerLiteral(6))).getStringValue());
                Assertions.assertEquals("2026-12-04 15:59:59",
                        ((Literal) DateTimeAcquire.utcTimestamp()).getStringValue());
                TQueryGlobals globals = new TQueryGlobals();
                StatementContext.applyStatementTime(context, globals);
                Assertions.assertEquals(beforeMidnight.toEpochMilli(), globals.getTimestampMs());
                Assertions.assertEquals(beforeMidnight.getNano(), globals.getNanoSeconds());
            }
            context.getSessionVariable().setTimeZone("UTC");
            Assertions.assertEquals(DateTimeAcquire.utcTimestamp(), DateTimeAcquire.currentTimestamp());
            context.setStatementContext(new StatementContext(context, null));
            TQueryGlobals unpinned = new TQueryGlobals();
            StatementContext.applyStatementTime(context, unpinned);
            Assertions.assertFalse(unpinned.isSetTimestampMs());
        } finally {
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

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
