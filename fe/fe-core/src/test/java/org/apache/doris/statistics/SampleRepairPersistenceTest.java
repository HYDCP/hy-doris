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
import org.apache.doris.common.io.CountingDataOutputStream;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.meta.MetaPersistMethod;
import org.apache.doris.persist.meta.PersistMetaModules;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

class SampleRepairPersistenceTest {
    @Test
    void testJournalDecodesAndReplaysRepairRecords() throws Exception {
        SampleRepairJournal original = pendingRepair();
        JournalEntity written = new JournalEntity();
        written.setOpCode(OperationType.OP_SAMPLE_REPAIR_JOURNAL);
        written.setData(original);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            written.write(out);
        }
        JournalEntity restored = new JournalEntity();
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            restored.readFields(in);
            Assertions.assertEquals(-1, in.read());
        }

        AnalysisManager manager = Mockito.mock(AnalysisManager.class);
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAnalysisManager()).thenReturn(manager);
        EditLog.loadJournal(env, 10L, restored);
        ArgumentCaptor<SampleRepairJournal> replayed = ArgumentCaptor.forClass(SampleRepairJournal.class);
        Mockito.verify(manager).replaySampleRepairJournal(replayed.capture());
        assertPendingRepairRestored(original, replayed.getValue());
    }

    @Test
    void testOptionalImageSectionWritesNoBytesUntilThereAreRepairRecords() throws Exception {
        MetaPersistMethod analysisSection = PersistMetaModules.MODULES_MAP.get("AnalysisMgrV2");
        MetaPersistMethod repairSection = PersistMetaModules.MODULES_MAP.get("sampleRepairQueue");
        List<MetaPersistMethod> modules = PersistMetaModules.MODULES_IN_ORDER;
        Assertions.assertNotNull(repairSection);
        Assertions.assertTrue(modules.indexOf(repairSection) > modules.indexOf(analysisSection));

        AnalysisManager manager = Mockito.mock(AnalysisManager.class);
        Env env = Mockito.mock(Env.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(manager).when(env).getAnalysisManager();
        SampleRepairJournal original = pendingRepair();
        SampleRepairJournal empty = new SampleRepairJournal(Collections.emptyList());
        Mockito.when(manager.snapshotSampleRepairs()).thenReturn(empty, original);

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (CountingDataOutputStream out = new CountingDataOutputStream(bytes)) {
            Assertions.assertEquals(17L, repairSection.writeMethod.invoke(env, out, 17L));
            Assertions.assertEquals(0L, out.getCount());
            Assertions.assertEquals(17L, repairSection.writeMethod.invoke(env, out, 17L));
            Assertions.assertTrue(out.getCount() > 0);
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            Assertions.assertEquals(17L, repairSection.readMethod.invoke(env, in, 17L));
            Assertions.assertEquals(-1, in.read());
        }
        ArgumentCaptor<SampleRepairJournal> replayed = ArgumentCaptor.forClass(SampleRepairJournal.class);
        Mockito.verify(manager).replaySampleRepairJournal(replayed.capture());
        assertPendingRepairRestored(original, replayed.getValue());
    }

    private static SampleRepairJournal pendingRepair() {
        ColStatsData sample = new ColStatsData(new ResultRow(Arrays.asList(
                "3--1-c", "0", "2", "3", "-1", "c", null, "10", "0", "10", "1", "9", "40",
                "2026-12-08 01:10:00")));
        SampleStatsRepair repair = new SampleStatsRepair(sample, 4, 5, 6);
        SampleRepairRecord record = new SampleRepairRecord(repair, 7, 8, 0, 0, SampleRepairRecord.State.PENDING);
        return new SampleRepairJournal(Collections.singletonList(record));
    }

    private static void assertPendingRepairRestored(SampleRepairJournal original, SampleRepairJournal restored) {
        Assertions.assertEquals(1, restored.records.size());
        SampleRepairRecord expected = original.records.get(0);
        SampleRepairRecord actual = restored.records.get(0);
        Assertions.assertEquals(expected.id, actual.id);
        Assertions.assertEquals(expected.state, actual.state);
        Assertions.assertEquals(expected.repair.key, actual.repair.key);
    }
}
