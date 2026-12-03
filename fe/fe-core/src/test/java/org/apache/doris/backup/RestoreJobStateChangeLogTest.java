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

package org.apache.doris.backup;

import org.apache.doris.common.Config;
import org.apache.doris.common.io.DataOutputBuffer;
import org.apache.doris.common.io.Writable;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.journal.JournalBatch;
import org.apache.doris.journal.SerializedJournalEntity;
import org.apache.doris.journal.bdbje.BDBJEJournal;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.OperationType;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.Assert;
import org.junit.Test;

import java.io.DataOutput;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class RestoreJobStateChangeLogTest {

    // Logs a DOWNLOAD state change through a real EditLog. Returns whether the journal had its place in the log
    // when afterQueued ran: with the batch EditLog, it has been put into the queue of the flusher; otherwise, the
    // caller holds the lock of the EditLog, under which journals are written one at a time, and has not written it.
    private boolean logStateChangeAndCheckPlaceWhenQueued(boolean batchEditLog) throws Exception {
        List<Short> writtenOps = Collections.synchronizedList(Lists.newArrayList());
        AtomicInteger serializedNum = new AtomicInteger();
        new MockUp<BDBJEJournal>() {
            @Mock
            public void $init(String nodeName) { // CHECKSTYLE IGNORE THIS LINE
            }

            @Mock
            public long write(JournalBatch batch) {
                batch.getJournalEntities().forEach(entity -> writtenOps.add(entity.getOpCode()));
                return writtenOps.size();
            }

            @Mock
            public long write(short op, Writable writable) throws IOException {
                writable.write(new DataOutputBuffer());
                writtenOps.add(op);
                return writtenOps.size();
            }
        };
        new MockUp<RestoreJobStateChange>() {
            @Mock
            public void write(Invocation inv, DataOutput out) {
                inv.proceed();
                serializedNum.incrementAndGet();
            }
        };

        String originalEditLogType = Config.edit_log_type;
        boolean originalBatchEditLog = Config.enable_batch_editlog;
        Config.edit_log_type = "bdb";
        Config.enable_batch_editlog = batchEditLog;
        AtomicBoolean hasPlace = new AtomicBoolean(false);
        try {
            EditLog editLog = new EditLog("test_node");
            // the queue of the flusher, which records whether the journal has been put into it
            AtomicBoolean queued = new AtomicBoolean(false);
            Deencapsulation.setField(editLog, "logEditQueue", new LinkedBlockingQueue<Object>() {
                @Override
                public void put(Object item) throws InterruptedException {
                    super.put(item);
                    queued.set(true);
                }
            });
            RestoreJobStateChange stateChange = new RestoreJobStateChange(1L, "test_label",
                    RestoreJob.RestoreJobState.DOWNLOAD, 2L, 3L, 4L, 5L, Maps.newHashMap());
            editLog.logRestoreJobStateChange(stateChange, () -> {
                if (batchEditLog) {
                    hasPlace.set(queued.get());
                } else {
                    hasPlace.set(Thread.holdsLock(editLog) && serializedNum.get() == 0);
                }
            });
        } finally {
            Config.edit_log_type = originalEditLogType;
            Config.enable_batch_editlog = originalBatchEditLog;
        }
        Assert.assertEquals(Lists.newArrayList(OperationType.OP_RESTORE_JOB_STATE), writtenOps);
        Assert.assertEquals(1, serializedNum.get());
        return hasPlace.get();
    }

    // The caller releases its locks once the journal has its place in the log. The flusher serializes the journal
    // only after it has been queued, so it carries every change that has been logged before it.
    @Test
    public void testDownloadStateChangeHasItsPlaceWhenQueued() throws Exception {
        Assert.assertTrue(logStateChangeAndCheckPlaceWhenQueued(true));
    }

    // Without the flusher, the journal is serialized when it is written, after the caller has released its locks.
    @Test
    public void testDownloadStateChangeHasItsPlaceBeforeWrittenWithoutFlusher() throws Exception {
        Assert.assertTrue(logStateChangeAndCheckPlaceWhenQueued(false));
    }

    @Test
    public void testSerializedStateChangeMustBeAStateChangeJournal() {
        SerializedJournalEntity serialized = SerializedJournalEntity.serialize(OperationType.OP_RESTORE_JOB,
                out -> out.writeLong(1L));
        String originalEditLogType = Config.edit_log_type;
        Config.edit_log_type = "bdb";
        try {
            new MockUp<BDBJEJournal>() {
                @Mock
                public void $init(String nodeName) { // CHECKSTYLE IGNORE THIS LINE
                }
            };
            EditLog editLog = new EditLog("test_node");
            Assert.assertThrows(IllegalStateException.class,
                    () -> editLog.logRestoreJobStateChange(serialized, () -> { }));
        } finally {
            Config.edit_log_type = originalEditLogType;
        }
    }
}
