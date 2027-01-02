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

package org.apache.doris.master;

import org.apache.doris.analysis.SetStmt;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.CheckpointException;
import org.apache.doris.common.Config;
import org.apache.doris.common.io.CountingDataOutputStream;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.httpv2.entity.ResponseBody;
import org.apache.doris.httpv2.meta.MetaService;
import org.apache.doris.httpv2.rest.RestApiStatusCode;
import org.apache.doris.journal.Journal;
import org.apache.doris.meta.MetaContext;
import org.apache.doris.persist.CheckpointImage;
import org.apache.doris.persist.EditLogOutputStream;
import org.apache.doris.persist.GlobalVarPersistInfo;
import org.apache.doris.persist.Storage;
import org.apache.doris.persist.StorageInfo;
import org.apache.doris.persist.meta.MetaFooter;
import org.apache.doris.persist.meta.MetaHeader;
import org.apache.doris.persist.meta.MetaIndex;
import org.apache.doris.persist.meta.MetaMagicNumber;
import org.apache.doris.persist.meta.MetaReader;
import org.apache.doris.persist.meta.MetaWriter;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.qe.SetExecutor;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.utframe.UtFrameUtils;

import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.json.simple.JSONObject;
import org.json.simple.JSONValue;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;
import org.springframework.http.ResponseEntity;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class CheckpointTest {
    private static final String RUNNING_DIR = "fe/mocked/CheckpointTest/" + UUID.randomUUID() + "/";
    private static boolean batchEditLog;
    private static Env serving;
    private static Checkpoint checkpoint;
    private static File dir;

    @BeforeClass
    public static void start() throws Exception {
        // The local UT journal needs the single-entry format for replay.
        batchEditLog = Config.enable_batch_editlog;
        Config.enable_batch_editlog = false;
        UtFrameUtils.createDorisCluster(RUNNING_DIR);
        serving = Env.getServingEnv();
        checkpoint = serving.getCheckpointer();
        dir = new File(serving.getImageDir());
    }

    @AfterClass
    public static void stop() throws IOException {
        Config.enable_batch_editlog = batchEditLog;
        File runningDir = new File(Config.meta_dir).getParentFile();
        if (runningDir != null && runningDir.toPath().endsWith(RUNNING_DIR)) {
            FileUtils.deleteDirectory(runningDir);
        }
    }

    @Test
    public void testCheckpointBoundariesAndRetry() throws Exception {
        synchronized (checkpoint) {
            boolean httpReady = serving.isHttpReady();
            boolean enabled = Config.enable_checkpoint;
            boolean forced = Config.force_do_metadata_checkpoint;
            int roll = Config.edit_log_roll_num;
            long original = GlobalVariable.hugePartitionLowerBoundRows;
            ConnectContext context = ConnectContext.get();
            MetaContext meta = MetaContext.get();
            ExecutorService writer = Executors.newSingleThreadExecutor();
            try {
                serving.setHttpReady(true);
                Config.enable_checkpoint = true;
                Config.force_do_metadata_checkpoint = true;
                Config.edit_log_roll_num = 50000;
                Assert.assertEquals(Config.lower_case_table_names, serving.getCheckpointTableNameMode());
                setThreshold(100000000);
                long before = rollJournal();
                setThreshold(5);
                Assert.assertEquals(before, serving.getEditLog().getFinalizedJournalId());
                runCheckpoint();
                assertImage(before, 100000000);
                Assert.assertEquals(5, GlobalVariable.hugePartitionLowerBoundRows);

                long at = rollJournal();
                checkModeNotReady(before);
                checkFailedAttempts(before, at);
                verifyConcurrentWrite(writer, before, at);
                long after = rollJournal();
                runCheckpoint();
                assertImage(after, 9);
                Path stale = Files.createFile(dir.toPath().resolve("ckpt." + after + "." + UUID.randomUUID() + ".tmp"));
                runCheckpoint();
                Assert.assertFalse(Files.exists(stale));
            } finally {
                writer.shutdownNow();
                Config.edit_log_roll_num = roll;
                Config.force_do_metadata_checkpoint = forced;
                Config.enable_checkpoint = enabled;
                serving.setHttpReady(httpReady);
                try {
                    setThreshold(original);
                } finally {
                    restoreContexts(context, meta);
                }
            }
        }
    }

    private static void setThreshold(long value) throws Exception {
        ConnectContext context = UtFrameUtils.createDefaultCtx();
        String sql = "SET GLOBAL huge_partition_lower_bound_rows = " + value;
        SetStmt statement = (SetStmt) UtFrameUtils.parseAndAnalyzeStmt(sql, context);
        new SetExecutor(context, statement).execute();
        Assert.assertEquals(value, GlobalVariable.hugePartitionLowerBoundRows);
    }

    private static long rollJournal() throws IOException {
        Journal journal = serving.getEditLog().getJournal();
        synchronized (journal) {
            // LocalJournal.rollJournal() flushes again, consuming one EOF byte. Supply that
            // marker before rolling so that the final record is not truncated by one byte.
            EditLogOutputStream out = Deencapsulation.getField(journal, "outputStream");
            out.setReadyToFlush();
            journal.rollJournal();
        }
        long version = serving.getEditLog().getFinalizedJournalId();
        Assert.assertTrue(version > new Storage(dir.getPath()).getLatestImageSeq());
        return version;
    }

    private static void checkModeNotReady(long previous) throws Exception {
        int mode = serving.getCheckpointTableNameMode();
        try {
            for (int invalid : new int[] {-1, (mode + 1) % 3}) {
                Deencapsulation.setField(serving, "checkedLowerCaseTableNames", invalid);
                runCheckpoint();
                assertImage(previous, 100000000);
            }
        } finally {
            Deencapsulation.setField(serving, "checkedLowerCaseTableNames", mode);
        }
    }

    private interface CheckpointAction {
        void run() throws Exception;
    }

    private static void runCheckpoint() throws Exception {
        asCheckpointThread(checkpoint::doCheckpoint);
    }

    private static void asCheckpointThread(CheckpointAction action) throws Exception {
        long id = (long) FieldUtils.readStaticField(Env.class, "checkpointThreadId", true);
        ConnectContext context = ConnectContext.get();
        MetaContext meta = MetaContext.get();
        try {
            ConnectContext.remove();
            Deencapsulation.setField(Env.class, "checkpointThreadId", Thread.currentThread().getId());
            action.run();
        } finally {
            Deencapsulation.setField(Env.class, "checkpointThreadId", id);
            restoreContexts(context, meta);
        }
    }

    private static void restoreContexts(ConnectContext context, MetaContext meta) {
        MetaContext.remove();
        ConnectContext.remove();
        if (context != null) {
            context.setThreadLocalInfo();
        }
        if (meta != null) {
            meta.setThreadLocalInfo();
        }
    }

    private static void assertImage(long version, long threshold) throws IOException {
        Assert.assertEquals(version, new Storage(dir.getPath()).getLatestImageSeq());
        assertVariable(Storage.getImageFile(dir, version), threshold);
    }

    private static void assertVariable(File image, long threshold) throws IOException {
        MetaFooter footer = MetaFooter.read(image);
        MetaIndex index = footer.metaIndices.stream().filter(i -> i.name.equals("globalVariable"))
                .findFirst().orElseThrow(AssertionError::new);
        try (RandomAccessFile file = new RandomAccessFile(image, "r")) {
            file.seek(index.offset);
            Text.readString(file);
            JSONObject globals = (JSONObject) JSONValue.parse(Text.readString(file));
            Assert.assertEquals(threshold, globals.get(GlobalVariable.HUGE_PARTITION_LOWER_BOUND_ROWS));
        }
    }

    private enum Failure {
        JOURNAL, WRITE, HEADER, CHECKSUM, MISSING, OFFSET, KEY, VALUE, MOVE
    }

    private static class Faults extends MockUp<Env> {
        private Failure failure;
        private boolean injected;
        private Env failedEnv;
        private long lastReplayed;
        private int loads;
        private ExecutorService writer;
        private File dump;

        @Mock
        public void replayGlobalVariableV2(Invocation call, GlobalVarPersistInfo info) throws Exception {
            if (Env.isCheckpointThread() && failure == Failure.JOURNAL) {
                failedEnv = Env.getCurrentEnv();
                lastReplayed = failedEnv.getReplayedJournalId();
                ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                Text.writeString(new DataOutputStream(bytes), "{\"huge_partition_lower_bound_rows\":\"invalid\"}");
                info = GlobalVarPersistInfo.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
                injected = true;
            }
            call.proceed(info);
        }

        @Mock
        public long loadGlobalVariable(Invocation call, DataInputStream in, long checksum) {
            long result = call.proceed();
            if (Env.isCheckpointThread() && writer != null) {
                Assert.assertEquals(loads++ == 0 ? 5 : 9, GlobalVariable.hugePartitionLowerBoundRows);
            }
            return result;
        }

        @Mock
        public long saveGlobalVariable(Invocation call, CountingDataOutputStream out, long checksum) throws Exception {
            if (Env.isCheckpointThread() && failure == Failure.WRITE) {
                injected = true;
                throw new IOException("Injected variable write failure");
            }
            if (Env.isCheckpointThread() && writer != null) {
                Assert.assertEquals(5, GlobalVariable.hugePartitionLowerBoundRows);
                dump = writer.submit(() -> {
                    setThreshold(9);
                    return new File(serving.dumpImage());
                }).get(60, TimeUnit.SECONDS);
                Assert.assertEquals(9, GlobalVariable.hugePartitionLowerBoundRows);
            }
            return call.proceed();
        }
    }

    private final Faults faults = new Faults();

    private void checkFailedAttempts(long previous, long version) throws Exception {
        new MockUp<MetaWriter>() {
            @Mock
            public void write(Invocation call, File image, Env env, long id) throws Exception {
                call.proceed();
                if (!Env.isCheckpointThread()) {
                    return;
                }
                Assert.assertFalse(Storage.getImageFile(dir, id).exists());
                if (faults.writer != null) {
                    faults.writer.submit(() -> {
                        assertOnlyPublishedVisible(previous, id);
                        return null;
                    }).get(60, TimeUnit.SECONDS);
                }
                try (RandomAccessFile file = new RandomAccessFile(image, "rw")) {
                    if (faults.failure == Failure.HEADER) {
                        file.seek(MetaHeader.read(image).getEnd() + Integer.BYTES);
                        file.writeLong(id + 1);
                        faults.injected = true;
                    } else if (faults.failure == Failure.CHECKSUM || faults.failure == Failure.MISSING
                            || faults.failure == Failure.OFFSET) {
                        MetaFooter footer = MetaFooter.read(image);
                        file.setLength(file.length() - footer.length - MetaFooter.FOOTER_LENGTH_SIZE
                                - MetaMagicNumber.MAGIC_STR.length());
                        if (faults.failure == Failure.MISSING) {
                            Assert.assertTrue(footer.metaIndices.removeIf(i -> i.name.equals("globalVariable")));
                        } else if (faults.failure == Failure.OFFSET) {
                            footer.metaIndices.stream().filter(i -> i.name.equals("globalVariable"))
                                    .findFirst().get().offset = 0;
                        }
                        long checksum = faults.failure == Failure.CHECKSUM ? footer.checksum ^ 1 : footer.checksum;
                        MetaFooter.write(image, footer.metaIndices, checksum);
                        faults.injected = true;
                    } else if (faults.failure == Failure.VALUE || faults.failure == Failure.KEY) {
                        MetaIndex index = MetaFooter.read(image).metaIndices.stream()
                                .filter(i -> i.name.equals("globalVariable")).findFirst().get();
                        file.seek(index.offset);
                        Text.readString(file);
                        long offset = file.getFilePointer();
                        String json = Text.readString(file);
                        String changed = faults.failure == Failure.KEY
                                ? json.replace("huge_partition_lower_bound_rows", "HuGe_PaRtItIoN_LoWeR_BoUnD_RoWs")
                                : json.replace("\"huge_partition_lower_bound_rows\":5",
                                        "\"huge_partition_lower_bound_rows\":7");
                        Assert.assertNotEquals(json, changed);
                        file.seek(offset);
                        Text.writeString(file, changed);
                        faults.injected = true;
                    }
                }
            }
        };
        new MockUp<CheckpointImage>() {
            @Mock
            public void publish(Invocation call) throws IOException {
                if (faults.failure == Failure.MOVE) {
                    faults.injected = true;
                    throw new AtomicMoveNotSupportedException("candidate", "image", "injected");
                }
                call.proceed();
            }
        };
        for (Failure failure : Failure.values()) {
            faults.failure = failure;
            faults.injected = false;
            CheckpointException error = Assert.assertThrows(CheckpointException.class, CheckpointTest::runCheckpoint);
            Assert.assertTrue(failure + ": " + error, faults.injected);
            if (failure == Failure.JOURNAL) {
                Assert.assertTrue(error.getMessage().contains("huge_partition_lower_bound_rows"));
                Assert.assertTrue(error.getMessage().contains(String.valueOf(faults.lastReplayed + 1)));
                Assert.assertEquals(faults.lastReplayed, faults.failedEnv.getReplayedJournalId());
            } else if (failure == Failure.HEADER) {
                Assert.assertTrue(error.getMessage(), error.getMessage().contains("Image journal id"));
            } else if (failure == Failure.MISSING || failure == Failure.OFFSET) {
                Assert.assertTrue(error.getMessage(), error.getMessage().contains("variable index"));
            } else if (failure == Failure.KEY || failure == Failure.VALUE) {
                Assert.assertTrue(error.getMessage(), error.getMessage().contains("variable values differ"));
            }
            Assert.assertFalse(Storage.getImageFile(dir, version).exists());
            assertImage(previous, 100000000);
            Assert.assertEquals(5, GlobalVariable.hugePartitionLowerBoundRows);
        }
        faults.failure = null;
    }

    private static void assertOnlyPublishedVisible(long previous, long candidate) throws Exception {
        MetaService service = new MetaService();
        HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
        HttpServletResponse response = Mockito.mock(HttpServletResponse.class);
        Mockito.when(request.getHeader(Env.CLIENT_NODE_HOST_KEY)).thenReturn(serving.getSelfNode().getHost());
        Mockito.when(request.getHeader(Env.CLIENT_NODE_PORT_KEY))
                .thenReturn(String.valueOf(serving.getSelfNode().getPort()));
        Mockito.when(request.getParameter("version")).thenReturn(String.valueOf(candidate), String.valueOf(previous));
        Mockito.when(response.getOutputStream()).thenReturn(Mockito.mock(ServletOutputStream.class));
        ResponseEntity<?> info = (ResponseEntity<?>) service.info(request, response);
        StorageInfo storage = (StorageInfo) ((ResponseBody<?>) info.getBody()).getData();
        Assert.assertEquals(previous, storage.getImageSeq());
        ResponseEntity<?> missing = (ResponseEntity<?>) service.image(request, response);
        Assert.assertEquals(RestApiStatusCode.NOT_FOUND.code, ((ResponseBody<?>) missing.getBody()).getCode());
        Assert.assertNull(service.image(request, response));
        Mockito.verify(response).setHeader(MetaHelper.X_IMAGE_SIZE,
                String.valueOf(Storage.getImageFile(dir, previous).length()));
    }

    private void verifyConcurrentWrite(ExecutorService writer, long before, long version) throws Exception {
        faults.writer = writer;
        Assert.assertEquals(before, new Storage(dir.getPath()).getLatestImageSeq());
        runCheckpoint();
        faults.writer = null;
        Assert.assertEquals(2, faults.loads);
        Assert.assertEquals(9, GlobalVariable.hugePartitionLowerBoundRows);
        assertImage(version, 5);
        assertVariable(faults.dump, 9);
        // Load the interleaved dump using the real module offsets and checksum as well.
        asCheckpointThread(() -> {
            try {
                VariableMgr.beginCheckpoint(Config.lower_case_table_names);
                MetaReader.read(faults.dump, Env.getCurrentEnv());
            } finally {
                Env.destroyCheckpoint();
                VariableMgr.endCheckpoint();
            }
        });
    }
}
