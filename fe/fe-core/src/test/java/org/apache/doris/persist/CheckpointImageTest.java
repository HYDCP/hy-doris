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

package org.apache.doris.persist;

import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class CheckpointImageTest {
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void testStaleCandidateDoesNotBlockRetryOrCleaning() throws Exception {
        File dir = folder.getRoot();
        for (long version : new long[] {298, 299, 300}) {
            Files.createFile(Storage.getImageFile(dir, version).toPath());
        }
        Path stale = Files.createFile(dir.toPath().resolve("ckpt.400." + UUID.randomUUID() + ".tmp"));
        Path unrelated = Files.createFile(dir.toPath().resolve("ckpt.400.other.tmp"));
        try (CheckpointImage candidate = new CheckpointImage(dir, 400)) {
            Assert.assertEquals(300, new Storage(dir.getPath()).getLatestImageSeq());
            Assert.assertFalse(Storage.getImageFile(dir, 400).exists());
            candidate.publish();
        }
        Assert.assertTrue(Files.exists(stale));
        Assert.assertEquals(300, new Storage(dir.getPath()).getLatestValidatedImageSeq());
        new MetaCleaner(dir.getPath()).clean();
        Assert.assertFalse(Storage.getImageFile(dir, 298).exists());
        for (long version : new long[] {299, 300, 400}) {
            Assert.assertTrue(Storage.getImageFile(dir, version).exists());
        }
        try (CheckpointImage active = new CheckpointImage(dir, 401)) {
            CheckpointImage.cleanStale(dir);
            Assert.assertTrue(active.file().isFile());
            Assert.assertFalse(Files.exists(stale));
            Assert.assertTrue(Files.exists(unrelated));
        }
    }

    @Test
    public void testInvalidDirectoryAndCandidateAreRejected() throws Exception {
        File dir = folder.getRoot();
        File nonDirectory = folder.newFile("not-a-directory");
        Assert.assertThrows(IOException.class, () -> new Storage(nonDirectory.getPath()));
        Assert.assertThrows(IOException.class, () -> new CheckpointImage(dir, -1));
        try (CheckpointImage candidate = new CheckpointImage(dir, 2)) {
            Files.delete(candidate.file().toPath());
            Assert.assertThrows(IOException.class, candidate::publish);
        }
        Assert.assertFalse(Storage.getImageFile(dir, 2).exists());
    }

    @Test
    public void testConcurrentPublicationNeverOverwritesAnImage() throws Exception {
        File dir = folder.getRoot();
        CyclicBarrier ready = new CyclicBarrier(2);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<Boolean> first = pool.submit(() -> publish(dir, ready, (byte) 1));
            Future<Boolean> second = pool.submit(() -> publish(dir, ready, (byte) 2));
            boolean firstWon = first.get(30, TimeUnit.SECONDS);
            Assert.assertNotEquals(firstWon, second.get(30, TimeUnit.SECONDS));
            byte[] expected = {(byte) (firstWon ? 1 : 2)};
            Assert.assertArrayEquals(expected, Files.readAllBytes(Storage.getImageFile(dir, 8).toPath()));
            try (CheckpointImage obsolete = new CheckpointImage(dir, 7)) {
                Assert.assertThrows(IOException.class, obsolete::publish);
            }
            Assert.assertFalse(Storage.getImageFile(dir, 7).exists());
            Assert.assertArrayEquals(new String[] {"image.8"}, dir.list());
        } finally {
            pool.shutdownNow();
        }
    }

    private static boolean publish(File dir, CyclicBarrier ready, byte data) throws Exception {
        try (CheckpointImage candidate = new CheckpointImage(dir, 8)) {
            Files.write(candidate.file().toPath(), new byte[] {data});
            ready.await(20, TimeUnit.SECONDS);
            try {
                candidate.publish();
                return true;
            } catch (IOException conflict) {
                Assert.assertTrue(conflict.getMessage(), conflict.getMessage().contains("already exists"));
                return false;
            }
        }
    }
}
