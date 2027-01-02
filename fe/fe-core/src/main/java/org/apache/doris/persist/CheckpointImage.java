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

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/** A private file until the writer has finished and, for checkpoints, verified its contents. */
public final class CheckpointImage implements AutoCloseable {
    private static final Logger LOG = LogManager.getLogger(CheckpointImage.class);
    private static final Pattern TEMP_NAME = Pattern.compile(
            "ckpt\\.\\d+\\.[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\\.tmp");
    // One FE owns an image directory. Coordinate its checkpoint, compatibility dump and downloads.
    private static final Set<Path> ACTIVE = new HashSet<>();

    private final Path path;
    private final long version;

    public CheckpointImage(File dir, long version) throws IOException {
        if (version < 0) {
            throw new IOException("Invalid checkpoint version " + version);
        }
        this.version = version;
        path = dir.toPath().toRealPath().resolve("ckpt." + version + "." + UUID.randomUUID() + ".tmp");
        synchronized (ACTIVE) {
            Files.createFile(path);
            ACTIVE.add(path);
        }
    }

    public File file() {
        return path.toFile();
    }

    public void publish() throws IOException {
        // ATOMIC_MOVE alone may replace a target. Only hold the lock during the final check and move.
        synchronized (ACTIVE) {
            if (!ACTIVE.contains(path) || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("Missing checkpoint candidate " + path);
            }
            Storage storage = new Storage(path.getParent().toString());
            Path target = storage.getImageFile(version).toPath();
            if (storage.getLatestImageSeq() > version || !Files.notExists(target, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("Image " + target + " already exists or is obsolete");
            }
            Files.move(path, target, StandardCopyOption.ATOMIC_MOVE);
        }
    }

    @Override
    public void close() {
        synchronized (ACTIVE) {
            ACTIVE.remove(path);
            deleteCandidate(path);
        }
    }

    public static void cleanStale(File dir) {
        File[] files = dir.listFiles((parent, name) -> TEMP_NAME.matcher(name).matches());
        if (files == null) {
            LOG.warn("Could not list checkpoint candidates in {}", dir);
            return;
        }
        int remaining = 0;
        for (File file : files) {
            try {
                Path path = file.getParentFile().toPath().toRealPath().resolve(file.getName());
                synchronized (ACTIVE) {
                    if (!ACTIVE.contains(path) && Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
                            && !deleteCandidate(path)) {
                        remaining++;
                    }
                }
            } catch (IOException e) {
                remaining++;
                LOG.warn("Could not inspect checkpoint candidate {}", file, e);
            }
        }
        if (remaining > 0) {
            LOG.warn("{} stale checkpoint candidates remain in {}", remaining, dir);
        }
    }

    private static boolean deleteCandidate(Path path) {
        try {
            Files.deleteIfExists(path);
            return true;
        } catch (IOException e) {
            LOG.warn("Could not delete checkpoint candidate {} ({} bytes)", path, path.toFile().length(), e);
            return false;
        }
    }
}
