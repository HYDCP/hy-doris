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

package org.apache.doris.paimon;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileRange;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.RemoteIterator;
import org.apache.paimon.fs.ResolvingFileIO;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.SeekableInputStreamWrapper;
import org.apache.paimon.fs.VectoredReadable;
import org.apache.paimon.fs.hadoop.HadoopFileIO;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/** Counts HDFS bytes returned below Paimon's format readers and buffers. */
final class RemoteReadCountingFileIO implements FileIO {
    private static final long serialVersionUID = 1L;

    private final FileIO delegate;
    private final AtomicLong bytes;
    private transient volatile Boolean defaultHdfs;

    RemoteReadCountingFileIO(FileIO delegate, AtomicLong bytes) {
        this.delegate = delegate;
        this.bytes = bytes;
    }

    @Override
    public SeekableInputStream newInputStream(Path path) throws IOException {
        SeekableInputStream stream = delegate.newInputStream(path);
        if (!isHdfs(path)) {
            return stream;
        }
        return stream instanceof VectoredReadable ? new CountingVectorStream(stream) : new CountingStream(stream);
    }

    private boolean isHdfs(Path path) {
        URI uri = path.toUri();
        if (uri.getScheme() != null) {
            return "hdfs".equalsIgnoreCase(uri.getScheme());
        }
        try {
            FileIO io = delegate instanceof ResolvingFileIO ? ((ResolvingFileIO) delegate).fileIO(path) : delegate;
            if (!(io instanceof HadoopFileIO)) {
                return false;
            }
            // HadoopFileIO uses its serialized Configuration for unqualified paths.
            // A qualified status exposes that same filesystem without substituting a BE-side config.
            // Only cache for the plain provider, where all paths without scheme and authority
            // resolve to one default filesystem.
            boolean cacheDefault = io == delegate && io.getClass() == HadoopFileIO.class
                    && uri.getAuthority() == null;
            Boolean cached = cacheDefault ? defaultHdfs : null;
            if (cached != null) {
                return cached;
            }
            boolean hdfs = "hdfs".equalsIgnoreCase(io.getFileStatus(path).getPath().toUri().getScheme());
            if (cacheDefault) {
                defaultHdfs = hdfs;
            }
            return hdfs;
        } catch (IOException | UnsupportedOperationException e) {
            // The stream has already opened. A failed accounting lookup must not fail that read.
            return false;
        }
    }

    private class CountingStream extends SeekableInputStreamWrapper {
        CountingStream(SeekableInputStream stream) {
            super(stream);
        }

        @Override
        public int read() throws IOException {
            int value = in.read();
            if (value >= 0) {
                bytes.incrementAndGet();
            }
            return value;
        }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            int count = in.read(buffer, offset, length);
            if (count > 0) {
                bytes.addAndGet(count);
            }
            return count;
        }

        @Override
        public int available() throws IOException {
            return in.available();
        }
    }

    private final class CountingVectorStream extends CountingStream implements VectoredReadable {
        private final VectoredReadable vector;
        private final boolean customVectorRead;

        CountingVectorStream(SeekableInputStream stream) {
            super(stream);
            vector = (VectoredReadable) stream;
            try {
                customVectorRead = stream.getClass().getMethod("readVectored", List.class).getDeclaringClass()
                        != VectoredReadable.class;
            } catch (NoSuchMethodException e) {
                throw new AssertionError(e);
            }
        }

        @Override
        public int pread(long position, byte[] buffer, int offset, int length) throws IOException {
            int count = vector.pread(position, buffer, offset, length);
            if (count > 0) {
                bytes.addAndGet(count);
            }
            return count;
        }

        @Override
        public int minSeekForVectorReads() {
            return vector.minSeekForVectorReads();
        }

        @Override
        public int batchSizeForVectorReads() {
            return vector.batchSizeForVectorReads();
        }

        @Override
        public int parallelismForVectorReads() {
            return vector.parallelismForVectorReads();
        }

        @Override
        public void readVectored(List<? extends FileRange> ranges) throws IOException {
            if (!customVectorRead) {
                // Default reads go through this stream's read/pread, including merged ranges.
                VectoredReadable.super.readVectored(ranges);
                return;
            }

            // Keep the provider's batch implementation. Count successful returned data before
            // making it visible to Paimon, so reader close and statistics publication see it.
            List<FileRange> counted = new ArrayList<>(ranges.size());
            for (FileRange range : ranges) {
                FileRange proxy = FileRange.createFileRange(range.getOffset(), range.getLength());
                proxy.getData().whenComplete((data, error) -> {
                    if (error != null) {
                        range.getData().completeExceptionally(error);
                    } else if (data != null) {
                        bytes.addAndGet(data.length);
                        range.getData().complete(data);
                    } else {
                        range.getData().completeExceptionally(new IOException("Paimon vector read returned no data"));
                    }
                });
                range.getData().whenComplete((data, error) -> {
                    if (range.getData().isCancelled()) {
                        proxy.getData().cancel(false);
                    }
                });
                counted.add(proxy);
            }
            try {
                vector.readVectored(counted);
            } catch (IOException | RuntimeException e) {
                counted.forEach(range -> range.getData().completeExceptionally(e));
                throw e;
            }
        }
    }

    @Override
    public boolean isObjectStore() {
        return delegate.isObjectStore();
    }

    @Override
    public void configure(CatalogContext context) {
        delegate.configure(context);
        defaultHdfs = null;
    }

    @Override
    public PositionOutputStream newOutputStream(Path path, boolean overwrite) throws IOException {
        return delegate.newOutputStream(path, overwrite);
    }

    @Override
    public FileStatus getFileStatus(Path path) throws IOException {
        return delegate.getFileStatus(path);
    }

    @Override
    public FileStatus[] listStatus(Path path) throws IOException {
        return delegate.listStatus(path);
    }

    @Override
    public RemoteIterator<FileStatus> listFilesIterative(Path path, boolean recursive) throws IOException {
        return delegate.listFilesIterative(path, recursive);
    }

    @Override
    public FileStatus[] listFiles(Path path, boolean recursive) throws IOException {
        return delegate.listFiles(path, recursive);
    }

    @Override
    public FileStatus[] listDirectories(Path path) throws IOException {
        return delegate.listDirectories(path);
    }

    @Override
    public long getFileSize(Path path) throws IOException {
        return delegate.getFileSize(path);
    }

    @Override
    public boolean isDir(Path path) throws IOException {
        return delegate.isDir(path);
    }

    @Override
    public boolean exists(Path path) throws IOException {
        return delegate.exists(path);
    }

    @Override
    public boolean delete(Path path, boolean recursive) throws IOException {
        return delegate.delete(path, recursive);
    }

    @Override
    public boolean mkdirs(Path path) throws IOException {
        return delegate.mkdirs(path);
    }

    @Override
    public boolean rename(Path source, Path target) throws IOException {
        return delegate.rename(source, target);
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }
}
