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

package org.apache.doris.datasource.paimon;

public class PaimonSnapshotCacheValue {

    private final PaimonPartitionInfo partitionInfo;
    private final PaimonSnapshot snapshot;
    private final long schemaLoadedAtMillis;

    public PaimonSnapshotCacheValue(PaimonPartitionInfo partitionInfo, PaimonSnapshot snapshot) {
        this(partitionInfo, snapshot, 0);
    }

    PaimonSnapshotCacheValue(PaimonPartitionInfo partitionInfo, PaimonSnapshot snapshot, long schemaLoadedAtMillis) {
        this.partitionInfo = partitionInfo;
        this.snapshot = snapshot;
        this.schemaLoadedAtMillis = schemaLoadedAtMillis;
    }

    PaimonSnapshotCacheValue forStatement() {
        PaimonSnapshot pinned = snapshot.forStatement();
        return pinned == snapshot ? this : new PaimonSnapshotCacheValue(partitionInfo, pinned, schemaLoadedAtMillis);
    }

    long getSchemaLoadedAtMillis() {
        return schemaLoadedAtMillis;
    }

    public PaimonPartitionInfo getPartitionInfo() {
        return partitionInfo;
    }

    public PaimonSnapshot getSnapshot() {
        return snapshot;
    }
}
