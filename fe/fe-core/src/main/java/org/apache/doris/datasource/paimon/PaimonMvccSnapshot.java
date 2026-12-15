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

import org.apache.doris.catalog.TableIf;
import org.apache.doris.datasource.mvcc.MvccSnapshot;

public class PaimonMvccSnapshot implements MvccSnapshot {
    private final PaimonSnapshotCacheValue snapshotCacheValue;
    // Only the statement owns this reference. Eviction of the shared schema cache must not
    // turn a later pass over the same snapshot into a schema lookup under an OLAP lock.
    private final PaimonSchemaCacheValue pinnedSchema;
    private final long pinnedRowCount;

    public PaimonMvccSnapshot(PaimonSnapshotCacheValue snapshotCacheValue) {
        this(snapshotCacheValue, null, TableIf.UNKNOWN_ROW_COUNT);
    }

    PaimonMvccSnapshot(PaimonSnapshotCacheValue snapshotCacheValue, PaimonSchemaCacheValue pinnedSchema,
            long pinnedRowCount) {
        this.snapshotCacheValue = snapshotCacheValue;
        this.pinnedSchema = pinnedSchema;
        this.pinnedRowCount = pinnedRowCount;
    }

    public boolean isPinnedForSplitPlanning() {
        return pinnedSchema != null;
    }

    public boolean isConfirmedEmpty() {
        return isPinnedForSplitPlanning()
                && snapshotCacheValue.getSnapshot().getSnapshotId() == PaimonSnapshot.INVALID_SNAPSHOT_ID;
    }

    public PaimonSchemaCacheValue getPinnedSchema() {
        return pinnedSchema;
    }

    public long getPinnedRowCount() {
        return pinnedRowCount;
    }

    public PaimonSnapshotCacheValue getSnapshotCacheValue() {
        return snapshotCacheValue;
    }
}
