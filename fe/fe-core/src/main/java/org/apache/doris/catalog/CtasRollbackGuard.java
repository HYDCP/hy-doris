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

package org.apache.doris.catalog;

import org.apache.doris.analysis.SinglePartitionDesc;
import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.common.Pair;
import org.apache.doris.persist.PartitionPersistInfo;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Statement-local ownership and version checks for a newly registered CTAS target. */
public final class CtasRollbackGuard {
    private final InsertTargetSnapshot target;
    private final String dbName;
    private final Map<Long, Pair<String, Long>> initialPartitions = new HashMap<>();

    public CtasRollbackGuard(Database db, OlapTable table) {
        target = new InsertTargetSnapshot(db.getId(), table);
        dbName = db.getFullName();
        // At registration a newly created partition has the same committed and visible version.
        for (Partition p : table.getAllPartitions()) {
            initialPartitions.put(p.getId(), Pair.of(p.getName(), p.getVisibleVersion()));
        }
    }

    /** Both the initial scheduler and automatic partition RPCs record additions under the target write lock. */
    public void recordInitialPartition(PartitionPersistInfo info, SinglePartitionDesc desc) {
        if (info.getDbId() == target.getDbId() && info.getTableId() == target.getTableId()) {
            long version = desc.getVersionInfo() == null ? Partition.PARTITION_INIT_VERSION : desc.getVersionInfo();
            initialPartitions.put(info.getPartition().getId(), Pair.of(desc.getPartitionName(), version));
        }
    }

    public InsertTargetSnapshot getTarget() {
        return target;
    }

    /** Only synchronous initialization can retire an unchanged partition specified by CREATE. */
    public void recordInitialPartitionDrop(long partitionId) {
        initialPartitions.remove(partitionId);
    }

    /** Caller holds the target write lock through the check, drop and ownership update. */
    public boolean matchesInitialPartition(Partition partition) {
        Pair<String, Long> initial = initialPartitions.get(partition.getId());
        return initial != null && initial.first.equals(partition.getName())
                && initial.second == partition.getCommittedVersion()
                && initial.second == partition.getVisibleVersion();
    }

    /** CTAS binds by position. Check the creation schema under the table lock, allowing partition initialization. */
    public boolean matchesTarget(DatabaseIf<?> db, TableIf table) {
        return db != null && dbName.equals(db.getFullName()) && target.matchesIdentityAndSchema(db.getId(), table)
                && db.getTableNullable(table.getName()) == table;
    }

    /** Caller holds both write locks. A committed but not yet visible load must also veto rollback. */
    public boolean matches(Database db, Table table) {
        if (!matchesTarget(db, table)) {
            return false;
        }
        OlapTable olap = (OlapTable) table;
        // A concurrent constraint can make drop acquire additional table locks without a timeout.
        if (olap.getState() != OlapTableState.NORMAL || olap.isInAtomicRestore()
                || !olap.getConstraintsMapUnsafe().isEmpty()) {
            return false;
        }
        List<Partition> partitions = olap.getAllPartitions();
        return partitions.size() == initialPartitions.size()
                && partitions.stream().allMatch(this::matchesInitialPartition);
    }
}
