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

import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.common.Pair;

import com.google.common.collect.ImmutableMap;

import java.util.List;
import java.util.Map;

/** Statement-local ownership and version checks for a newly registered CTAS target. */
public final class CtasRollbackGuard {
    private final InsertTargetSnapshot target;
    private final String dbName;
    private final Map<Long, Pair<Long, Long>> initialVersions;

    public CtasRollbackGuard(Database db, OlapTable table) {
        target = new InsertTargetSnapshot(db.getId(), table);
        dbName = db.getFullName();
        // Use the actual initial versions, including tables created with version_info.
        initialVersions = table.getAllPartitions().stream().collect(ImmutableMap.toImmutableMap(
                Partition::getId, p -> Pair.of(p.getCommittedVersion(), p.getVisibleVersion())));
    }

    public InsertTargetSnapshot getTarget() {
        return target;
    }

    /** Caller holds both write locks. A committed but not yet visible load must also veto rollback. */
    public boolean matches(Database db, Table table) {
        if (!dbName.equals(db.getFullName()) || !target.matches(db.getId(), table)
                || db.getTableNullable(table.getName()) != table) {
            return false;
        }
        OlapTable olap = (OlapTable) table;
        // A concurrent constraint can make drop acquire additional table locks without a timeout.
        if (olap.getState() != OlapTableState.NORMAL || olap.isInAtomicRestore()
                || !olap.getConstraintsMapUnsafe().isEmpty()) {
            return false;
        }
        List<Partition> partitions = olap.getAllPartitions();
        if (partitions.size() != initialVersions.size()) {
            return false;
        }
        for (Partition partition : partitions) {
            Pair<Long, Long> versions = initialVersions.get(partition.getId());
            if (versions == null || versions.first != partition.getCommittedVersion()
                    || versions.second != partition.getVisibleVersion()) {
                return false;
            }
        }
        return true;
    }
}
