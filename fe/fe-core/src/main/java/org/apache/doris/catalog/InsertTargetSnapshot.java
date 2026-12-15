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

import com.google.common.collect.ImmutableMap;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Identity and structure used to normalize an OLAP insert. Capture and compare under the table lock
 * (or before registration). Ordinary publishes must not invalidate a prepared scan.
 */
public final class InsertTargetSnapshot {
    private final long dbId;
    private final OlapTable table;
    private final long tableId;
    private final String name;
    private final Map<Long, Integer> schemaVersions;
    private final boolean allPartitions;
    private final Map<Long, String> partitions;

    public InsertTargetSnapshot(long dbId, OlapTable table) {
        this(dbId, table, Collections.emptyList());
    }

    public InsertTargetSnapshot(long dbId, OlapTable table, List<String> targetPartitions) {
        this.dbId = dbId;
        this.table = table;
        tableId = table.getId();
        name = table.getName();
        schemaVersions = table.getIndexIdToMeta().entrySet().stream().collect(ImmutableMap.toImmutableMap(
                Map.Entry::getKey, entry -> entry.getValue().getSchemaVersion()));
        // Resolve the same permanent partitions as BindSink. Leave missing names to its normal error path.
        List<Partition> selected = targetPartitions.stream().distinct().map(part -> table.getPartition(part, false))
                .collect(Collectors.toList());
        allPartitions = selected.isEmpty() || selected.contains(null);
        partitions = (allPartitions ? table.getAllPartitions() : selected).stream().collect(ImmutableMap.toImmutableMap(
                Partition::getId, Partition::getName));
    }

    public long getDbId() {
        return dbId;
    }

    public long getTableId() {
        return tableId;
    }

    boolean matchesIdentityAndSchema(long currentDbId, TableIf current) {
        if (dbId != currentDbId || table != current || tableId != current.getId() || !name.equals(current.getName())) {
            return false;
        }
        Map<Long, MaterializedIndexMeta> indexes = table.getIndexIdToMeta();
        return schemaVersions.size() == indexes.size() && indexes.entrySet().stream().allMatch(entry ->
                Objects.equals(schemaVersions.get(entry.getKey()), entry.getValue().getSchemaVersion()));
    }

    public boolean matches(long currentDbId, TableIf current) {
        if (!matchesIdentityAndSchema(currentDbId, current)) {
            return false;
        }
        if (!allPartitions) {
            return partitions.entrySet().stream().allMatch(entry -> {
                Partition partition = table.getPartition(entry.getValue(), false);
                return partition != null && partition.getId() == entry.getKey();
            });
        }
        return partitions.size() == table.getPartitionNum() + table.getAllTempPartitions().size()
                && table.getPartitions().stream().allMatch(this::matchesPartition)
                && table.getAllTempPartitions().stream().allMatch(this::matchesPartition);
    }

    private boolean matchesPartition(Partition partition) {
        return partition.getName().equals(partitions.get(partition.getId()));
    }
}
