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

package org.apache.doris.datasource.paimon.source;

import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.datasource.paimon.PaimonExternalTable;
import org.apache.doris.datasource.paimon.PaimonMvccSnapshot;
import org.apache.doris.datasource.paimon.PaimonSnapshot;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TFileAttributes;

import com.google.common.annotations.VisibleForTesting;
import org.apache.paimon.Snapshot;
import org.apache.paimon.table.Table;

import java.util.Optional;

public class PaimonSource {
    private final PaimonExternalTable paimonExtTable;
    private final Table originTable;
    private final PaimonMvccSnapshot mvccSnapshot;
    private final PaimonSnapshot pinned;
    private final TupleDescriptor desc;

    @VisibleForTesting
    public PaimonSource() {
        this.desc = null;
        this.paimonExtTable = null;
        this.originTable = null;
        this.mvccSnapshot = null;
        this.pinned = null;
    }

    public PaimonSource(TupleDescriptor desc) {
        this.desc = desc;
        this.paimonExtTable = (PaimonExternalTable) desc.getTable();
        Optional<MvccSnapshot> snapshot = MvccUtil.getSnapshotFromContext(paimonExtTable);
        this.originTable = paimonExtTable.getPaimonTable(snapshot);
        PaimonMvccSnapshot captured = snapshot.filter(PaimonMvccSnapshot.class::isInstance)
                .map(PaimonMvccSnapshot.class::cast).orElse(null);
        this.pinned = captured == null ? null : captured.getSnapshotCacheValue().getSnapshot();
        this.mvccSnapshot = captured != null && PaimonMvccSnapshot.supportsPreload(ConnectContext.get().getCommand())
                ? captured : null;
    }

    PaimonSnapshot getPinnedSnapshot() {
        return pinned;
    }

    Snapshot getValidatedSnapshot() {
        return mvccSnapshot == null ? null : mvccSnapshot.getValidatedSnapshot(paimonExtTable);
    }

    public TupleDescriptor getDesc() {
        return desc;
    }

    public Table getPaimonTable() {
        return originTable;
    }

    public TableIf getTargetTable() {
        return paimonExtTable;
    }

    public TFileAttributes getFileAttributes() throws UserException {
        return new TFileAttributes();
    }

    public ExternalCatalog getCatalog() {
        return paimonExtTable.getCatalog();
    }

    public String getFileFormatFromTableProperties() {
        return originTable.options().getOrDefault("file.format", "parquet");
    }
}
