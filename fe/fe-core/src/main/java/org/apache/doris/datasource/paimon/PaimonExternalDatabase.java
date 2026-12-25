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

import org.apache.doris.datasource.CacheException;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.InitDatabaseLog;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

public class PaimonExternalDatabase extends ExternalDatabase<PaimonExternalTable> {

    public PaimonExternalDatabase(ExternalCatalog extCatalog, Long id, String name, String remoteName) {
        super(extCatalog, id, name, remoteName, InitDatabaseLog.Type.PAIMON);
    }

    public boolean usesCatalogCacheTtl() {
        return ((PaimonExternalCatalog) extCatalog).hasPaimonCacheTtl();
    }

    public List<PaimonExternalTable> getTablesForStatus() {
        // The cached name list can outlive a remote DROP. Check names once per database,
        // independently of TABLE_COMMENT projection, without opening every SDK table.
        List<PaimonExternalTable> tables;
        List<String> names;
        try {
            tables = getTables();
            if (tables.isEmpty()) {
                return tables;
            }
            names = extCatalog.listTableNames(null, getRemoteName());
        } catch (RuntimeException e) {
            throw new CacheException("Failed to list Paimon tables in %s.%s", e, extCatalog.getName(), getRemoteName());
        }
        if (names == null) {
            return Collections.emptyList();
        }
        Set<String> remoteNames = new HashSet<>(names);
        return tables.stream()
                .filter(table -> remoteNames.contains(table.getRemoteName()))
                .collect(Collectors.toList());
    }

    @Override
    public PaimonExternalTable buildTableInternal(String remoteTableName, String localTableName, long tblId,
            ExternalCatalog catalog,
            ExternalDatabase db) {
        return new PaimonExternalTable(tblId, localTableName, remoteTableName, (PaimonExternalCatalog) extCatalog,
                (PaimonExternalDatabase) db);
    }
}
