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

package org.apache.doris.datasource;

import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.datasource.hive.HMSCachedClient;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.datasource.hive.HMSExternalDatabase;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.datasource.hive.source.HiveScanNode;
import org.apache.doris.datasource.paimon.PaimonExternalTable;
import org.apache.doris.datasource.paimon.source.PaimonScanNode;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.thrift.TFileFormatType;

import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;

class FileQueryScanNodeWorkloadTest {
    private final List<Column> schema = Collections.singletonList(new Column("id", Type.INT));

    @Test
    void excludesHudiMetadataReadThroughHiveParquet() throws Exception {
        HMSExternalTable table = createHmsTable("org.apache.hudi.hadoop.HoodieParquetInputFormatBase");
        FileQueryScanNode scan = new HiveScanNode(new PlanNodeId(0), descriptorFor(table), false,
                new SessionVariable());
        scan.initSchemaParams();

        Assertions.assertEquals(HMSExternalTable.DLAType.HIVE, table.getDlaType());
        Assertions.assertEquals(TFileFormatType.FORMAT_PARQUET, scan.getFileFormatType());
        Assertions.assertFalse(scan.getFileScanRangeParams().isSetTrackHdfsWorkloadScanBytes());
    }

    @Test
    void keepsHiveParquetTrackingEnabled() throws Exception {
        HMSExternalTable table = createHmsTable("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat");
        FileQueryScanNode scan = new HiveScanNode(new PlanNodeId(0), descriptorFor(table), false,
                new SessionVariable());
        scan.initSchemaParams();

        Assertions.assertTrue(scan.getFileScanRangeParams().isTrackHdfsWorkloadScanBytes());
    }

    @Test
    void keepsPaimonTrackingEnabled() throws Exception {
        PaimonExternalTable table = Mockito.mock(PaimonExternalTable.class);
        Mockito.when(table.getBaseSchema()).thenReturn(schema);
        Mockito.when(table.getBaseSchema(false)).thenReturn(schema);
        FileQueryScanNode scan = new PaimonScanNode(new PlanNodeId(0), descriptorFor(table), false,
                new SessionVariable());
        scan.initSchemaParams();

        Assertions.assertTrue(scan.getFileScanRangeParams().isTrackHdfsWorkloadScanBytes());
    }

    private HMSExternalTable createHmsTable(String inputFormat) throws Exception {
        HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
        HMSExternalDatabase database = Mockito.mock(HMSExternalDatabase.class);
        HMSCachedClient client = Mockito.mock(HMSCachedClient.class);
        Mockito.when(database.getFullName()).thenReturn("db");
        Mockito.when(database.getRemoteName()).thenReturn("db");
        Mockito.doReturn(database).when(catalog).getDbOrAnalysisException("db");
        Mockito.when(catalog.getClient()).thenReturn(client);

        Table remote = new Table();
        StorageDescriptor storage = new StorageDescriptor();
        storage.setInputFormat(inputFormat);
        storage.setLocation("hdfs://namenode/db/table");
        remote.setSd(storage);
        remote.setPartitionKeys(Collections.emptyList());
        Mockito.when(client.getTable("db", "table")).thenReturn(remote);
        return new HMSExternalTable(0, "table", "table", catalog, database) {
            @Override
            public List<Column> getFullSchema() {
                return schema;
            }
        };
    }

    private static TupleDescriptor descriptorFor(TableIf table) {
        TupleDescriptor desc = new TupleDescriptor(new TupleId(0));
        desc.setTable(table);
        return desc;
    }
}
