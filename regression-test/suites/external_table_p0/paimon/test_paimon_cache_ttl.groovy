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

suite("test_paimon_cache_ttl", "p0,external,doris,external_docker,external_docker_doris") {
    String catalog = "test_paimon_cache_ttl"
    String tableTtl = "meta.cache.paimon.table.ttl-second"
    String snapshotTtl = "meta.cache.paimon.snapshot.ttl-second"
    String schemaTtl = "meta.cache.paimon.schema.ttl-second"
    def config = context.config.otherConfigs
    sql "DROP CATALOG IF EXISTS ${catalog}"
    try {
        [tableTtl, snapshotTtl, schemaTtl].each { key ->
            test {
                sql """CREATE CATALOG ${catalog} PROPERTIES (
                    'type' = 'paimon', 'warehouse' = 'hdfs://localhost:8020/wh', '${key}' = '-2')"""
                exception key
            }
        }
        sql """CREATE CATALOG ${catalog} PROPERTIES (
            'type' = 'paimon', 'warehouse' = 's3://warehouse/wh',
            's3.endpoint' = 'http://${config.externalEnvIp}:${config.iceberg_minio_port}',
            's3.access_key' = 'admin', 's3.secret_key' = 'password', 's3.path.style.access' = 'true',
            '${tableTtl}' = '60', '${snapshotTtl}' = '0', '${schemaTtl}' = '-1')"""
        test {
            sql """ALTER CATALOG ${catalog} SET PROPERTIES ('${snapshotTtl}' = 'invalid')"""
            exception snapshotTtl
        }
        if (!"true".equalsIgnoreCase(config.get("enablePaimonTest"))) {
            return
        }
        String sales = "${catalog}.test_paimon_partition.sales_by_date"
        String changes = "${catalog}.test_paimon_incr_read_db.paimon_incr"
        // run07.sql has three dates. run04.sql writes ids 1, 2 and 3 in separate commits.
        def checkReads = {
            assertEquals([[1L], [2L]], sql("SELECT id FROM ${sales} WHERE sale_date = '2024-01-15' ORDER BY id"))
            def status = sql("SHOW TABLE STATUS FROM ${catalog}.test_paimon_partition LIKE 'sales_by_date'")
            assertEquals(1, status.size())
            assertNotNull(status[0][12]) // Update_time after the first schema load
            assertEquals([[1], [2], [3]], sql("SELECT id FROM ${changes} ORDER BY id"))
            assertEquals([[1]], sql("SELECT id FROM ${changes} FOR VERSION AS OF 1 ORDER BY id"))
            assertEquals([[2]], sql("""SELECT id FROM ${changes}@incr('startSnapshotId'=1, 'endSnapshotId'=2)
                                      ORDER BY id"""))
        }
        checkReads()
        sql """ALTER CATALOG ${catalog} SET PROPERTIES (
                '${tableTtl}' = '-1', '${snapshotTtl}' = '30', '${schemaTtl}' = '0')"""
        checkReads()
        sql """ALTER CATALOG ${catalog} SET PROPERTIES ('${tableTtl}' = '0')"""
        sql "REFRESH TABLE ${sales}"
        checkReads()
    } finally {
        sql "DROP CATALOG IF EXISTS ${catalog}"
    }
}
